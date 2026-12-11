//! Test-only prototype. Never await it while holding a runtime lease, pool
//! lock, circuit-breaker probe, or a previously committed response. No HTTP
//! wiring: the current runtime lease encloses the entire handler and relay.
use std::{sync::Arc, time::Duration};
use tokio::{sync::{Semaphore, watch}, time::{self, Instant}};

#[derive(Debug, PartialEq, Eq)]
enum Decision<T, E> {
    Ready(T),
    Blocked(E),
    Busy,
    WaiterLimit,
    Deadline,
    Retired,
}

enum Probe<T, E> {
    Ready(T),
    Denied(E),
    EligibleOccupied,
}

#[derive(Default)]
struct Policy {
    // Zero disables waiting. Regardless of this cap the caller's original
    // monotonic deadline still applies, including to all upper-layer retries.
    max_wait: Duration,
}

struct ReleaseLane {
    // One immutable Key/config generation owns this lane. Retirement is final.
    retired: watch::Sender<bool>,
    waiters: Semaphore,
}

impl ReleaseLane {
    fn new(limit: usize) -> Self {
        Self {
            retired: watch::channel(false).0,
            waiters: Semaphore::new(limit),
        }
    }

    fn released(&self) {
        // Publish strictly AFTER original lease settlement and lock release.
        // Each notification advances the watch version even without a state change.
        self.retired.send_modify(|_| {});
    }

    fn retire(&self) {
        self.retired.send_replace(true);
    }

    async fn inspect_or_wait<T, E>(
        &self,
        policy: &Policy,
        caller_deadline: Instant,
        no_output_committed: bool,
        mut inspect: impl FnMut() -> Probe<T, E>,
    ) -> Decision<T, E> {
        // This prototype is pre-dispatch only, even if a slot is already free.
        if !no_output_committed { return Decision::Busy; }
        // Subscribe BEFORE checking: a release in the check-to-await gap is observable.
        let mut events = self.retired.subscribe();
        let now = Instant::now();
        let wait_deadline = now.checked_add(policy.max_wait)
            .map_or(caller_deadline, |v| v.min(caller_deadline));
        let mut waiter = None;
        loop {
            if *events.borrow() { return Decision::Retired; }
            let active_deadline = if waiter.is_some() { wait_deadline } else { caller_deadline };
            if Instant::now() >= active_deadline { return Decision::Deadline; }
            match inspect() {
                Probe::Ready(value) => {
                    if *events.borrow() { return Decision::Retired; }
                    if Instant::now() >= active_deadline { return Decision::Deadline; }
                    return Decision::Ready(value);
                }
                Probe::Denied(reason) => return Decision::Blocked(reason),
                Probe::EligibleOccupied => (),
            }
            if policy.max_wait.is_zero() { return Decision::Busy; }
            if Instant::now() >= wait_deadline { return Decision::Deadline; }
            if waiter.is_none() {
                let Ok(permit) = self.waiters.try_acquire() else {
                    return Decision::WaiterLimit;
                };
                waiter = Some(permit);
            }
            match time::timeout_at(wait_deadline, events.changed()).await {
                Ok(Ok(())) => (),
                Ok(Err(_)) => return Decision::Retired,
                Err(_) => return Decision::Deadline,
            }
        }
    }
}

use crate::{config::{Config, KeyConfig, LiveConfig, RoutingConfig}, keyhub::{InFlightGuard, KeyHub}};
use super::types::AdmissionDenial;
const PROVIDER: &str = "loopback";
const KEY: &str = "synthetic-only-a";
const SPARE: &str = "synthetic-only-b";
const MODEL: &str = "synthetic-model";

fn setup(with_spare: bool) -> Arc<KeyHub> {
    let hub = Arc::new(KeyHub::new(RoutingConfig { max_key_concurrency: 1, ..Default::default() }));
    let key = |id| serde_yaml::from_str::<KeyConfig>(&format!("value: {id}\ntier: free\n")).unwrap();
    hub.register_provider(PROVIDER, if with_spare { vec![key(KEY), key(SPARE)] } else { vec![key(KEY)] });
    hub.update_models(PROVIDER, KEY, vec![MODEL.into()]);
    if with_spare { hub.update_models(PROVIDER, SPARE, vec![MODEL.into()]); }
    hub
}

fn exact(hub: &KeyHub, key: &str) -> Result<InFlightGuard, AdmissionDenial> {
    hub.reserve_with_provenance(PROVIDER, key, 1, Some(MODEL))
}

fn inspect(hub: &KeyHub, with_spare: bool) -> Probe<InFlightGuard, AdmissionDenial> {
    let first = exact(hub, KEY);
    if first.is_err() && with_spare && let Ok(lease) = exact(hub, SPARE) {
        return Probe::Ready(lease);
    }
    match first {
        Ok(lease) => Probe::Ready(lease),
        Err(AdmissionDenial::OccupiedOnly) => Probe::EligibleOccupied,
        Err(reason) => Probe::Denied(reason),
    }
}

async fn until_parked(lane: &ReleaseLane, free: usize) {
    time::timeout(Duration::from_millis(750), async {
        while lane.waiters.available_permits() != free {
            time::sleep(Duration::from_millis(1)).await;
        }
    }).await.expect("waiting fixture never parked");
}

#[tokio::test]
async fn release_arriving_between_probe_and_sleep_is_not_lost() {
    let lane = ReleaseLane::new(1);
    let policy = Policy { max_wait: Duration::from_millis(300) };
    let mut count = 0;
    let result = lane.inspect_or_wait(&policy, Instant::now() + Duration::from_secs(1), true, || {
        count += 1;
        if count == 1 {
            lane.released(); // arrives in the intentional subscribe/check gap
            Probe::EligibleOccupied
        } else {
            Probe::<_, ()>::Ready(42)
        }
    }).await;
    assert_eq!(result, Decision::Ready(42));
    assert_eq!(count, 2);
    assert_eq!(lane.waiters.available_permits(), 1);
}

#[tokio::test]
async fn ready_alternate_and_post_commit_controls_never_park() {
    let hub = setup(true);
    let occupied = exact(&hub, KEY).unwrap();
    let lane = ReleaseLane::new(1);
    let wait = Policy { max_wait: Duration::from_millis(300) };
    let deadline = Instant::now() + Duration::from_millis(500);
    let result = lane.inspect_or_wait(&wait, deadline, true, || inspect(&hub, true)).await;
    assert!(matches!(result, Decision::Ready(_)));
    assert_eq!(lane.waiters.available_permits(), 1);
    drop(result);
    hub.update_models(PROVIDER, KEY, vec!["other-model".into()]);
    assert!(matches!(lane.inspect_or_wait(&wait, deadline, true, || inspect(&hub, true)).await, Decision::Ready(_)));
    assert!(matches!(lane.inspect_or_wait(&wait, deadline, true, || inspect(&hub, false)).await,
        Decision::Blocked(AdmissionDenial::ExactFreeScopeMismatch)));
    hub.update_models(PROVIDER, KEY, vec![MODEL.into()]);
    let post_commit = lane.inspect_or_wait(&wait, deadline, false,
        || -> Probe<InFlightGuard, AdmissionDenial> { panic!("no post-commit reservation") }).await;
    assert!(matches!(post_commit, Decision::Busy));
    assert!(matches!(lane.inspect_or_wait(&Policy::default(), deadline, true, || inspect(&hub, false)).await, Decision::Busy));
    drop(occupied);
}

#[tokio::test]
async fn exhaustion_and_cancel_release_only_waiter_permit() {
    let hub = setup(false);
    let _occupied = exact(&hub, KEY).unwrap();
    let lane = Arc::new(ReleaseLane::new(1));
    let waiter = tokio::spawn({
        let (lane, hub) = (lane.clone(), hub.clone());
        async move {
            lane.inspect_or_wait(&Policy { max_wait: Duration::from_secs(2) },
                Instant::now() + Duration::from_secs(2), true, || inspect(&hub, false)).await
        }
    });
    until_parked(&lane, 0).await;
    let policy = Policy { max_wait: Duration::from_millis(350) };
    assert!(matches!(lane.inspect_or_wait(&policy, Instant::now() + Duration::from_secs(1), true,
        || inspect(&hub, false)).await, Decision::WaiterLimit));
    waiter.abort();
    assert!(waiter.await.err().unwrap().is_cancelled());
    assert_eq!(lane.waiters.available_permits(), 1);

    let initial = Instant::now();
    // Caller total deadline wins even over a longer configured wait window.
    let result = lane.inspect_or_wait(&policy, initial + Duration::from_millis(55), true,
        || inspect(&hub, false)).await;
    assert!(matches!(result, Decision::Deadline));
    assert!(initial.elapsed() < Duration::from_millis(300));
    assert_eq!(lane.waiters.available_permits(), 1);
    // No claim was made against the real Key by either queued request.
    assert_eq!(exact(&hub, KEY).err(), Some(AdmissionDenial::OccupiedOnly));
}

#[tokio::test]
async fn short_scope_allows_runtime_writer_and_retires_old_generation() {
    let live = LiveConfig::new(Arc::new(serde_yaml::from_str::<Config>("server: {}\nproviders: {}\n").unwrap()));
    let _snapshot = {
        let read = live.runtime_read().await;
        // Positive lock interlock control: a long lease would block the writer.
        assert!(time::timeout(Duration::from_millis(35), live.runtime_write()).await.is_err());
        let snapshot = live.load();
        drop(read);
        snapshot
    };
    let hub = setup(false);
    let _occupied = exact(&hub, KEY).unwrap();
    let lane = Arc::new(ReleaseLane::new(1));
    let waiter = tokio::spawn({
        let (lane, hub) = (lane.clone(), hub.clone());
        async move {
            lane.inspect_or_wait(&Policy { max_wait: Duration::from_secs(2) },
                Instant::now() + Duration::from_secs(2), true, || inspect(&hub, false)).await
        }
    });
    until_parked(&lane, 0).await;
    let write = time::timeout(Duration::from_millis(500), live.runtime_write()).await
        .expect("short scope leaked a runtime lease").unwrap();
    let mut replacement = (*live.load()).clone();
    replacement.server.port = 19000;
    live.store(Arc::new(replacement));
    lane.retire();
    drop(write);
    assert_eq!(live.load().server.port, 19000);
    assert!(matches!(waiter.await.unwrap(), Decision::Retired));
    let new_scope = ReleaseLane::new(1);
    let new_hub = setup(false);
    assert!(matches!(new_scope.inspect_or_wait(&Policy::default(),
        Instant::now() + Duration::from_secs(1), true, || inspect(&new_hub, false)).await, Decision::Ready(_)));
    assert_eq!(lane.waiters.available_permits(), 1);
}

async fn burst(n: usize, enabled: bool, long_full: bool) -> (usize, usize) {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let hub = setup(false);
    let held = exact(&hub, KEY).unwrap();
    let lane = Arc::new(ReleaseLane::new(n));
    let started = Arc::new(AtomicUsize::new(0));
    let active = Arc::new(AtomicUsize::new(0));
    let maximum = Arc::new(AtomicUsize::new(0));
    // Identical caller deadline and maximum 2 client rounds in both arms.
    let deadline = Instant::now() + Duration::from_millis(800);
    let policy = Policy { max_wait: if enabled { Duration::from_millis(700) } else { Duration::ZERO } };
    let policy = Arc::new(policy);
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..n {
        let (hub, lane, policy, started, active, maximum) =
            (hub.clone(), lane.clone(), policy.clone(), started.clone(), active.clone(), maximum.clone());
        tasks.spawn(async move {
            let mut first_probe = true;
            for round in 0..2 {
                match lane.inspect_or_wait(&policy, deadline, true, || {
                    if first_probe {
                        first_probe = false;
                        let r = inspect(&hub, false);
                        started.fetch_add(1, Ordering::Relaxed);
                        r
                    } else { inspect(&hub, false) }
                }).await {
                    Decision::Ready(lease) => {
                        let running = active.fetch_add(1, Ordering::Relaxed) + 1;
                        maximum.fetch_max(running, Ordering::Relaxed);
                        time::sleep(Duration::from_millis(3)).await;
                        active.fetch_sub(1, Ordering::Relaxed);
                        drop(lease);
                        lane.released();
                        return true;
                    }
                    Decision::Busy | Decision::Deadline | Decision::WaiterLimit if round == 0 && Instant::now() < deadline => {
                        // Existing synchronous caller retry profile: one retry
                        // on busy, same absolute cadence and budget in both arms.
                        time::sleep_until(deadline - Duration::from_millis(700)).await;
                    }
                    _ => return false,
                }
            }
            false
        });
    }
    time::timeout(Duration::from_millis(400), async {
        while started.load(Ordering::Relaxed) != n { time::sleep(Duration::from_millis(1)).await; }
    }).await.expect("burst failed to start");
    if long_full {
        let mut completed = 0;
        while let Some(j) = tasks.join_next().await { completed += usize::from(j.unwrap()); }
        drop(held);
        return (completed, maximum.load(Ordering::Relaxed));
    }
    time::sleep_until(deadline - Duration::from_millis(750)).await;
    drop(held);
    lane.released();
    let mut completed = 0;
    while let Some(j) = tasks.join_next().await { completed += usize::from(j.unwrap()); }
    (completed, maximum.load(Ordering::Relaxed))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_uncapped_key_fast_reject_vs_bounded_wait_equal_client_budget() {
    for n in [8, 32] {
        let baseline = burst(n, false, false).await;
        let waiting = burst(n, true, false).await;
        println!("{n} agents: fast reject + one retry {}/{n}; bounded wait + same ceiling {}/{n}; peak {}/{}",
            baseline.0, waiting.0, baseline.1, waiting.1);
        assert!(baseline.0 > 0 && baseline.0 < n);
        assert_eq!(waiting, (n, 1));
        assert_eq!(baseline.1, 1);
    }
    let long_full_off = burst(8, false, true).await;
    let long_full_on = burst(8, true, true).await;
    assert_eq!(long_full_off, (0, 0));
    assert_eq!(long_full_on, (0, 0));
    println!("long-full control: 0/8 in both arms, no new dispatch");
}
