//! Bounded, best-effort request flow telemetry. No payloads or credentials.
use serde::Serialize;
use std::{collections::VecDeque, sync::{LazyLock, Mutex}, time::Instant};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, SyncSender};
use std::{future::Future, sync::Arc};

const CAPACITY: usize = 256;
const ATTEMPTS: usize = 32;
static STORE: LazyLock<Mutex<VecDeque<Flow>>> = LazyLock::new(|| Mutex::new(VecDeque::with_capacity(CAPACITY)));
static DROPPED: AtomicU64 = AtomicU64::new(0);
const MAILBOX_CAPACITY: usize = CAPACITY * 8;

// Independent cumulative counters: detail eviction does not erase traffic.
// UI computes interval deltas using the process instance and monotonic clock.
static STARTED: AtomicU64 = AtomicU64::new(0);
static FINISHED: AtomicU64 = AtomicU64::new(0);
static FAILED: AtomicU64 = AtomicU64::new(0);
static CANCELLED: AtomicU64 = AtomicU64::new(0);
static UPSTREAM_BYTES: AtomicU64 = AtomicU64::new(0);
static DOWNSTREAM_BYTES: AtomicU64 = AtomicU64::new(0);
static INSTANCE: LazyLock<String> = LazyLock::new(|| uuid::Uuid::new_v4().to_string());

fn counters() -> serde_json::Value {
    let started = STARTED.load(Ordering::Relaxed);
    let finished = FINISHED.load(Ordering::Relaxed);
    let failed = FAILED.load(Ordering::Relaxed);
    let cancelled = CANCELLED.load(Ordering::Relaxed);
    serde_json::json!({
        "instance": INSTANCE.as_str(),
        "sample_ms": tick(),
        "started": started,
        "finished": finished,
        "failed": failed,
        "cancelled": cancelled,
        "upstream_bytes": UPSTREAM_BYTES.load(Ordering::Relaxed),
        "downstream_bytes": DOWNSTREAM_BYTES.load(Ordering::Relaxed)
    })
}
enum EventKind {
    Begin,
    Attempt(Attempt),
    Terminal(String),
}
struct Observation { id: String, meter: Arc<Meter>, kind: EventKind }
static MAILBOX: LazyLock<(SyncSender<Observation>, Mutex<Receiver<Observation>>)> =
    LazyLock::new(|| { let (tx, rx) = mpsc::sync_channel(MAILBOX_CAPACITY); (tx, Mutex::new(rx)) });


#[derive(Clone, Serialize)]
struct Attempt {
    provider: String,
    model: String,
    status: String,
    index: i64,
}
#[derive(Clone)]
struct Flow {
    id: String,
    started: Instant,
    meter: Arc<Meter>,
    ended: Option<Instant>,
    status: String,
    attempts: VecDeque<Attempt>,
}
static CLOCK: LazyLock<Instant> = LazyLock::new(Instant::now);
fn tick() -> u64 { (CLOCK.elapsed().as_millis() as u64).saturating_add(1) }
fn age(now: u64, stamp: &AtomicU64) -> Option<u64> {
    match stamp.load(Ordering::Acquire) {
        0 => None,
        t => Some(now.saturating_sub(t)),
    }
}
#[derive(Default)]
struct Meter {
    first_response: AtomicU64,
    started_tick: AtomicU64,
    bytes: AtomicU64,
    chunks: AtomicU64,
    upstream_bytes: AtomicU64,
    last_response: AtomicU64,
    last_upstream: AtomicU64,
}
fn add_bytes(counter: &AtomicU64, bytes: usize) {
    let _ = counter.fetch_update(Ordering::Relaxed, Ordering::Relaxed,
        |v| Some(v.saturating_add(bytes as u64)));
}
fn bounded(s: &str) -> String { s.chars().take(160).collect() }
fn observe(id: &str, meter: &Arc<Meter>, kind: EventKind) {
    let event = Observation { id: bounded(id), meter: Arc::clone(meter), kind };
    if let Ok(mut rows) = STORE.try_lock() {
        drain_observations(&mut rows);
        apply_observation(&mut rows, event);
    } else if MAILBOX.0.try_send(event).is_err() {
        DROPPED.fetch_add(1, Ordering::Relaxed);
    }
}
fn drain_observations(rows: &mut VecDeque<Flow>) {
    // Every receiver access already owns STORE. Never block while recording.
    let Ok(rx) = MAILBOX.1.try_lock() else { return; };
    for _ in 0..MAILBOX_CAPACITY {
        let Ok(event) = rx.try_recv() else { break; };
        apply_observation(rows, event);
    }
}
fn apply_observation(rows: &mut VecDeque<Flow>, event: Observation) {
    apply(rows, &event.id, &event.meter, |row| match event.kind {
        EventKind::Begin => (),
        EventKind::Attempt(attempt) => {
            if let Some(a) = row.attempts.iter_mut().rev().find(|a|
                a.index == attempt.index && a.provider == attempt.provider && a.model == attempt.model) {
                if attempt.status != "waiting" { a.status = attempt.status; return; }
            }
            if row.attempts.len() == ATTEMPTS { row.attempts.pop_front(); }
            row.attempts.push_back(attempt);
        }
        EventKind::Terminal(status) => mark_terminal(row, &status),
    });
}
fn apply(rows: &mut VecDeque<Flow>, id: &str, meter: &Arc<Meter>, f: impl FnOnce(&mut Flow)) {
    let id = bounded(id);
    if let Some(row) = rows.iter_mut().find(|r| r.id == id) {
        if row.ended.is_none() { f(row); }
        return;
    }
    if rows.len() >= CAPACITY {
        if let Some(i) = rows.iter().position(|r| r.status == "finished" || r.status == "failed" || r.status == "cancelled") {
            rows.remove(i);
        } else {
            // Prefer displaying new activity to pinning a full stale snapshot.
            rows.pop_front();
            DROPPED.fetch_add(1, Ordering::Relaxed);
        }
    }
    let mut row = Flow { id, started: Instant::now(), meter: Arc::clone(meter), ended: None, status: "waiting".into(), attempts: VecDeque::new() };
    f(&mut row);
    rows.push_back(row);
}
tokio::task_local! { static CURRENT: Arc<RequestFlow>; }
struct RequestFlow { id: String, ended: AtomicBool, meter: Arc<Meter> }
impl RequestFlow {
    fn finish(&self, status: &str) {
        if !self.ended.swap(true, Ordering::Relaxed) {
            match status {
                "finished" => &FINISHED,
                "cancelled" => &CANCELLED,
                _ => &FAILED,
            }.fetch_add(1, Ordering::Relaxed);
            finish_raw(&self.id, &self.meter, status);
        }
    }
}
impl Drop for RequestFlow {
    fn drop(&mut self) { self.finish("cancelled"); }
}

pub async fn with_request<T>(fut: impl Future<Output=T>) -> T {
    let id = format!("flow-{}", uuid::Uuid::new_v4());
    let meter = Arc::new(Meter::default());
    STARTED.fetch_add(1, Ordering::Relaxed);
    meter.started_tick.store(tick(), Ordering::Relaxed);
    observe(&id, &meter, EventKind::Begin);
    CURRENT.scope(Arc::new(RequestFlow { id, ended: AtomicBool::new(false), meter }), fut).await
}

pub fn spawn_relay(fut: impl Future<Output=()> + Send + 'static) {
    if let Ok(flow) = CURRENT.try_with(Arc::clone) {
        tokio::spawn(CURRENT.scope(flow, fut));
    } else {
        tokio::spawn(fut);
    }
}
#[cfg(test)]
fn begin_raw(id: &str) { observe(id, &Arc::new(Meter::default()), EventKind::Begin); }
pub fn response(bytes: usize) {
    let _ = CURRENT.try_with(|flow| {
        add_bytes(&flow.meter.bytes, bytes);
        add_bytes(&DOWNSTREAM_BYTES, bytes);
        flow.meter.chunks.fetch_add(1, Ordering::Relaxed);
        let now = tick();
        let _ = flow.meter.first_response.compare_exchange(0, now, Ordering::Relaxed, Ordering::Relaxed);
        flow.meter.last_response.store(now, Ordering::Release);
    });
}
/// Observe a normalized upstream data frame, before downstream relay or replay.
pub fn upstream_frame(frame: &[u8]) {
    if !frame.starts_with(b"data:") || frame == b"data: [DONE]\n\n" { return; }
    let bytes = frame.len();
    let _ = CURRENT.try_with(|flow| {
        add_bytes(&flow.meter.upstream_bytes, bytes);
        add_bytes(&UPSTREAM_BYTES, bytes);
        flow.meter.last_upstream.store(tick(), Ordering::Release);
    });
}
pub fn finish(status: &str) { let _ = CURRENT.try_with(|flow| flow.finish(status)); }
fn finish_raw(id: &str, meter: &Arc<Meter>, status: &str) {
    observe(id, meter, EventKind::Terminal(bounded(status)));
}
fn mark_terminal(r: &mut Flow, status: &str) {
    r.status = bounded(status);
    r.ended = Some(Instant::now());
    if let Some(a) = r.attempts.back_mut() {
        if matches!(a.status.as_str(), "waiting" | "quality_buffer" | "upstream_ready") {
            a.status = match status { "finished" => "completed", "cancelled" => "cancelled", _ => "failed" }.into();
        }
    }
}
pub fn attempt(provider: &str, model: &str, index: i64, status: &str) {
    let _ = CURRENT.try_with(|flow| observe(&flow.id, &flow.meter, EventKind::Attempt(Attempt {
        provider: bounded(provider), model: bounded(model), status: bounded(status), index,
    })));
}
pub async fn snapshot() -> axum::Json<serde_json::Value> {
    let Ok(mut rows) = STORE.try_lock() else {
        return axum::Json(serde_json::json!({"available":false,"dropped":DROPPED.load(Ordering::Relaxed)}));
    };
    drain_observations(&mut rows);
    let copy = rows.clone();
    drop(rows);
    let now = Instant::now();
    let now_tick = tick();
    let records: Vec<_> = copy.iter().map(|r| {
        let first = r.meter.first_response.load(Ordering::Relaxed);
        let start = r.meter.started_tick.load(Ordering::Relaxed);
        let first_data_ms = (first > 0 && start > 0).then(|| first.saturating_sub(start));
        let last = age(now_tick, &r.meter.last_response);
        let status = if r.ended.is_none() && last.is_some() { "responding" } else { r.status.as_str() };
        serde_json::json!({
        "id":r.id,"elapsed_ms":r.ended.unwrap_or(now).saturating_duration_since(r.started).as_millis() as u64,
        "first_data_ms": first_data_ms,
        "last_response_ms":last,
        "last_upstream_ms":age(now_tick,&r.meter.last_upstream),
        "upstream_bytes":r.meter.upstream_bytes.load(Ordering::Relaxed),
        "chunks":r.meter.chunks.load(Ordering::Relaxed),"bytes":r.meter.bytes.load(Ordering::Relaxed),
        "status": status,"attempts":r.attempts
        })
    }).collect();
    axum::Json(serde_json::json!({"available":true,"dropped":DROPPED.load(Ordering::Relaxed),"requests":records,"counters":counters()}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn terminal_updates_reconcile_after_overlap_and_bound_capacity() {
        for terminal in ["finished", "failed", "cancelled"] {
            STORE.lock().unwrap().clear();
            DROPPED.store(0, Ordering::Relaxed);
            for i in 0..CAPACITY { begin_raw(&format!("ended-{i}")); }
            let held = STORE.lock().unwrap();
            for i in 0..CAPACITY { finish_raw(&format!("ended-{i}"), &Arc::new(Meter::default()), terminal); }
            drop(held);
            for i in 0..10 { begin_raw(&format!("next-{i}")); }
            let rows = STORE.lock().unwrap();
            assert_eq!(rows.len(), CAPACITY);
            assert_eq!(rows.iter().filter(|row| row.status == terminal).count(), CAPACITY - 10);
            assert_eq!(rows.iter().filter(|row| row.id.starts_with("next-")).count(), 10);
            assert_eq!(DROPPED.load(Ordering::Relaxed), 0);
        }
        STORE.lock().unwrap().clear();
        DROPPED.store(0, Ordering::Relaxed);
        for i in 0..CAPACITY { begin_raw(&format!("active-{i}")); }
        begin_raw("newest");
        let rows = STORE.lock().unwrap();
        assert_eq!(rows.len(), CAPACITY);
        assert!(rows.iter().any(|row| row.id == "newest"));
        assert_eq!(DROPPED.load(Ordering::Relaxed), 1);
        drop(rows);

        STORE.lock().unwrap().clear();
        let (tx, rx) = tokio::sync::oneshot::channel();
        let provide = with_request(async {
            attempt("test-provider", "model-a", 1, "waiting");
            spawn_relay(async move {
                {
                    let _held = STORE.lock().unwrap();
                    // Frame measurements do not compete with snapshot/terminal metadata.
                    response(12);
                    upstream_frame(b"data: example\n\n");
                    finish("finished");
                }
                let _ = tx.send(());
            });
        });
        let cancel = with_request(async {
            attempt("test-provider", "model-b", 1, "waiting");
        });
        tokio::join!(provide, cancel);
        rx.await.unwrap();
        let snap = snapshot().await.0;
        let rows = snap["requests"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_ne!(rows[0]["id"], rows[1]["id"]);
        assert_eq!(rows[0]["attempts"][0]["model"], "model-a");
        assert_eq!(rows[0]["status"], "finished");
        assert_eq!(rows[0]["bytes"], 12);
        assert!(rows[0]["first_data_ms"].is_u64());
        assert!(rows[1]["first_data_ms"].is_null());
        assert_eq!(rows[1]["attempts"][0]["model"], "model-b");
        assert_eq!(rows[1]["status"], "cancelled");
        assert!(snap["counters"]["started"].as_u64().unwrap() >= 2);
        assert!(snap["counters"]["finished"].as_u64().unwrap() >= 1);
        assert!(snap["counters"]["cancelled"].as_u64().unwrap() >= 1);
        assert!(snap["counters"]["downstream_bytes"].as_u64().unwrap() >= 12);
    }
}
