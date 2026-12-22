//! Test-branch-only shadow scoring. The router never receives a score or pick.
mod model;
mod state;

use std::{
    collections::hash_map::RandomState,
    hash::BuildHasher,
    io,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use chrono::{DateTime, Timelike, Utc};
use parking_lot::Mutex;
use serde::{Serialize, Serializer};
use tokio::{
    io::AsyncWriteExt,
    sync::{mpsc, oneshot},
};

const QUEUE_CAPACITY: usize = 1024;

pub(crate) struct Shadow {
    state: Mutex<state::State>,
    ids: RandomState,
    tx: mpsc::Sender<Message>,
    counters: Arc<Counters>,
}

#[derive(Default)]
struct Counters {
    log_drops: AtomicU64,
    state_drops: AtomicU64,
}

enum Message {
    Record(Record),
    Shutdown(oneshot::Sender<()>),
}

impl Shadow {
    pub(crate) async fn from_env() -> Option<Arc<Self>> {
        if !enabled(std::env::var("HARBOR_TINYBRAIN_SHADOW").ok().as_deref()) {
            return None;
        }
        let path = std::env::var_os("HARBOR_TINYBRAIN_SHADOW_LOG")
            .map_or_else(|| PathBuf::from("tinybrain-shadow.jsonl"), PathBuf::from);
        let mut options = tokio::fs::OpenOptions::new();
        options.create(true).append(true);
        #[cfg(unix)]
        options.mode(0o600);
        match options.open(path).await {
            Ok(file) => Some(Self::start(file)),
            Err(error) => {
                tracing::warn!(kind = ?error.kind(), "TinyBrain shadow log could not be opened");
                None
            }
        }
    }

    fn channel(capacity: usize) -> (Arc<Self>, mpsc::Receiver<Message>) {
        let (tx, rx) = mpsc::channel(capacity);
        let shadow = Self {
            state: Mutex::new(state::State::default()),
            ids: RandomState::new(),
            tx,
            counters: Arc::default(),
        };
        (Arc::new(shadow), rx)
    }

    fn start(file: tokio::fs::File) -> Arc<Self> {
        let (shadow, rx) = Self::channel(QUEUE_CAPACITY);
        tokio::spawn(write_log(file, rx, shadow.counters.clone()));
        shadow
    }

    pub(crate) async fn shutdown(&self) {
        let (done, wait) = oneshot::channel();
        if self.tx.send(Message::Shutdown(done)).await.is_ok() {
            let _ = wait.await;
        }
    }

    pub(crate) fn request(self: &Arc<Self>, scope: &'static str) -> Request {
        Request(Arc::new(RequestInner {
            shadow: self.clone(),
            scope,
            observation_id: crate::live_flow::observation_id(),
            record: Mutex::new(None),
        }))
    }

    fn enqueue(&self, record: Record) {
        if self.tx.try_send(Message::Record(record)).is_err() {
            self.counters.log_drops.fetch_add(1, Ordering::Relaxed);
        }
    }
}

fn enabled(value: Option<&str>) -> bool {
    !value.is_some_and(|value| {
        ["0", "false", "off", "no"]
            .iter()
            .any(|off| value.trim().eq_ignore_ascii_case(off))
    })
}

// Batch only on the existing background writer; producers remain nonblocking.
const BATCH_RECORDS: usize = 128;
const BATCH_BYTES: usize = 256 * 1024;
const BATCH_INTERVAL: Duration = Duration::from_millis(200);

async fn write_log(
    mut file: tokio::fs::File,
    mut rx: mpsc::Receiver<Message>,
    counters: Arc<Counters>,
) {
    let mut report = tokio::time::interval(Duration::from_secs(30));
    let mut tick = tokio::time::interval(BATCH_INTERVAL);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    tick.tick().await;
    let mut reported = (0, 0);
    let mut done = Vec::new();
    let mut batch = Vec::with_capacity(BATCH_BYTES);
    let mut pending = 0u64;
    let mut failed = false;
    loop {
        let mut flush = false;
        let mut finished = false;
        tokio::select! {
            message = rx.recv() => match message {
                Some(Message::Record(record)) => {
                    let offset = batch.len();
                    match serde_json::to_writer(&mut batch, &record) {
                        Ok(()) => {
                            batch.push(b'\n');
                            pending += 1;
                            flush = pending >= BATCH_RECORDS as u64 || batch.len() >= BATCH_BYTES;
                        }
                        Err(_) => {
                            batch.truncate(offset);
                            counters.log_drops.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
                Some(Message::Shutdown(sender)) => {
                    rx.close();
                    done.push(sender);
                }
                None => { flush = true; finished = true; }
            },
            _ = tick.tick() => { flush = true; },
            _ = report.tick() => report_drops(&counters, &mut reported),
        }
        if flush && pending != 0 {
            let result = async {
                file.write_all(&batch).await?;
                file.flush().await
            }.await;
            if let Err(error) = result {
                tracing::warn!(kind = ?error.kind(), "TinyBrain shadow batch write failed");
                // A partial write is possible. Never replay an ambiguous batch.
                counters.log_drops.fetch_add(pending, Ordering::Relaxed);
                failed = true;
                rx.close();
                break;
            }
            batch.clear();
            pending = 0;
        }
        if finished { break; }
    }
    if failed {
        while let Some(message) = rx.recv().await {
            match message {
                Message::Record(_) => { counters.log_drops.fetch_add(1, Ordering::Relaxed); }
                Message::Shutdown(sender) => done.push(sender),
            }
        }
    }
    report_drops(&counters, &mut reported);
    for sender in done { let _ = sender.send(()); }
}

fn report_drops(counters: &Counters, reported: &mut (u64, u64)) {
    let current = (
        counters.log_drops.load(Ordering::Relaxed),
        counters.state_drops.load(Ordering::Relaxed),
    );
    if current != *reported {
        tracing::warn!(
            log_drops = current.0,
            state_drops = current.1,
            "TinyBrain shadow drops (process totals)"
        );
        *reported = current;
    }
}

#[derive(Clone, Serialize)]
pub(crate) struct Route {
    provider: String,
    model: String,
    #[serde(serialize_with = "serialize_id")]
    key_id: u64,
}

fn serialize_id<S: Serializer>(id: &u64, serializer: S) -> Result<S::Ok, S::Error> {
    serializer.collect_str(&format_args!("tb-{id:016x}"))
}

#[derive(Serialize)]
struct Scored {
    #[serde(flatten)]
    route: Route,
    mlp_score: f64,
    blend_score: f64,
    cold_start: bool,
}

#[derive(Serialize)]
struct Outcome {
    attempt_index: i64,
    #[serde(flatten)]
    route: Route,
    success: Option<bool>,
    headers_ms: Option<f64>,
}

#[derive(Serialize)]
struct Record {
    request_id: String,
    ts: DateTime<Utc>,
    candidate_scope: &'static str,
    candidates: Vec<Scored>,
    #[serde(serialize_with = "serialize_id")]
    model_pick: u64,
    model_pick_index: usize,
    #[serde(serialize_with = "serialize_id")]
    actual_pick: u64,
    attempts: Vec<Outcome>,
}

pub(crate) struct Request(Arc<RequestInner>);

struct RequestInner {
    shadow: Arc<Shadow>,
    scope: &'static str,
    observation_id: Option<String>,
    // Attempts in one request are sequential. The writer never holds this lock.
    record: Mutex<Option<Record>>,
}

impl Request {
    pub(crate) fn route(&self, provider: &str, model: &str, key: &str) -> Route {
        Route {
            provider: provider.to_owned(),
            model: model.to_owned(),
            key_id: self.0.shadow.ids.hash_one(key),
        }
    }

    pub(crate) fn dispatch(
        &self,
        index: i64,
        route: Route,
        candidates: impl FnOnce() -> Vec<Route>,
    ) -> Attempt {
        if index == 1 {
            let candidates = candidates();
            let features = self.0.shadow.state.try_lock().map(|state| {
                let now = Instant::now();
                let ts = Utc::now();
                let features = candidates
                    .iter()
                    .map(|route| state.features(route, now, ts.hour()))
                    .collect::<Vec<_>>();
                (ts, features)
            });
            if let Some((ts, features)) = features {
                let scored: Vec<_> = candidates
                    .into_iter()
                    .zip(features)
                    .map(|(route, features)| {
                        let (mlp_score, blend_score) = model::score(features);
                        Scored {
                            route,
                            mlp_score,
                            blend_score,
                            cold_start: features[9] == 0.0,
                        }
                    })
                    .collect();
                // Reverse iteration with max_by preserves the first candidate on ties.
                if let Some((pick, best)) = scored
                    .iter()
                    .enumerate()
                    .rev()
                    .max_by(|(_, a), (_, b)| a.blend_score.total_cmp(&b.blend_score))
                {
                    *self.0.record.lock() = Some(Record {
                        request_id: self.0.observation_id.clone()
                            .unwrap_or_else(|| uuid::Uuid::new_v4().to_string()),
                        ts,
                        candidate_scope: self.0.scope,
                        model_pick: best.route.key_id,
                        model_pick_index: pick,
                        actual_pick: route.key_id,
                        candidates: scored,
                        attempts: Vec::new(),
                    });
                }
            } else {
                self.0
                    .shadow
                    .counters
                    .state_drops
                    .fetch_add(1, Ordering::Relaxed);
            }
        }
        Attempt {
            request: self.0.clone(),
            outcome: Some(Outcome {
                attempt_index: index - 1,
                route,
                success: None,
                headers_ms: None,
            }),
            dispatched: Instant::now(),
        }
    }
}

impl Drop for RequestInner {
    fn drop(&mut self) {
        if let Some(record) = self.record.get_mut().take() {
            self.shadow.enqueue(record);
        }
    }
}

pub(crate) struct Attempt {
    request: Arc<RequestInner>,
    outcome: Option<Outcome>,
    dispatched: Instant,
}

impl Attempt {
    pub(crate) fn headers(&mut self, elapsed: Duration) {
        if let Some(outcome) = &mut self.outcome {
            outcome.headers_ms = Some(elapsed.as_secs_f64() * 1000.0);
        }
    }

    pub(crate) fn finish(&mut self, success: Option<bool>) {
        if let Some(mut outcome) = self.outcome.take() {
            outcome.success = success;
            if let Some(success) = success {
                if let Some(mut state) = self.request.shadow.state.try_lock() {
                    state.observe(&outcome.route, self.dispatched, success, outcome.headers_ms);
                } else {
                    self.request
                        .shadow
                        .counters
                        .state_drops
                        .fetch_add(1, Ordering::Relaxed);
                }
            }
            if let Some(record) = self.request.record.lock().as_mut() {
                record.attempts.push(outcome);
            }
        }
    }
}

impl Drop for Attempt {
    fn drop(&mut self) {
        self.finish(None);
    }
}

pub(crate) fn finish(attempt: &mut Option<Attempt>, success: bool) {
    if let Some(mut attempt) = attempt.take() {
        attempt.finish(Some(success));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(shadow: &Arc<Shadow>) -> (Request, Route, Route) {
        let request = shadow.request("test");
        let first = request.route("demo-east", "demo-small", "fixture-key-a");
        let second = request.route("demo-west", "demo-small", "fixture-key-b");
        (request, first, second)
    }

    fn close(actual: f64, expected: f64) {
        assert!((actual - expected).abs() < 1e-12, "{actual} != {expected}");
    }

    #[test]
    fn python_first_demo_record_parity() {
        let (shadow, _) = Shadow::channel(4);
        let (request, first, second) = fixture(&shadow);
        let third = request.route("demo-east", "demo-large", "fixture-key-c");
        for route in [first, second, third] {
            let features = shadow.state.lock().features(&route, Instant::now(), 0);
            let (mlp, blend) = model::score(features);
            close(mlp, 0.4757551329739128);
            close(blend, 0.458642008490751);
            assert_eq!(features[9], 0.0);
        }
    }

    #[test]
    fn observes_scoped_ewmas_and_preserves_newest_dispatch_time() {
        let (shadow, _) = Shadow::channel(4);
        let (request, first, second) = fixture(&shadow);
        let sibling = request.route("demo-east", "demo-large", "fixture-key-a");
        let now = Instant::now();
        let prior = model::MEAN[7];
        let mut state = shadow.state.lock();
        state.observe(&first, now + Duration::from_secs(4), false, Some(10.0));
        state.observe(&first, now + Duration::from_secs(2), false, None);
        state.observe(&first, now, true, Some(20.0));
        let now = now + Duration::from_secs(10);
        let first = state.features(&first, now, 6);
        let sibling = state.features(&sibling, now, 6);
        let cold = state.features(&second, now, 6);
        close(first[2], 1.0);
        close(first[4], prior * 0.9_f64.powi(3) + 0.1);
        close(first[5], prior * 0.7_f64.powi(3) + 0.3);
        close(first[6], prior * 0.95_f64.powi(3) + 0.05);
        close(first[7], prior * 0.999_f64.powi(3) + 0.001);
        close(first[8], 12.0_f64.ln_1p());
        assert_eq!(&first[9..12], &[3.0, 3.0, 0.0]);
        close(first[12], 6.0_f64.ln_1p());
        close(first[13], 6.0_f64.ln_1p());
        close(sibling[4], first[4]);
        close(sibling[5], first[7]);
        close(sibling[6], first[6]);
        assert_eq!(sibling[10], 0.0);
        close(cold[4], first[7]);
        close(cold[6], first[7]);
        close(cold[8], model::MEAN[8]);
    }

    #[test]
    fn defaults_on_with_explicit_kill_switch() {
        assert!(enabled(None));
        assert!(enabled(Some("1")));
        for value in ["0", " FALSE ", "Off", "no"] {
            assert!(!enabled(Some(value)));
        }
    }

    #[test]
    fn full_channel_drops_records_but_retains_outcomes_in_state() {
        let (shadow, mut rx) = Shadow::channel(1);
        for _ in 0..3 {
            let (request, first, _) = fixture(&shadow);
            request
                .dispatch(1, first.clone(), || vec![first])
                .finish(Some(true));
        }
        assert_eq!(shadow.counters.log_drops.load(Ordering::Relaxed), 2);
        assert!(matches!(rx.try_recv().unwrap(), Message::Record(_)));
        assert!(rx.try_recv().is_err());
        let (_, first, _) = fixture(&shadow);
        assert_eq!(
            shadow.state.lock().features(&first, Instant::now(), 0)[9],
            3.0
        );
    }

    #[test]
    fn failed_capture_still_observes_attempt() {
        let (shadow, mut rx) = Shadow::channel(1);
        let (request, first, _) = fixture(&shadow);
        let locked = shadow.state.lock();
        let mut attempt = request.dispatch(1, first.clone(), || vec![first.clone()]);
        drop(locked);
        attempt.finish(Some(true));
        drop(attempt);
        drop(request);
        assert!(rx.try_recv().is_err());
        assert_eq!(shadow.counters.state_drops.load(Ordering::Relaxed), 1);
        assert_eq!(
            shadow.state.lock().features(&first, Instant::now(), 0)[9],
            1.0
        );
    }

    #[tokio::test]
    async fn worker_batches_and_drains_all_accepted_records() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("batch.jsonl");
        let shadow = Shadow::start(tokio::fs::File::create(&path).await.unwrap());
        for _ in 0..(BATCH_RECORDS * 2 + 7) {
            let (request, first, _) = fixture(&shadow);
            request.dispatch(1, first.clone(), || vec![first]).finish(Some(true));
        }
        shadow.shutdown().await;
        let data = tokio::fs::read_to_string(path).await.unwrap();
        assert_eq!(data.lines().count(), BATCH_RECORDS * 2 + 7);
        for line in data.lines() {
            let record: serde_json::Value = serde_json::from_str(line).unwrap();
            assert_eq!(record["attempts"][0]["success"], true);
        }
        assert_eq!(shadow.counters.log_drops.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn worker_flushes_low_volume_without_shutdown() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("interval.jsonl");
        let shadow = Shadow::start(tokio::fs::File::create(&path).await.unwrap());
        let (request, first, _) = fixture(&shadow);
        request.dispatch(1, first.clone(), || vec![first]).finish(Some(true));
        drop(request);
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if tokio::fs::read_to_string(&path).await.unwrap_or_default().lines().count() == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }).await.unwrap();
        shadow.shutdown().await;
    }

    #[tokio::test]
    async fn worker_writes_masked_complete_record_with_fallback_and_cancellation() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("shadow.jsonl");
        let shadow = Shadow::start(tokio::fs::File::create(&path).await.unwrap());
        let (request, first, second) = fixture(&shadow);
        let mut actual = request.dispatch(1, second.clone(), || vec![first.clone(), second]);
        actual.headers(Duration::from_millis(12));
        actual.finish(Some(false));
        drop(actual);
        let fallback = request.dispatch(2, first.clone(), || panic!("retry must not recapture"));
        drop(request);
        // A streaming attempt retains the request until it completes or is cancelled.
        drop(fallback);
        shadow.shutdown().await;
        let line = tokio::fs::read_to_string(path).await.unwrap();
        assert_eq!(line.lines().count(), 1);
        assert!(!line.contains("fixture-key"));
        let log: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(log["model_pick_index"], 0);
        assert_eq!(log["model_pick"], log["candidates"][0]["key_id"]);
        assert_eq!(log["actual_pick"], log["candidates"][1]["key_id"]);
        assert_eq!(log["attempts"][0]["attempt_index"], 0);
        assert_eq!(log["attempts"][0]["headers_ms"], 12.0);
        assert_eq!(log["attempts"][0]["success"], false);
        assert_eq!(log["attempts"][1]["attempt_index"], 1);
        assert!(log["attempts"][1]["success"].is_null());
        assert_eq!(
            shadow.state.lock().features(&first, Instant::now(), 0)[9],
            0.0
        );
    }
}
