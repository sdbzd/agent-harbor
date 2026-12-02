//! Bounded, best-effort diagnostic persistence. Quota admission and settlement
//! deliberately do not use this queue: they retain their durable journal.
use super::ModelMetaStore;
use crate::error::{GatewayError, GatewayResult};
use std::sync::{Arc, mpsc};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

const CAPACITY: usize = 4096;
type Job = Box<dyn Fn(&ModelMetaStore) -> GatewayResult<()> + Send + 'static>;

enum Message {
    Write(Job),
    Barrier(mpsc::Sender<()>),
}

#[derive(Default)]
struct Stats {
    accepted: AtomicU64,
    pending: AtomicU64,
    written: AtomicU64,
    dropped: AtomicU64,
    failed: AtomicU64,
    retried: AtomicU64,
}

#[derive(Clone)]
pub(super) struct Telemetry {
    tx: mpsc::SyncSender<Message>,
    stats: Arc<Stats>,
}

impl Telemetry {
    pub(super) fn start(store: ModelMetaStore) -> GatewayResult<Self> {
        Self::start_with_capacity(store, CAPACITY)
    }

    fn start_with_capacity(store: ModelMetaStore, capacity: usize) -> GatewayResult<Self> {
        let (tx, rx) = mpsc::sync_channel::<Message>(capacity);
        let stats = Arc::new(Stats::default());
        let counters = stats.clone();
        // The worker owns a store clone without a sender, avoiding a reference
        // cycle. Once every producer is dropped it drains and exits.
        std::thread::Builder::new().name("harbor-telemetry".into()).spawn(move || {
            while let Ok(message) = rx.recv() {
                match message {
                    Message::Write(job) => {
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            let mut result = job(&store);
                            // All submitted writes are single statements or atomic
                            // transactions. Retry only known lock/busy failures;
                            // never retry unknown or ambiguous commit failures.
                            for delay in [10, 30] {
                                if !result.as_ref().is_err_and(is_busy) { break; }
                                counters.retried.fetch_add(1, Relaxed);
                                std::thread::sleep(Duration::from_millis(delay));
                                result = job(&store);
                            }
                            result
                        }));
                        match result {
                            Ok(Ok(())) => { counters.written.fetch_add(1, Relaxed); }
                            other => {
                                let count = counters.failed.fetch_add(1, Relaxed) + 1;
                                if count.is_power_of_two() {
                                    let detail = match other {
                                        Ok(Err(e)) => crate::error::sanitize_diagnostic(&e.to_string()),
                                        _ => "telemetry worker job panicked".into(),
                                    };
                                    tracing::warn!(stage = "telemetry_write_failed", count, error = %detail,
                                        "Diagnostic write failed; inference and quota journal unaffected");
                                }
                            }
                        }
                        counters.pending.fetch_sub(1, Relaxed);
                    }
                    Message::Barrier(done) => { let _ = done.send(()); }
                }
            }
        })?;
        Ok(Self { tx, stats })
    }

    pub(super) fn submit(&self, job: Job) -> GatewayResult<()> {
        self.stats.pending.fetch_add(1, Relaxed);
        match self.tx.try_send(Message::Write(job)) {
            Ok(()) => {
                self.stats.accepted.fetch_add(1, Relaxed);
                Ok(())
            }
            Err(e) => {
                self.stats.pending.fetch_sub(1, Relaxed);
                let count = self.stats.dropped.fetch_add(1, Relaxed) + 1;
                let reason = match e {
                    mpsc::TrySendError::Full(_) => "telemetry queue full",
                    mpsc::TrySendError::Disconnected(_) => "telemetry worker unavailable",
                };
                if count.is_power_of_two() {
                    tracing::warn!(stage = "telemetry_queue_drop", count, reason,
                        "Diagnostic record not queued; quota journal unaffected");
                }
                Err(GatewayError::StateError(reason.into()))
            }
        }
    }

    pub(super) fn snapshot(&self) -> serde_json::Value {
        serde_json::json!({
            "background_enabled": true,
            "capacity": CAPACITY,
            "accepted": self.stats.accepted.load(Relaxed),
            "pending": self.stats.pending.load(Relaxed),
            "written": self.stats.written.load(Relaxed),
            "dropped": self.stats.dropped.load(Relaxed),
            "failed": self.stats.failed.load(Relaxed),
            "retried": self.stats.retried.load(Relaxed),
        })
    }

    /// Wait for writes queued before this barrier, bounded by the caller's
    /// deadline. Do not promise durability for dropped or failed records.
    pub(super) fn flush(&self, timeout: Duration) -> bool {
        let deadline = Instant::now() + timeout;
        let (done, rx) = mpsc::channel();
        let mut message = Message::Barrier(done);
        loop {
            match self.tx.try_send(message) {
                Ok(()) => break,
                Err(mpsc::TrySendError::Disconnected(_)) => return false,
                Err(mpsc::TrySendError::Full(m)) => {
                    message = m;
                    if Instant::now() >= deadline { return false; }
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        }
        rx.recv_timeout(deadline.saturating_duration_since(Instant::now())).is_ok()
    }
}

fn is_busy(error: &GatewayError) -> bool {
    match error {
        GatewayError::StateError(s) => s == "SQLite request telemetry lock busy",
        GatewayError::Database(s) => {
            let s = s.to_ascii_lowercase();
            s == "database is locked" || s == "database is busy" || s.starts_with("database table is locked")
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_queue_never_blocks_producer_or_retries_permanent_errors() {
        let store = ModelMetaStore::open(":memory:").unwrap();
        let q = Telemetry::start_with_capacity(store, 1).unwrap();
        let (started, ready) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let wait = std::sync::Mutex::new(wait);
        q.submit(Box::new(move |_| {
            started.send(()).unwrap();
            wait.lock().unwrap().recv_timeout(Duration::from_secs(5)).unwrap();
            Ok(())
        })).unwrap();
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        q.submit(Box::new(|_| Err(GatewayError::Database("permanent test failure".into())))).unwrap();
        assert!(q.submit(Box::new(|_| Ok(()))).is_err());
        release.send(()).unwrap();
        assert!(q.flush(Duration::from_secs(5)));
        let s = q.snapshot();
        assert_eq!(s["accepted"], 2);
        assert_eq!(s["written"], 1);
        assert_eq!(s["failed"], 1);
        assert_eq!(s["dropped"], 1);
        assert_eq!(s["retried"], 0);
        assert_eq!(s["pending"], 0);
    }
}
