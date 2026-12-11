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
type Terminal = (String, String);
static TERMINALS: LazyLock<(SyncSender<Terminal>, Mutex<Receiver<Terminal>>)> =
    LazyLock::new(|| { let (tx, rx) = mpsc::sync_channel(CAPACITY); (tx, Mutex::new(rx)) });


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
    last_response: Option<Instant>,
    last_upstream: Option<Instant>,
    upstream_bytes: u64,
    ended: Option<Instant>,
    chunks: u64,
    bytes: u64,
    status: String,
    attempts: VecDeque<Attempt>,
}
fn bounded(s: &str) -> String { s.chars().take(160).collect() }
fn mutate(id: &str, f: impl FnOnce(&mut Flow)) {
    let Ok(mut rows) = STORE.try_lock() else { DROPPED.fetch_add(1, Ordering::Relaxed); return; };
    drain_terminals(&mut rows);
    apply(&mut rows, id, f);
}
fn drain_terminals(rows: &mut VecDeque<Flow>) {
    // Every receiver access already owns STORE. Never block the data path.
    let Ok(rx) = TERMINALS.1.try_lock() else { return; };
    for _ in 0..CAPACITY {
        let Ok((id, status)) = rx.try_recv() else { break; };
        apply(rows, &id, |row| mark_terminal(row, &status));
    }
}
fn apply(rows: &mut VecDeque<Flow>, id: &str, f: impl FnOnce(&mut Flow)) {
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
    let mut row = Flow { id, started: Instant::now(), last_response: None, last_upstream: None, upstream_bytes: 0, ended: None, chunks: 0, bytes: 0, status: "waiting".into(), attempts: VecDeque::new() };
    f(&mut row);
    rows.push_back(row);
}
tokio::task_local! { static CURRENT: Arc<RequestFlow>; }
struct RequestFlow { id: String, ended: AtomicBool }
impl RequestFlow {
    fn finish(&self, status: &str) {
        if !self.ended.swap(true, Ordering::Relaxed) { finish_raw(&self.id, status); }
    }
}
impl Drop for RequestFlow {
    fn drop(&mut self) { self.finish("cancelled"); }
}

pub async fn with_request<T>(fut: impl Future<Output=T>) -> T {
    let id = format!("flow-{}", uuid::Uuid::new_v4());
    begin_raw(&id);
    CURRENT.scope(Arc::new(RequestFlow { id, ended: AtomicBool::new(false) }), fut).await
}

pub fn spawn_relay(fut: impl Future<Output=()> + Send + 'static) {
    if let Ok(flow) = CURRENT.try_with(Arc::clone) {
        tokio::spawn(CURRENT.scope(flow, fut));
    } else {
        tokio::spawn(fut);
    }
}
fn begin_raw(id: &str) { mutate(id, |_| {}); }
pub fn response(bytes: usize) {
    let _ = CURRENT.try_with(|flow| mutate(&flow.id, |r| {
        r.last_response = Some(Instant::now());
        r.chunks = r.chunks.saturating_add(1);
        r.bytes = r.bytes.saturating_add(bytes as u64);
        r.status = "responding".into();
    }));
}
/// Observe a normalized upstream data frame, before downstream relay or replay.
pub fn upstream_frame(frame: &[u8]) {
    if !frame.starts_with(b"data:") || frame == b"data: [DONE]\n\n" { return; }
    let bytes = frame.len();
    let _ = CURRENT.try_with(|flow| mutate(&flow.id, |r| {
        r.last_upstream = Some(Instant::now());
        r.upstream_bytes = r.upstream_bytes.saturating_add(bytes as u64);
    }));
}
pub fn finish(status: &str) { let _ = CURRENT.try_with(|flow| flow.finish(status)); }
fn finish_raw(id: &str, status: &str) {
    if let Ok(mut rows) = STORE.try_lock() {
        drain_terminals(&mut rows);
        apply(&mut rows, id, |row| mark_terminal(row, status));
    } else if TERMINALS.0.try_send((bounded(id), bounded(status))).is_err() {
        DROPPED.fetch_add(1, Ordering::Relaxed);
    }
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
    let _ = CURRENT.try_with(|flow| mutate(&flow.id, |r| {
        if let Some(a) = r.attempts.iter_mut().rev().find(|a| a.index == index && a.provider == provider && a.model == model) {
            if status != "waiting" { a.status = bounded(status); return; }
        }
        if r.attempts.len() == ATTEMPTS { r.attempts.pop_front(); }
        r.attempts.push_back(Attempt { provider: bounded(provider), model: bounded(model), index, status: bounded(status) });
    }));
}
pub async fn snapshot() -> axum::Json<serde_json::Value> {
    let Ok(mut rows) = STORE.try_lock() else {
        return axum::Json(serde_json::json!({"available":false,"dropped":DROPPED.load(Ordering::Relaxed)}));
    };
    drain_terminals(&mut rows);
    let copy = rows.clone();
    drop(rows);
    let now = Instant::now();
    let records: Vec<_> = copy.iter().map(|r| serde_json::json!({
        "id":r.id,"elapsed_ms":r.ended.unwrap_or(now).saturating_duration_since(r.started).as_millis() as u64,
        "last_response_ms":r.last_response.map(|t|now.saturating_duration_since(t).as_millis() as u64),
        "last_upstream_ms":r.last_upstream.map(|t|now.saturating_duration_since(t).as_millis() as u64),
        "upstream_bytes":r.upstream_bytes,"chunks":r.chunks,"bytes":r.bytes,"status":r.status,"attempts":r.attempts
    })).collect();
    axum::Json(serde_json::json!({"available":true,"dropped":DROPPED.load(Ordering::Relaxed),"requests":records}))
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
            for i in 0..CAPACITY { finish_raw(&format!("ended-{i}"), terminal); }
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
                response(12);
                finish("finished");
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
        assert_eq!(rows[1]["attempts"][0]["model"], "model-b");
        assert_eq!(rows[1]["status"], "cancelled");
    }
}
