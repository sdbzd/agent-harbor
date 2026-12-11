//! Bounded, best-effort request flow telemetry. No payloads or credentials.
use serde::Serialize;
use std::{collections::VecDeque, sync::{LazyLock, Mutex}, time::Instant};
use std::sync::atomic::{AtomicU64, Ordering};

const CAPACITY: usize = 256;
const ATTEMPTS: usize = 32;
static STORE: LazyLock<Mutex<VecDeque<Flow>>> = LazyLock::new(|| Mutex::new(VecDeque::with_capacity(CAPACITY)));
static DROPPED: AtomicU64 = AtomicU64::new(0);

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
    let id = bounded(id);
    if let Some(row) = rows.iter_mut().find(|r| r.id == id) {
        if row.ended.is_none() { f(row); }
        return;
    }
    if rows.len() >= CAPACITY {
        if let Some(i) = rows.iter().position(|r| r.status == "finished" || r.status == "failed" || r.status == "cancelled") {
            rows.remove(i);
        } else { DROPPED.fetch_add(1, Ordering::Relaxed); return; }
    }
    let mut row = Flow { id, started: Instant::now(), last_response: None, last_upstream: None, upstream_bytes: 0, ended: None, chunks: 0, bytes: 0, status: "waiting".into(), attempts: VecDeque::new() };
    f(&mut row);
    rows.push_back(row);
}
pub fn begin(id: &str) { mutate(id, |_| {}); }
pub fn response(id: &str, bytes: usize) {
    mutate(id, |r| {
        r.last_response = Some(Instant::now());
        r.chunks = r.chunks.saturating_add(1);
        r.bytes = r.bytes.saturating_add(bytes as u64);
        r.status = "responding".into();
    });
}
pub fn upstream(id: &str, bytes: usize) {
    mutate(id, |r| {
        r.last_upstream = Some(Instant::now());
        r.upstream_bytes = r.upstream_bytes.saturating_add(bytes as u64);
    });
}
pub fn finish(id: &str, status: &str) { mutate(id, |r| {
    r.status = bounded(status);
    r.ended = Some(Instant::now());
    if let Some(a) = r.attempts.back_mut() {
        if matches!(a.status.as_str(), "waiting" | "quality_buffer" | "upstream_ready") {
            a.status = match status { "finished" => "completed", "cancelled" => "cancelled", _ => "failed" }.into();
        }
    }
}); }
pub fn attempt(id: &str, provider: &str, model: &str, index: i64, status: &str) {
    mutate(id, |r| {
        if let Some(a) = r.attempts.iter_mut().rev().find(|a| a.index == index && a.provider == provider && a.model == model) {
            if status != "waiting" { a.status = bounded(status); return; }
        }
        if r.attempts.len() == ATTEMPTS { r.attempts.pop_front(); }
        r.attempts.push_back(Attempt { provider: bounded(provider), model: bounded(model), index, status: bounded(status) });
    });
}
pub async fn snapshot() -> axum::Json<serde_json::Value> {
    let Ok(rows) = STORE.try_lock() else {
        return axum::Json(serde_json::json!({"available":false,"dropped":DROPPED.load(Ordering::Relaxed)}));
    };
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
