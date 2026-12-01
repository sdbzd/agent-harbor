//! 控制台日志页的数据面：把 `tracing` 事件收进内存环形缓冲，供 `GET /admin/logs` 读取。
//!
//! 契约对齐 freellmapi 的 `GET /api/logs`（`entries` / `nextId` / `counts`），
//! 让日志页可以按游标增量拉取（`sinceId`），而不是每次全量重取。
//!
//! 设计边界（诚实）：
//! - 只收内存里最近 [`CAPACITY`] 条，不落盘、不替代 `logging` 的滚动文件；
//! - `counts` 是**环形缓冲内**的级别总量，不受当前查询过滤影响（与 freellmapi 一致），
//!   因此它反映「重启后到现在的量」，不是历史累计；
//! - `TRACE` 归入 `debug`（控制台只有 4 个级别 pill，默认不开 TRACE）。

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{json, Map, Value};
use tracing::field::{Field, Visit};
use tracing::Subscriber;
use tracing_subscriber::layer::Context;
use tracing_subscriber::Layer;

/// 环形缓冲容量：够翻最近的排障窗口，又不至于把内存吃满。
pub const CAPACITY: usize = 2000;

/// 级别顺序（安静 → 吵），与前端 pill 顺序一致；`counts` 下标与本数组对齐。
pub const LEVELS: [&str; 4] = ["debug", "info", "warn", "error"];

/// 一条日志。`fields` 里放 `provider` / `model` / `event` / `request_id` 等结构化字段，
/// 前端据此渲染 chip 并做筛选。
#[derive(Debug, Clone)]
pub struct LogEntry {
    pub id: u64,
    /// Unix 毫秒（UTC）。前端按本地时区渲染。
    pub ts_ms: i64,
    pub level: &'static str,
    pub target: String,
    pub message: String,
    pub fields: Map<String, Value>,
}

impl LogEntry {
    fn iso(&self) -> String {
        chrono::DateTime::from_timestamp_millis(self.ts_ms)
            .map(|d| d.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string())
            .unwrap_or_default()
    }

    fn to_json(&self) -> Value {
        let mut o = json!({
            "id": self.id,
            "ts": self.iso(),
            "level": self.level,
            "source": self.target,
            "message": self.message,
        });
        // 结构化字段直接平铺到顶层，前端按 provider/event/requestId 取值。
        if let Some(map) = o.as_object_mut() {
            for (k, v) in &self.fields {
                map.insert(k.clone(), v.clone());
            }
        }
        o
    }
}

/// 环形缓冲本体。`Mutex` 而非 `RwLock`：写入频率远高于读取，且每次 push 极短。
pub struct LogRing {
    entries: Mutex<VecDeque<LogEntry>>,
    next_id: AtomicU64,
    counts: [AtomicU64; 4],
}

impl LogRing {
    pub fn new() -> Self {
        Self {
            entries: Mutex::new(VecDeque::with_capacity(CAPACITY)),
            next_id: AtomicU64::new(0),
            counts: [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)],
        }
    }

    /// 追加一条；超出容量时从最旧淘汰。id 单调递增，永不为 0。
    pub fn push(&self, level: &'static str, target: &str, message: String, fields: Map<String, Value>) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        let entry = LogEntry {
            id,
            ts_ms: chrono::Utc::now().timestamp_millis(),
            level,
            target: target.to_string(),
            message,
            fields,
        };
        if let Ok(mut q) = self.entries.lock() {
            q.push_back(entry);
            while q.len() > CAPACITY {
                q.pop_front();
            }
        }
        if let Some(i) = LEVELS.iter().position(|l| *l == level) {
            self.counts[i].fetch_add(1, Ordering::Relaxed);
        }
    }

    /// 环形缓冲内的级别总量（不受过滤影响）。
    pub fn counts(&self) -> [u64; 4] {
        [
            self.counts[0].load(Ordering::Relaxed),
            self.counts[1].load(Ordering::Relaxed),
            self.counts[2].load(Ordering::Relaxed),
            self.counts[3].load(Ordering::Relaxed),
        ]
    }

    /// 环形缓冲里最高的 id —— 即使本次查询为空也要返回，否则游标会卡住。
    pub fn high_water(&self) -> u64 {
        self.next_id.load(Ordering::Relaxed)
    }

    /// 按 `GET /api/logs` 的语义过滤。
    pub fn query(
        &self,
        levels: &[&str],
        q: Option<&str>,
        provider: Option<&str>,
        event: Option<&str>,
        since_id: Option<u64>,
        limit: usize,
    ) -> Value {
        let needle = q.map(|s| s.trim().to_lowercase()).filter(|s| !s.is_empty());
        let provider = provider.map(str::trim).filter(|s| !s.is_empty() && *s != "all");
        let event = event.map(str::trim).filter(|s| !s.is_empty() && *s != "all");

        let mut matched: Vec<Value> = Vec::new();
        if let Ok(q) = self.entries.lock() {
            for e in q.iter() {
                if !levels.is_empty() && !levels.contains(&e.level) {
                    continue;
                }
                if let Some(cursor) = since_id {
                    if e.id <= cursor {
                        continue;
                    }
                }
                if let Some(p) = provider {
                    if e.fields.get("provider").and_then(Value::as_str) != Some(p) {
                        continue;
                    }
                }
                if let Some(ev) = event {
                    if e.fields.get("event").and_then(Value::as_str) != Some(ev) {
                        continue;
                    }
                }
                if let Some(n) = &needle {
                    let hay = e.message.to_lowercase();
                    if !hay.contains(n) {
                        continue;
                    }
                }
                matched.push(e.to_json());
            }
        }
        // 超过一页时取**最新**的 limit 条（与 freellmapi 的 newest-N 一致）。
        if matched.len() > limit {
            matched.drain(0..matched.len() - limit);
        }

        let c = self.counts();
        let mut counts = Map::new();
        for (i, l) in LEVELS.iter().enumerate() {
            counts.insert((*l).to_string(), json!(c[i]));
        }
        json!({
            "entries": matched,
            "nextId": self.high_water(),
            "counts": counts,
            "capacity": CAPACITY,
        })
    }
}

impl Default for LogRing {
    fn default() -> Self {
        Self::new()
    }
}

/// 把 `tracing` 的字段抽成 `message` + 结构化字段表。
#[derive(Default)]
struct FieldVisitor {
    message: Option<String>,
    fields: Map<String, Value>,
}

impl FieldVisitor {
    fn put(&mut self, name: &str, value: Value) {
        if name == "message" {
            self.message = value.as_str().map(str::to_string);
            return;
        }
        // 前端只认这几个键做 chip/筛选；其余字段保留，便于排查。
        self.fields.insert(name.to_string(), value);
    }
}

impl Visit for FieldVisitor {
    fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
        // `format_args!` 的 Debug 实现就是写出格式化文本，所以这里不会带引号。
        self.put(field.name(), json!(format!("{value:?}")));
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.put(field.name(), json!(value));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.put(field.name(), json!(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.put(field.name(), json!(value));
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.put(field.name(), json!(value));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.put(field.name(), json!(value));
    }
}

/// `tracing_subscriber` 层：把每个事件写进环形缓冲。
#[derive(Clone)]
pub struct RingLayer {
    ring: Arc<LogRing>,
}

impl RingLayer {
    pub fn new(ring: Arc<LogRing>) -> Self {
        Self { ring }
    }
}

impl<S: Subscriber> Layer<S> for RingLayer {
    fn on_event(&self, event: &tracing::Event<'_>, _ctx: Context<'_, S>) {
        let meta = event.metadata();
        let level: &'static str = match *meta.level() {
            tracing::Level::ERROR => "error",
            tracing::Level::WARN => "warn",
            tracing::Level::INFO => "info",
            // TRACE 归入 debug：控制台只有 4 个级别，默认也不开 TRACE。
            _ => "debug",
        };
        let mut v = FieldVisitor::default();
        event.record(&mut v);
        self.ring
            .push(level, meta.target(), v.message.unwrap_or_default(), v.fields);
    }
}

/// 供 `api::admin::logs` 复用的字段名白名单（前端 chip 用）。
pub fn chip_keys() -> HashMap<&'static str, &'static str> {
    HashMap::from([
        ("provider", "渠道"),
        ("model", "模型"),
        ("event", "事件"),
        ("request_id", "请求"),
    ])
}
