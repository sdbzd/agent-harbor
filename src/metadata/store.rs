//! ModelMetaStore：SQLite 连接、建表迁移（自 mod.rs 迁出，2026-11-23 拆分）
use std::path::Path;
use std::sync::Arc;
use parking_lot::Mutex;
use rusqlite::Connection;
use crate::error::GatewayResult;

/// Thread-safe wrapper around SQLite connection.
#[derive(Clone)]
pub struct ModelMetaStore {
    // 可见性还原：拆分前字段在 metadata 模块私有（模块+后代可见）；
    // impl 现分散在 metadata 的兄弟子模块，pub(in crate::metadata) 精确保持原语义。
    pub(in crate::metadata) db: Arc<Mutex<Connection>>,
    // Dedicated WAL readers: large reports cannot hold the request-path lock.
    pub(super) routing_db: Arc<Mutex<Connection>>,
    pub(super) report_db: Arc<Mutex<Connection>>,
    telemetry: Option<super::telemetry::Telemetry>,
}

impl ModelMetaStore {
    /// F6（11-14 复盘）：暴露内部连接给 admin 报表模块（waste_stats 7 天废率）。
    /// 仅限同 crate 的报表读取使用；写路径仍必须走 ModelMetaStore 的方法。
    pub(crate) fn inner_db(&self) -> &Arc<Mutex<Connection>> {
        &self.report_db
    }
    /// Open (or create) the database at the given path and run migrations.
    pub fn open(path: impl AsRef<Path>) -> GatewayResult<Self> {
        let path = path.as_ref();
        let db = Connection::open(path)?;
        // Bound contention with external SQLite writers. Keep DB failure
        // visible instead of allowing seconds of hidden request-path waiting.
        db.busy_timeout(std::time::Duration::from_millis(250))?;
        // ㉔ WAL:高并发下写不阻塞读(账本写入与报表查询解耦)
        db.pragma_update(None, "journal_mode", "WAL")
            .ok();
        db.pragma_update(None, "synchronous", "NORMAL").ok();
        let writer = Arc::new(Mutex::new(db));
        let mut store = Self {
            db: writer.clone(),
            routing_db: writer.clone(),
            report_db: writer,
            telemetry: None,
        };
        store.migrate()?;
        // A plain :memory: database is connection-local. Preserve its shared
        // connection for tests and in-memory callers instead of opening empty DBs.
        if path != Path::new(":memory:") && !path.as_os_str().is_empty() {
            let routing = Self::open_reader(path)?;
            let report = Self::open_reader(path)?;
            store.routing_db = Arc::new(Mutex::new(routing));
            store.report_db = Arc::new(Mutex::new(report));
        }
        Ok(store)
    }

    /// Enable only for the running gateway; direct store users and migration
    /// tools retain synchronous writes and immediate error semantics.
    pub fn enable_background_telemetry(&mut self) -> GatewayResult<()> {
        if self.telemetry.is_none() {
            self.telemetry = Some(super::telemetry::Telemetry::start(self.clone())?);
        }
        Ok(())
    }

    pub(super) fn submit_telemetry<F>(&self, job: F) -> GatewayResult<()>
    where F: Fn(&Self) -> GatewayResult<()> + Send + 'static {
        match &self.telemetry {
            Some(queue) => queue.submit(Box::new(job)),
            None => job(self),
        }
    }

    pub fn telemetry_status_json(&self) -> serde_json::Value {
        self.telemetry.as_ref().map(|q| q.snapshot())
            .unwrap_or_else(|| serde_json::json!({"background_enabled": false}))
    }

    pub fn flush_telemetry(&self, timeout: std::time::Duration) -> bool {
        self.telemetry.as_ref().is_none_or(|q| q.flush(timeout))
    }

    fn open_reader(path: &Path) -> GatewayResult<Connection> {
        let db = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
        db.busy_timeout(std::time::Duration::from_millis(250))?;
        db.pragma_update(None, "query_only", true)?;
        Ok(db)
    }

    /// Paid-model checks must never interpret contention as a free model.
    /// A dedicated reader isolates the check from reports and telemetry writes.
    pub(super) fn routing_read_lock(&self) -> GatewayResult<parking_lot::MutexGuard<'_, Connection>> {
        self.routing_db.try_lock_for(std::time::Duration::from_millis(100))
            .ok_or_else(|| crate::error::GatewayError::StateError("SQLite routing metadata read lock busy".into()))
    }

    /// Bounded wait for request-path telemetry writes. The primary route and
    /// in-memory quota admission do not depend on a successful telemetry write.
    pub(super) fn request_write_lock(&self) -> GatewayResult<parking_lot::MutexGuard<'_, Connection>> {
        self.db.try_lock_for(std::time::Duration::from_millis(100))
            .ok_or_else(|| crate::error::GatewayError::StateError("SQLite request telemetry lock busy".into()))
    }

    /// Store aggregate compression counts; no input/output text is retained.
    pub fn record_rtk_totals(&self, attempted: usize, replaced: usize, before: usize, after: usize, elapsed_ms: u64) -> GatewayResult<()> {
        if attempted == 0 { return Ok(()); }
        self.submit_telemetry(move |store| store.write_rtk_totals(attempted, replaced, before, after, elapsed_ms))
    }

    fn write_rtk_totals(&self, attempted: usize, replaced: usize, before: usize, after: usize, elapsed_ms: u64) -> GatewayResult<()> {
        let db = self.request_write_lock()?;
        db.execute(
            "INSERT INTO rtk_totals (id,requests,attempted,replaced,before_chars,after_chars,elapsed_ms)
             VALUES (1,1,?1,?2,?3,?4,?5)
             ON CONFLICT(id) DO UPDATE SET requests=requests+1,
             attempted=attempted+excluded.attempted,replaced=replaced+excluded.replaced,
             before_chars=before_chars+excluded.before_chars,after_chars=after_chars+excluded.after_chars,
             elapsed_ms=elapsed_ms+excluded.elapsed_ms",
            rusqlite::params![attempted as i64,replaced as i64,before as i64,after as i64,elapsed_ms.min(i64::MAX as u64) as i64],
        )?;
        Ok(())
    }

    pub fn rtk_totals_json(&self) -> GatewayResult<serde_json::Value> {
        let db = self.report_db.lock();
        let (requests,attempted,replaced,before,after,elapsed): (i64,i64,i64,i64,i64,i64) = db.query_row(
            "SELECT COALESCE(sum(requests),0),COALESCE(sum(attempted),0),COALESCE(sum(replaced),0),
             COALESCE(sum(before_chars),0),COALESCE(sum(after_chars),0),COALESCE(sum(elapsed_ms),0) FROM rtk_totals",
            [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?,r.get(5)?)),
        )?;
        Ok(serde_json::json!({
            "requests":requests,"attempted":attempted,"replaced":replaced,
            "unchanged_or_failed":attempted.saturating_sub(replaced),
            "before_chars":before,"after_chars":after,"saved_chars":before.saturating_sub(after),
            "elapsed_ms":elapsed,"scope":"lifetime_completed_compression",
            "unit":"characters_not_tokens"
        }))
    }

    /// Run schema migrations.
    fn migrate(&self) -> GatewayResult<()> {
        let db = self.db.lock();
        db.execute_batch(crate::keyhub::QUOTA_SCHEMA)?;
        db.execute_batch(
            "
            -- RTK aggregate counts only; never store tool output or request contents.
            CREATE TABLE IF NOT EXISTS rtk_totals (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                requests INTEGER NOT NULL DEFAULT 0,
                attempted INTEGER NOT NULL DEFAULT 0,
                replaced INTEGER NOT NULL DEFAULT 0,
                before_chars INTEGER NOT NULL DEFAULT 0,
                after_chars INTEGER NOT NULL DEFAULT 0,
                elapsed_ms INTEGER NOT NULL DEFAULT 0
            );

            -- Core model metadata table
            CREATE TABLE IF NOT EXISTS model_meta (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                provider        TEXT NOT NULL,
                model_id        TEXT NOT NULL,
                display_name    TEXT,
                context_window  INTEGER,
                max_completion_tokens INTEGER,
                supports_vision INTEGER DEFAULT 0,
                supports_tools  INTEGER DEFAULT 0,
                supports_reasoning INTEGER DEFAULT 0,
                pricing_prompt  REAL,
                pricing_completion REAL,
                architecture_modality TEXT,
                rpm_limit       INTEGER,
                rpd_limit       INTEGER,
                tpm_limit       INTEGER,
                tpd_limit       INTEGER,
                first_seen_at   INTEGER NOT NULL,
                last_updated_at INTEGER NOT NULL,
                update_count    INTEGER DEFAULT 1,
                source          TEXT DEFAULT 'discovery',
                UNIQUE(provider, model_id)
            );

            -- Usage tracking per model per day
            CREATE TABLE IF NOT EXISTS model_usage (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                provider        TEXT NOT NULL,
                model_id        TEXT NOT NULL,
                date            TEXT NOT NULL,
                request_count   INTEGER DEFAULT 0,
                prompt_tokens   INTEGER DEFAULT 0,
                completion_tokens INTEGER DEFAULT 0,
                reported_prompt_tokens INTEGER DEFAULT 0,
                reported_completion_tokens INTEGER DEFAULT 0,
                estimated_prompt_tokens INTEGER DEFAULT 0,
                estimated_completion_tokens INTEGER DEFAULT 0,
                token_reported_requests INTEGER DEFAULT 0,
                success_count   INTEGER DEFAULT 0,
                error_count     INTEGER DEFAULT 0,
                -- 累计延迟（毫秒）：`/v1` 与 `/auto` 的评分引擎都要用它算 speed。
                -- 旧行是 0，`ScoringEngine` 对 `total_latency_ms == 0` 走
                -- `speed_neutral`（中性值），不会被误判成 0 分。
                total_latency_ms INTEGER DEFAULT 0,
                last_used_at    INTEGER,
                UNIQUE(provider, model_id, date)
            );

            -- Usage tracking per model per hour. This survives raw request-log cleanup
            -- while preserving enough shape for daily/hourly dashboards.
            CREATE TABLE IF NOT EXISTS model_usage_hourly (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                provider        TEXT NOT NULL,
                model_id        TEXT NOT NULL,
                hour            TEXT NOT NULL,
                request_count   INTEGER DEFAULT 0,
                prompt_tokens   INTEGER DEFAULT 0,
                completion_tokens INTEGER DEFAULT 0,
                reported_prompt_tokens INTEGER DEFAULT 0,
                reported_completion_tokens INTEGER DEFAULT 0,
                estimated_prompt_tokens INTEGER DEFAULT 0,
                estimated_completion_tokens INTEGER DEFAULT 0,
                token_reported_requests INTEGER DEFAULT 0,
                success_count   INTEGER DEFAULT 0,
                error_count     INTEGER DEFAULT 0,
                total_latency_ms INTEGER DEFAULT 0,
                last_used_at    INTEGER,
                UNIQUE(provider, model_id, hour)
            );

            -- Lifetime usage totals. This is intentionally append-only aggregate
            -- state so pruning detailed/daily rows cannot erase all-time totals.
            CREATE TABLE IF NOT EXISTS usage_lifetime (
                id              INTEGER PRIMARY KEY CHECK (id = 1),
                request_count   INTEGER DEFAULT 0,
                prompt_tokens   INTEGER DEFAULT 0,
                completion_tokens INTEGER DEFAULT 0,
                reported_prompt_tokens INTEGER DEFAULT 0,
                reported_completion_tokens INTEGER DEFAULT 0,
                estimated_prompt_tokens INTEGER DEFAULT 0,
                estimated_completion_tokens INTEGER DEFAULT 0,
                token_reported_requests INTEGER DEFAULT 0,
                success_count   INTEGER DEFAULT 0,
                error_count     INTEGER DEFAULT 0,
                first_used_at   INTEGER,
                last_used_at    INTEGER
            );

            -- Rate limits learned from 429 responses
            CREATE TABLE IF NOT EXISTS rate_limit_learned (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                provider        TEXT NOT NULL,
                model_id        TEXT NOT NULL,
                limit_type      TEXT NOT NULL,
                limit_value     INTEGER NOT NULL,
                learned_at      INTEGER NOT NULL,
                source          TEXT DEFAULT 'error_429'
            );

            -- Sync tracking (when we last synced from each public source)
            CREATE TABLE IF NOT EXISTS sync_state (
                source_name     TEXT PRIMARY KEY,
                last_sync_at    INTEGER NOT NULL,
                items_found     INTEGER DEFAULT 0,
                items_updated   INTEGER DEFAULT 0,
                error_message   TEXT
            );

            -- Error category breakdown per model per day
            CREATE TABLE IF NOT EXISTS model_errors (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                provider        TEXT NOT NULL,
                model_id        TEXT NOT NULL,
                date            TEXT NOT NULL,
                category        TEXT NOT NULL,
                count           INTEGER DEFAULT 0,
                last_error_at   INTEGER,
                UNIQUE(provider, model_id, date, category)
            );

            -- Task-aware adaptive routing performance by model, agent, and task.
            CREATE TABLE IF NOT EXISTS model_task_stats (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                provider        TEXT NOT NULL,
                model_id        TEXT NOT NULL,
                agent           TEXT,
                task_kind       TEXT NOT NULL,
                date            TEXT NOT NULL,
                request_count   INTEGER DEFAULT 0,
                success_count   INTEGER DEFAULT 0,
                error_count     INTEGER DEFAULT 0,
                total_latency_ms INTEGER DEFAULT 0,
                prompt_tokens   INTEGER DEFAULT 0,
                completion_tokens INTEGER DEFAULT 0,
                last_used_at    INTEGER,
                UNIQUE(provider, model_id, agent, task_kind, date)
            );

            -- Learned capability observations from runtime adaptive requests.
            CREATE TABLE IF NOT EXISTS model_capability_observations (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                provider        TEXT NOT NULL,
                model_id        TEXT NOT NULL,
                capability      TEXT NOT NULL,
                outcome         TEXT NOT NULL,
                count           INTEGER DEFAULT 0,
                last_observed_at INTEGER,
                UNIQUE(provider, model_id, capability, outcome)
            );

            -- Per-attempt routing trace. This is the source of truth for
            -- diagnosing failover, bad model aliases, and provider/key health.
            CREATE TABLE IF NOT EXISTS request_attempts (
                id              INTEGER PRIMARY KEY AUTOINCREMENT,
                request_id      TEXT NOT NULL,
                attempt_index   INTEGER NOT NULL,
                provider        TEXT NOT NULL,
                model_id        TEXT NOT NULL,
                key_id          TEXT NOT NULL,
                success         INTEGER NOT NULL,
                error_category  TEXT,
                http_status     INTEGER,
                error_message   TEXT,
                cooldown_seconds INTEGER,
                fallback        INTEGER NOT NULL DEFAULT 0,
                created_at      INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_request_attempts_request
                ON request_attempts(request_id, attempt_index);
            CREATE INDEX IF NOT EXISTS idx_request_attempts_created
                ON request_attempts(created_at);

            -- Aggregated state for one concrete deployment: provider + model + key.
            -- Router decisions should move toward this table instead of relying on
            -- provider-wide optimistic health alone.
            CREATE TABLE IF NOT EXISTS deployment_state (
                provider        TEXT NOT NULL,
                model_id        TEXT NOT NULL,
                key_id          TEXT NOT NULL,
                success_count   INTEGER DEFAULT 0,
                error_count     INTEGER DEFAULT 0,
                consecutive_failures INTEGER DEFAULT 0,
                last_success_at INTEGER,
                last_error_at   INTEGER,
                last_error_category TEXT,
                last_http_status INTEGER,
                cooldown_until  INTEGER,
                updated_at      INTEGER NOT NULL,
                PRIMARY KEY(provider, model_id, key_id)
            );
            CREATE INDEX IF NOT EXISTS idx_deployment_state_cooldown
                ON deployment_state(cooldown_until);
            ",
        )?;
        let _ = db.execute(
            "ALTER TABLE model_usage ADD COLUMN token_reported_requests INTEGER DEFAULT 0",
            [],
        );
        // 迁移：给 model_usage / model_usage_hourly 补累计延迟。
        // 老库没有这一列，`get_model_performance_summary` 改读 model_usage 后会缺 speed。
        // 老行保持 0，评分引擎对 0 走 speed_neutral，不会把历史模型判成 0 分。
        for table in ["model_usage", "model_usage_hourly"] {
            let _ = db.execute(
                &format!("ALTER TABLE {table} ADD COLUMN total_latency_ms INTEGER DEFAULT 0"),
                [],
            );
        }
        for table in ["model_usage", "model_usage_hourly", "usage_lifetime"] {
            let _ = db.execute(
                &format!("ALTER TABLE {table} ADD COLUMN reported_prompt_tokens INTEGER DEFAULT 0"),
                [],
            );
            let _ = db.execute(
                &format!(
                    "ALTER TABLE {table} ADD COLUMN reported_completion_tokens INTEGER DEFAULT 0"
                ),
                [],
            );
            let _ = db.execute(
                &format!(
                    "ALTER TABLE {table} ADD COLUMN estimated_prompt_tokens INTEGER DEFAULT 0"
                ),
                [],
            );
            let _ = db.execute(
                &format!(
                    "ALTER TABLE {table} ADD COLUMN estimated_completion_tokens INTEGER DEFAULT 0"
                ),
                [],
            );
        }
        db.execute(
            "UPDATE model_usage
             SET token_reported_requests = request_count
             WHERE token_reported_requests = 0
               AND (prompt_tokens > 0 OR completion_tokens > 0)",
            [],
        )?;
        for table in ["model_usage", "model_usage_hourly", "usage_lifetime"] {
            db.execute(
                &format!(
                    "UPDATE {table}
                     SET reported_prompt_tokens = prompt_tokens,
                         reported_completion_tokens = completion_tokens
                     WHERE reported_prompt_tokens = 0
                       AND reported_completion_tokens = 0
                       AND token_reported_requests >= request_count
                       AND (prompt_tokens > 0 OR completion_tokens > 0)"
                ),
                [],
            )?;
            db.execute(
                &format!(
                    "UPDATE {table}
                     SET estimated_prompt_tokens = prompt_tokens,
                         estimated_completion_tokens = completion_tokens
                     WHERE estimated_prompt_tokens = 0
                       AND estimated_completion_tokens = 0
                       AND token_reported_requests = 0
                       AND (prompt_tokens > 0 OR completion_tokens > 0)"
                ),
                [],
            )?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod rtk_aggregate_tests {
    use super::*;
    #[test]
    fn compression_totals_accumulate_and_persist_without_content() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rtk.db");
        let store = ModelMetaStore::open(&path).unwrap();
        assert_eq!(store.rtk_totals_json().unwrap()["requests"], 0);
        store.record_rtk_totals(2,1,100,40,5).unwrap();
        store.record_rtk_totals(1,0,0,0,7).unwrap();
        drop(store);
        let totals = ModelMetaStore::open(&path).unwrap().rtk_totals_json().unwrap();
        assert_eq!(totals["requests"], 2);
        assert_eq!(totals["attempted"], 3);
        assert_eq!(totals["replaced"], 1);
        assert_eq!(totals["saved_chars"], 60);
        assert_eq!(totals["elapsed_ms"], 12);
    }
}

#[cfg(test)]
mod wal_isolation_tests {
    use super::*;
    #[test]
    fn file_backed_reports_and_pricing_do_not_take_writer_mutex() {
        let dir = tempfile::tempdir().unwrap();
        let store = ModelMetaStore::open(dir.path().join("state.db")).unwrap();
        store.upsert_model("test", "paid", None, None, None, None, None, None,
            Some(1.0), Some(0.0), None, None, None, None, None, "test").unwrap();
        assert!(!Arc::ptr_eq(&store.db, &store.routing_db));
        assert!(!Arc::ptr_eq(&store.db, &store.report_db));
        {
            let _writer = store.db.lock();
            assert!(store.model_has_positive_price("test", "paid").unwrap());
            assert_eq!(store.list_models(Some("test")).unwrap().len(), 1);
        }
        {
            let _report = store.report_db.lock();
            assert!(store.model_has_positive_price("test", "paid").unwrap());
            store.record_usage("test", "paid", true, Some(10), Some(2), true, 1).unwrap();
        }
        assert_eq!(store.get_usage_lifetime().unwrap().total_prompt_tokens, 10);
        {
            // WAL must allow readers to see committed pricing during an
            // outstanding write transaction, not expose an uncommitted free price.
            let writer = store.db.lock();
            writer.execute_batch("BEGIN IMMEDIATE;
                UPDATE model_meta SET pricing_prompt=0 WHERE provider='test' AND model_id='paid';").unwrap();
            assert!(store.model_has_positive_price("test", "paid").unwrap());
            assert_eq!(store.list_models(Some("test")).unwrap().len(), 1);
            writer.execute_batch("ROLLBACK").unwrap();
        }
        store.upsert_model("test", "paid", None, None, None, None, None, None,
            Some(0.0), Some(0.0), None, None, None, None, None, "test").unwrap();
        assert!(!store.model_has_positive_price("test", "paid").unwrap());
    }
}

#[cfg(test)]
mod background_telemetry_tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn queue_keeps_request_thread_independent_and_preserves_order() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = ModelMetaStore::open(dir.path().join("state.db")).unwrap();
        store.enable_background_telemetry().unwrap();
        {
            let _writer = store.db.lock();
            // These must return immediately with the writer locked.
            store.record_usage("p", "m", true, Some(10), Some(2), true, 1).unwrap();
            store.update_usage_tokens("p", "m", Some(20), Some(3), true);
            store.record_request_attempt("r", 1, "p", "m", "fingerprint", true,
                "", Some(200), None, None, false).unwrap();
        }
        assert!(store.flush_telemetry(Duration::from_secs(5)));
        let usage = store.get_usage_lifetime().unwrap();
        assert_eq!(usage.total_prompt_tokens, 30);
        assert_eq!(usage.total_completion_tokens, 5);
        assert_eq!(store.get_recent_attempts(10).unwrap().len(), 1);
        let stats = store.telemetry_status_json();
        assert_eq!(stats["written"], 3);
        assert_eq!(stats["pending"], 0);
        assert_eq!(stats["failed"], 0);
    }
}
