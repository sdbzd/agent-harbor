//! ModelMetaStore：SQLite 连接、建表迁移（自 mod.rs 迁出，2026-11-23 拆分）
use std::path::Path;
use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};
use parking_lot::Mutex;
use rusqlite::Connection;
use crate::error::GatewayResult;

/// Thread-safe wrapper around SQLite connection.
#[derive(Clone)]
pub struct ModelMetaStore {
    // 可见性还原：拆分前字段在 metadata 模块私有（模块+后代可见）；
    // impl 现分散在 metadata 的兄弟子模块，pub(in crate::metadata) 精确保持原语义。
    pub(in crate::metadata) db: Arc<Mutex<Connection>>,
    // Reports and admission pricing never acquire the telemetry writer mutex.
    report_db: Arc<Mutex<Connection>>,
    pricing_db: Arc<Mutex<Connection>>,
    telemetry: Option<mpsc::SyncSender<TelemetryMessage>>,
    telemetry_rejected: Arc<std::sync::atomic::AtomicU64>,
    routing_history: Arc<parking_lot::RwLock<Option<Arc<RoutingHistory>>>>,
    routing_history_refresh: Arc<Mutex<()>>,
    // Only failure observations with possible positive deployment cooldown and
    // explicit key restore use this lock. Never acquired on success.
    auth_transition: Arc<Mutex<()>>,
    // Captured once when this DB opens, before the telemetry worker starts.
    // Previous process markers cannot certify a recovery in this session.
    auth_session_floor: i64,
    // Sticky since startup. A missing telemetry event can hide a competing gate.
    auth_recovery_tainted: Arc<std::sync::atomic::AtomicBool>,
}

/// Soft historical evidence, refreshed outside the request path.
#[derive(Default)]
pub(crate) struct RoutingHistory {
    pub(crate) models: std::collections::HashMap<(String,String), (i64,i64)>,
    pub(crate) deployments: std::collections::HashMap<(String,String,String), super::DeploymentStateRow>,
}

/// Exact typed ownership of an observed credential rejection. The guard spans
/// the authority updates and the attempt enqueue, not an upstream request.
pub(crate) struct AuthAttemptGuard<'a> {
    store: &'a ModelMetaStore,
    _guard: parking_lot::MutexGuard<'a, ()>,
    provider: String,
    key_id: String,
    typed_auth: bool,
}
impl AuthAttemptGuard<'_> {
    pub(super) fn orders(&self, store: &ModelMetaStore) -> bool {
        Arc::ptr_eq(&self.store.auth_transition, &store.auth_transition)
    }
    pub(super) fn owns(&self, store: &ModelMetaStore, provider: &str, key_id: &str) -> bool {
        self.typed_auth && self.orders(store)
            && self.provider == provider && self.key_id == key_id
    }
}

pub(crate) struct AuthRestoreGuard<'a> {
    store: &'a ModelMetaStore,
    _guard: parking_lot::MutexGuard<'a, ()>,
}
impl AuthRestoreGuard<'_> {
    pub(crate) fn queue(&self, provider: &str, key_id: &str)
        -> GatewayResult<tokio::sync::oneshot::Receiver<GatewayResult<usize>>> {
        self.store.queue_auth_deployment_restore(provider, key_id)
    }
}

impl ModelMetaStore {
    pub(crate) fn begin_deployment_attempt(&self, provider: &str, api_key: &str,
        error: &crate::error::GatewayError, possible_positive_cooldown: bool) -> Option<AuthAttemptGuard<'_>> {
        // A 401 may mean provider/model entitlement, not credential rejection.
        // The typed classifier is the same authority used by KeyHub/breakers.
        let typed_auth = error.is_auth_failure() && matches!(error.http_status(), 401 | 403)
            && !api_key.is_empty()
            && crate::error_classifier::classify_error(error.http_status(),
                &reqwest::header::HeaderMap::new(), &error.to_string())
                == crate::error_classifier::ErrorKind::AuthenticationFailed;
        if !typed_auth && !possible_positive_cooldown { return None; }
        Some(AuthAttemptGuard { store: self, _guard: self.auth_transition.lock(),
            provider: provider.to_owned(), key_id: crate::keyhub::key_fingerprint(api_key), typed_auth })
    }

    pub(super) fn auth_session_floor(&self) -> i64 { self.auth_session_floor }

    /// For untyped/direct callers, serialize positive cooldown enqueue (and
    /// any enqueue rejection) with the recovery control boundary as well.
    pub(super) fn lock_positive_cooldown_order(&self) -> parking_lot::MutexGuard<'_, ()> {
        self.auth_transition.lock()
    }

    /// The caller must hold this only across synchronous authority updates and
    /// enqueuing the restore; never across await or a network call.
    pub(crate) fn lock_auth_restore(&self) -> AuthRestoreGuard<'_> {
        AuthRestoreGuard { store: self, _guard: self.auth_transition.lock() }
    }

    /// Ordered control record in the same FIFO as attempted auth failures.
    /// Its receipt comes only after the independent transaction commits.
    fn queue_auth_deployment_restore(&self, provider: &str, key_id: &str)
        -> GatewayResult<tokio::sync::oneshot::Receiver<GatewayResult<usize>>> {
        if self.auth_recovery_tainted.load(std::sync::atomic::Ordering::SeqCst) {
            return Err(auth_evidence_lost());
        }
        let (ack, receipt) = tokio::sync::oneshot::channel();
        if let Some(sender) = &self.telemetry {
            sender.try_send(TelemetryMessage::RestoreAuth(provider.to_owned(), key_id.to_owned(), ack))
                .map_err(|_| crate::error::GatewayError::StateError("Auth deployment restore queue unavailable".into()))?;
        } else {
            let result = restore_auth_transaction(&self.db, provider, key_id, self.auth_session_floor);
            if result.is_err() { self.auth_recovery_tainted.store(true, std::sync::atomic::Ordering::SeqCst); }
            let _ = ack.send(result);
        }
        Ok(receipt)
    }

    /// Refresh the scoring snapshot. Keep the last good snapshot on read failure.
    pub fn refresh_routing_history(&self, days: i64) -> GatewayResult<()> {
        // Serialize the entire read/publish with explicit restoration's refresh.
        // A slow old snapshot may not overwrite a fresh post-restore snapshot.
        let _publish = self.routing_history_refresh.lock();
        let cutoff = super::unix_timestamp().saturating_sub(days.clamp(1,30)*86400);
        let models = {
            let db = self.report_read_lock();
            // Only real dispatches with attributable execution outcomes. Generic
            // HTTP 4xx, auth, quota, policy and local failures are not model evidence.
            let mut stmt = db.prepare_cached(
                "SELECT provider, model_id, SUM(CASE WHEN success=1 THEN 1 ELSE 0 END),
                    SUM(CASE WHEN success=0 THEN 1 ELSE 0 END)
                 FROM request_attempts WHERE created_at >= ?1 AND attempt_index > 0
                 AND (success=1 OR error_category IN ('timeout','empty_response','malformed_stream',
                    'empty_content','reasoning_only','repetition_loop','quality_rejected')
                    OR (http_status >= 500 AND http_status < 600 AND error_category IN ('upstream_error','upstream_http_error')))
                 GROUP BY provider, model_id")?;
            let rows = stmt.query_map([cutoff], |r| Ok(((r.get::<_,String>(0)?,r.get::<_,String>(1)?),
                (r.get::<_,i64>(2)?,r.get::<_,i64>(3)?))))?;
            rows.collect::<rusqlite::Result<std::collections::HashMap<_,_>>>()?
        };
        let deployments = self.get_deployment_states()?.into_iter().map(|d|
            ((d.provider.clone(),d.model_id.clone(),d.key_id.clone()),d)).collect();
        *self.routing_history.write() = Some(Arc::new(RoutingHistory { models, deployments }));
        Ok(())
    }

    pub(crate) fn routing_history(&self) -> Option<Arc<RoutingHistory>> {
        self.routing_history.read().clone()
    }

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
        db.pragma_update(None, "journal_mode", "WAL")?;
        db.pragma_update(None, "synchronous", "NORMAL")?;
        let writer = Arc::new(Mutex::new(db));
        // In-memory databases are private to their connection. Preserve that
        // behavior for unit tests and callers using SQLite temporary databases.
        let mut store = Self {
            db: writer.clone(),
            report_db: writer.clone(),
            pricing_db: writer,
            telemetry: None,
            telemetry_rejected: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            routing_history: Arc::new(parking_lot::RwLock::new(None)),
            routing_history_refresh: Arc::new(Mutex::new(())),
            auth_transition: Arc::new(Mutex::new(())),
            auth_session_floor: 0,
            auth_recovery_tainted: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        };
        store.migrate()?;
        // Main holds the process lock before opening the store. No writer
        // worker exists yet. This is not a queue cutoff computed after an ACK.
        let floor: i64 = {
            let db = store.db.lock();
            db.query_row("SELECT COALESCE(MAX(id),0) FROM request_attempts", [], |row| row.get(0))?
        };
        store.auth_session_floor = floor;
        if path != Path::new(":memory:") && !path.as_os_str().is_empty() {
            let open_reader = || -> GatewayResult<Arc<Mutex<Connection>>> {
                let reader = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?;
                reader.busy_timeout(std::time::Duration::from_millis(250))?;
                Ok(Arc::new(Mutex::new(reader)))
            };
            store.report_db = open_reader()?;
            store.pricing_db = open_reader()?;
        }
        Ok(store)
    }

    /// Enable only for the long-lived gateway. Direct store callers retain synchronous
    /// semantics (including migration/rollback tests). One bounded worker owns batch execution.
    pub fn enable_telemetry_batching(&mut self) -> GatewayResult<()> {
        if self.telemetry.is_some() { return Ok(()); }
        let (sender, receiver) = mpsc::sync_channel(8192);
        let db = self.db.clone();
        let floor = self.auth_session_floor;
        let tainted = self.auth_recovery_tainted.clone();
        std::thread::Builder::new().name("harbor-telemetry".into())
            .spawn(move || telemetry_worker(db, receiver, floor, tainted))
            .map_err(|e| crate::error::GatewayError::StateError(e.to_string()))?;
        self.telemetry = Some(sender);
        Ok(())
    }

    pub(super) fn write_telemetry(
        &self, job: impl FnOnce(&Connection) -> GatewayResult<()> + Send + 'static,
    ) -> GatewayResult<()> {
        if let Some(sender) = &self.telemetry {
            sender.try_send(TelemetryMessage::Write(Box::new(job)))
                .map_err(|e| {
                    // Sticky for this process, not reset by a normal Flush.
                    self.auth_recovery_tainted.store(true, std::sync::atomic::Ordering::SeqCst);
                    let count = self.telemetry_rejected.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                    let reason = match e {
                        mpsc::TrySendError::Full(_) => "SQLite telemetry queue full",
                        mpsc::TrySendError::Disconnected(_) => "SQLite telemetry worker unavailable",
                    };
                    if count == 1 || count.is_power_of_two() {
                        tracing::warn!(count, reason, stage="telemetry_enqueue_rejected", "Noncritical telemetry dropped");
                    }
                    crate::error::GatewayError::StateError(reason.into())
                })
        } else {
            let result = (|| -> GatewayResult<()> {
                let mut conn = self.request_write_lock()?;
                let tx = conn.transaction()?;
                job(&tx)?;
                tx.commit()?;
                Ok(())
            })();
            if result.is_err() { self.auth_recovery_tainted.store(true, std::sync::atomic::Ordering::SeqCst); }
            result
        }
    }

    /// Number of noncritical events rejected by the bounded queue since startup.
    pub fn telemetry_rejected_count(&self) -> u64 {
        self.telemetry_rejected.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// FIFO barrier: all events accepted before this call are committed or logged
    /// as failed before the acknowledgement. Call off the async executor.
    pub fn flush_telemetry(&self) -> GatewayResult<()> {
        let Some(sender) = &self.telemetry else { return Ok(()); };
        let (ack, wait) = mpsc::channel();
        sender.send(TelemetryMessage::Flush(ack))
            .map_err(|_| crate::error::GatewayError::StateError("SQLite telemetry worker unavailable".into()))?;
        wait.recv().map_err(|_| crate::error::GatewayError::StateError("SQLite telemetry flush interrupted".into()))?
    }

    pub(super) fn report_read_lock(&self) -> parking_lot::MutexGuard<'_, Connection> {
        self.report_db.lock()
    }

    pub(super) fn pricing_read_lock(&self) -> GatewayResult<parking_lot::MutexGuard<'_, Connection>> {
        self.pricing_db.try_lock_for(std::time::Duration::from_millis(100))
            .ok_or_else(|| crate::error::GatewayError::StateError("SQLite pricing read lock busy".into()))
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
        self.write_telemetry(move |db| {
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
        })
    }

    pub fn rtk_totals_json(&self) -> GatewayResult<serde_json::Value> {
        let db = self.report_read_lock();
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
        let has_observation_id: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('request_attempts') WHERE name = 'observation_id')",
            [], |row| row.get(0),
        )?;
        if !has_observation_id {
            db.execute("ALTER TABLE request_attempts ADD COLUMN observation_id TEXT", [])?;
        }
        db.execute_batch("CREATE INDEX IF NOT EXISTS idx_request_attempts_observation ON request_attempts(observation_id, id) WHERE observation_id IS NOT NULL;")?;
        // Legacy combined max cooldowns have no reliable ownership. They stay
        // NULL here and can never be cleared using an inferred last category.
        let has_auth_generation: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('deployment_state') WHERE name = 'auth_only_generation')",
            [], |row| row.get(0),
        )?;
        if !has_auth_generation {
            db.execute("ALTER TABLE deployment_state ADD COLUMN auth_only_generation INTEGER", [])?;
        }
        db.execute_batch("CREATE INDEX IF NOT EXISTS idx_request_attempts_positive_deployment
            ON request_attempts(provider,model_id,key_id,id) WHERE success=0 AND cooldown_seconds>0;")?;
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
        // Legacy inference is only for wholly unclassified counters, never
        // for new rows with either reported or estimated axis provenance.
        db.execute(
            "UPDATE model_usage
             SET token_reported_requests = request_count
             WHERE token_reported_requests = 0
               AND reported_prompt_tokens = 0 AND reported_completion_tokens = 0
               AND estimated_prompt_tokens = 0 AND estimated_completion_tokens = 0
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
                       AND estimated_prompt_tokens = 0 AND estimated_completion_tokens = 0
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
                       AND reported_prompt_tokens = 0 AND reported_completion_tokens = 0
                       AND token_reported_requests = 0
                       AND (prompt_tokens > 0 OR completion_tokens > 0)"
                ),
                [],
            )?;
        }
        // Run the same ALTER on fresh and legacy DBs so generated empty
        // templates and upgraded runtime schema have an identical column.
        let has_speed_exclusion: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM pragma_table_info('model_usage') WHERE name = 'unmeasured_failure_completion_tokens')",
            [], |row| row.get(0),
        )?;
        if !has_speed_exclusion {
            db.execute("ALTER TABLE model_usage ADD COLUMN unmeasured_failure_completion_tokens INTEGER NOT NULL DEFAULT 0", [])?;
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
mod reader_isolation_tests {
    use super::*;

    #[test]
    fn strict_pricing_read_does_not_treat_lock_contention_as_no_price() {
        let dir = tempfile::tempdir().unwrap();
        let store = ModelMetaStore::open(dir.path().join("meta.db")).unwrap();
        {
            let db = store.db.lock();
            db.execute_batch("INSERT INTO model_meta
                (provider,model_id,pricing_prompt,pricing_completion,first_seen_at,last_updated_at)
                VALUES ('p','prompt-paid',0.01,0,1,1),('p','completion-paid',NULL,0.02,1,1),
                       ('p','free',0,0,1,1),('p','unknown-price',NULL,NULL,1,1);").unwrap();
        }
        assert!(store.model_has_positive_price("p", "prompt-paid").unwrap());
        assert!(store.model_has_positive_price("p", "completion-paid").unwrap());
        assert!(!store.model_has_positive_price("p", "free").unwrap());
        assert!(!store.model_has_positive_price("p", "unknown-price").unwrap());
        assert!(!store.model_has_positive_price("p", "missing").unwrap());

        let held = store.pricing_read_lock().unwrap();
        assert!(store.try_get_model("p", "prompt-paid").unwrap().is_none());
        assert!(store.model_has_positive_price("p", "prompt-paid").is_err());
        assert!(store.model_has_positive_price("p", "free").is_err());
        drop(held);

        // The lock release restores strict pricing evidence, not the model's
        // admission state. Legacy metadata callers retain their old contract.
        assert!(store.try_get_model("p", "prompt-paid").unwrap().is_some());
        assert!(store.model_has_positive_price("p", "prompt-paid").unwrap());
        assert!(!store.model_has_positive_price("p", "free").unwrap());
    }

    #[test]
    fn report_and_pricing_reads_do_not_hold_telemetry_writer() {
        let dir = tempfile::tempdir().unwrap();
        let store = ModelMetaStore::open(dir.path().join("meta.db")).unwrap();
        let report = store.report_read_lock();
        // Hold a genuine SQLite reader snapshot while writing.
        report.execute_batch("BEGIN").unwrap();
        let _: i64 = report.query_row("SELECT COUNT(*) FROM model_usage", [], |r| r.get(0)).unwrap();
        store.record_usage("test", "model", true, Some(1), Some(1), true, 1).unwrap();
        assert!(!store.model_has_positive_price("test", "model").unwrap());
        report.execute_batch("ROLLBACK").unwrap();
        drop(report);
        let writer = store.db.lock();
        assert!(!store.model_has_positive_price("test", "model").unwrap());
        assert!(store.get_usage_lifetime().is_ok());
        drop(writer);
    }
}

type TelemetryJob = Box<dyn FnOnce(&Connection) -> GatewayResult<()> + Send>;
enum TelemetryMessage {
    Write(TelemetryJob),
    Flush(mpsc::Sender<GatewayResult<()>>),
    RestoreAuth(String, String, tokio::sync::oneshot::Sender<GatewayResult<usize>>),
}

fn auth_evidence_lost() -> crate::error::GatewayError {
    crate::error::GatewayError::StateError("Auth deployment recovery unavailable: telemetry evidence lost in this session".into())
}

fn restore_auth_transaction(db: &Mutex<Connection>, provider: &str, key_id: &str, session_floor: i64) -> GatewayResult<usize> {
    let mut conn = db.try_lock_for(Duration::from_millis(250))
        .ok_or_else(|| crate::error::GatewayError::StateError("Auth deployment restore DB lock busy".into()))?;
    let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let rows = super::sync_attempts::clear_owned_auth_cooldowns(&tx, provider, key_id, session_floor)?;
    tx.commit()?;
    Ok(rows)
}

fn telemetry_worker(db: Arc<Mutex<Connection>>, receiver: mpsc::Receiver<TelemetryMessage>,
    session_floor: i64, tainted: Arc<std::sync::atomic::AtomicBool>) {
    let mut failed = false;
    while let Ok(first) = receiver.recv() {
        let mut jobs = Vec::with_capacity(128);
        let mut barrier = None;
        let mut auth_restore = None;
        let deadline = Instant::now() + Duration::from_millis(200);
        let mut next = Some(first);
        while let Some(message) = next.take() {
            match message {
                TelemetryMessage::Write(job) => jobs.push(job),
                TelemetryMessage::Flush(ack) => { barrier = Some(ack); break; }
                TelemetryMessage::RestoreAuth(provider, key_id, ack) => {
                    auth_restore = Some((provider, key_id, ack)); break;
                }
            }
            if jobs.len() >= 128 { break; }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() { break; }
            next = receiver.recv_timeout(remaining).ok();
        }
        if !jobs.is_empty() {
            let count = jobs.len();
            let mut begin_retries = 0;
            let mut phase = "begin";
            let result = loop {
                let result = (|| -> GatewayResult<()> {
                let mut conn = db.lock();
                // Acquire the SQLite write lock once, before executing any job.
                let tx = conn.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
                phase = "execute";
                for job in jobs.drain(..) {
                    // A malformed individual event must not roll back unrelated events.
                    tx.execute_batch("SAVEPOINT telemetry_event")?;
                    match job(&tx) {
                        Ok(()) => tx.execute_batch("RELEASE telemetry_event")?,
                        Err(error) => {
                            failed = true;
                            tainted.store(true, std::sync::atomic::Ordering::SeqCst);
                            tracing::warn!(%error, stage = "sqlite_write_failed", "Telemetry event rolled back");
                            tx.execute_batch("ROLLBACK TO telemetry_event; RELEASE telemetry_event")?;
                        }
                    }
                }
                phase = "commit";
                tx.commit()?;
                Ok(())
                })();
                // Only retry before any FnOnce job was consumed. No replay of an
                // ambiguous commit or partially executed transaction.
                if phase == "begin" && begin_retries < 3 && result.as_ref().is_err_and(|e| {
                    let message=e.to_string().to_ascii_lowercase();
                    message.contains("database is locked") || message.contains("database is busy")
                }) {
                    begin_retries += 1;
                    std::thread::sleep(Duration::from_millis(25 * begin_retries));
                    continue;
                }
                break result;
            };
            if let Err(error) = result {
                failed = true;
                tainted.store(true, std::sync::atomic::Ordering::SeqCst);
                tracing::warn!(%error, count, phase, begin_retries, stage = "sqlite_write_failed", "Telemetry batch failed; no automatic replay after execution");
            } else if begin_retries > 0 {
                tracing::debug!(count, begin_retries, stage="sqlite_write_recovered", "Telemetry batch recovered before execution");
            }
        }
        if let Some((provider, key_id, ack)) = auth_restore {
            // Check sticky uncertainty only AFTER the preceding batch finishes.
            // A dropped positive observation cannot certify absence of a later
            // competing gate. Subsequent accepted jobs are still outside this
            // ordered restore; ordinary Flush must not erase the sticky proof.
            let result = if tainted.load(std::sync::atomic::Ordering::SeqCst) {
                Err(auth_evidence_lost())
            } else {
                restore_auth_transaction(&db, &provider, &key_id, session_floor)
            };
            if result.is_err() { tainted.store(true, std::sync::atomic::Ordering::SeqCst); }
            let _ = ack.send(result);
        }
        if let Some(ack) = barrier {
            let result = if failed {
                Err(crate::error::GatewayError::StateError("One or more telemetry writes failed since last flush".into()))
            } else { Ok(()) };
            let _ = ack.send(result);
            failed = false;
        }
    }
}

#[cfg(test)]
mod telemetry_batch_tests {
    use super::*;
    #[test]
    fn task_statistics_enqueue_without_waiting_for_writer() {
        let dir=tempfile::tempdir().unwrap();
        let mut store=ModelMetaStore::open(dir.path().join("meta.db")).unwrap();
        store.enable_telemetry_batching().unwrap();
        let held=store.db.lock();
        let (sent,received)=mpsc::channel();
        let worker=store.clone();
        let thread=std::thread::spawn(move || {
            sent.send(worker.record_task_usage("p","m",Some("agent"),"coding",true,12,Some(3),Some(2))).unwrap();
        });
        let result=received.recv_timeout(Duration::from_millis(500));
        drop(held);
        thread.join().unwrap();
        result.expect("task stats must enqueue without waiting for writer").unwrap();
        store.flush_telemetry().unwrap();
        let db=store.report_read_lock();
        let counts:(i64,i64,i64)=db.query_row("SELECT SUM(request_count),SUM(prompt_tokens),SUM(completion_tokens) FROM model_task_stats",[],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert_eq!(counts,(1,3,2));
    }

    #[test]
    fn saturated_telemetry_queue_rejects_without_blocking() {
        let mut store=ModelMetaStore::open(":memory:").unwrap();
        let (sender,_receiver)=mpsc::sync_channel(1);
        store.telemetry=Some(sender);
        store.record_task_usage("p","m",None,"coding",true,1,None,None).unwrap();
        assert!(store.record_task_usage("p","m",None,"coding",true,1,None,None).is_err());
        assert_eq!(store.telemetry_rejected_count(),1);
    }

    fn seed_auth_gate(store: &ModelMetaStore) {
        let guard=store.begin_deployment_attempt("p","fixture",&crate::error::GatewayError::AuthFailed,true).unwrap();
        store.record_request_attempt_owned("auth",1,"p","m",&crate::keyhub::key_fingerprint("fixture"),
            false,"auth_failed",Some(401),None,Some(86400),false,Some(&guard)).unwrap();
    }

    fn gate_still_present(store: &ModelMetaStore) {
        let state=store.get_deployment_states().unwrap().into_iter()
            .find(|row| row.provider=="p" && row.model_id=="m" && row.key_id==crate::keyhub::key_fingerprint("fixture")).unwrap();
        assert!(state.cooldown_until.is_some_and(|t| t>super::super::unix_timestamp()));
    }

    #[test]
    fn classifier_auth_ownership_does_not_claim_entitlement_quota_region_or_waf() {
        let store=ModelMetaStore::open(":memory:").unwrap();
        let key=crate::keyhub::key_fingerprint("fixture");
        for (model,status,message,owned) in [
            ("auth401",401,"Invalid API key",true),
            ("auth403",403,"Invalid API key",true),
            ("entitlement401",401,"model is not enabled for my account",false),
            ("quota403",403,"Your account balance is insufficient",false),
            ("region403",403,"This model is not available in your region.",false),
            ("waf403",403,"Access denied | Cloudflare Error code: 1009",false),
        ] {
            let error=crate::error::GatewayError::http_error(status,message,None);
            let guard=store.begin_deployment_attempt("p","fixture",&error,true).unwrap();
            assert_eq!(guard.owns(&store,"p",&key),owned,"{model}");
            store.record_request_attempt_owned("test",1,"p",model,&key,false,error.category(),
                Some(status),None,Some(600),false,Some(&guard)).unwrap();
        }
        let guard=store.lock_auth_restore();
        assert_eq!(guard.queue("p",&key).unwrap().blocking_recv().unwrap().unwrap(),2);
        for state in store.get_deployment_states().unwrap() {
            assert_eq!(state.cooldown_until.is_none(),matches!(state.model_id.as_str(),"auth401"|"auth403"),"{}",state.model_id);
        }
    }

    #[test]
    fn rejected_positive_attempt_orders_before_restore_and_taints_session() {
        let mut store=ModelMetaStore::open(":memory:").unwrap();
        seed_auth_gate(&store);
        let (sender,_receiver)=mpsc::sync_channel(1);
        store.telemetry=Some(sender);
        store.record_rtk_totals(1,1,10,2,1).unwrap(); // queue is full
        let writer=store.clone();
        let (entered,entered_rx)=mpsc::channel();
        let (release,release_rx)=mpsc::channel();
        let failure=std::thread::spawn(move || {
            let err=crate::error::GatewayError::http_error(429,"shared provider pool",Some(90));
            let guard=writer.begin_deployment_attempt("p","fixture",&err,true).unwrap();
            entered.send(()).unwrap();
            release_rx.recv().unwrap();
            assert!(writer.record_request_attempt_owned("quota",1,"p","m",&crate::keyhub::key_fingerprint("fixture"),
                false,"rate_limited",Some(429),None,Some(90),false,Some(&guard)).is_err());
        });
        entered_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        let restorer=store.clone();
        let (done,done_rx)=mpsc::channel();
        let task=std::thread::spawn(move || {
            let guard=restorer.lock_auth_restore();
            done.send(guard.queue("p",&crate::keyhub::key_fingerprint("fixture")).is_err()).unwrap();
        });
        assert!(done_rx.recv_timeout(Duration::from_millis(50)).is_err());
        release.send(()).unwrap();
        failure.join().unwrap();
        assert!(done_rx.recv_timeout(Duration::from_secs(2)).unwrap());
        task.join().unwrap();
        assert_eq!(store.telemetry_rejected_count(),1);
        store.telemetry=None;
        gate_still_present(&store);
        assert!(store.lock_auth_restore().queue("p",&crate::keyhub::key_fingerprint("fixture")).is_err());
        // Normal success accounting is still available.
        store.record_request_attempt("ok",1,"p","good","other",true,"success",Some(200),None,None,false).unwrap();
    }

    #[test]
    fn failed_prior_worker_event_blocks_queued_restore_after_normal_flush() {
        let mut store=ModelMetaStore::open(":memory:").unwrap();
        seed_auth_gate(&store);
        store.enable_telemetry_batching().unwrap();
        let held=store.db.lock();
        store.write_telemetry(|db| {
            db.execute_batch("INSERT INTO nonexistent_table VALUES (1)")?;
            Ok(())
        }).unwrap();
        // Worker cannot commit/reject the earlier job until held DB lock drops.
        let receipt=store.lock_auth_restore().queue("p",&crate::keyhub::key_fingerprint("fixture")).unwrap();
        drop(held);
        assert!(receipt.blocking_recv().unwrap().is_err());
        assert!(store.flush_telemetry().is_err());
        store.flush_telemetry().unwrap(); // ordinary local error latch reset
        gate_still_present(&store);
        assert!(store.lock_auth_restore().queue("p",&crate::keyhub::key_fingerprint("fixture")).is_err());
        store.record_rtk_totals(1,1,10,2,1).unwrap();
        store.flush_telemetry().unwrap();
        assert_eq!(store.rtk_totals_json().unwrap()["requests"],1);
    }

    #[test]
    fn failed_prior_batch_commit_blocks_auth_restore() {
        let mut store=ModelMetaStore::open(":memory:").unwrap();
        seed_auth_gate(&store);
        {
            let db=store.db.lock();
            db.execute_batch("PRAGMA foreign_keys=ON;
                CREATE TABLE fixture_parent(id INTEGER PRIMARY KEY);
                CREATE TABLE fixture_child(id INTEGER REFERENCES fixture_parent(id) DEFERRABLE INITIALLY DEFERRED);").unwrap();
        }
        store.enable_telemetry_batching().unwrap();
        let held=store.db.lock();
        store.write_telemetry(|db| {
            db.execute("INSERT INTO fixture_child VALUES (123)", [])?;
            Ok(())
        }).unwrap();
        // Individual savepoint succeeds; transaction COMMIT must fail.
        let receipt=store.lock_auth_restore().queue("p",&crate::keyhub::key_fingerprint("fixture")).unwrap();
        drop(held);
        assert!(receipt.blocking_recv().unwrap().is_err());
        assert!(store.flush_telemetry().is_err());
        store.flush_telemetry().unwrap();
        gate_still_present(&store);
        assert!(store.lock_auth_restore().queue("p",&crate::keyhub::key_fingerprint("fixture")).is_err());
    }

    #[test]
    fn batch_preserves_usage_and_late_token_order() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = ModelMetaStore::open(dir.path().join("meta.db")).unwrap();
        store.enable_telemetry_batching().unwrap();
        for _ in 0..20 {
            store.record_usage("p", "m", true, None, None, false, 1).unwrap();
            store.update_usage_tokens("p", "m", Some(3), Some(2), true);
            store.record_rtk_totals(1, 1, 10, 2, 1).unwrap();
        }
        store.flush_telemetry().unwrap();
        let db = store.report_read_lock();
        let row: (i64,i64,i64) = db.query_row("SELECT SUM(request_count),SUM(prompt_tokens),SUM(completion_tokens) FROM model_usage", [], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).unwrap();
        assert_eq!(row, (20,60,40));
        drop(db);
        assert_eq!(store.rtk_totals_json().unwrap()["requests"], 20);
    }

    #[test]
    fn busy_begin_retries_without_losing_or_replaying_events() {
        let dir=tempfile::tempdir().unwrap();
        let path=dir.path().join("meta.db");
        let mut store=ModelMetaStore::open(&path).unwrap();
        store.enable_telemetry_batching().unwrap();
        let mut external=Connection::open(&path).unwrap();
        let tx=external.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate).unwrap();
        store.record_rtk_totals(1,1,10,2,1).unwrap();
        // Hold longer than the first busy timeout plus the batch window.
        std::thread::sleep(Duration::from_millis(520));
        tx.commit().unwrap();
        store.flush_telemetry().unwrap();
        assert_eq!(store.rtk_totals_json().unwrap()["requests"],1);
    }

    #[test]
    fn failed_event_does_not_rollback_neighboring_events() {
        let dir = tempfile::tempdir().unwrap();
        let mut store = ModelMetaStore::open(dir.path().join("meta.db")).unwrap();
        store.enable_telemetry_batching().unwrap();
        store.record_rtk_totals(1, 1, 10, 2, 1).unwrap();
        store.write_telemetry(|db| {
            db.execute_batch("UPDATE rtk_totals SET requests=999; INSERT INTO nonexistent_table VALUES (1)")?;
            Ok(())
        }).unwrap();
        store.record_rtk_totals(1, 1, 10, 2, 1).unwrap();
        assert!(store.flush_telemetry().is_err());
        assert_eq!(store.rtk_totals_json().unwrap()["requests"], 2);
    }
}

#[cfg(test)]
mod routing_history_tests {
    use super::*;
    #[test]
    fn historical_reliability_excludes_quota_auth_and_local_rejections() {
        let store = ModelMetaStore::open(":memory:").unwrap();
        for (i, ok, category, status) in [
            (1,true,"success",200), (2,false,"rate_limited",429),
            (3,false,"auth_failed",401), (4,false,"upstream_http_error",422),
            (5,false,"timeout",504), (6,false,"empty_content",200),
            (-1,false,"no_available_key",503), (7,false,"gateway_deadline",504),
        ] {
            store.record_request_attempt("test",i,"p","m","key",ok,category,Some(status),None,None,false).unwrap();
        }
        store.refresh_routing_history(7).unwrap();
        let snapshot = store.routing_history().unwrap();
        assert_eq!(snapshot.models.get(&("p".into(),"m".into())),Some(&(1,2)));
    }
}
