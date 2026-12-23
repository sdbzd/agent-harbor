//! 同步状态/请求尝试账本（原分节「Sync tracking」；2026-11-23 拆分）
use rusqlite::params;
use crate::error::GatewayResult;
use super::*;

// A marker is proof only while its exact positive auth attempt is the active
// combined expiry and no later positive cooldown attempt exists for this
// deployment. This also fails closed if an old runtime wrote the database.
pub(super) fn clear_owned_auth_cooldowns(db: &rusqlite::Connection, provider: &str, key_id: &str,
    session_floor: i64) -> GatewayResult<usize> {
    Ok(db.execute(
        "UPDATE deployment_state AS d SET cooldown_until=NULL, auth_only_generation=NULL
         WHERE d.provider=?1 AND d.key_id=?2 AND d.cooldown_until>?3
         AND d.auth_only_generation>?4
         AND EXISTS (SELECT 1 FROM request_attempts a
             WHERE a.id=d.auth_only_generation AND a.provider=d.provider
             AND a.model_id=d.model_id AND a.key_id=d.key_id
             AND a.attempt_index>0 AND a.success=0 AND a.error_category='auth_failed'
             AND a.http_status IN (401,403) AND a.cooldown_seconds>0
             AND d.cooldown_until=a.created_at+a.cooldown_seconds
             AND NOT EXISTS (SELECT 1 FROM request_attempts newer
                 WHERE newer.id>a.id AND newer.provider=d.provider
                 AND newer.model_id=d.model_id AND newer.key_id=d.key_id
                 AND newer.success=0 AND newer.cooldown_seconds>0))",
        params![provider, key_id, unix_timestamp(), session_floor],
    )?)
}

fn prior_gate_is_auth_only(db: &rusqlite::Connection, provider: &str, model: &str,
    key_id: &str, now: i64, current_attempt: i64, session_floor: i64) -> GatewayResult<bool> {
    Ok(db.query_row(
        "SELECT NOT EXISTS (SELECT 1 FROM deployment_state d
         WHERE d.provider=?1 AND d.model_id=?2 AND d.key_id=?3 AND d.cooldown_until>?4
         AND NOT EXISTS (SELECT 1 FROM request_attempts a
             WHERE a.id=d.auth_only_generation AND a.id>?6 AND a.provider=d.provider
             AND a.model_id=d.model_id AND a.key_id=d.key_id
             AND a.attempt_index>0 AND a.success=0 AND a.error_category='auth_failed'
             AND a.http_status IN (401,403) AND a.cooldown_seconds>0
             AND d.cooldown_until=a.created_at+a.cooldown_seconds
             AND NOT EXISTS (SELECT 1 FROM request_attempts newer
                 WHERE newer.id>a.id AND newer.id<?5 AND newer.provider=d.provider
                 AND newer.model_id=d.model_id AND newer.key_id=d.key_id
                 AND newer.success=0 AND newer.cooldown_seconds>0)))",
        params![provider, model, key_id, now, current_attempt, session_floor], |row| row.get(0),
    )?)
}

impl ModelMetaStore {
    // ─── Sync tracking ────────────────────────────────────────────────

    /// Record a successful sync from a public source.
    pub fn record_sync(
        &self,
        source_name: &str,
        items_found: i64,
        items_updated: i64,
    ) -> GatewayResult<()> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;

        let db = self.db.lock();
        let mut stmt = db.prepare_cached(
            "INSERT INTO sync_state (source_name, last_sync_at, items_found, items_updated)
             VALUES (?1, ?2, ?3, ?4)
             ON CONFLICT(source_name) DO UPDATE SET
                last_sync_at = ?2, items_found = ?3, items_updated = ?4, error_message = NULL",
        )?;
        stmt.execute(params![source_name, now, items_found, items_updated])?;
        Ok(())
    }

    /// Record a sync failure.
    pub fn record_sync_error(&self, source_name: &str, error: &str) -> GatewayResult<()> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;

        let db = self.db.lock();
        let mut stmt = db.prepare_cached(
            "INSERT INTO sync_state (source_name, last_sync_at, error_message)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(source_name) DO UPDATE SET
                last_sync_at = ?2, error_message = ?3",
        )?;
        stmt.execute(params![source_name, now, error])?;
        Ok(())
    }

    /// Get sync status for all sources.
    pub fn get_sync_status(&self) -> GatewayResult<Vec<SyncStatusRow>> {
        let db = self.report_read_lock();
        let mut stmt = db.prepare_cached(
            "SELECT source_name, last_sync_at, items_found, items_updated, error_message
             FROM sync_state ORDER BY source_name",
        )?;

        let rows = stmt.query_map([], |row| {
            Ok(SyncStatusRow {
                source_name: row.get(0)?,
                last_sync_at: row.get(1)?,
                items_found: row.get(2)?,
                items_updated: row.get(3)?,
                error_message: row.get(4)?,
            })
        })?;

        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }

    /// Record one concrete routing attempt and update provider/model/key state.
    #[allow(clippy::too_many_arguments)]
    pub fn record_request_attempt(
        &self,
        request_id: &str,
        attempt_index: i64,
        provider: &str,
        model_id: &str,
        key_id: &str,
        success: bool,
        error_category: &str,
        http_status: Option<u16>,
        error_message: Option<&str>,
        cooldown_seconds: Option<i64>,
        fallback: bool,
    ) -> GatewayResult<()> {
        self.record_request_attempt_owned(request_id, attempt_index, provider, model_id, key_id,
            success, error_category, http_status, error_message, cooldown_seconds, fallback, None)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_request_attempt_owned(
        &self,
        request_id: &str,
        attempt_index: i64,
        provider: &str,
        model_id: &str,
        key_id: &str,
        success: bool,
        error_category: &str,
        http_status: Option<u16>,
        error_message: Option<&str>,
        cooldown_seconds: Option<i64>,
        fallback: bool,
        auth: Option<&super::store::AuthAttemptGuard<'_>>,
    ) -> GatewayResult<()> {
        let owned_auth = !success && attempt_index>0 && error_category=="auth_failed"
            && http_status.is_some_and(|status| matches!(status,401|403))
            && auth.is_some_and(|guard| guard.owns(self, provider, key_id));
        let now = unix_timestamp();
        let success_int = if success { 1 } else { 0 };
        let fallback_int = if fallback { 1 } else { 0 };
        let error_category = if success { None } else { Some(error_category.to_owned()) };
        let cooldown_until = cooldown_seconds
            .filter(|seconds| *seconds > 0)
            .map(|seconds| now + seconds);
        let http_status = http_status.map(i64::from);
        // Direct callers (such as admin validation records) deliberately do
        // not claim auth ownership. Still order every positive failure enqueue
        // and possible rejection with restore. Existing route guard holds the
        // same lock across live authority mutations; avoid reacquiring it.
        let _positive_order = if !success && cooldown_until.is_some()
            && !auth.is_some_and(|guard| guard.orders(self)) {
            Some(self.lock_positive_cooldown_order())
        } else { None };
        let session_floor = self.auth_session_floor();

        let observation_id = crate::live_flow::observation_id();
        let request_id = request_id.to_owned();
        let provider = provider.to_owned();
        let model_id = model_id.to_owned();
        let key_id = key_id.to_owned();
        let error_message = error_message.map(str::to_owned);
        self.write_telemetry(move |db| {
        db.execute(
            "INSERT INTO request_attempts (
                request_id, attempt_index, provider, model_id, key_id, success,
                error_category, http_status, error_message, cooldown_seconds,
                fallback, created_at, observation_id
             )
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)",
            params![
                request_id,
                attempt_index,
                provider,
                model_id,
                key_id,
                success_int,
                error_category,
                http_status,
                error_message,
                cooldown_seconds,
                fallback_int,
                now,
                observation_id,
            ],
        )?;

        let attempt_id = db.last_insert_rowid();

        // These records describe local admission or cancellation, not a
        // failed deployment. Keep the trace but don't poison routing evidence.
        if matches!(error_category.as_deref(), Some("no_available_key" | "gateway_deadline" | "stream_dropped" | "client_disconnect" | "circuit_open")) {
            return Ok(());
        }
        if success {
            db.execute(
                "INSERT INTO deployment_state (
                    provider, model_id, key_id, success_count, error_count,
                    consecutive_failures, last_success_at, last_error_at,
                    last_error_category, last_http_status, cooldown_until, updated_at
                 )
                 VALUES (?1, ?2, ?3, 1, 0, 0, ?4, NULL, NULL, NULL, NULL, ?4)
                 ON CONFLICT(provider, model_id, key_id) DO UPDATE SET
                    success_count = success_count + 1,
                    consecutive_failures = CASE WHEN cooldown_until > ?4 THEN consecutive_failures ELSE 0 END,
                    last_success_at = ?4,
                    cooldown_until = CASE WHEN cooldown_until > ?4 THEN cooldown_until ELSE NULL END,
                    auth_only_generation = CASE WHEN cooldown_until > ?4 THEN auth_only_generation ELSE NULL END,
                    updated_at = ?4",
                params![provider, model_id, key_id, now],
            )?;
        } else {
            // Preserve all prior non-auth/unknown cooldowns even when shorter
            // than this auth expiry. Only an exact auth-only history may be owned.
            let auth_generation = if owned_auth && cooldown_until.is_some()
                && attempt_id > session_floor
                && prior_gate_is_auth_only(db, &provider, &model_id, &key_id, now, attempt_id, session_floor)? {
                Some(attempt_id)
            } else { None };
            db.execute(
                "INSERT INTO deployment_state (
                    provider, model_id, key_id, success_count, error_count,
                    consecutive_failures, last_success_at, last_error_at,
                    last_error_category, last_http_status, cooldown_until, updated_at,
                    auth_only_generation
                 )
                 VALUES (?1, ?2, ?3, 0, 1, 1, NULL, ?4, ?5, ?6, ?7, ?4, ?8)
                 ON CONFLICT(provider, model_id, key_id) DO UPDATE SET
                    error_count = error_count + 1,
                    consecutive_failures = consecutive_failures + 1,
                    last_error_at = ?4,
                    last_error_category = ?5,
                    last_http_status = ?6,
                    cooldown_until = CASE
                        WHEN ?7 IS NULL THEN cooldown_until
                        WHEN cooldown_until IS NULL THEN ?7
                        ELSE MAX(cooldown_until, ?7) END,
                    auth_only_generation = CASE
                        WHEN ?7 IS NULL THEN CASE WHEN cooldown_until > ?4 THEN auth_only_generation ELSE NULL END
                        WHEN ?8 IS NULL OR cooldown_until > ?7 THEN NULL
                        ELSE ?8 END,
                    updated_at = ?4",
                params![
                    provider,
                    model_id,
                    key_id,
                    now,
                    error_category,
                    http_status,
                    cooldown_until,
                    auth_generation,
                ],
            )?;
        }

        Ok(())
        })
    }

    /// Return newest routing attempts first.
    /// ㉕ 工作流轨迹 UI:按 request_id 分组返回最近 N 条请求的完整节点序列
    /// (每节点=一次判定/尝试,含 provider/model/key/成败/错误)。
    pub fn get_recent_request_traces(
        &self,
        limit: i64,
    ) -> GatewayResult<Vec<serde_json::Value>> {
        let rows = self.get_recent_attempts(limit * 24)?;
        let mut order: Vec<String> = Vec::new();
        let mut groups: std::collections::HashMap<String, Vec<&RequestAttemptRow>> =
            std::collections::HashMap::new();
        for r in &rows {
            let rid = r.request_id.clone();
            if !groups.contains_key(&rid) {
                order.push(rid.clone());
            }
            groups.entry(rid).or_default().push(r);
        }
        let traces = order
            .into_iter()
            .take(limit as usize)
            .filter_map(|rid| {
                let nodes = groups.remove(&rid)?;
                let ok = nodes.iter().any(|n| n.success);
                Some(serde_json::json!({
                    "request_id": rid,
                    "success": ok,
                    "attempts": nodes.iter().map(|n| serde_json::json!({
                        "attempt_index": n.attempt_index,
                        "provider": n.provider,
                        "model": n.model_id,
                        "key_id": n.key_id,
                        "success": n.success,
                        "error_category": n.error_category,
                        "http_status": n.http_status,
                        "error_message": n.error_message,
                        "fallback": n.fallback,
                        "dispatched": n.error_category.as_deref() != Some("no_available_key") && n.error_category.as_deref() != Some("circuit_open"),
                        "created_at": n.created_at,
                    })).collect::<Vec<_>>(),
                }))
            })
            .collect::<Vec<_>>();
        Ok(traces)
    }

    pub fn get_observed_request_trace(&self, observation_id: &str) -> GatewayResult<Option<serde_json::Value>> {
        let db = self.report_read_lock();
        let mut stmt = db.prepare_cached(
            "SELECT request_id, attempt_index, provider, model_id, key_id, success,
                    error_category, http_status, error_message, fallback, created_at
             FROM request_attempts WHERE observation_id = ?1 ORDER BY id LIMIT 1001",
        )?;
        let mut rows = stmt.query(params![observation_id])?;
        let mut request_id = None;
        let mut success = false;
        let mut attempts = Vec::new();
        while let Some(row) = rows.next()? {
            let rid: String = row.get(0)?;
            let ok: bool = row.get(5)?;
            let error_category: Option<String> = row.get(6)?;
            let attempt_index: i64 = row.get(1)?;
            // Positive sequence alone isn't wire evidence: standard admission
            // sentinels can be positive. Successful attempts are definitive.
            let dispatched = if attempt_index <= 0 { Some(false) }
                else if ok { Some(true) } else { None };
            request_id.get_or_insert(rid);
            success |= ok;
            attempts.push(serde_json::json!({
                "attempt_index": attempt_index,
                "provider": row.get::<_, String>(2)?,
                "model": row.get::<_, String>(3)?,
                "key_id": row.get::<_, String>(4)?,
                "success": ok,
                "error_category": error_category,
                "recorded_status": row.get::<_, Option<i64>>(7)?,
                "upstream_response_received": null,
                "error_message": row.get::<_, Option<String>>(8)?,
                "fallback": row.get::<_, bool>(9)?,
                "created_at": row.get::<_, i64>(10)?,
                "dispatched": dispatched,
            }));
        }
        if attempts.len() > 1000 {
            return Err(crate::error::GatewayError::StateError("Observed trace exceeds read limit".into()));
        }
        Ok(request_id.map(|rid| serde_json::json!({
            "request_id": rid, "observation_id": observation_id, "success": success, "attempts": attempts,
        })))
    }

    pub fn get_recent_attempts(&self, limit: i64) -> GatewayResult<Vec<RequestAttemptRow>> {
        let limit = limit.clamp(1, 1000);
        let now_secs = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        // ⚠️ 时间窗：只取最近 30 分钟内的 attempt。解决脏 created_at 把新近失败挤出 LIMIT N 的问题。
        // 同时 fallback to rowid DESC 保证即使时间戳全错也能拿到最新记录。
        let min_ts = now_secs - 30 * 60;
        let db = self.report_read_lock();
        let mut stmt = db.prepare_cached(
            "SELECT id, request_id, attempt_index, provider, model_id, key_id,
                    success, error_category, http_status, error_message,
                    cooldown_seconds, fallback, created_at
             FROM request_attempts
             WHERE created_at >= ?2
             ORDER BY created_at DESC, id DESC, rowid DESC
             LIMIT ?1",
        )?;

        let rows = stmt.query_map(params![limit, min_ts], |row| {
            Ok(RequestAttemptRow {
                id: row.get(0)?,
                request_id: row.get(1)?,
                attempt_index: row.get(2)?,
                provider: row.get(3)?,
                model_id: row.get(4)?,
                key_id: row.get(5)?,
                success: row.get::<_, i64>(6)? != 0,
                error_category: row.get(7)?,
                http_status: row.get(8)?,
                error_message: row.get(9)?,
                cooldown_seconds: row.get(10)?,
                fallback: row.get::<_, i64>(11)? != 0,
                created_at: row.get(12)?,
            })
        })?;

        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }

    /// Return all known provider/model/key deployment states, newest first.
    pub fn get_deployment_states(&self) -> GatewayResult<Vec<DeploymentStateRow>> {
        let db = self.report_read_lock();
        let mut stmt = db.prepare_cached(
            "SELECT provider, model_id, key_id, success_count, error_count,
                    consecutive_failures, last_success_at, last_error_at,
                    last_error_category, last_http_status, cooldown_until, updated_at
             FROM deployment_state
             ORDER BY updated_at DESC, provider, model_id, key_id",
        )?;

        let rows = stmt.query_map([], |row| {
            Ok(DeploymentStateRow {
                provider: row.get(0)?,
                model_id: row.get(1)?,
                key_id: row.get(2)?,
                success_count: row.get(3)?,
                error_count: row.get(4)?,
                consecutive_failures: row.get(5)?,
                last_success_at: row.get(6)?,
                last_error_at: row.get(7)?,
                last_error_category: row.get(8)?,
                last_http_status: row.get(9)?,
                cooldown_until: row.get(10)?,
                updated_at: row.get(11)?,
            })
        })?;

        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }

    /// Get summary statistics for the dashboard.
    pub fn get_stats(&self) -> GatewayResult<MetaStats> {
        let db = self.report_read_lock();
        let total_models: i64 = db
            .query_row("SELECT COUNT(*) FROM model_meta", [], |row| row.get(0))
            .unwrap_or(0);

        let with_context: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM model_meta WHERE context_window IS NOT NULL",
                [],
                |row| row.get(0),
            )
            .unwrap_or(0);

        let with_vision: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM model_meta WHERE supports_vision = 1",
                [],
                |row| row.get(0),
            )
            .unwrap_or(0);

        let with_pricing: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM model_meta WHERE pricing_prompt IS NOT NULL",
                [],
                |row| row.get(0),
            )
            .unwrap_or(0);

        let synced_count: i64 = db
            .query_row(
                "SELECT COUNT(*) FROM sync_state WHERE error_message IS NULL",
                [],
                |row| row.get(0),
            )
            .unwrap_or(0);

        Ok(MetaStats {
            total_models,
            with_context_window: with_context,
            with_vision,
            with_pricing,
            synced_sources: synced_count,
            usage_records: db
                .query_row("SELECT COUNT(*) FROM model_usage", [], |row| row.get(0))
                .unwrap_or(0),
            learned_rate_limits: db
                .query_row("SELECT COUNT(*) FROM rate_limit_learned", [], |row| {
                    row.get(0)
                })
                .unwrap_or(0),
        })
    }
}

#[cfg(test)]
mod attempt_transaction_tests {
    use super::*;
    #[test]
    fn deployment_failure_rolls_back_attempt_insert() {
        let store = ModelMetaStore::open(":memory:").unwrap();
        store.db.lock().execute_batch(
            "CREATE TRIGGER reject_deployment BEFORE INSERT ON deployment_state
             BEGIN SELECT RAISE(ABORT, 'injected failure'); END;"
        ).unwrap();
        assert!(store.record_request_attempt("r",1,"p","m","key-id",true,"success",Some(200),None,None,false).is_err());
        let count: i64 = store.db.lock().query_row("SELECT COUNT(*) FROM request_attempts", [], |r| r.get(0)).unwrap();
        assert_eq!(count,0);
    }
    #[test]
    fn local_cancellation_is_trace_only_and_late_success_preserves_cooldown() {
        let store = ModelMetaStore::open(":memory:").unwrap();
        store.record_request_attempt("r",1,"p","m","key-id",false,"stream_dropped",None,None,None,false).unwrap();
        store.record_request_attempt("r",2,"p","m","key-id",false,"no_available_key",None,None,None,false).unwrap();
        assert!(store.get_deployment_states().unwrap().is_empty());
        assert_eq!(store.get_recent_attempts(10).unwrap().len(),2);
        store.record_request_attempt("r",3,"p","m","key-id",false,"rate_limited",Some(429),None,Some(600),false).unwrap();
        let before = store.get_deployment_states().unwrap()[0].cooldown_until;
        store.record_request_attempt("r",4,"p","m","key-id",true,"success",Some(200),None,None,false).unwrap();
        store.record_request_attempt("r",5,"p","m","key-id",false,"rate_limited",Some(429),None,Some(5),false).unwrap();
        assert_eq!(store.get_deployment_states().unwrap()[0].cooldown_until,before);
    }
}

#[cfg(test)]
#[tokio::test]
async fn observed_traces_are_isolated_after_telemetry_barrier() {
    let dir = tempfile::tempdir().unwrap();
    let mut store = ModelMetaStore::open(dir.path().join("meta.db")).unwrap();
    store.enable_telemetry_batching().unwrap();
    let record = |index, provider: &str, fallback| {
        store.record_request_attempt("same-caller-id", index, provider, "model", "key",
            true, "success", Some(200), None, None, fallback).unwrap();
    };
    let (first, second) = tokio::join!(
        crate::live_flow::with_request(async {
            record(1, "first", false);
            tokio::task::yield_now().await;
            record(2, "first-fallback", true);
            crate::live_flow::observation_id().unwrap()
        }),
        crate::live_flow::with_request(async {
            record(1, "second", false);
            crate::live_flow::observation_id().unwrap()
        }),
    );
    record(1, "legacy", false);
    store.flush_telemetry().unwrap();
    assert_ne!(first, second);
    let a = store.get_observed_request_trace(&first).unwrap().unwrap();
    let b = store.get_observed_request_trace(&second).unwrap().unwrap();
    assert_eq!(a["attempts"].as_array().unwrap().len(), 2);
    assert_eq!(a["attempts"][0]["provider"], "first");
    assert_eq!(a["attempts"][1]["provider"], "first-fallback");
    assert_eq!(b["attempts"].as_array().unwrap().len(), 1);
    assert_eq!(b["attempts"][0]["provider"], "second");
    assert!(store.get_observed_request_trace("same-caller-id").unwrap().is_none());
}


#[cfg(test)]
mod auth_deployment_restore_tests {
    use super::*;
    use crate::error::GatewayError;

    fn owned(store: &ModelMetaStore, provider: &str, model: &str, key: &str) {
        let guard = store.begin_deployment_attempt(provider,key,&GatewayError::AuthFailed,true).unwrap();
        assert!(guard.owns(store,provider,&crate::keyhub::key_fingerprint(key)));
        store.record_request_attempt_owned("auth",1,provider,model,
            &crate::keyhub::key_fingerprint(key), false,"auth_failed",Some(401),None,
            Some(86400),false,Some(&guard)).unwrap();
    }
    fn other(store: &ModelMetaStore, provider: &str, model: &str, key: &str,
        category: &str, status: u16, seconds: i64) {
        store.record_request_attempt("other",1,provider,model,&crate::keyhub::key_fingerprint(key),
            false,category,Some(status),None,Some(seconds),false).unwrap();
    }
    fn row(store: &ModelMetaStore, provider: &str, model: &str, key: &str) -> DeploymentStateRow {
        let key_id=crate::keyhub::key_fingerprint(key);
        store.get_deployment_states().unwrap().into_iter().find(|r| r.provider==provider &&
            r.model_id==model && r.key_id==key_id).unwrap()
    }
    fn queue(store: &ModelMetaStore, provider: &str, key: &str)
        -> tokio::sync::oneshot::Receiver<GatewayResult<usize>> {
        let guard = store.lock_auth_restore();
        guard.queue(provider,&crate::keyhub::key_fingerprint(key)).unwrap()
    }

    #[test]
    fn exact_auth_only_restore_preserves_mixed_other_and_legacy() {
        let store=ModelMetaStore::open(":memory:").unwrap();
        owned(&store,"p","pure","a");
        owned(&store,"p","pure2","a");
        owned(&store,"p","sibling","b");
        owned(&store,"other","samekey","a");
        owned(&store,"p","mixed","a");
        other(&store,"p","mixed","a","quota_exhausted",429,90);
        other(&store,"p","prior_shared","a","rate_limited",429,90);
        owned(&store,"p","prior_shared","a");
        other(&store,"p","legacy_unknown","a","auth_failed",401,86400);
        // A direct/untyped positive auth record has no ownership certificate.
        assert_eq!(queue(&store,"p","a").blocking_recv().unwrap().unwrap(),2);
        for model in ["pure","pure2"] {
            let r=row(&store,"p",model,"a");
            assert!(r.cooldown_until.is_none());
            assert_eq!(r.error_count,1); assert_eq!(r.last_error_category.as_deref(),Some("auth_failed"));
        }
        for model in ["mixed","prior_shared","legacy_unknown"] {
            assert!(row(&store,"p",model,"a").cooldown_until.is_some(),"{model}");
        }
        assert!(row(&store,"p","sibling","b").cooldown_until.is_some());
        assert!(row(&store,"other","samekey","a").cooldown_until.is_some());
        // Repeated explicit restore is idempotent.
        assert_eq!(queue(&store,"p","a").blocking_recv().unwrap().unwrap(),0);
    }

    #[test]
    fn ordered_auth_restore_does_not_erase_a_later_failure() {
        let dir=tempfile::tempdir().unwrap();
        let mut store=ModelMetaStore::open(dir.path().join("state.db")).unwrap();
        store.enable_telemetry_batching().unwrap();
        owned(&store,"p","m","a");
        owned(&store,"p","m2","a");
        // The first observation and restore are already in the FIFO, but need
        // not yet have committed when the second observation arrives.
        let receipt=queue(&store,"p","a");
        owned(&store,"p","m","a");
        assert_eq!(receipt.blocking_recv().unwrap().unwrap(),2);
        store.flush_telemetry().unwrap();
        let later=row(&store,"p","m","a");
        assert_eq!(later.error_count,2);
        assert!(later.cooldown_until.is_some());
        assert!(row(&store,"p","m2","a").cooldown_until.is_none());
        store.refresh_routing_history(7).unwrap();
        let snapshot=store.routing_history().unwrap();
        let k=crate::keyhub::key_fingerprint("a");
        assert!(snapshot.deployments.get(&("p".into(),"m".into(),k.clone())).unwrap().cooldown_until.is_some());
        assert!(snapshot.deployments.get(&("p".into(),"m2".into(),k)).unwrap().cooldown_until.is_none());
        // A fresh store session cannot prove the old process had no missing
        // observations. Preserve its active gate, even after a new auth event.
        drop(store);
        let reopened=ModelMetaStore::open(dir.path().join("state.db")).unwrap();
        assert_eq!(queue(&reopened,"p","a").blocking_recv().unwrap().unwrap(),0);
        assert!(row(&reopened,"p","m","a").cooldown_until.is_some());
        owned(&reopened,"p","m","a");
        assert_eq!(queue(&reopened,"p","a").blocking_recv().unwrap().unwrap(),0);
        owned(&reopened,"p","fresh_in_new_session","a");
        assert_eq!(queue(&reopened,"p","a").blocking_recv().unwrap().unwrap(),1);
        assert!(row(&reopened,"p","m","a").cooldown_until.is_some());
        assert!(row(&reopened,"p","fresh_in_new_session","a").cooldown_until.is_none());
    }

    #[test]
    fn downgrade_like_untyped_later_attempt_defeats_ownership_certificate() {
        let store=ModelMetaStore::open(":memory:").unwrap();
        owned(&store,"p","m","a");
        // Simulate the old writer: new raw non-auth expiry is shorter than the
        // aggregate auth gate, so the combined expiry/marker do not change.
        let key=crate::keyhub::key_fingerprint("a");
        {
            let db=store.db.lock();
            db.execute("INSERT INTO request_attempts(request_id,attempt_index,provider,model_id,key_id,
                success,error_category,http_status,cooldown_seconds,fallback,created_at)
                VALUES ('old',1,'p','m',?1,0,'rate_limited',429,90,0,?2)",
                params![key,unix_timestamp()]).unwrap();
        }
        assert_eq!(queue(&store,"p","a").blocking_recv().unwrap().unwrap(),0);
        // A later typed rejection cannot silently launder this mixed gate.
        owned(&store,"p","m","a");
        assert_eq!(queue(&store,"p","a").blocking_recv().unwrap().unwrap(),0);
        assert!(row(&store,"p","m","a").cooldown_until.is_some());
    }
}
