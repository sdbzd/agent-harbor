//! 同步状态/请求尝试账本（原分节「Sync tracking」；2026-11-23 拆分）
use rusqlite::params;
use crate::error::GatewayResult;
use super::*;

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
        let now = unix_timestamp();
        let success_int = if success { 1 } else { 0 };
        let fallback_int = if fallback { 1 } else { 0 };
        let error_category = if success { None } else { Some(error_category.to_owned()) };
        let cooldown_until = cooldown_seconds
            .filter(|seconds| *seconds > 0)
            .map(|seconds| now + seconds);
        let http_status = http_status.map(i64::from);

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
                    updated_at = ?4",
                params![provider, model_id, key_id, now],
            )?;
        } else {
            db.execute(
                "INSERT INTO deployment_state (
                    provider, model_id, key_id, success_count, error_count,
                    consecutive_failures, last_success_at, last_error_at,
                    last_error_category, last_http_status, cooldown_until, updated_at
                 )
                 VALUES (?1, ?2, ?3, 0, 1, 1, NULL, ?4, ?5, ?6, ?7, ?4)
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
                    updated_at = ?4",
                params![
                    provider,
                    model_id,
                    key_id,
                    now,
                    error_category,
                    http_status,
                    cooldown_until,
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
