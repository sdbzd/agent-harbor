//! 模型目录 CRUD（原分节「CRUD: model_meta」；2026-11-23 拆分）
use rusqlite::params;
use crate::error::GatewayResult;
use super::*;

impl ModelMetaStore {
    /// Check only pricing for the actual provider and model about to receive an inference request.
    pub(crate) fn model_has_positive_price(&self, provider: &str, model: &str) -> GatewayResult<bool> {
        let db = self.routing_read_lock()?;
        let mut stmt = db.prepare_cached(
            "SELECT EXISTS(SELECT 1 FROM model_meta WHERE provider = ?1 AND model_id = ?2
              AND (pricing_prompt > 0 OR pricing_completion > 0))",
        )?;
        Ok(stmt.query_row(params![provider, model], |row| row.get(0))?)
    }

    pub(crate) fn positive_price_models(&self) -> GatewayResult<std::collections::HashSet<(String, String)>> {
        let db = self.routing_read_lock()?;
        let mut stmt = db.prepare_cached(
            "SELECT provider, model_id FROM model_meta WHERE pricing_prompt > 0 OR pricing_completion > 0",
        )?;
        let rows = stmt.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    // ─── CRUD: model_meta ────────────────────────────────────────────

    /// Upsert model metadata from any learning source.
    #[allow(clippy::too_many_arguments)]
    pub fn upsert_model(
        &self,
        provider: &str,
        model_id: &str,
        display_name: Option<&str>,
        context_window: Option<i64>,
        max_completion_tokens: Option<i64>,
        supports_vision: Option<bool>,
        supports_tools: Option<bool>,
        supports_reasoning: Option<bool>,
        pricing_prompt: Option<f64>,
        pricing_completion: Option<f64>,
        architecture_modality: Option<&str>,
        rpm_limit: Option<i64>,
        rpd_limit: Option<i64>,
        tpm_limit: Option<i64>,
        tpd_limit: Option<i64>,
        source: &str,
    ) -> GatewayResult<()> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;

        let db = self.db.lock();
        let mut stmt = db.prepare_cached(
            "INSERT INTO model_meta (provider, model_id, display_name, context_window,
                max_completion_tokens, supports_vision, supports_tools, supports_reasoning,
                pricing_prompt, pricing_completion, architecture_modality,
                rpm_limit, rpd_limit, tpm_limit, tpd_limit,
                first_seen_at, last_updated_at, update_count, source)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11,
                    ?12, ?13, ?14, ?15,
                    ?16, ?16, 1, ?17)
            ON CONFLICT(provider, model_id) DO UPDATE SET
                display_name        = COALESCE(?3,  display_name),
                context_window      = COALESCE(?4,  context_window),
                max_completion_tokens = COALESCE(?5, max_completion_tokens),
                supports_vision     = COALESCE(?6,  supports_vision),
                supports_tools      = COALESCE(?7,  supports_tools),
                supports_reasoning  = COALESCE(?8,  supports_reasoning),
                pricing_prompt      = COALESCE(?9,  pricing_prompt),
                pricing_completion  = COALESCE(?10, pricing_completion),
                architecture_modality = COALESCE(?11, architecture_modality),
                rpm_limit           = COALESCE(?12, rpm_limit),
                rpd_limit           = COALESCE(?13, rpd_limit),
                tpm_limit           = COALESCE(?14, tpm_limit),
                tpd_limit           = COALESCE(?15, tpd_limit),
                last_updated_at     = ?16,
                update_count        = update_count + 1,
                source              = ?17",
        )?;

        stmt.execute(params![
            provider,
            model_id,
            display_name,
            context_window,
            max_completion_tokens,
            supports_vision.map(|v| v as i32),
            supports_tools.map(|v| v as i32),
            supports_reasoning.map(|v| v as i32),
            pricing_prompt,
            pricing_completion,
            architecture_modality,
            rpm_limit,
            rpd_limit,
            tpm_limit,
            tpd_limit,
            now,
            source,
        ])?;

        Ok(())
    }

    /// Query all known models with optional provider filter.
    pub fn list_models(&self, provider_filter: Option<&str>) -> GatewayResult<Vec<ModelMetaRow>> {
        let db = self.report_db.lock();
        let mut sql = String::from(
            "SELECT id, provider, model_id, display_name, context_window,
                    max_completion_tokens, supports_vision, supports_tools, supports_reasoning,
                    pricing_prompt, pricing_completion, architecture_modality,
                    rpm_limit, rpd_limit, tpm_limit, tpd_limit,
                    first_seen_at, last_updated_at, update_count, source
             FROM model_meta",
        );
        let params: Vec<Box<dyn rusqlite::types::ToSql>>;
        if let Some(filter) = provider_filter {
            sql.push_str(" WHERE provider = ?1");
            params = vec![Box::new(filter.to_string())];
        } else {
            params = vec![];
        }
        sql.push_str(" ORDER BY provider, model_id");

        let mut stmt = db.prepare(&sql)?;
        let rows = stmt.query_map(
            rusqlite::params_from_iter(params.iter().map(|p| p.as_ref())),
            |row| {
                Ok(ModelMetaRow {
                    id: row.get(0)?,
                    provider: row.get(1)?,
                    model_id: row.get(2)?,
                    display_name: row.get(3)?,
                    context_window: row.get(4)?,
                    max_completion_tokens: row.get(5)?,
                    supports_vision: row.get::<_, Option<i32>>(6)?.map(|v| v != 0),
                    supports_tools: row.get::<_, Option<i32>>(7)?.map(|v| v != 0),
                    supports_reasoning: row.get::<_, Option<i32>>(8)?.map(|v| v != 0),
                    pricing_prompt: row.get(9)?,
                    pricing_completion: row.get(10)?,
                    architecture_modality: row.get(11)?,
                    rpm_limit: row.get(12)?,
                    rpd_limit: row.get(13)?,
                    tpm_limit: row.get(14)?,
                    tpd_limit: row.get(15)?,
                    first_seen_at: row.get(16)?,
                    last_updated_at: row.get(17)?,
                    update_count: row.get(18)?,
                    source: row.get(19)?,
                })
            },
        )?;

        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }

    /// Get metadata for a specific provider+model.
    pub fn get_model(&self, provider: &str, model_id: &str) -> GatewayResult<Option<ModelMetaRow>> {
        let db = self.report_db.lock();
        let mut stmt = db.prepare_cached(
            "SELECT id, provider, model_id, display_name, context_window,
                    max_completion_tokens, supports_vision, supports_tools, supports_reasoning,
                    pricing_prompt, pricing_completion, architecture_modality,
                    rpm_limit, rpd_limit, tpm_limit, tpd_limit,
                    first_seen_at, last_updated_at, update_count, source
             FROM model_meta WHERE provider = ?1 AND model_id = ?2",
        )?;

        let mut rows = stmt.query_map(params![provider, model_id], |row| {
            Ok(ModelMetaRow {
                id: row.get(0)?,
                provider: row.get(1)?,
                model_id: row.get(2)?,
                display_name: row.get(3)?,
                context_window: row.get(4)?,
                max_completion_tokens: row.get(5)?,
                supports_vision: row.get::<_, Option<i32>>(6)?.map(|v| v != 0),
                supports_tools: row.get::<_, Option<i32>>(7)?.map(|v| v != 0),
                supports_reasoning: row.get::<_, Option<i32>>(8)?.map(|v| v != 0),
                pricing_prompt: row.get(9)?,
                pricing_completion: row.get(10)?,
                architecture_modality: row.get(11)?,
                rpm_limit: row.get(12)?,
                rpd_limit: row.get(13)?,
                tpm_limit: row.get(14)?,
                tpd_limit: row.get(15)?,
                first_seen_at: row.get(16)?,
                last_updated_at: row.get(17)?,
                update_count: row.get(18)?,
                source: row.get(19)?,
            })
        })?;

        match rows.next() {
            Some(row) => Ok(Some(row?)),
            None => Ok(None),
        }
    }

    /// Try to get model metadata without waiting for long-running sync/write work.
    ///
    /// Adaptive routing uses this on the request path. Missing metadata is safer
    /// than letting a SQLite sync lock decide request latency.
    pub fn try_get_model(
        &self,
        provider: &str,
        model_id: &str,
    ) -> GatewayResult<Option<ModelMetaRow>> {
        let Some(db) = self.routing_db.try_lock() else {
            return Ok(None);
        };
        let mut stmt = db.prepare_cached(
            "SELECT id, provider, model_id, display_name, context_window,
                    max_completion_tokens, supports_vision, supports_tools, supports_reasoning,
                    pricing_prompt, pricing_completion, architecture_modality,
                    rpm_limit, rpd_limit, tpm_limit, tpd_limit,
                    first_seen_at, last_updated_at, update_count, source
             FROM model_meta WHERE provider = ?1 AND model_id = ?2",
        )?;

        let mut rows = stmt.query_map(params![provider, model_id], |row| {
            Ok(ModelMetaRow {
                id: row.get(0)?,
                provider: row.get(1)?,
                model_id: row.get(2)?,
                display_name: row.get(3)?,
                context_window: row.get(4)?,
                max_completion_tokens: row.get(5)?,
                supports_vision: row.get::<_, Option<i32>>(6)?.map(|v| v != 0),
                supports_tools: row.get::<_, Option<i32>>(7)?.map(|v| v != 0),
                supports_reasoning: row.get::<_, Option<i32>>(8)?.map(|v| v != 0),
                pricing_prompt: row.get(9)?,
                pricing_completion: row.get(10)?,
                architecture_modality: row.get(11)?,
                rpm_limit: row.get(12)?,
                rpd_limit: row.get(13)?,
                tpm_limit: row.get(14)?,
                tpd_limit: row.get(15)?,
                first_seen_at: row.get(16)?,
                last_updated_at: row.get(17)?,
                update_count: row.get(18)?,
                source: row.get(19)?,
            })
        })?;

        match rows.next() {
            Some(row) => Ok(Some(row?)),
            None => Ok(None),
        }
    }

    /// Return successful request count for a provider/model without blocking on
    /// a long metadata write. Used on the adaptive hot path to avoid routing to
    /// catalog-only models that have never produced a successful response.
    pub fn try_model_success_count(&self, provider: &str, model_id: &str) -> GatewayResult<i64> {
        let Some(db) = self.routing_db.try_lock() else {
            return Ok(0);
        };
        let successes = db
            .query_row(
                "SELECT COALESCE(SUM(success_count), 0)
                 FROM model_usage
                 WHERE provider = ?1 AND model_id = ?2",
                params![provider, model_id],
                |row| row.get::<_, i64>(0),
            )
            .unwrap_or(0);
        Ok(successes)
    }
}
