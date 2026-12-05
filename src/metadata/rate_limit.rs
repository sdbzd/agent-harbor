//! 429 速率限制学习（原分节「Rate limit learning」；2026-11-23 拆分）
use rusqlite::params;
use crate::error::GatewayResult;
use super::*;

impl ModelMetaStore {
    // ─── Rate limit learning ──────────────────────────────────────────

    /// Record a learned rate limit.
    pub fn learn_rate_limit(
        &self,
        provider: &str,
        model_id: &str,
        limit_type: &str,
        limit_value: i64,
    ) -> GatewayResult<()> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;

        let db = self.db.lock();
        let mut stmt = db.prepare_cached(
            "INSERT INTO rate_limit_learned (provider, model_id, limit_type, limit_value, learned_at, source)
             VALUES (?1, ?2, ?3, ?4, ?5, 'error_429')",
        )?;
        stmt.execute(params![provider, model_id, limit_type, limit_value, now])?;

        // Also upsert the rate limit into model_meta
        let limit_col = match limit_type {
            "rpm" => "rpm_limit",
            "rpd" => "rpd_limit",
            "tpm" => "tpm_limit",
            "tpd" => "tpd_limit",
            _ => return Ok(()),
        };

        let update_sql = format!(
            "UPDATE model_meta SET {limit_col} = ?1, last_updated_at = ?2
             WHERE provider = ?3 AND model_id = ?4
               AND ({limit_col} IS NULL OR {limit_col} > ?1)"
        );
        db.execute(&update_sql, params![limit_value, now, provider, model_id])?;

        Ok(())
    }

    /// Count learned rate-limit observations.
    pub fn learned_rate_limit_count(&self) -> GatewayResult<i64> {
        let db = self.report_read_lock();
        Ok(db
            .query_row("SELECT COUNT(*) FROM rate_limit_learned", [], |row| {
                row.get(0)
            })
            .unwrap_or(0))
    }
}
