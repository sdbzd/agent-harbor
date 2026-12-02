//! 错误归类与分布（原分节「Error category tracking」；2026-11-23 拆分）
use rusqlite::params;
use crate::error::GatewayResult;
use super::*;

impl ModelMetaStore {
    // ─── Error category tracking ───────────────────────────────────────

    /// Classify an error message into a category for tracking.
    pub fn classify_error(error_msg: &str, http_status: u16) -> &'static str {
        let lower = error_msg.to_ascii_lowercase();
        if http_status == 429 {
            "rate_limit"
        } else if http_status == 401 || http_status == 403 {
            "auth"
        } else if http_status == 404
            || lower.contains("not a valid model id")
            || lower.contains("invalid model id")
            || lower.contains("unknown model")
            || lower.contains("no such model")
            || lower.contains("model_not_found")
        {
            "not_found"
        } else if lower.contains("timeout") || lower.contains("time out") || http_status == 504 {
            "timeout"
        } else if http_status >= 500 {
            "upstream"
        } else {
            "other"
        }
    }

    /// Record a failed request with its error category.
    pub fn record_model_error(
        &self,
        provider: &str,
        model_id: &str,
        category: &str,
    ) -> GatewayResult<()> {
        let (provider, model_id, category) = (provider.to_owned(), model_id.to_owned(), category.to_owned());
        let at = chrono::Local::now();
        self.submit_telemetry(move |store| store.write_model_error(&provider, &model_id, &category, &at))
    }

    fn write_model_error(
        &self, provider: &str, model_id: &str, category: &str, at: &chrono::DateTime<chrono::Local>,
    ) -> GatewayResult<()> {
        let now = at.timestamp();
        let date = at.format("%Y-%m-%d").to_string();
        let db = self.request_write_lock()?;
        let mut stmt = db.prepare_cached(
            "INSERT INTO model_errors (provider, model_id, date, category, count, last_error_at)
             VALUES (?1, ?2, ?3, ?4, 1, ?5)
             ON CONFLICT(provider, model_id, date, category) DO UPDATE SET
                count = count + 1,
                last_error_at = ?5",
        )?;
        stmt.execute(params![provider, model_id, date, category, now])?;
        Ok(())
    }

    /// Get error distribution for a provider+model (last N days).
    pub fn get_model_error_distribution(
        &self,
        provider: &str,
        model_id: &str,
        days: i64,
    ) -> GatewayResult<Vec<ErrorDistRow>> {
        let cutoff = chrono::Local::now()
            .checked_sub_signed(chrono::Duration::days(days))
            .unwrap_or_default()
            .format("%Y-%m-%d")
            .to_string();

        let db = self.report_db.lock();
        let mut stmt = db.prepare_cached(
            "SELECT category, SUM(count) as total, MAX(last_error_at) as last_at
             FROM model_errors
             WHERE provider = ?1 AND model_id = ?2 AND date >= ?3
             GROUP BY category
             ORDER BY total DESC",
        )?;

        let rows = stmt.query_map(params![provider, model_id, cutoff], |row| {
            Ok(ErrorDistRow {
                category: row.get(0)?,
                total: row.get(1)?,
                last_error_at: row.get(2)?,
            })
        })?;

        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }

    /// Get error summary across all models (last N days).
    pub fn get_error_summary(&self, days: i64) -> GatewayResult<Vec<ErrorSummaryRow>> {
        let cutoff = chrono::Local::now()
            .checked_sub_signed(chrono::Duration::days(days))
            .unwrap_or_default()
            .format("%Y-%m-%d")
            .to_string();

        let db = self.report_db.lock();
        let mut stmt = db.prepare_cached(
            "SELECT provider, model_id, category, SUM(count) as total
             FROM model_errors
             WHERE date >= ?1
             GROUP BY provider, model_id, category
             ORDER BY total DESC
             LIMIT 50",
        )?;

        let rows = stmt.query_map(params![cutoff], |row| {
            Ok(ErrorSummaryRow {
                provider: row.get(0)?,
                model_id: row.get(1)?,
                category: row.get(2)?,
                total: row.get(3)?,
            })
        })?;

        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }
}
