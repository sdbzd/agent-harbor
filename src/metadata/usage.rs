//! 用量/任务统计/能力观测（原分节「Usage tracking」；2026-11-23 拆分）
use rusqlite::params;
use crate::error::GatewayResult;
use super::*;

/// Provenance of each counter; an explicitly reported zero is still reported.
#[derive(Clone, Copy, Debug)]
pub struct TokenSources {
    pub prompt_reported: bool,
    pub completion_reported: bool,
}

impl From<bool> for TokenSources {
    fn from(reported: bool) -> Self {
        Self { prompt_reported: reported, completion_reported: reported }
    }
}

// Derive all keys from one instant before enqueuing a telemetry write.
fn usage_bucket_keys(at: chrono::DateTime<chrono::FixedOffset>) -> (i64, String, String) {
    let date = at.format("%Y-%m-%d").to_string();
    let hour = format!("{date} {}", at.format("%H:00:00"));
    (at.timestamp(), date, hour)
}

/// Positive usage-report windows are calendar days, including the gateway's
/// current local day. Do not subtract elapsed 24-hour durations across DST.
fn usage_calendar_start(today: chrono::NaiveDate, days: u64) -> chrono::NaiveDate {
    today.checked_sub_days(chrono::Days::new(days.saturating_sub(1)))
        .unwrap_or(chrono::NaiveDate::MIN)
}

impl ModelMetaStore {
    // ─── Usage tracking ──────────────────────────────────────────────

    /// Record a request attempt for a model.
    ///
    /// `latency_ms` 是本次请求的耗时（毫秒）。`get_model_performance_summary`
    /// 改读 `model_usage` 后，speed 就靠它算；传 0 表示「没测到」，评分引擎会
    /// 走 `speed_neutral`，不会误判成 0 分。
    pub fn record_usage(
        &self,
        provider: &str,
        model_id: &str,
        success: bool,
        prompt_tokens: Option<i64>,
        completion_tokens: Option<i64>,
        token_sources: impl Into<TokenSources>,
        latency_ms: i64,
    ) -> GatewayResult<()> {
        self.record_usage_with_speed_exclusion(provider, model_id, success, prompt_tokens,
            completion_tokens, token_sources, latency_ms, false)
    }

    /// Only the newly observed completion usage of an unmeasured failed
    /// stream is excluded from legacy throughput. Its quota/usage counters
    /// and failure request count are still recorded normally.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn record_usage_with_speed_exclusion(
        &self,
        provider: &str,
        model_id: &str,
        success: bool,
        prompt_tokens: Option<i64>,
        completion_tokens: Option<i64>,
        token_sources: impl Into<TokenSources>,
        latency_ms: i64,
        exclude_unmeasured_failure_completion: bool,
    ) -> GatewayResult<()> {
        let (now, date, hour) = usage_bucket_keys(chrono::Local::now().fixed_offset());
        let prompt_tokens = prompt_tokens.unwrap_or(0).max(0);
        let completion_tokens = completion_tokens.unwrap_or(0).max(0);
        let TokenSources { prompt_reported, completion_reported } = token_sources.into();
        let token_reported = i64::from(prompt_reported && completion_reported);
        let reported_prompt_tokens = if prompt_reported { prompt_tokens } else { 0 };
        let reported_completion_tokens = if completion_reported { completion_tokens } else { 0 };
        let estimated_prompt_tokens = if prompt_reported { 0 } else { prompt_tokens };
        let estimated_completion_tokens = if completion_reported { 0 } else { completion_tokens };
        let success_inc = if success { 1 } else { 0 };
        let error_inc = if success { 0 } else { 1 };
        let unmeasured_failure_completion_tokens =
            if exclude_unmeasured_failure_completion && !success && latency_ms == 0 && completion_reported {
                completion_tokens
            } else { 0 };

        let provider = provider.to_owned();
        let model_id = model_id.to_owned();
        self.write_telemetry(move |db| {
        {
        let mut stmt = db.prepare_cached(
            "INSERT INTO model_usage (provider, model_id, date, request_count, prompt_tokens,
                completion_tokens, reported_prompt_tokens, reported_completion_tokens,
                estimated_prompt_tokens, estimated_completion_tokens,
                token_reported_requests, success_count, error_count, last_used_at,
                total_latency_ms, unmeasured_failure_completion_tokens)
            VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)
            ON CONFLICT(provider, model_id, date) DO UPDATE SET
                request_count     = request_count + 1,
                prompt_tokens     = prompt_tokens + COALESCE(?4, 0),
                completion_tokens = completion_tokens + COALESCE(?5, 0),
                reported_prompt_tokens = reported_prompt_tokens + ?6,
                reported_completion_tokens = reported_completion_tokens + ?7,
                estimated_prompt_tokens = estimated_prompt_tokens + ?8,
                estimated_completion_tokens = estimated_completion_tokens + ?9,
                token_reported_requests = token_reported_requests + ?10,
                success_count     = success_count + ?11,
                error_count       = error_count + ?12,
                last_used_at      = ?13,
                total_latency_ms  = total_latency_ms + ?14,
                unmeasured_failure_completion_tokens = unmeasured_failure_completion_tokens + ?15",
        )?;

        stmt.execute(params![
            provider,
            model_id,
            date,
            prompt_tokens,
            completion_tokens,
            reported_prompt_tokens,
            reported_completion_tokens,
            estimated_prompt_tokens,
            estimated_completion_tokens,
            token_reported,
            success_inc,
            error_inc,
            now,
            latency_ms,
            unmeasured_failure_completion_tokens,
        ])?;

        let mut stmt = db.prepare_cached(
            "INSERT INTO model_usage_hourly (provider, model_id, hour, request_count, prompt_tokens,
                completion_tokens, reported_prompt_tokens, reported_completion_tokens,
                estimated_prompt_tokens, estimated_completion_tokens,
                token_reported_requests, success_count, error_count, last_used_at,
                total_latency_ms)
            VALUES (?1, ?2, ?3, 1, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14)
            ON CONFLICT(provider, model_id, hour) DO UPDATE SET
                request_count     = request_count + 1,
                prompt_tokens     = prompt_tokens + ?4,
                completion_tokens = completion_tokens + ?5,
                reported_prompt_tokens = reported_prompt_tokens + ?6,
                reported_completion_tokens = reported_completion_tokens + ?7,
                estimated_prompt_tokens = estimated_prompt_tokens + ?8,
                estimated_completion_tokens = estimated_completion_tokens + ?9,
                token_reported_requests = token_reported_requests + ?10,
                success_count     = success_count + ?11,
                error_count       = error_count + ?12,
                last_used_at      = ?13,
                total_latency_ms  = total_latency_ms + ?14",
        )?;
        stmt.execute(params![
            provider,
            model_id,
            hour,
            prompt_tokens,
            completion_tokens,
            reported_prompt_tokens,
            reported_completion_tokens,
            estimated_prompt_tokens,
            estimated_completion_tokens,
            token_reported,
            success_inc,
            error_inc,
            now,
            latency_ms,
        ])?;

        let mut stmt = db.prepare_cached(
            "INSERT INTO usage_lifetime (id, request_count, prompt_tokens, completion_tokens,
                reported_prompt_tokens, reported_completion_tokens,
                estimated_prompt_tokens, estimated_completion_tokens,
                token_reported_requests, success_count, error_count, first_used_at, last_used_at)
             VALUES (1, 1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?10)
             ON CONFLICT(id) DO UPDATE SET
                request_count = request_count + 1,
                prompt_tokens = prompt_tokens + ?1,
                completion_tokens = completion_tokens + ?2,
                reported_prompt_tokens = reported_prompt_tokens + ?3,
                reported_completion_tokens = reported_completion_tokens + ?4,
                estimated_prompt_tokens = estimated_prompt_tokens + ?5,
                estimated_completion_tokens = estimated_completion_tokens + ?6,
                token_reported_requests = token_reported_requests + ?7,
                success_count = success_count + ?8,
                error_count = error_count + ?9,
                first_used_at = COALESCE(first_used_at, ?10),
                last_used_at = ?10",
        )?;
        stmt.execute(params![
            prompt_tokens,
            completion_tokens,
            reported_prompt_tokens,
            reported_completion_tokens,
            estimated_prompt_tokens,
            estimated_completion_tokens,
            token_reported,
            success_inc,
            error_inc,
            now,
        ])?;

        }
        Ok(())
        })
    }

    /// A1（2026-11-16）：流末补记 token（reported 或估算），不新增请求计数。
    ///
    /// /auto 自适应流的成功请求在首 chunk 提交点已 `record_usage`（请求计数 +
    /// 延迟），token 数要等流体结束才知道；本方法只对当日/当小时/终身三张
    /// 表做 token 列的累加 UPDATE，不碰 requests/latency/成败计数，避免双记。
    /// 行不存在时静默跳过（说明提交点没落账，token 补记无从依附）。
    pub fn update_usage_tokens(
        &self,
        provider: &str,
        model_id: &str,
        prompt_tokens: Option<i64>,
        completion_tokens: Option<i64>,
        tokens_reported: bool,
    ) {
        let (_, date, hour) = usage_bucket_keys(chrono::Local::now().fixed_offset());
        let prompt = prompt_tokens.unwrap_or(0).max(0);
        let completion = completion_tokens.unwrap_or(0).max(0);
        if prompt == 0 && completion == 0 {
            return;
        }
        let token_reported = if tokens_reported { 1 } else { 0 };
        let reported_prompt = if tokens_reported { prompt } else { 0 };
        let reported_completion = if tokens_reported { completion } else { 0 };
        let estimated_prompt = if tokens_reported { 0 } else { prompt };
        let estimated_completion = if tokens_reported { 0 } else { completion };

        let provider_owned = provider.to_owned();
        let model_owned = model_id.to_owned();
        let result = self.write_telemetry(move |db| {
        let provider = provider_owned.as_str();
        let model_id = model_owned.as_str();
        {

        // daily + hourly：SET 用 ?1..?7 累加列，WHERE 用 ?8=provider ?9=model_id ?10=date/hour
        // → 需绑 10 参。
        let apply_full = |sql: &str, where_val: &str| -> GatewayResult<()> {
            db.prepare_cached(sql)?.execute(params![
                prompt,
                completion,
                reported_prompt,
                reported_completion,
                estimated_prompt,
                estimated_completion,
                token_reported,
                provider,
                model_id,
                where_val,
            ])?;
            Ok(())
        };
        for (sql, where_val) in [
            (
                "UPDATE model_usage SET
                    prompt_tokens = prompt_tokens + ?1,
                    completion_tokens = completion_tokens + ?2,
                    reported_prompt_tokens = reported_prompt_tokens + ?3,
                    reported_completion_tokens = reported_completion_tokens + ?4,
                    estimated_prompt_tokens = estimated_prompt_tokens + ?5,
                    estimated_completion_tokens = estimated_completion_tokens + ?6,
                    token_reported_requests = token_reported_requests + ?7
                 WHERE provider = ?8 AND model_id = ?9 AND date = ?10",
                date.clone(),
            ),
            (
                "UPDATE model_usage_hourly SET
                    prompt_tokens = prompt_tokens + ?1,
                    completion_tokens = completion_tokens + ?2,
                    reported_prompt_tokens = reported_prompt_tokens + ?3,
                    reported_completion_tokens = reported_completion_tokens + ?4,
                    estimated_prompt_tokens = estimated_prompt_tokens + ?5,
                    estimated_completion_tokens = estimated_completion_tokens + ?6,
                    token_reported_requests = token_reported_requests + ?7
                 WHERE provider = ?8 AND model_id = ?9 AND hour = ?10",
                hour,
            ),
        ] {
            apply_full(sql, &where_val)?;
        }

        // lifetime 表：WHERE id = 1 固定，只消费 ?1..?7 → 仅 7 参。
        // 不能复用上面 10 参的 apply_full（多绑 3 个会报 "Got 10, needed 7"，
        // 导致 usage_lifetime 永不累加 → P0-1 根因：state.db 直读少记约 22% token）。
        // 本函数返回 ()（内部 warn 不向上传播），故用 if-let 承接 prepare 的 Result，
        // 不能在外层直接 `?`。
        let mut lifetime_stmt = db.prepare_cached(
            "UPDATE usage_lifetime SET
                prompt_tokens = prompt_tokens + ?1,
                completion_tokens = completion_tokens + ?2,
                reported_prompt_tokens = reported_prompt_tokens + ?3,
                reported_completion_tokens = reported_completion_tokens + ?4,
                estimated_prompt_tokens = estimated_prompt_tokens + ?5,
                estimated_completion_tokens = estimated_completion_tokens + ?6,
                token_reported_requests = token_reported_requests + ?7
             WHERE id = 1",
        )?;
        lifetime_stmt.execute(params![
                prompt,
                completion,
                reported_prompt,
                reported_completion,
                estimated_prompt,
                estimated_completion,
                token_reported,
            ])?;
        }
        Ok(())
        });
        if let Err(e) = result {
            tracing::warn!(provider, model_id, error = %e, stage = "sqlite_write_failed", "Atomic late usage update failed");
        }
    }

    /// Get usage stats for the dashboard.
    ///
    /// A positive `days` is N gateway-local calendar dates, including today;
    /// `days <= 0` returns all known history.
    pub fn get_usage_summary(&self, days: i64) -> GatewayResult<Vec<UsageSummaryRow>> {
        self.get_usage_summary_on(days, chrono::Local::now().date_naive())
    }

    pub(crate) fn get_usage_summary_on(
        &self, days: i64, today: chrono::NaiveDate,
    ) -> GatewayResult<Vec<UsageSummaryRow>> {
        let db = self.report_read_lock();
        let sql = if days > 0 {
            "SELECT provider, model_id,
                    SUM(request_count) as total_requests,
                    SUM(prompt_tokens) as total_prompt,
                    SUM(completion_tokens) as total_completion,
                    SUM(success_count) as total_success,
                    SUM(error_count) as total_errors,
                    SUM(token_reported_requests) as token_reported_requests,
                    SUM(reported_prompt_tokens) as reported_prompt,
                    SUM(reported_completion_tokens) as reported_completion,
                    SUM(estimated_prompt_tokens) as estimated_prompt,
                    SUM(estimated_completion_tokens) as estimated_completion,
                    MAX(last_used_at) as last_used
             FROM model_usage
             WHERE date BETWEEN ?1 AND ?2
             GROUP BY provider, model_id
             ORDER BY total_requests DESC"
        } else {
            "SELECT provider, model_id,
                    SUM(request_count) as total_requests,
                    SUM(prompt_tokens) as total_prompt,
                    SUM(completion_tokens) as total_completion,
                    SUM(success_count) as total_success,
                    SUM(error_count) as total_errors,
                    SUM(token_reported_requests) as token_reported_requests,
                    SUM(reported_prompt_tokens) as reported_prompt,
                    SUM(reported_completion_tokens) as reported_completion,
                    SUM(estimated_prompt_tokens) as estimated_prompt,
                    SUM(estimated_completion_tokens) as estimated_completion,
                    MAX(last_used_at) as last_used
             FROM model_usage
             GROUP BY provider, model_id
             ORDER BY total_requests DESC"
        };
        let mut stmt = db.prepare_cached(sql)?;

        let map_row = |row: &rusqlite::Row<'_>| {
            Ok(UsageSummaryRow {
                provider: row.get(0)?,
                model_id: row.get(1)?,
                total_requests: row.get(2)?,
                total_prompt_tokens: row.get(3)?,
                total_completion_tokens: row.get(4)?,
                total_success: row.get(5)?,
                total_errors: row.get(6)?,
                token_reported_requests: row.get(7)?,
                reported_prompt_tokens: row.get(8)?,
                reported_completion_tokens: row.get(9)?,
                estimated_prompt_tokens: row.get(10)?,
                estimated_completion_tokens: row.get(11)?,
                last_used_at: row.get(12)?,
            })
        };

        let mut result = Vec::new();
        if days > 0 {
            let from = usage_calendar_start(today, days as u64).format("%Y-%m-%d").to_string();
            let to = today.format("%Y-%m-%d").to_string();
            let rows = stmt.query_map(params![from, to], map_row)?;
            for row in rows {
                result.push(row?);
            }
        } else {
            let rows = stmt.query_map([], map_row)?;
            for row in rows {
                result.push(row?);
            }
        }

        Ok(result)
    }

    /// Get dense daily usage buckets for trend displays, including today's
    /// gateway-local calendar date. The existing 1..366 clamp is unchanged.
    pub fn get_usage_daily_summary(&self, days: i64) -> GatewayResult<Vec<UsageDailyRow>> {
        self.get_usage_daily_summary_on(days, chrono::Local::now().date_naive())
    }

    pub(crate) fn get_usage_daily_summary_on(
        &self, days: i64, today: chrono::NaiveDate,
    ) -> GatewayResult<Vec<UsageDailyRow>> {
        let days = days.clamp(1, 366) as u64;
        let start_date = usage_calendar_start(today, days);
        let from = start_date.format("%Y-%m-%d").to_string();
        let to = today.format("%Y-%m-%d").to_string();

        let db = self.report_read_lock();
        let mut stmt = db.prepare_cached(
            "SELECT date,
                    SUM(request_count) as total_requests,
                    SUM(prompt_tokens) as total_prompt,
                    SUM(completion_tokens) as total_completion,
                    SUM(success_count) as total_success,
                    SUM(error_count) as total_errors,
                    SUM(token_reported_requests) as token_reported_requests,
                    SUM(reported_prompt_tokens) as reported_prompt,
                    SUM(reported_completion_tokens) as reported_completion,
                    SUM(estimated_prompt_tokens) as estimated_prompt,
                    SUM(estimated_completion_tokens) as estimated_completion
             FROM model_usage
             WHERE date BETWEEN ?1 AND ?2
             GROUP BY date",
        )?;

        let rows = stmt.query_map(params![from, to], |row| {
            let total_requests = row.get::<_, i64>(1)?;
            let token_reported_requests = row.get::<_, i64>(6)?;
            Ok(UsageDailyRow {
                date: row.get(0)?,
                total_requests,
                total_prompt_tokens: row.get(2)?,
                total_completion_tokens: row.get(3)?,
                total_success: row.get(4)?,
                total_errors: row.get(5)?,
                token_reported_requests,
                reported_prompt_tokens: row.get(7)?,
                reported_completion_tokens: row.get(8)?,
                estimated_prompt_tokens: row.get(9)?,
                estimated_completion_tokens: row.get(10)?,
                token_reporting_coverage: coverage(token_reported_requests, total_requests),
            })
        })?;

        let mut by_date = std::collections::BTreeMap::new();
        for row in rows {
            let row = row?;
            by_date.insert(row.date.clone(), row);
        }

        let mut result = Vec::new();
        for offset in 0..days {
            let Some(day) = start_date.checked_add_days(chrono::Days::new(offset)) else {
                break;
            };
            if day > today {
                break;
            }
            let date = day.format("%Y-%m-%d").to_string();
            result.push(by_date.remove(&date).unwrap_or(UsageDailyRow {
                date,
                total_requests: 0,
                total_prompt_tokens: 0,
                total_completion_tokens: 0,
                total_success: 0,
                total_errors: 0,
                token_reported_requests: 0,
                reported_prompt_tokens: 0,
                reported_completion_tokens: 0,
                estimated_prompt_tokens: 0,
                estimated_completion_tokens: 0,
                token_reporting_coverage: None,
            }));
        }

        Ok(result)
    }

    /// Read daily totals and sparse provider/model detail from the same ledger snapshot.
    pub fn get_usage_daily_with_models(
        &self,
        days: i64,
    ) -> GatewayResult<(Vec<UsageDailyRow>, Vec<UsageModelDailyRow>)> {
        self.get_usage_daily_with_models_on(days, chrono::Local::now().date_naive())
    }

    fn get_usage_daily_with_models_on(
        &self,
        days: i64,
        today: chrono::NaiveDate,
    ) -> GatewayResult<(Vec<UsageDailyRow>, Vec<UsageModelDailyRow>)> {
        let days = days.clamp(1, 366) as u64;
        let start_date = usage_calendar_start(today, days);
        let mut daily = std::collections::BTreeMap::new();
        for offset in 0..days {
            let Some(day) = start_date.checked_add_days(chrono::Days::new(offset)) else {
                break;
            };
            if day > today {
                break;
            }
            let date = day.format("%Y-%m-%d").to_string();
            daily.insert(date.clone(), UsageDailyRow { date, ..UsageDailyRow::default() });
        }

        let from = start_date.format("%Y-%m-%d").to_string();
        let to = today.format("%Y-%m-%d").to_string();
        let models = {
            let db = self.report_read_lock();
            let mut stmt = db.prepare_cached(
                "SELECT date, provider, model_id, request_count, prompt_tokens, completion_tokens,
                        COALESCE(success_count, 0), COALESCE(error_count, 0),
                        COALESCE(token_reported_requests, 0), COALESCE(reported_prompt_tokens, 0),
                        COALESCE(reported_completion_tokens, 0), COALESCE(estimated_prompt_tokens, 0),
                        COALESCE(estimated_completion_tokens, 0)
                 FROM model_usage
                 WHERE date BETWEEN ?1 AND ?2
                 ORDER BY date, provider, model_id",
            )?;
            let rows = stmt.query_map(params![from, to], |row| {
                let total_requests = row.get::<_, i64>(3)?;
                let token_reported_requests = row.get::<_, i64>(8)?;
                Ok(UsageModelDailyRow {
                    provider: row.get(1)?,
                    model_id: row.get(2)?,
                    usage: UsageDailyRow {
                        date: row.get(0)?,
                        total_requests,
                        total_prompt_tokens: row.get(4)?,
                        total_completion_tokens: row.get(5)?,
                        total_success: row.get(6)?,
                        total_errors: row.get(7)?,
                        token_reported_requests,
                        reported_prompt_tokens: row.get(9)?,
                        reported_completion_tokens: row.get(10)?,
                        estimated_prompt_tokens: row.get(11)?,
                        estimated_completion_tokens: row.get(12)?,
                        token_reporting_coverage: coverage(token_reported_requests, total_requests),
                    },
                })
            })?;
            rows.collect::<rusqlite::Result<Vec<_>>>()?
        };

        for model in &models {
            let usage = &model.usage;
            if let Some(day) = daily.get_mut(&usage.date) {
                day.total_requests = day.total_requests.saturating_add(usage.total_requests);
                day.total_prompt_tokens = day.total_prompt_tokens.saturating_add(usage.total_prompt_tokens);
                day.total_completion_tokens = day.total_completion_tokens.saturating_add(usage.total_completion_tokens);
                day.total_success = day.total_success.saturating_add(usage.total_success);
                day.total_errors = day.total_errors.saturating_add(usage.total_errors);
                day.token_reported_requests = day.token_reported_requests.saturating_add(usage.token_reported_requests);
                day.reported_prompt_tokens = day.reported_prompt_tokens.saturating_add(usage.reported_prompt_tokens);
                day.reported_completion_tokens = day.reported_completion_tokens.saturating_add(usage.reported_completion_tokens);
                day.estimated_prompt_tokens = day.estimated_prompt_tokens.saturating_add(usage.estimated_prompt_tokens);
                day.estimated_completion_tokens = day.estimated_completion_tokens.saturating_add(usage.estimated_completion_tokens);
            }
        }
        for day in daily.values_mut() {
            day.token_reporting_coverage = coverage(day.token_reported_requests, day.total_requests);
        }
        Ok((daily.into_values().collect(), models))
    }

    /// Get dense hourly usage buckets for short-window trend displays.
    pub fn get_usage_hourly_summary(&self, hours: i64) -> GatewayResult<Vec<UsageHourlyRow>> {
        self.get_usage_hourly_summary_at(hours, chrono::Local::now())
    }

    fn get_usage_hourly_summary_at<Tz>(
        &self, hours: i64, as_of: chrono::DateTime<Tz>,
    ) -> GatewayResult<Vec<UsageHourlyRow>>
    where
        Tz: chrono::TimeZone,
        Tz::Offset: std::fmt::Display,
    {
        let hours = hours.clamp(1, 24 * 366);
        // The query and dense buckets must agree even if the DB read crosses an hour.
        let end_hour = as_of.format("%Y-%m-%d %H:00:00").to_string();
        let first = as_of
            .clone()
            .checked_sub_signed(chrono::Duration::hours(hours - 1))
            .unwrap_or(as_of);
        let start_hour = first.format("%Y-%m-%d %H:00:00").to_string();

        let db = self.report_read_lock();
        let mut stmt = db.prepare_cached(
            "SELECT hour,
                    SUM(request_count) as total_requests,
                    SUM(prompt_tokens) as total_prompt,
                    SUM(completion_tokens) as total_completion,
                    SUM(success_count) as total_success,
                    SUM(error_count) as total_errors,
                    SUM(token_reported_requests) as token_reported_requests,
                    SUM(reported_prompt_tokens) as reported_prompt,
                    SUM(reported_completion_tokens) as reported_completion,
                    SUM(estimated_prompt_tokens) as estimated_prompt,
                    SUM(estimated_completion_tokens) as estimated_completion
             FROM model_usage_hourly
             WHERE hour >= ?1 AND hour <= ?2
             GROUP BY hour",
        )?;

        let rows = stmt.query_map(params![start_hour, end_hour], |row| {
            let total_requests = row.get::<_, i64>(1)?;
            let token_reported_requests = row.get::<_, i64>(6)?;
            Ok(UsageHourlyRow {
                hour: row.get(0)?,
                total_requests,
                total_prompt_tokens: row.get(2)?,
                total_completion_tokens: row.get(3)?,
                total_success: row.get(4)?,
                total_errors: row.get(5)?,
                token_reported_requests,
                reported_prompt_tokens: row.get(7)?,
                reported_completion_tokens: row.get(8)?,
                estimated_prompt_tokens: row.get(9)?,
                estimated_completion_tokens: row.get(10)?,
                token_reporting_coverage: coverage(token_reported_requests, total_requests),
            })
        })?;

        let mut by_hour = std::collections::BTreeMap::new();
        for row in rows {
            let row = row?;
            by_hour.insert(row.hour.clone(), row);
        }

        let mut result = Vec::new();
        for offset in 0..hours {
            let hour = first
                .clone()
                .checked_add_signed(chrono::Duration::hours(offset))
                .unwrap_or_else(|| first.clone())
                .format("%Y-%m-%d %H:00:00")
                .to_string();
            result.push(by_hour.remove(&hour).unwrap_or(UsageHourlyRow {
                hour,
                total_requests: 0,
                total_prompt_tokens: 0,
                total_completion_tokens: 0,
                total_success: 0,
                total_errors: 0,
                token_reported_requests: 0,
                reported_prompt_tokens: 0,
                reported_completion_tokens: 0,
                estimated_prompt_tokens: 0,
                estimated_completion_tokens: 0,
                token_reporting_coverage: None,
            }));
        }

        Ok(result)
    }

    /// Get all-time aggregate usage totals.
    pub fn get_usage_lifetime(&self) -> GatewayResult<UsageLifetimeRow> {
        let db = self.report_read_lock();
        let mut stmt = db.prepare_cached(
            "SELECT request_count, prompt_tokens, completion_tokens,
                    token_reported_requests, success_count, error_count,
                    reported_prompt_tokens, reported_completion_tokens,
                    estimated_prompt_tokens, estimated_completion_tokens,
                    first_used_at, last_used_at
             FROM usage_lifetime
             WHERE id = 1",
        )?;
        let mut rows = stmt.query_map([], |row| {
            let total_requests = row.get::<_, i64>(0)?;
            let token_reported_requests = row.get::<_, i64>(3)?;
            Ok(UsageLifetimeRow {
                total_requests,
                total_prompt_tokens: row.get(1)?,
                total_completion_tokens: row.get(2)?,
                token_reported_requests,
                total_success: row.get(4)?,
                total_errors: row.get(5)?,
                reported_prompt_tokens: row.get(6)?,
                reported_completion_tokens: row.get(7)?,
                estimated_prompt_tokens: row.get(8)?,
                estimated_completion_tokens: row.get(9)?,
                token_reporting_coverage: coverage(token_reported_requests, total_requests),
                first_used_at: row.get(10)?,
                last_used_at: row.get(11)?,
            })
        })?;

        match rows.next() {
            Some(row) => Ok(row?),
            None => Ok(UsageLifetimeRow::default()),
        }
    }

    /// Record adaptive routing usage for a model under a specific task and optional agent.
    #[allow(clippy::too_many_arguments)]
    pub fn record_task_usage(
        &self,
        provider: &str,
        model_id: &str,
        agent: Option<&str>,
        task_kind: &str,
        success: bool,
        latency_ms: i64,
        prompt_tokens: Option<i64>,
        completion_tokens: Option<i64>,
    ) -> GatewayResult<()> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        let date = chrono::Local::now().format("%Y-%m-%d").to_string();

        // Observational data must never hold a request or terminal SSE frame.
        let provider = provider.to_owned();
        let model_id = model_id.to_owned();
        let agent = agent.map(str::to_owned);
        let task_kind = task_kind.to_owned();
        self.write_telemetry(move |db| {
        let mut stmt = db.prepare_cached(
            "INSERT INTO model_task_stats (provider, model_id, agent, task_kind, date,
                request_count, success_count, error_count, total_latency_ms,
                prompt_tokens, completion_tokens, last_used_at)
             VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6, ?7, ?8, ?9, ?10, ?11)
             ON CONFLICT(provider, model_id, agent, task_kind, date) DO UPDATE SET
                request_count = request_count + 1,
                success_count = success_count + ?6,
                error_count = error_count + ?7,
                total_latency_ms = total_latency_ms + ?8,
                prompt_tokens = prompt_tokens + ?9,
                completion_tokens = completion_tokens + ?10,
                last_used_at = ?11",
        )?;
        stmt.execute(params![
            provider,
            model_id,
            agent,
            task_kind,
            date,
            if success { 1 } else { 0 },
            if success { 0 } else { 1 },
            latency_ms.max(0),
            prompt_tokens.unwrap_or(0),
            completion_tokens.unwrap_or(0),
            now,
        ])?;
        Ok(())
        })
    }

    /// Return aggregated adaptive routing stats for one model/task over the recent window.
    pub fn get_task_stats(
        &self,
        provider: &str,
        model_id: &str,
        agent: Option<&str>,
        task_kind: &str,
        days: i64,
    ) -> GatewayResult<Option<TaskStatsRow>> {
        let cutoff = chrono::Local::now()
            .checked_sub_signed(chrono::Duration::days(days.max(0)))
            .unwrap_or_default()
            .format("%Y-%m-%d")
            .to_string();

        let db = self.report_read_lock();
        let mut stmt = db.prepare_cached(
            "SELECT provider, model_id, agent, task_kind,
                    SUM(request_count) as request_count,
                    SUM(success_count) as success_count,
                    SUM(error_count) as error_count,
                    SUM(total_latency_ms) as total_latency_ms,
                    SUM(prompt_tokens) as prompt_tokens,
                    SUM(completion_tokens) as completion_tokens,
                    MAX(last_used_at) as last_used_at
             FROM model_task_stats
             WHERE provider = ?1
               AND model_id = ?2
               AND ((?3 IS NULL AND agent IS NULL) OR agent = ?3)
               AND task_kind = ?4
               AND date >= ?5
             GROUP BY provider, model_id, agent, task_kind",
        )?;

        let mut rows = stmt.query_map(
            params![provider, model_id, agent, task_kind, cutoff],
            |row| {
                Ok(TaskStatsRow {
                    provider: row.get(0)?,
                    model_id: row.get(1)?,
                    agent: row.get(2)?,
                    task_kind: row.get(3)?,
                    request_count: row.get(4)?,
                    success_count: row.get(5)?,
                    error_count: row.get(6)?,
                    total_latency_ms: row.get(7)?,
                    prompt_tokens: row.get(8)?,
                    completion_tokens: row.get(9)?,
                    last_used_at: row.get(10)?,
                })
            },
        )?;

        match rows.next() {
            Some(row) => Ok(Some(row?)),
            None => Ok(None),
        }
    }

    /// Return adaptive routing task stats grouped by model, optional agent, and task.
    pub fn get_task_stats_summary(&self, days: i64) -> GatewayResult<Vec<TaskStatsRow>> {
        let cutoff = chrono::Local::now()
            .checked_sub_signed(chrono::Duration::days(days.max(0)))
            .unwrap_or_default()
            .format("%Y-%m-%d")
            .to_string();

        let db = self.report_read_lock();
        let mut stmt = db.prepare_cached(
            "SELECT provider, model_id, agent, task_kind,
                    SUM(request_count) as request_count,
                    SUM(success_count) as success_count,
                    SUM(error_count) as error_count,
                    SUM(total_latency_ms) as total_latency_ms,
                    SUM(prompt_tokens) as prompt_tokens,
                    SUM(completion_tokens) as completion_tokens,
                    MAX(last_used_at) as last_used_at
             FROM model_task_stats
             WHERE date >= ?1
             GROUP BY provider, model_id, agent, task_kind
             ORDER BY request_count DESC, error_count DESC, provider, model_id",
        )?;

        let rows = stmt.query_map(params![cutoff], |row| {
            Ok(TaskStatsRow {
                provider: row.get(0)?,
                model_id: row.get(1)?,
                agent: row.get(2)?,
                task_kind: row.get(3)?,
                request_count: row.get(4)?,
                success_count: row.get(5)?,
                error_count: row.get(6)?,
                total_latency_ms: row.get(7)?,
                prompt_tokens: row.get(8)?,
                completion_tokens: row.get(9)?,
                last_used_at: row.get(10)?,
            })
        })?;

        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }

    /// Return recent model-level response and generation performance.
    ///
    /// Latency is end-to-end request time, so the generation rate is an
    /// estimate rather than a provider-side token rate. Callers should expose
    /// the sample count alongside these values.
    /// 近 N 天的模型性能汇总（请求级）。
    ///
    /// **数据源必须是 `model_usage`，不能改回 `model_task_stats`。**
    /// `model_task_stats` 有两个坑：
    /// 1. `/v1` 的 `general` 行只在成功时写（`chat.rs:636/1124/1324` 三个调用点
    ///    全部硬编码 `true`），所以 `general` 的 100% 成功率是假的 —— 失败根本没记；
    /// 2. `/auto` 的 4 处写入是**尝试级**，且包在 `for task in task_kinds` 里，
    ///    一次请求会按 task_kind 数量翻倍写多行。
    /// 两者混在一起 SUM，得到的成功率既不是请求级也不是尝试级。
    ///
    /// `model_usage` 是请求级：`/v1` 走 `record_model_usage`（成功）+
    /// `learn_from_failure`（失败），`/auto` 走 `record_model_usage`（成功）+
    /// `record_usage_failure`（失败，含质量闸门拒稿）。
    /// Keep legacy speed semantics: newly recorded failed-stream reported
    /// completion tokens have no measured latency in this ledger and must
    /// not improve its throughput score. Usage reports retain the full total.
    pub fn get_model_performance_summary(
        &self,
        days: i64,
    ) -> GatewayResult<Vec<ModelPerformanceRow>> {
        let cutoff = chrono::Local::now()
            .checked_sub_signed(chrono::Duration::days(days.max(0)))
            .unwrap_or_default()
            .format("%Y-%m-%d")
            .to_string();

        let db = self.report_read_lock();
        let mut stmt = db.prepare_cached(
            "SELECT provider, model_id,
                    SUM(request_count), SUM(success_count),
                    SUM(total_latency_ms),
                    SUM(completion_tokens - unmeasured_failure_completion_tokens)
             FROM model_usage
             WHERE date >= ?1
             GROUP BY provider, model_id
             ORDER BY provider, model_id",
        )?;
        let rows = stmt.query_map(params![cutoff], |row| {
            Ok(ModelPerformanceRow {
                provider: row.get(0)?,
                model_id: row.get(1)?,
                request_count: row.get(2)?,
                success_count: row.get(3)?,
                total_latency_ms: row.get(4)?,
                completion_tokens: row.get(5)?,
            })
        })?;

        rows.collect::<Result<Vec<_>, _>>().map_err(Into::into)
    }

    /// Record an observed capability outcome, such as tools=failure.
    pub fn record_capability_observation(
        &self,
        provider: &str,
        model_id: &str,
        capability: &str,
        outcome: &str,
    ) -> GatewayResult<()> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64;
        let db = self.db.lock();
        let mut stmt = db.prepare_cached(
            "INSERT INTO model_capability_observations
                (provider, model_id, capability, outcome, count, last_observed_at)
             VALUES (?1, ?2, ?3, ?4, 1, ?5)
             ON CONFLICT(provider, model_id, capability, outcome) DO UPDATE SET
                count = count + 1,
                last_observed_at = ?5",
        )?;
        stmt.execute(params![provider, model_id, capability, outcome, now])?;
        Ok(())
    }

    /// Count observations for one model/capability/outcome tuple.
    pub fn get_capability_observation_count(
        &self,
        provider: &str,
        model_id: &str,
        capability: &str,
        outcome: &str,
    ) -> GatewayResult<i64> {
        let db = self.report_read_lock();
        Ok(db.query_row(
            "SELECT COALESCE(SUM(count), 0)
             FROM model_capability_observations
             WHERE provider = ?1 AND model_id = ?2 AND capability = ?3 AND outcome = ?4",
            params![provider, model_id, capability, outcome],
            |row| row.get(0),
        )?)
    }

    /// Return grouped learned capability observations.
    pub fn get_capability_observation_summary(
        &self,
    ) -> GatewayResult<Vec<CapabilityObservationRow>> {
        let db = self.report_read_lock();
        let mut stmt = db.prepare_cached(
            "SELECT provider, model_id, capability, outcome,
                    SUM(count) as count,
                    MAX(last_observed_at) as last_observed_at
             FROM model_capability_observations
             GROUP BY provider, model_id, capability, outcome
             ORDER BY count DESC, provider, model_id, capability, outcome",
        )?;

        let rows = stmt.query_map([], |row| {
            Ok(CapabilityObservationRow {
                provider: row.get(0)?,
                model_id: row.get(1)?,
                capability: row.get(2)?,
                outcome: row.get(3)?,
                count: row.get(4)?,
                last_observed_at: row.get(5)?,
            })
        })?;

        let mut result = Vec::new();
        for row in rows {
            result.push(row?);
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn model_daily_uses_persisted_rows_with_date_and_source_boundaries() {
        let store = ModelMetaStore::open(":memory:").unwrap();
        store.db.lock().execute_batch(
            "INSERT INTO model_usage (date, provider, model_id, request_count, prompt_tokens,
                completion_tokens, token_reported_requests, reported_prompt_tokens,
                reported_completion_tokens, estimated_prompt_tokens, estimated_completion_tokens)
            VALUES ('2026-12-12','a','model',1,99,99,1,99,99,0,0),
                ('2026-12-13','a','model',2,30,12,1,20,8,10,4),
                ('2026-12-15','a','model',1,60,20,1,60,20,0,0),
                ('2026-12-15','b','model',1,40,10,0,0,0,40,10),
                ('2026-12-15','b','old-model',1,5,3,0,0,0,0,0),
                ('2026-12-16','a','model',1,99,99,1,99,99,0,0);",
        ).unwrap();
        let today = chrono::NaiveDate::from_ymd_opt(2026, 12, 15).unwrap();
        let (days, models) = store.get_usage_daily_with_models_on(3, today).unwrap();
        assert_eq!(days.iter().map(|x| x.date.as_str()).collect::<Vec<_>>(),
            vec!["2026-12-13", "2026-12-14", "2026-12-15"]);
        assert_eq!((days[1].total_requests, days[1].total_prompt_tokens), (0, 0));
        assert_eq!(days[1].token_reporting_coverage, None);
        assert_eq!((days[2].total_prompt_tokens, days[2].total_completion_tokens), (105, 33));
        assert_eq!((days[2].reported_prompt_tokens, days[2].estimated_prompt_tokens), (60, 40));
        assert_eq!(models.len(), 4);
        assert_eq!((models[1].provider.as_str(), models[2].provider.as_str()), ("a", "b"));
        let row = serde_json::to_value(&models[0]).unwrap();
        assert_eq!(row["date"], "2026-12-13");
        assert_eq!(row["model_id"], "model");
        assert_eq!(row["reported_completion_tokens"], 8);
        assert_eq!(row["estimated_completion_tokens"], 4);
        assert_eq!(row["token_reporting_coverage"], 0.5);
        let legacy = &models[3].usage;
        assert_eq!((legacy.total_prompt_tokens, legacy.reported_prompt_tokens,
            legacy.estimated_prompt_tokens), (5, 0, 0));
    }

    #[test]
    fn dashboard_calendar_summary_dense_and_model_days_share_exact_bounds() {
        let store = ModelMetaStore::open(":memory:").unwrap();
        store.db.lock().execute_batch(
            "INSERT INTO model_usage (date, provider, model_id, request_count, prompt_tokens,
                completion_tokens, success_count, error_count, token_reported_requests,
                reported_prompt_tokens, reported_completion_tokens, estimated_prompt_tokens, estimated_completion_tokens)
             VALUES ('2027-03-08','a','model',1,99,99,1,0,1,99,99,0,0),
                ('2027-03-09','a','model',2,30,12,1,1,1,20,8,10,4),
                ('2027-03-11','b','model',1,5,3,1,0,0,0,0,0,0),
                ('2027-03-15','a','model',1,60,20,1,0,1,60,20,0,0),
                ('2027-03-15','b','model',1,40,10,0,1,0,0,0,40,10),
                ('2027-03-16','a','model',1,99,99,1,0,1,99,99,0,0);",
        ).unwrap();

        // New York 00:30 following the spring-forward transition; elapsed
        // 6*24h in that zone would land on March 8 23:30, not March 9.
        // The reporting input is deliberately the gateway's local date.
        let today = chrono::DateTime::parse_from_rfc3339("2027-03-15T00:30:00-04:00")
            .unwrap().date_naive();
        assert_eq!(usage_calendar_start(today, 7).to_string(), "2027-03-09");

        let summary = store.get_usage_summary_on(7, today).unwrap();
        let daily = store.get_usage_daily_summary_on(7, today).unwrap();
        let (dense_with_models, models) = store.get_usage_daily_with_models_on(7, today).unwrap();
        let dates = daily.iter().map(|row| row.date.as_str()).collect::<Vec<_>>();
        assert_eq!(dates, ["2027-03-09", "2027-03-10", "2027-03-11", "2027-03-12",
            "2027-03-13", "2027-03-14", "2027-03-15"]);
        assert_eq!(serde_json::to_value(&daily).unwrap(), serde_json::to_value(&dense_with_models).unwrap());
        assert_eq!((daily[1].total_requests, daily[1].total_prompt_tokens,
            daily[1].token_reporting_coverage), (0, 0, None));
        assert_eq!(models.len(), 4);
        assert_eq!(summary.len(), 2); // Same model name on two providers remains separate.
        assert_eq!((summary.iter().map(|x| x.total_requests).sum::<i64>(),
            summary.iter().map(|x| x.total_prompt_tokens).sum::<i64>(),
            summary.iter().map(|x| x.total_completion_tokens).sum::<i64>(),
            summary.iter().map(|x| x.total_success).sum::<i64>(),
            summary.iter().map(|x| x.total_errors).sum::<i64>()), (5, 135, 45, 3, 2));
        assert_eq!((summary.iter().map(|x| x.reported_prompt_tokens).sum::<i64>(),
            summary.iter().map(|x| x.reported_completion_tokens).sum::<i64>(),
            summary.iter().map(|x| x.estimated_prompt_tokens).sum::<i64>(),
            summary.iter().map(|x| x.estimated_completion_tokens).sum::<i64>(),
            summary.iter().map(|x| x.token_reported_requests).sum::<i64>()), (80, 28, 50, 14, 2));
        assert_eq!((daily.iter().map(|x| x.total_requests).sum::<i64>(),
            daily.iter().map(|x| x.total_prompt_tokens).sum::<i64>(),
            daily.iter().map(|x| x.total_completion_tokens).sum::<i64>()), (5, 135, 45));

        let one_day = store.get_usage_summary_on(1, today).unwrap();
        assert_eq!(one_day.iter().map(|x| x.total_requests).sum::<i64>(), 2);
        assert_eq!(store.get_usage_daily_summary_on(0, today).unwrap().len(), 1);
        assert_eq!(store.get_usage_daily_summary_on(999, today).unwrap().len(), 366);
        // All-history intentionally still includes every stored row.
        for days in [0, -1] {
            let all = store.get_usage_summary_on(days, today).unwrap();
            assert_eq!(all.iter().map(|x| x.total_requests).sum::<i64>(), 7);
            assert_eq!(all.iter().map(|x| x.total_prompt_tokens).sum::<i64>(), 333);
        }
        let leap = chrono::NaiveDate::from_ymd_opt(2028, 3, 1).unwrap();
        assert_eq!(usage_calendar_start(leap, 2).to_string(), "2028-02-29");
    }

    // P0-1 回归：update_usage_tokens 的 lifetime 表必须真正累加。
    // 修复前 lifetime SQL 复用 10 参绑定，而 WHERE id=1 只需 7 参 → rusqlite
    // "Got 10, needed 7"，usage_lifetime 永不更新（state.db 直读少记约 22%）。
    #[test]
    fn p01_lifetime_tokens_accumulate_on_update() {
        let store = ModelMetaStore::open(":memory:").expect("open in-memory store");

        // 基线：record_usage 建出 usage_lifetime id=1 行，prompt_tokens=100 / completion_tokens=50。
        store
            .record_usage(
                "testprovider",
                "testmodel",
                true,
                Some(100),
                Some(50),
                true,
                0,
            )
            .expect("record_usage baseline");
        let baseline = store.get_usage_lifetime().expect("read baseline");
        assert_eq!(baseline.total_prompt_tokens, 100, "baseline prompt should be 100");
        assert_eq!(
            baseline.total_completion_tokens,
            50,
            "baseline completion should be 50"
        );

        // A1 流末补记：再累加 prompt=200 / completion=80（tokens_reported=true）。
        // 该函数返回 ()（失败仅内部 warn），故直接调用、断言后续读值。
        store.update_usage_tokens("testprovider", "testmodel", Some(200), Some(80), true);

        // 断言 lifetime 累加——修复前此断言必挂（lifetime UPDATE 静默失败，值停在 100/50）。
        let after = store.get_usage_lifetime().expect("read after");
        assert_eq!(
            after.total_prompt_tokens,
            300,
            "lifetime prompt must accumulate 100→300 (P0-1 regression)"
        );
        assert_eq!(
            after.total_completion_tokens,
            130,
            "lifetime completion must accumulate 50→130 (P0-1 regression)"
        );
    }
}

#[cfg(test)]
mod atomic_usage_regression {
    use super::*;
    #[test]
    fn hourly_summary_honors_one_snapshot_across_midnight() {
        let store = ModelMetaStore::open(":memory:").unwrap();
        store.db.lock().execute_batch(
            "INSERT INTO model_usage_hourly (provider, model_id, hour, prompt_tokens)
             VALUES ('p', 'm', '2026-12-19 23:00:00', 7),
                    ('p', 'm', '2026-12-20 00:00:00', 11),
                    ('p', 'm', '2026-12-20 01:00:00', 29);"
        ).unwrap();
        let before = chrono::DateTime::parse_from_rfc3339("2026-12-19T23:59:59+09:00").unwrap();
        let after = chrono::DateTime::parse_from_rfc3339("2026-12-20T00:00:00+09:00").unwrap();
        let read = |at| {
            store.get_usage_hourly_summary_at(2, at).unwrap().into_iter()
                .map(|row| (row.hour, row.total_prompt_tokens)).collect::<Vec<_>>()
        };
        assert_eq!(read(before), vec![("2026-12-19 22:00:00".to_owned(), 0), ("2026-12-19 23:00:00".to_owned(), 7)]);
        assert_eq!(read(after), vec![("2026-12-19 23:00:00".to_owned(), 7), ("2026-12-20 00:00:00".to_owned(), 11)]);
    }

    #[test]
    fn usage_bucket_keys_agree_at_local_midnight() {
        for (iso, date, hour) in [
            ("2026-12-19T23:59:59+09:00", "2026-12-19", "2026-12-19 23:00:00"),
            ("2026-12-20T00:00:00+09:00", "2026-12-20", "2026-12-20 00:00:00"),
        ] {
            let at = chrono::DateTime::parse_from_rfc3339(iso).unwrap();
            let timestamp = at.timestamp();
            assert_eq!(
                usage_bucket_keys(at),
                (timestamp, date.to_owned(), hour.to_owned())
            );
        }
    }

    #[test]
    fn failed_hourly_write_rolls_back_daily_and_lifetime() {
        let store = ModelMetaStore::open(":memory:").unwrap();
        store.db.lock().execute_batch(
            "CREATE TRIGGER reject_hour BEFORE INSERT ON model_usage_hourly
             BEGIN SELECT RAISE(ABORT, 'injected write error'); END;"
        ).unwrap();
        assert!(store.record_usage("test", "model", true, Some(10), Some(2), true, 20).is_err());
        let db = store.db.lock();
        for table in ["model_usage", "model_usage_hourly", "usage_lifetime"] {
            let count: i64 = db.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0)).unwrap();
            assert_eq!(count, 0, "{table}");
        }
    }
    #[test]
    fn partial_token_sources_preserve_totals_and_full_reporting_coverage() {
        for (prompt, completion, sources, expected) in [
            (37, 53, TokenSources::from(true), [37, 53, 37, 53, 0, 0, 1]),
            (37, 5, TokenSources { prompt_reported: true, completion_reported: false }, [37, 5, 37, 0, 0, 5, 0]),
            (7, 53, TokenSources { prompt_reported: false, completion_reported: true }, [7, 53, 0, 53, 7, 0, 0]),
            (7, 5, TokenSources::from(false), [7, 5, 0, 0, 7, 5, 0]),
            (0, 53, TokenSources::from(true), [0, 53, 0, 53, 0, 0, 1]),
        ] {
            let store = ModelMetaStore::open(":memory:").unwrap();
            store.record_usage("test", "model", true, Some(prompt), Some(completion), sources, 20).unwrap();
            let db = store.db.lock();
            for table in ["model_usage", "model_usage_hourly", "usage_lifetime"] {
                let actual: [i64; 7] = db.query_row(&format!(
                    "SELECT prompt_tokens, completion_tokens, reported_prompt_tokens, reported_completion_tokens,
                            estimated_prompt_tokens, estimated_completion_tokens, token_reported_requests FROM {table}"
                ), [], |row| Ok([row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?, row.get(5)?, row.get(6)?])).unwrap();
                assert_eq!(actual, expected, "{table}");
            }
        }
    }

    #[test]
    fn request_write_lock_has_bounded_wait() {
        let store = ModelMetaStore::open(":memory:").unwrap();
        let _held = store.db.lock();
        assert!(store.record_usage("test", "model", true, Some(1), Some(1), true, 0).is_err());
    }
}
