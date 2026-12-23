/// Runtime learning — extract model metadata from provider responses.
///
/// Three learning channels:
/// 1. **Model list responses**: Parse `/v1/models` responses for capabilities
/// 2. **429 error parsing**: Extract rate limits from error response bodies
/// 3. **Usage recording**: Track request success/failure and token consumption
use crate::metadata::ModelMetaStore;

impl ModelMetaStore {
    /// Learn from a provider's `/v1/models` response.
    ///
    /// OpenAI-compatible endpoints return model objects with `id`, `owned_by`,
    /// and sometimes extended metadata. Parse whatever we can get.
    pub fn learn_from_models_response(&self, provider: &str, body: &str) {
        // Try to parse as OpenAI-compatible model list: { object: "list", data: [...] }
        if let Ok(v) = serde_json::from_str::<serde_json::Value>(body) {
            let data = if let Some(arr) = v.get("data").and_then(|d| d.as_array()) {
                arr
            } else if let Some(arr) = v.as_array() {
                arr
            } else {
                return;
            };

            for item in data {
                let model_id = match item.get("id").and_then(|id| id.as_str()) {
                    Some(id) => id,
                    None => continue,
                };

                // Parse context_length / context_window
                let context_window = item
                    .get("context_length")
                    .or_else(|| item.get("max_context"))
                    .or_else(|| {
                        item.get("top_provider")
                            .and_then(|tp| tp.get("context_length"))
                    })
                    .and_then(|v| v.as_i64());

                let max_completion_tokens = item
                    .get("max_completion_tokens")
                    .or_else(|| {
                        item.get("top_provider")
                            .and_then(|tp| tp.get("max_completion_tokens"))
                    })
                    .and_then(|v| v.as_i64());

                // Vision support from architecture.modality or input_modalities
                let supports_vision = item
                    .get("architecture")
                    .and_then(|a| {
                        a.get("input_modalities")
                            .and_then(|m| m.as_array())
                            .map(|arr| arr.iter().any(|v| v.as_str() == Some("image")))
                    })
                    .or_else(|| {
                        item.get("architecture")
                            .and_then(|a| a.get("modality").and_then(|m| m.as_str()))
                            .map(|m| m.contains("image"))
                    });

                // Tool support from supported_parameters
                let supports_tools = item
                    .get("supported_parameters")
                    .and_then(|p| p.as_array())
                    .map(|arr| {
                        arr.iter().any(|v| {
                            v.as_str() == Some("tools") || v.as_str() == Some("tool_choice")
                        })
                    });

                let supports_reasoning = item
                    .get("supported_parameters")
                    .and_then(|p| p.as_array())
                    .map(|arr| arr.iter().any(|v| v.as_str() == Some("reasoning")));

                // Pricing
                let pricing_prompt = item
                    .get("pricing")
                    .and_then(|p| p.get("prompt"))
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse::<f64>().ok());

                let pricing_completion = item
                    .get("pricing")
                    .and_then(|p| p.get("completion"))
                    .and_then(|v| v.as_str())
                    .and_then(|s| s.parse::<f64>().ok());

                // Display name
                let display_name = item
                    .get("name")
                    .or_else(|| item.get("display_name"))
                    .and_then(|v| v.as_str());

                let architecture_modality = item
                    .get("architecture")
                    .and_then(|a| a.get("modality"))
                    .and_then(|v| v.as_str());

                // Rate limits from per_request_limits or top_provider
                let rpm_limit = item.get("per_request_limits").and_then(|v| v.as_i64());

                let rpd_limit = item
                    .get("per_request_limits")
                    .and_then(|v| if v.is_null() { None } else { Some(20i64) });

                if let Err(e) = self.upsert_model(
                    provider,
                    model_id,
                    display_name,
                    context_window,
                    max_completion_tokens,
                    supports_vision,
                    supports_tools,
                    supports_reasoning,
                    pricing_prompt,
                    pricing_completion,
                    architecture_modality,
                    rpm_limit,
                    rpd_limit,
                    None, // tpm_limit
                    None, // tpd_limit
                    "model_list",
                ) {
                    tracing::warn!("Failed to upsert model {provider}/{model_id}: {e}");
                }
            }
        }
    }

    /// Parse a 429 error response for rate limit information.
    ///
    /// Common 429 body patterns:
    /// ```json
    /// {"error": {"message": "Rate limit exceeded. Limit 30000, Requested 33476"}}
    /// {"error": {"message": "Limit 30 RPM, exceeded"}}
    /// ```
    pub fn learn_from_rate_limit(&self, provider: &str, model_id: &str, response_body: &str) {
        let text = response_body.to_lowercase();

        // Try to extract "Limit X, Requested Y" or similar generic patterns.
        if let Some(limit) =
            first_capture_i64(r"(?i)limit\s+(\d+)\s*,?\s*requested\s+\d+", response_body)
        {
            let limit_type = if text.contains("token") || text.contains("tpm") {
                "tpm"
            } else if text.contains("day") || text.contains("daily") || text.contains("rpd") {
                "rpd"
            } else {
                "rpm"
            };
            self.record_learned_limit(provider, model_id, limit_type, limit);
        }

        let typed_patterns = [
            (
                "rpm",
                r"(?i)(\d+)\s*(?:rpm|req/min|requests per minute|requests/minute)",
            ),
            (
                "rpd",
                r"(?i)(\d+)\s*(?:rpd|req/day|requests per day|requests/day)",
            ),
            (
                "rpd",
                r"(?i)(?:daily|per day|day).{0,30}?(?:limit|quota).{0,20}?(\d+)",
            ),
            (
                "tpm",
                r"(?i)(\d+)\s*(?:tpm|tok/min|tokens per minute|tokens/minute)",
            ),
            (
                "tpd",
                r"(?i)(\d+)\s*(?:tpd|tok/day|tokens per day|tokens/day)",
            ),
            (
                "tpd",
                r"(?i)(?:daily|per day|day).{0,30}?(?:token|tokens).{0,30}?(\d+)",
            ),
        ];
        for (limit_type, pattern) in typed_patterns {
            if let Some(limit) = first_capture_i64(pattern, response_body) {
                self.record_learned_limit(provider, model_id, limit_type, limit);
            }
        }

        // Even when a provider does not disclose quota, it often tells us when to retry.
        // Store that as an observed cooldown hint for future adaptive routing.
        if let Some(cooldown) = parse_retry_after_seconds(response_body) {
            self.record_learned_limit(provider, model_id, "cooldown_seconds", cooldown);
        }
    }

    /// Record successful (or failed) request usage.
    pub fn learn_from_request(
        &self,
        provider: &str,
        model_id: &str,
        success: bool,
        prompt_tokens: Option<i64>,
        completion_tokens: Option<i64>,
    ) {
        let tokens_reported = prompt_tokens.is_some() || completion_tokens.is_some();
        self.learn_from_request_with_token_source(
            provider,
            model_id,
            success,
            prompt_tokens,
            completion_tokens,
            tokens_reported,
            0,
        );
    }

    /// Record request usage while preserving whether tokens came from upstream
    /// `usage` or from gateway estimation.
    ///
    /// `latency_ms` 是本次请求耗时（毫秒），0 表示没测到 —— 评分引擎会走
    /// `speed_neutral`，不会把「没测到」当成 0 分。
    pub fn learn_from_request_with_token_source(
        &self,
        provider: &str,
        model_id: &str,
        success: bool,
        prompt_tokens: Option<i64>,
        completion_tokens: Option<i64>,
        tokens_reported: impl Into<super::usage::TokenSources>,
        latency_ms: i64,
    ) {
        if let Err(e) = self.record_usage(
            provider,
            model_id,
            success,
            prompt_tokens,
            completion_tokens,
            tokens_reported,
            latency_ms,
        ) {
            tracing::warn!("Failed to record usage for {provider}/{model_id}: {e}");
        }
    }

    /// Record a failed request with error context.
    ///
    /// Use this from the router whenever a request fails, instead of just
    /// calling `learn_from_request(success=false)`.
    pub fn learn_from_failure(
        &self,
        provider: &str,
        model_id: &str,
        error_msg: &str,
        http_status: u16,
    ) {
        self.learn_from_failure_with_reported_usage(provider, model_id, error_msg, http_status, (None, None));
    }

    /// Preserve the observed upstream usage on this same failure row. Unknown
    /// axes stay unknown; do not estimate consumption here or add another attempt.
    pub(crate) fn learn_from_failure_with_reported_usage(
        &self,
        provider: &str,
        model_id: &str,
        error_msg: &str,
        http_status: u16,
        reported_usage: (Option<u32>, Option<u32>),
    ) {
        let category = Self::classify_error(error_msg, http_status);
        if let Err(e) = self.record_model_error(provider, model_id, category) {
            tracing::warn!("Failed to record error category for {provider}/{model_id}: {e}");
        }
        if http_status == 429 {
            self.learn_from_rate_limit(provider, model_id, error_msg);
        }
        // Record the failure and its actual usage in one existing ledger
        // write, using the same source semantics as the success path.
        if let Err(e) = self.record_usage_with_speed_exclusion(
            provider, model_id, false,
            reported_usage.0.map(i64::from), reported_usage.1.map(i64::from),
            super::usage::TokenSources {
                prompt_reported: reported_usage.0.is_some(),
                completion_reported: reported_usage.1.is_some(),
            },
            0,
            true,
        ) {
            tracing::warn!("Failed to record usage for {provider}/{model_id}: {e}");
        }
    }

    fn record_learned_limit(&self, provider: &str, model_id: &str, limit_type: &str, limit: i64) {
        if limit <= 0 {
            return;
        }
        if let Err(e) = self.learn_rate_limit(provider, model_id, limit_type, limit) {
            tracing::warn!(
                "Failed to learn rate limit {provider}/{model_id} {limit_type}={limit}: {e}"
            );
        }
    }
}

fn first_capture_i64(pattern: &str, text: &str) -> Option<i64> {
    regex::Regex::new(pattern)
        .ok()?
        .captures(text)?
        .get(1)?
        .as_str()
        .parse::<i64>()
        .ok()
}

fn parse_retry_after_seconds(text: &str) -> Option<i64> {
    let re = regex::Regex::new(
        r"(?i)(?:retry|try again|reset|available).{0,40}?(\d+)\s*(second|seconds|sec|s|minute|minutes|min|m|hour|hours|hr|h|day|days|d)\b",
    )
    .ok()?;
    let caps = re.captures(text)?;
    let value = caps.get(1)?.as_str().parse::<i64>().ok()?;
    let unit = caps.get(2)?.as_str().to_lowercase();
    let multiplier = match unit.as_str() {
        "second" | "seconds" | "sec" | "s" => 1,
        "minute" | "minutes" | "min" | "m" => 60,
        "hour" | "hours" | "hr" | "h" => 3600,
        "day" | "days" | "d" => 86400,
        _ => return None,
    };
    Some(value.saturating_mul(multiplier))
}

#[cfg(test)]
mod failure_usage_tests {
    use super::*;

    #[test]
    fn reported_tokens_on_failures_keep_one_attempt_and_unknown_axes() {
        let store = ModelMetaStore::open(":memory:").unwrap();
        store.learn_from_failure_with_reported_usage("primary", "model", "upstream failed", 502,
            (Some(37), Some(11)));
        store.learn_from_failure_with_reported_usage("partial", "model", "upstream failed", 502,
            (None, Some(4)));
        // An explicit zero on both axes is still fully reported.
        store.learn_from_failure_with_reported_usage("zero", "model", "upstream failed", 502,
            (Some(0), Some(0)));
        // Existing unobserved pre-dispatch failure semantics are unchanged.
        store.learn_from_failure("unobserved", "model", "upstream failed", 502);
        store.learn_from_request_with_token_source("backup", "model", true,
            Some(8), Some(3), true, 1);

        let (days, rows) = store.get_usage_daily_with_models(2).unwrap();
        let get = |provider: &str| &rows.iter().find(|row| row.provider == provider).unwrap().usage;
        let primary = get("primary");
        assert_eq!((primary.total_requests, primary.total_success, primary.total_errors), (1, 0, 1));
        assert_eq!((primary.reported_prompt_tokens, primary.reported_completion_tokens,
            primary.token_reported_requests), (37, 11, 1));
        let partial = get("partial");
        assert_eq!((partial.total_requests, partial.total_errors), (1, 1));
        assert_eq!((partial.reported_prompt_tokens, partial.reported_completion_tokens,
            partial.estimated_prompt_tokens, partial.estimated_completion_tokens,
            partial.token_reported_requests), (0, 4, 0, 0, 0));
        assert_eq!(get("zero").token_reported_requests, 1);
        assert_eq!(get("unobserved").token_reported_requests, 0);
        assert_eq!((get("unobserved").total_prompt_tokens, get("unobserved").total_completion_tokens), (0, 0));
        assert_eq!((get("backup").total_success, get("backup").reported_completion_tokens), (1, 3));
        let lifetime = store.get_usage_lifetime().unwrap();
        assert_eq!((lifetime.total_requests, lifetime.total_success, lifetime.total_errors), (5, 1, 4));
        assert_eq!((lifetime.reported_prompt_tokens, lifetime.reported_completion_tokens,
            lifetime.estimated_prompt_tokens, lifetime.estimated_completion_tokens,
            lifetime.token_reported_requests), (45, 18, 0, 0, 3));
        assert_eq!(days.iter().map(|d| d.reported_prompt_tokens).sum::<i64>(), 45);
        assert_eq!(days.iter().map(|d| d.reported_completion_tokens).sum::<i64>(), 18);
        let hourly = store.get_usage_hourly_summary(2).unwrap();
        assert_eq!(hourly.iter().map(|d| d.reported_prompt_tokens).sum::<i64>(), 45);
        assert_eq!(hourly.iter().map(|d| d.reported_completion_tokens).sum::<i64>(), 18);
    }

    #[test]
    fn migrated_speed_exclusion_and_axis_provenance_survive_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("metadata.db");
        {
            let store = ModelMetaStore::open(&path).unwrap();
            store.record_usage("test", "model", true, Some(8), Some(3), true, 30).unwrap();
        }
        // Simulate the previous schema on an isolated DB containing a real
        // legacy usage row, without editing any production/template database.
        {
            let db = rusqlite::Connection::open(&path).unwrap();
            db.execute("ALTER TABLE model_usage DROP COLUMN unmeasured_failure_completion_tokens", []).unwrap();
        }
        let check = |store: &ModelMetaStore| {
            let perf = store.get_model_performance_summary(2).unwrap();
            let mixed = perf.iter().find(|row| row.provider == "test").unwrap();
            assert_eq!((mixed.request_count, mixed.success_count,
                mixed.completion_tokens, mixed.total_latency_ms), (2, 1, 3, 30));
            let (days, rows) = store.get_usage_daily_with_models(2).unwrap();
            let get = |provider: &str| &rows.iter().find(|row| row.provider == provider).unwrap().usage;
            assert_eq!((get("test").reported_prompt_tokens, get("test").reported_completion_tokens,
                get("test").token_reported_requests), (45, 14, 2));
            assert_eq!((get("partial").reported_prompt_tokens, get("partial").reported_completion_tokens,
                get("partial").estimated_prompt_tokens, get("partial").estimated_completion_tokens,
                get("partial").token_reported_requests), (0, 4, 0, 0, 0));
            assert_eq!((get("estimated").reported_prompt_tokens, get("estimated").reported_completion_tokens,
                get("estimated").estimated_prompt_tokens, get("estimated").estimated_completion_tokens,
                get("estimated").token_reported_requests), (0, 0, 5, 2, 0));
            assert_eq!(get("zero").token_reported_requests, 1);
            assert_eq!(get("unobserved").token_reported_requests, 0);
            assert_eq!((get("unobserved").total_prompt_tokens, get("unobserved").total_completion_tokens), (0, 0));
            let life = store.get_usage_lifetime().unwrap();
            let expected = [6, 2, 4, 50, 20, 45, 18, 5, 2, 3];
            let totals = |d: &super::super::UsageDailyRow| [d.total_requests, d.total_success,
                d.total_errors, d.total_prompt_tokens, d.total_completion_tokens,
                d.reported_prompt_tokens, d.reported_completion_tokens,
                d.estimated_prompt_tokens, d.estimated_completion_tokens, d.token_reported_requests];
            let daily = days.iter().map(totals).fold([0i64; 10], |mut a, v| {
                for (x, y) in a.iter_mut().zip(v) { *x += y; } a
            });
            let hourly = store.get_usage_hourly_summary(2).unwrap().iter()
                .map(|d| [d.total_requests, d.total_success, d.total_errors,
                    d.total_prompt_tokens, d.total_completion_tokens, d.reported_prompt_tokens,
                    d.reported_completion_tokens, d.estimated_prompt_tokens,
                    d.estimated_completion_tokens, d.token_reported_requests])
                .fold([0i64; 10], |mut a, v| {
                    for (x, y) in a.iter_mut().zip(v) { *x += y; } a
                });
            assert_eq!(daily, expected);
            assert_eq!(hourly, expected);
            assert_eq!([life.total_requests, life.total_success, life.total_errors,
                life.total_prompt_tokens, life.total_completion_tokens,
                life.reported_prompt_tokens, life.reported_completion_tokens,
                life.estimated_prompt_tokens, life.estimated_completion_tokens,
                life.token_reported_requests], expected);
        };
        {
            let store = ModelMetaStore::open(&path).unwrap();
            let before = store.get_model_performance_summary(2).unwrap();
            assert_eq!(before.len(), 1);
            assert_eq!((before[0].request_count, before[0].success_count,
                before[0].completion_tokens, before[0].total_latency_ms), (1, 1, 3, 30));
            store.learn_from_failure_with_reported_usage("test", "model", "upstream failed", 502,
                (Some(37), Some(11)));
            store.learn_from_failure_with_reported_usage("partial", "model", "upstream failed", 502,
                (None, Some(4)));
            store.learn_from_failure_with_reported_usage("zero", "model", "upstream failed", 502,
                (Some(0), Some(0)));
            store.learn_from_failure("unobserved", "model", "upstream failed", 502);
            store.record_usage("estimated", "model", true, Some(5), Some(2), false, 30).unwrap();
            check(&store);
        }
        // The extra column/legacy guards are idempotent, without changing
        // actual usage, unknown axes or legacy score after another restart.
        let store = ModelMetaStore::open(&path).unwrap();
        check(&store);
    }
}
