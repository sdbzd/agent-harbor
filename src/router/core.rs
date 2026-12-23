use std::sync::atomic::AtomicU64;


use crate::error::GatewayError;
use crate::keyhub::{KeyHub, key_fingerprint};
use crate::metadata::{DeploymentStateRow, ModelMetaStore};

pub(crate) fn model_confirmed_free(routing: &crate::config::RoutingConfig, provider: &str, model: &str) -> bool {
    routing.confirmed_free_models.get(provider)
        .is_none_or(|models| models.iter().any(|confirmed| confirmed == model))
}

/// Check eligibility before reserving a key or counting an upstream dispatch.
pub(crate) fn enforce_model_cost(
    routing: &crate::config::RoutingConfig,
    metadata: Option<&ModelMetaStore>,
    provider: &str,
    base_url: &str,
    model: &str,
    allow_paid: bool,
) -> Result<(), GatewayError> {
    use crate::providers::openai_compatible::{is_openrouter, is_openrouter_free_model};

    let denied = if is_openrouter(provider, base_url) && !is_openrouter_free_model(model) {
        Err(GatewayError::PaidModel(model.into()))
    } else if !model_confirmed_free(routing, provider, model) {
        Err(GatewayError::FreeModelUnconfirmed(model.into()))
    } else if !allow_paid && let Some(store) = metadata
        && store.model_has_positive_price(provider, model)?
    {
        Err(GatewayError::PaidModel(model.into()))
    } else {
        Ok(())
    };
    if let Err(error) = &denied {
        tracing::info!(provider, model, stage = "cost_gate", reason = error.category(),
            "Model blocked before upstream dispatch");
    }
    denied
}

/// One pre-commit budget per logical request, shared by every fallback model.
pub(crate) struct AttemptBudget {
    deadline: tokio::time::Instant,
    max_attempts: u32,
    dispatched: u32,
    pub(crate) shadow: Option<crate::tinybrain::Request>,
}

impl AttemptBudget {
    pub(crate) fn new(server_secs: u64, retry: Option<&crate::config::RetryConfig>) -> Self {
        let total_secs = retry.map_or(server_secs, |r| {
            if r.max_total_time_seconds == 0 { server_secs } else { server_secs.min(r.max_total_time_seconds) }
        });
        Self {
            deadline: tokio::time::Instant::now() + std::time::Duration::from_secs(total_secs),
            max_attempts: retry.map_or(8, |r| r.attempts.max(1)),
            dispatched: 0,
            shadow: None,
        }
    }
    pub(crate) fn restrict_deadline(&mut self, deadline: tokio::time::Instant) {
        self.deadline = self.deadline.min(deadline);
    }
    pub(crate) fn deadline(&self) -> tokio::time::Instant { self.deadline }
    pub(crate) fn available(&self) -> bool {
        self.dispatched < self.max_attempts && tokio::time::Instant::now() < self.deadline
    }
    pub(crate) fn dispatch(&mut self) -> i64 {
        self.dispatched = self.dispatched.saturating_add(1);
        i64::from(self.dispatched)
    }
    pub(crate) fn error(&self) -> GatewayError {
        tracing::warn!(stage = "retry_budget_exhausted", attempts = self.dispatched, max_attempts = self.max_attempts,
            deadline_expired = tokio::time::Instant::now() >= self.deadline, "Request retry budget exhausted");
        GatewayError::Timeout("Gateway request retry budget exhausted".into())
    }
}

#[cfg(test)]
mod attempt_budget_tests {
    use super::*;
    #[test]
    fn budget_counts_dispatches_across_fallback_layers() {
        let mut budget = AttemptBudget::new(120, None);
        for n in 1..=8 {
            assert!(budget.available());
            assert_eq!(budget.dispatch(), n);
        }
        assert!(!budget.available());
    }
    #[tokio::test]
    async fn expired_budget_refuses_dispatch() {
        let mut budget = AttemptBudget::new(120, None);
        budget.restrict_deadline(tokio::time::Instant::now());
        assert!(!budget.available());
    }
}

/// Accounts for already observed usage if a committed stream is dropped.
/// Created before the returned generator is polled, so even an unpolled
/// stream with a consumed upstream preamble is covered. Cancellation is not
/// evidence of provider or key failure. No raw content is retained.
pub(crate) struct StreamCancellationGuard {
    keyhub: std::sync::Arc<KeyHub>,
    model_meta: Option<ModelMetaStore>,
    request_id: String,
    attempt_index: i64,
    provider: String,
    model: String,
    api_key: String,
    prompt_estimate: u32,
    chars: u32,
    usage: (Option<u32>, Option<u32>),
    started: std::time::Instant,
    armed: bool,
    lease: Option<crate::keyhub::InFlightGuard>,
}

impl StreamCancellationGuard {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        keyhub: std::sync::Arc<KeyHub>, model_meta: Option<ModelMetaStore>,
        request_id: &str, attempt_index: i64, provider: &str, model: &str,
        api_key: &str, prompt_estimate: u32, started: std::time::Instant,
    ) -> Self {
        Self { keyhub, model_meta, request_id: request_id.into(), attempt_index,
            provider: provider.into(), model: model.into(), api_key: api_key.into(),
            prompt_estimate, chars: 0, usage: (None, None), started, armed: true, lease: None }
    }

    pub(crate) fn attach_lease(&mut self, mut lease: crate::keyhub::InFlightGuard) {
        lease.mark_accounted();
        self.lease = Some(lease);
    }

    pub(crate) fn observe(&mut self, frame: &bytes::Bytes) {
        accumulate_stream_delta_chars(frame, &mut self.chars);
        let usage = extract_chunk_usage(frame);
        self.usage = (usage.0.or(self.usage.0), usage.1.or(self.usage.1));
    }

    pub(crate) fn disarm(&mut self) { self.armed = false; }

    /// Settle partial consumption exactly once before returning an explicit
    /// stream error. A subsequent Drop cannot charge the same bytes again.
    pub(crate) fn settle_partial(&mut self) {
        if !self.armed { return; }
        self.armed = false;
        let (prompt, completion) = self.observed_usage();
        self.keyhub.add_stream_token_usage(&self.provider, &self.api_key, prompt, completion);
    }

    pub(crate) fn observed_usage(&self) -> (Option<u32>, Option<u32>) {
        (self.usage.0.or(Some(self.prompt_estimate)),
            self.usage.1.or(Some(self.chars.div_ceil(4))))
    }
}

impl Drop for StreamCancellationGuard {
    fn drop(&mut self) {
        if !self.armed { return; }
        let (prompt, completion) = self.observed_usage();
        // The original dispatch is already counted. Only add partial token
        // consumption; never mark success or penalize breakers on cancellation.
        self.keyhub.add_stream_token_usage(&self.provider, &self.api_key, prompt, completion);
        tracing::info!(request_id = %self.request_id, attempt_index = self.attempt_index,
            provider = %self.provider, model = %self.model, key_id = %key_fingerprint(&self.api_key),
            stage = "attempt_end", outcome = "stream_dropped",
            elapsed_ms = self.started.elapsed().as_millis() as u64,
            prompt_tokens = ?prompt, completion_tokens = ?completion,
            prompt_tokens_source = if self.usage.0.is_some() { "reported" } else { "estimated" },
            completion_tokens_source = if self.usage.1.is_some() { "reported" } else { "estimated" },
            billing_complete = false, "Committed stream dropped before settlement");
        record_request_attempt(&self.model_meta, &self.request_id, self.attempt_index,
            &self.provider, &self.model, &self.api_key, false, "stream_dropped",
            None, None, None, self.attempt_index > 1);
    }
}

#[cfg(test)]
mod stream_cancellation_tests {
    use super::*;

    #[test]
    fn observed_usage_prefers_reported_values_over_estimates() {
        let mut guard = StreamCancellationGuard::new(
            std::sync::Arc::new(KeyHub::new(crate::config::RoutingConfig::default())),
            None, "test", 1, "test", "model", "dummy", 10, std::time::Instant::now());
        guard.observe(&bytes::Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"content\":\"abcdefgh\"}}]}\n\n"));
        assert_eq!(guard.observed_usage(), (Some(10), Some(2)));
        guard.observe(&bytes::Bytes::from_static(b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":3}}\n\n"));
        assert_eq!(guard.observed_usage(), (Some(12), Some(3)));
        guard.disarm();
        assert!(!guard.armed);
    }

    #[test]
    fn drop_accounts_partial_tokens_without_penalizing_key_and_disarm_prevents_double_charge() {
        let hub = std::sync::Arc::new(KeyHub::new(crate::config::RoutingConfig::default()));
        hub.register_provider("test", vec![crate::config::KeyConfig::from("dummy")]);
        let lease = hub.reserve_key_with_tokens("test", "dummy", 30).unwrap();
        let mut guard = StreamCancellationGuard::new(
            hub.clone(), None, "cancel", 1, "test", "model", "dummy", 10, std::time::Instant::now());
        guard.observe(&bytes::Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"content\":\"abcdefgh\"}}]}\n\n"));
        drop(guard);
        drop(lease);
        let snapshot = hub.snapshot();
        let key = &snapshot[0].1[0];
        assert_eq!(key.rpd_count, 1);
        assert_eq!(key.tpd_prompt_count, 10);
        assert_eq!(key.tpd_completion_count, 2);
        assert_eq!(key.total_fail_count, 0);
        assert_eq!(key.success_count, 0);
        assert_eq!(key.status, crate::models::KeyStatus::Available);
        assert_eq!(hub.pending_tokens_for_key_id("test", &key_fingerprint("dummy")), 0);

        let mut normal = StreamCancellationGuard::new(
            hub.clone(), None, "normal", 2, "test", "model", "dummy", 99, std::time::Instant::now());
        normal.disarm();
        drop(normal);
        assert_eq!(hub.snapshot()[0].1[0].tpd_prompt_count, 10);
    }
}

pub static ROUTER_CANDIDATE_COUNTER: AtomicU64 = AtomicU64::new(0);
#[allow(dead_code)] // Reserved: cross-provider fallback guard
const ALLOW_UNVERIFIED_CROSS_PROVIDER_FALLBACK: bool = false;

#[allow(clippy::too_many_arguments)]
pub fn record_model_usage(
    model_meta: &Option<ModelMetaStore>,
    provider: &str,
    model: &str,
    success: bool,
    prompt_tokens: Option<u32>,
    completion_tokens: Option<u32>,
    tokens_reported: impl Into<crate::metadata::usage::TokenSources>,
    latency_ms: Option<u64>,
) {
    if let Some(meta) = model_meta {
        meta.learn_from_request_with_token_source(
            provider,
            model,
            success,
            prompt_tokens.map(i64::from),
            completion_tokens.map(i64::from),
            tokens_reported,
            latency_ms.unwrap_or_default() as i64,
        );
        let _ = meta.record_task_usage(
            provider,
            model,
            None,
            "general",
            success,
            latency_ms.unwrap_or_default() as i64,
            prompt_tokens.map(i64::from),
            completion_tokens.map(i64::from),
        );
    }
}

/// 只写 `model_usage`（请求级），不写 `model_task_stats` 的 `general` 行。
///
/// 用途：`/auto` 的候选失败。`/auto` 的 `model_task_stats` 用
/// `balanced`/`coding`/… 这些 task_kind 记，如果再写 `general` 会让
/// `general` 混进 `/auto` 的尝试级数据，`/v1` 的统计就失真了。
/// 但 `model_usage` 必须看到 `/auto` 的失败，否则 `model_usage`
/// 只反映 `/v1`，成功率虚高到 99.9%。
pub fn record_usage_failure(
    model_meta: &Option<ModelMetaStore>,
    provider: &str,
    model: &str,
    latency_ms: Option<u64>,
) {
    if let Some(meta) = model_meta {
        meta.learn_from_request_with_token_source(
            provider,
            model,
            false,
            None,
            None,
            false,
            latency_ms.unwrap_or_default() as i64,
        );
    }
}

/// Serialize actual failures that may create a positive deployment cooldown
/// with explicit restore before either live authority mutation or ledger write.
pub(crate) fn begin_deployment_attempt<'a>(
    model_meta: &'a Option<ModelMetaStore>, provider: &str, api_key: &str, error: &GatewayError,
    force_order: bool,
) -> Option<crate::metadata::store::AuthAttemptGuard<'a>> {
    let meta = model_meta.as_ref()?;
    let positive = force_order
        || attempt_ledger_cooldown_seconds(error).is_some_and(|seconds| seconds>0);
    meta.begin_deployment_attempt(provider, api_key, error, positive)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn record_request_attempt(
    model_meta: &Option<ModelMetaStore>,
    request_id: &str,
    attempt_index: i64,
    provider: &str,
    model: &str,
    api_key: &str,
    success: bool,
    error_category: &str,
    http_status: Option<u16>,
    error_message: Option<&str>,
    cooldown_seconds: Option<i64>,
    fallback: bool,
) {
    record_request_attempt_with_auth(model_meta, request_id, attempt_index, provider, model, api_key,
        success, error_category, http_status, error_message, cooldown_seconds, fallback, None);
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn record_request_attempt_with_auth(
    model_meta: &Option<ModelMetaStore>,
    request_id: &str,
    attempt_index: i64,
    provider: &str,
    model: &str,
    api_key: &str,
    success: bool,
    error_category: &str,
    http_status: Option<u16>,
    error_message: Option<&str>,
    cooldown_seconds: Option<i64>,
    fallback: bool,
    auth: Option<&crate::metadata::store::AuthAttemptGuard<'_>>,
) {
    // Keep the diagnostic event even when the optional SQLite store is down.
    tracing::info!(
        request_id, attempt_index, provider, model,
        key_id = %key_fingerprint(api_key),
        stage = "attempt_ledger", success, error_category,
        http_status = ?http_status, cooldown_seconds = ?cooldown_seconds, fallback,
        "Upstream attempt accounting"
    );
    let Some(meta) = model_meta else {
        return;
    };
    if let Err(error) = meta.record_request_attempt_owned(
        request_id,
        attempt_index,
        provider,
        model,
        &key_fingerprint(api_key),
        success,
        error_category,
        http_status,
        error_message,
        cooldown_seconds,
        fallback,
        auth,
    ) {
        tracing::warn!(
            request_id,
            provider,
            model,
            error = %error,
            "Failed to record request attempt"
        );
    }
}

pub fn real_model_key_cooldown_reason(error: &GatewayError) -> Option<&'static str> {
    use crate::error_classifier::ErrorKind;
    use crate::error_classifier::classify_error;

    let classified = classify_error(
            error.http_status(),
            &reqwest::header::HeaderMap::new(),
            &error.to_string(),
        );

    match classified {
        ErrorKind::RateLimitTransient => Some("rate_limit"),
        // Upstream shared-pool limits belong to the provider, not this key:
        // never bench the key for them.
        ErrorKind::UpstreamSharedRateLimit => None,
        // An entitlement refusal says nothing about the credential, so the key must
        // not be benched for it.
        ErrorKind::ModelNotEntitled => None,
        ErrorKind::QuotaExhausted => Some("quota_exhausted"),
        ErrorKind::ServerError => Some("server_error"),
        ErrorKind::Timeout => Some("timeout"),
        ErrorKind::ContentPolicy => Some("content_policy"),
        ErrorKind::ContextWindowExceeded => Some("context_window"),
        // The caller's request was malformed — nothing to cool down.
        ErrorKind::RequestInvalid => None,
        ErrorKind::AuthenticationFailed => Some("auth_failed"),
        ErrorKind::ConnectionError => Some("connection_error"),
        ErrorKind::Unknown => Some("unknown"),
    }
}

/// Legacy Chat Completions function calls carry JSON-object arguments rather
/// than visible text. Keep this stricter than merely observing a field.
pub(crate) fn valid_legacy_function_parts(name: &str, arguments: &str) -> bool {
    !name.trim().is_empty()
        && serde_json::from_str::<serde_json::Value>(arguments)
            .is_ok_and(|value| value.is_object())
}

pub(crate) fn has_meaningful_choice_error(choice: &serde_json::Value) -> bool {
    choice.get("error").is_some_and(|error| match error {
        serde_json::Value::Object(fields) => !fields.is_empty(),
        serde_json::Value::String(message) => !message.trim().is_empty(),
        _ => !error.is_null(),
    })
}

pub(crate) fn valid_legacy_function_choice(choice: &serde_json::Value) -> bool {
    !has_meaningful_choice_error(choice)
        && choice.get("finish_reason").and_then(serde_json::Value::as_str) == Some("function_call")
        && choice.pointer("/message/function_call").is_some_and(|call| {
            let name = call.get("name").and_then(serde_json::Value::as_str);
            let arguments = call.get("arguments").and_then(serde_json::Value::as_str);
            name.zip(arguments).is_some_and(|(name, arguments)| valid_legacy_function_parts(name, arguments))
        })
}

/// Whether a completion response carries no usable output.
pub fn is_empty_completion(body: &serde_json::Value) -> bool {
    let choices = match body.get("choices").and_then(|choices| choices.as_array()) {
        Some(choices) if !choices.is_empty() => choices,
        // No choices at all: nothing was produced.
        _ => return true,
    };

    // Only when *every* choice is empty is the response unusable.
    choices.iter().all(|choice| {
        let Some(message) = choice.get("message") else {
            return true;
        };
        let has_content = match message.get("content") {
            Some(serde_json::Value::String(text)) => !text.trim().is_empty(),
            Some(serde_json::Value::Null) | None => false,
            // Structured content (multimodal parts) counts as content.
            Some(_) => true,
        };
        let has_tool_calls = message
            .get("tool_calls")
            .and_then(|calls| calls.as_array())
            .is_some_and(|calls| !calls.is_empty());
        // Reasoning models spend the budget before emitting visible text, so a small
        // `max_tokens` legitimately yields an empty `content` alongside a full reasoning
        // trace. The model did answer — this is not a dropped response, and failing it
        // would turn a caller's short budget into a bogus upstream error.
        let has_reasoning = ["reasoning_content", "reasoning"].iter().any(|field| {
            message
                .get(*field)
                .and_then(|value| value.as_str())
                .is_some_and(|text| !text.trim().is_empty())
        });
        let has_legacy_function_call = body.get("error").is_none_or(serde_json::Value::is_null)
            && valid_legacy_function_choice(choice);
        !has_content && !has_tool_calls && !has_reasoning && !has_legacy_function_call
    })
}

/// Reassemble `tool_calls[].function.arguments` fragments from one SSE chunk.
///
/// Providers stream tool-call arguments as a sequence of JSON string fragments across
/// deltas, so the payload is only meaningful once the body has ended. Fragments are
/// keyed by the tool call's `index` because a response may stream several calls at once.
pub fn accumulate_tool_call_arguments(
    bytes: &bytes::Bytes,
    arguments: &mut std::collections::BTreeMap<i64, String>,
) {
    // A chunk boundary can split a UTF-8 sequence; the fragment completes on the next
    // chunk, so skipping it here loses nothing.
    let Ok(text) = std::str::from_utf8(bytes) else {
        return;
    };
    for line in text.lines() {
        let Some(payload) = line.strip_prefix("data:") else {
            continue;
        };
        let payload = payload.trim();
        if payload.is_empty() || payload == "[DONE]" {
            continue;
        }
        let Ok(event) = serde_json::from_str::<serde_json::Value>(payload) else {
            continue;
        };
        let Some(choices) = event.get("choices").and_then(|choices| choices.as_array()) else {
            continue;
        };
        for choice in choices {
            let Some(calls) = choice
                .get("delta")
                .and_then(|delta| delta.get("tool_calls"))
                .and_then(|calls| calls.as_array())
            else {
                continue;
            };
            for call in calls {
                let index = call.get("index").and_then(|index| index.as_i64()).unwrap_or(0);
                if let Some(fragment) = call
                    .get("function")
                    .and_then(|function| function.get("arguments"))
                    .and_then(|arguments| arguments.as_str())
                {
                    arguments.entry(index).or_default().push_str(fragment);
                }
            }
        }
    }
}

/// Extract `(prompt_tokens, completion_tokens)` from an SSE chunk's usage block.
///
/// A1 修复（2026-11-17）：原捕获逻辑对整帧 `serde_json::from_slice`，而 SSE 帧
/// 是 `data: {...}\n\n`——前缀导致解析必败，usage 永远拿不到（reported 全 0）。
/// 这里与 `accumulate_stream_delta_text` 同构地逐行剥 `data:` 前缀再解析。
/// 非标准流（裸 JSON 块）也兼容：裸 JSON 行没有前缀，`from_str` 直接命中。
pub fn extract_chunk_usage(bytes: &bytes::Bytes) -> (Option<u32>, Option<u32>) {
    let Ok(chunk) = std::str::from_utf8(bytes) else {
        return (None, None);
    };

    for line in chunk.lines() {
        let payload = line.strip_prefix("data:").unwrap_or(line).trim();
        if payload.is_empty() || payload == "[DONE]" {
            continue;
        }
        let Ok(event) = serde_json::from_str::<serde_json::Value>(payload) else {
            continue;
        };
        if let Some(u) = event.get("usage") {
            let prompt = u.get("prompt_tokens").and_then(|x| x.as_u64()).map(|x| x as u32);
            let completion = u
                .get("completion_tokens")
                .and_then(|x| x.as_u64())
                .map(|x| x as u32);
            if prompt.is_some() || completion.is_some() {
                return (prompt, completion);
            }
        }
    }
    (None, None)
}

/// Collect the visible output text of an SSE chunk into `text` (A1, 2026-11-16).
///
/// Streams whose upstream never returns a usage block still consumed real
/// tokens; this accumulator gives the estimation layer its lower bound. It
/// counts `content`, `reasoning_content`, and tool-call names/arguments — all
/// three bill against the provider's completion quota. Malformed or split
/// fragments are skipped, mirroring `accumulate_tool_call_arguments`.
pub fn accumulate_stream_delta_text(bytes: &bytes::Bytes, text: &mut String) {
    let Ok(chunk) = std::str::from_utf8(bytes) else {
        return;
    };

    for line in chunk.lines() {
        let Some(payload) = line.strip_prefix("data:") else {
            continue;
        };
        let payload = payload.trim();
        if payload.is_empty() || payload == "[DONE]" {
            continue;
        }
        let Ok(event) = serde_json::from_str::<serde_json::Value>(payload) else {
            continue;
        };
        let Some(choices) = event.get("choices").and_then(|choices| choices.as_array()) else {
            continue;
        };
        for choice in choices {
            let Some(delta) = choice.get("delta") else {
                continue;
            };
            if let Some(content) = delta.get("content").and_then(|v| v.as_str()) {
                text.push_str(content);
            }
            if let Some(reasoning) = delta.get("reasoning_content").and_then(|v| v.as_str()) {
                text.push_str(reasoning);
            }
            if let Some(calls) = delta.get("tool_calls").and_then(|calls| calls.as_array()) {
                for call in calls {
                    let function = call.get("function");
                    if let Some(name) = function.and_then(|f| f.get("name")).and_then(|v| v.as_str())
                    {
                        text.push_str(name);
                    }
                    if let Some(args) =
                        function.and_then(|f| f.get("arguments")).and_then(|v| v.as_str())
                    {
                        text.push_str(args);
                    }
                }
            }
        }
    }
}

/// Count Unicode characters per complete frame without retaining the whole response.
pub fn accumulate_stream_delta_chars(bytes: &bytes::Bytes, total: &mut u32) {
    let mut text = String::new();
    accumulate_stream_delta_text(bytes, &mut text);
    *total = total.saturating_add(u32::try_from(text.chars().count()).unwrap_or(u32::MAX));
}

#[cfg(test)]
mod stream_character_count_tests {
    use super::*;

    #[test]
    fn incremental_estimate_matches_full_text_and_saturates() {
        let first = bytes::Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"content\":\"abc\"}}]}\n\n");
        let second = bytes::Bytes::from("data: {\"choices\":[{\"delta\":{\"content\":\"中文\",\"reasoning_content\":\"d\"}}]}\n\n");
        let mut count = 0;
        let mut text = String::new();
        for frame in [&first, &second] {
            accumulate_stream_delta_chars(frame, &mut count);
            accumulate_stream_delta_text(frame, &mut text);
        }
        assert_eq!(count, 6);
        assert_eq!(count.div_ceil(4), crate::models::estimate_text_tokens(&text));
        count = u32::MAX - 1;
        accumulate_stream_delta_chars(&first, &mut count);
        assert_eq!(count, u32::MAX);
    }
}

/// The index of the first tool call whose accumulated arguments are not valid JSON.
///
/// A truncated payload reaches consumers as a finished tool call, so the stream is
/// failed rather than delivered. Tool calls that streamed no arguments at all are
/// skipped: there is nothing to validate.
pub fn first_incomplete_tool_call_arguments(
    arguments: &std::collections::BTreeMap<i64, String>,
) -> Option<i64> {
    arguments.iter().find_map(|(index, arguments)| {
        let trimmed = arguments.trim();
        if trimmed.is_empty() {
            return None;
        }
        serde_json::from_str::<serde_json::Value>(trimmed)
            .is_err()
            .then_some(*index)
    })
}

pub fn is_request_size_error(error: &GatewayError) -> bool {
    let msg = error.to_string().to_lowercase();
    msg.contains("too large")
        || msg.contains("payload too large")
        || msg.contains("413")
        || msg.contains("max_tokens")
        || msg.contains("context length")
}

pub fn blocks_sibling_candidates_for_request(provider: &str, error: &GatewayError) -> bool {
    let msg = error.to_string().to_lowercase();
    if msg.contains("model not found")
        || msg.contains("model_not_found")
        || msg.contains("unsupported model")
        || msg.contains("invalid model")
        // Providers phrase this in their own words. "<id> is not a valid model ID"
        // (measured from an OpenAI-compatible provider) is the same fact as "invalid
        // model", and missing it meant a model-level error was retried on every
        // sibling key — burning healthy keys on a request that could never succeed.
        || msg.contains("not a valid model")
        || msg.contains("invalid model id")
    {
        return true;
    }
    if provider == "openrouter" {
        let msg = error.to_string().to_lowercase();
        if msg.contains("free tier") || msg.contains("paid tier") {
            return true;
        }
    }
    false
}

pub fn should_force_key_cooldown_for_stream_body(error: &GatewayError) -> bool {
    let msg = error.to_string().to_lowercase();
    msg.contains("stream")
        && (msg.contains("cancelled")
            || msg.contains("aborted")
            || msg.contains("timeout")
            || msg.contains("disconnected"))
}

/// Check if model supports vision based on metadata or model name.
pub fn model_supports_vision(model: &str) -> bool {
    model.to_lowercase().contains("vision")
        || model.to_lowercase().contains("vl")
        || model.to_lowercase().contains("visual")
}

/// Strip OpenRouter pricing suffixes from model names.
/// OpenRouter appends `:free`, `:paid`, `:extended` etc. to model IDs,
/// but backend providers (NVIDIA NIM, GitHub Models) use the bare model name.
pub fn strip_or_suffixes(model: &str) -> String {
    if let Some(colon_pos) = model.rfind(':') {
        let suffix = &model[colon_pos + 1..];
        if matches!(suffix, "free" | "paid" | "extended") {
            return model[..colon_pos].to_string();
        }
    }
    model.to_string()
}

/// Check if model has OpenRouter pricing suffix.
pub fn has_openrouter_suffix(model: &str) -> bool {
    if let Some(colon_pos) = model.rfind(':') {
        let suffix = &model[colon_pos + 1..];
        matches!(suffix, "free" | "paid" | "extended")
    } else {
        false
    }
}

/// Check if model is an OpenRouter aggregate model (routes to multiple providers).
pub fn is_openrouter_aggregate_model(model: &str) -> bool {
    model.starts_with("openrouter/")
        || model.starts_with("openai/")
        || model.starts_with("anthropic/")
        || model.starts_with("google/")
        || model.starts_with("meta-llama/")
        || model.starts_with("mistralai/")
}

/// Generate candidate model IDs for resolution (including stripped variants).
pub fn candidate_model_ids(model: &str) -> Vec<String> {
    let mut ids = vec![model.to_string()];
    let stripped = strip_or_suffixes(model);
    if stripped != model {
        ids.push(stripped);
    }
    ids
}

pub fn push_candidate_models(
    models: &mut Vec<String>,
    provider: &str,
    model: &str,
) {
    let ids = candidate_model_ids(model);
    for id in ids {
        models.push(format!("{}::{}", provider, id));
    }
}

/// Check if a model is unsafe for automatic fallback.
pub fn is_unsafe_auto_fallback_model(provider: &str, model: &str) -> bool {
    let model_lower = model.to_lowercase();
    let provider_lower = provider.to_lowercase();

    // Models that are known to be problematic or have special requirements
    if model_lower.contains("instruct") && provider_lower == "openrouter" {
        return true;
    }
    if model_lower.contains("base") && !model_lower.contains("instruct") {
        return true;
    }
    if model_lower.contains("raw") || model_lower.contains("uncensored") {
        return true;
    }
    false
}

/// Score for automatic fallback model selection.
pub fn auto_fallback_model_score(provider: &str, model: &str) -> (u32, String) {
    let mut score: u32 = 0;
    let mut reason = String::new();

    // Prefer models without special suffixes
    if !has_openrouter_suffix(model) {
        score += 10;
        reason.push_str("no_suffix;");
    }

    // Prefer stable providers
    if provider == "nvidia" || provider == "openrouter" {
        score += 5;
        reason.push_str("stable_provider;");
    }

    // Prefer models with common names
    let model_lower = model.to_lowercase();
    if model_lower.contains("chat") || model_lower.contains("instruct") {
        score += 3;
        reason.push_str("chat_model;");
    }

    (score, reason)
}

/// Build the model name to send to a specific resolved provider.
pub fn model_for_resolved_provider(provider_name: &str, model: &str) -> String {
    // For OpenRouter, keep the full model name including suffixes
    if provider_name == "openrouter" {
        return model.to_string();
    }
    // For other providers, reconstruct the full model name with provider prefix
    // if the model doesn't already have it (since resolve strips it)
    let full_model = if model.contains('/') {
        model.to_string()
    } else {
        format!("{}/{}", provider_name, model)
    };
    // Also strip OpenRouter pricing suffixes
    strip_or_suffixes(&full_model)
}

/// Create a unique key for tracking deployment state.
#[derive(Debug, Clone, Hash, Eq, PartialEq)]
pub struct DeploymentStateKey {
    pub provider: String,
    pub model: String,
    pub key_id: String,
}

/// Calculate the cooldown time for a model deployment based on its failure state.
/// Can also be called with provider, error, and fallback cooldown for adaptive routing.
pub fn model_deployment_cooldown_seconds(
    provider: &str,
    error: &GatewayError,
    fallback_cooldown: i64,
) -> u64 {
    model_deployment_cooldown_seconds_with(provider, error, fallback_cooldown, true)
}

/// Same as [`model_deployment_cooldown_seconds`], but lets the caller decide
/// whether an upstream `Retry-After` may extend the cooldown.
///
/// `honor_retry_after` comes from `routing.retry.honor_retry_after` (defaults
/// to true). When it is on, a 429 that says "retry in 300s" parks the key for
/// 300s instead of the 60s floor — without this, every throttled request is
/// retried five times against the very quota that is already exhausted.
pub fn model_deployment_cooldown_seconds_with(
    _provider: &str,
    error: &GatewayError,
    fallback_cooldown: i64,
    honor_retry_after: bool,
) -> u64 {
    use crate::error_classifier::classify_error;
    let classified = classify_error(
        error.http_status(),
        &reqwest::header::HeaderMap::new(),
        &error.to_string(),
    );
    if classified == crate::error_classifier::ErrorKind::Unknown {
        return fallback_cooldown.max(60) as u64;
    }
    classified
        .cooldown_with_retry_after(error.retry_after_seconds(), honor_retry_after)
        .as_secs()
}

/// Backward compatible version for DeploymentStateRow
pub fn model_deployment_cooldown_seconds_from_state(state: Option<&DeploymentStateRow>) -> u64 {
    match state {
        Some(state) if state.cooldown_until.is_some() => {
            let now = chrono::Utc::now().timestamp();
            let cooldown_until = state.cooldown_until.unwrap_or(0);
            if cooldown_until > now {
                (cooldown_until - now) as u64
            } else {
                0
            }
        }
        _ => 0,
    }
}

/// C5（2026-11-19）：死请求发前校验。返回 Some(原因) 表示应直接 400，不出网。
///
/// 账本实证：近 5 天 91 条上游 400 全是请求侧问题（「Input must have at least
/// 1 token」×20 等）。这类请求烧一次候选尝试、污染模型错误统计、拖慢失败反馈。
/// 判定只拦「必然 0 token」的死请求，任何识别不了的形态一律放行（宁漏不误杀）：
/// - messages 为空；
/// - sanitize 之后所有消息都没有有效内容（无文本、无 tool_calls、无其他模态），
///   且请求没带工具定义（包含旧版 functions）。已知的 assistant 扩展载荷也不能误判为死请求。
pub(crate) fn validate_chat_request_shape(
    request: &crate::models::ChatCompletionRequest,
) -> Option<String> {
    if request.messages.is_empty() {
        return Some("messages must not be empty".to_string());
    }
    let nonempty_text = |value: Option<&serde_json::Value>| {
        value.and_then(|v| v.as_str()).is_some_and(|s| !s.trim().is_empty())
    };
    let has_tools = request
        .extra
        .get("tools")
        .and_then(|v| v.as_array())
        .map_or(false, |a| !a.is_empty())
        || request.extra.get("functions").and_then(|v| v.as_array())
            .is_some_and(|functions| functions.iter().any(|f| nonempty_text(f.get("name"))));
    if has_tools {
        return None;
    }
    let has_payload = request.messages.iter().any(|m| {
        message_content_has_payload(&m.content)
            || m.tool_calls
                .as_ref()
                .and_then(|v| v.as_array())
                .map_or(false, |a| !a.is_empty())
            // These are documented assistant payloads forwarded by ChatMessage.extra.
            // Do not let unrelated flattened metadata bypass C5.
            || (m.role == "assistant" && (
                m.extra.get("function_call").is_some_and(|call| {
                    nonempty_text(call.get("name"))
                        && call.get("arguments").and_then(|v| v.as_str()).is_some()
                })
                || nonempty_text(m.extra.get("refusal"))
                || m.extra.get("audio").is_some_and(|audio| nonempty_text(audio.get("id")))
            ))
    });
    if has_payload {
        None
    } else {
        Some("messages carry no content (upstream would reject with 0 tokens)".to_string())
    }
}

fn message_content_has_payload(value: &serde_json::Value) -> bool {
    match value {
        serde_json::Value::Null => false,
        serde_json::Value::String(s) => !s.trim().is_empty(),
        serde_json::Value::Array(parts) => parts.iter().any(content_part_has_payload),
        other => content_part_has_payload(other),
    }
}

fn content_part_has_payload(part: &serde_json::Value) -> bool {
    match part {
        serde_json::Value::String(s) => !s.trim().is_empty(),
        serde_json::Value::Object(map) => match map.get("type").and_then(|t| t.as_str()) {
            // 明确是 text part：看 text 本身是否非空
            Some("text") => part
                .get("text")
                .and_then(|t| t.as_str())
                .map_or(false, |s| !s.trim().is_empty()),
            // 明确的非文本模态（image_url/audio/file/document…）：有 type 就算有效
            Some(other_type) => !other_type.trim().is_empty(),
            // 无 type 或不认识的形态：放行，不误杀
            None => true,
        },
        _ => true,
    }
}

/// C5：清洗多模态 parts 里 `{"type":"text","text":null}` 形态（上游 400
/// 「text content parts must carry a string text (got null)」的直接成因）。
/// 只删「type=text 且 text 为 null/缺失」的 part，其余原样透传；返回是否有改动。
pub(crate) fn sanitize_null_text_parts(request: &mut crate::models::ChatCompletionRequest) -> bool {
    let mut changed = false;
    for m in &mut request.messages {
        if let serde_json::Value::Array(parts) = &m.content {
            let kept: Vec<_> = parts
                .iter()
                .filter(|p| {
                    !matches!(
                        p.get("type").and_then(|t| t.as_str()),
                        Some("text")
                            if p.get("text").map_or(true, |t| t.is_null())
                    )
                })
                .cloned()
                .collect();
            if kept.len() != parts.len() {
                changed = true;
                let had_others = !kept.is_empty();
                m.content = if had_others {
                    serde_json::Value::Array(kept)
                } else {
                    // 全是 null text → 清洗成空串，交给发前校验定性
                    serde_json::Value::String(String::new())
                };
            }
        }
    }
    changed
}

/// C2（2026-11-19）：/v1 attempt 账本的 429 冷却值。
///
/// `record_request_attempt` 的 `cooldown_seconds` 列此前在 /v1 的三个失败点
/// 全部硬编码 `None`——R49 三级冷却（Retry-After > provider-rules > 阶梯）在
/// /v1 账本侧完全不可见（线上 429 后 129/129 全 NULL）。/auto 路径早已通过
/// `report_real_model_key_cooldown_with` 的返回值记账；本函数把同一套语义
/// 提供给 /v1 的记账调用点，**只读不改状态**（状态机仍由
/// `report_gateway_error` / `record_stream_failure` 独自驱动，调用顺序不变）。
///
/// 取值语义与 keyhub 429 分支一致：
/// - 上游 `Retry-After`（权威值）存在 → 用它；
/// - 否则用分类器冷却（ErrorKind::default_cooldown，与 /auto 侧
///   `model_deployment_cooldown_seconds_with` 同源——阶梯/R49 规则库覆盖
///   在 key 状态机内生效，账本记录的是分类器基准值）；
/// - 非 429/401 类错误 → None（没有「冷却」语义可记）。
pub(crate) fn attempt_ledger_cooldown_seconds(error: &GatewayError) -> Option<i64> {
    use crate::error_classifier::classify_error;
    let status = error.http_status();
    // 只给「key 被惩罚/锁死」类错误记冷却值：429 族（含额度耗尽）与真鉴权失效。
    // WAF/区域 403、请求侧 400 都不在内——它们不锁 key，记值会误导。
    let is_rate_or_auth = status == 429
        || error.category() == "quota_exhausted"
        || status == 401
        || (status == 403 && error.is_auth_failure());
    if !is_rate_or_auth {
        return None;
    }
    // 额度耗尽的真实锁定期：优先上游 Retry-After，否则按 provider 配置的重置边界，兜底 1h（而非死板 24h）。
    if error.category() == "quota_exhausted" {
        let cooldown_s = error
            .retry_after_seconds()
            .map(|ra| ra.clamp(1, 3600))
            .unwrap_or_else(|| {
                crate::limit_policy::policy_for("") // provider unknown here, use default
                    .reset_boundary_utc
                    .map(|rb| rb.seconds_until_next(chrono::Utc::now().timestamp() as u64).clamp(60, 86400))
                    .unwrap_or(3600)
            });
        return Some(cooldown_s as i64);
    }
    let classified = classify_error(status, &reqwest::header::HeaderMap::new(), &error.to_string());
    let seconds = error
        .retry_after_seconds()
        .map(|ra| classified.cooldown_with_retry_after(Some(ra), true).as_secs())
        .unwrap_or_else(|| classified.cooldown_with_retry_after(None, false).as_secs());
    Some(seconds as i64)
}

/// Report the real model key cooldown for a given error.
/// Returns the cooldown seconds if a cooldown was applied.
pub fn report_real_model_key_cooldown(
    keyhub: &KeyHub,
    provider: &str,
    key: &str,
    _model: &str,
    error: &GatewayError,
) -> Option<u64> {
    report_real_model_key_cooldown_with(keyhub, provider, key, _model, error, true)
}

/// Same as [`report_real_model_key_cooldown`], but lets the caller decide
/// whether an upstream `Retry-After` may extend the cooldown.
pub fn report_real_model_key_cooldown_with(
    keyhub: &KeyHub,
    provider: &str,
    key: &str,
    _model: &str,
    error: &GatewayError,
    honor_retry_after: bool,
) -> Option<u64> {
    if let Some(reason) = real_model_key_cooldown_reason(error) {
        keyhub.record_model_error(provider, key, reason);
        // An exhausted quota is a key-level fact, not a model-level one: the
        // account has no balance left, so the key must be locked for the full
        // window instead of the 1h default cooldown. The adaptive path would
        // otherwise skip `report_gateway_error` and only get 1h.
        if reason == "quota_exhausted" {
            let cooldown_s = keyhub.report_quota_exhausted(provider, key, error.http_status(), error.retry_after_seconds());
            return Some(cooldown_s);
        }
        // Explicit upstream Key-local throttling must reach the same atomic
        // KeyHub gate used by Standard. A diagnostic duration alone does not
        // prevent another Auto request from immediately reserving this Key.
        // Leave unknown delays, quota exhaustion and provider-wide throttling
        // on their existing paths.
        if reason == "rate_limit" && error.is_key_attributable_failure()
            && honor_retry_after
            && let GatewayError::HttpError {
                status: 429, retry_after_seconds: Some(delay), ..
            } = error
            && *delay > 0
        {
            keyhub.report_failure_with_retry_after(provider, key, 429, Some(*delay));
            return Some(*delay);
        }
        use crate::error_classifier::classify_error;
        let classified = classify_error(
            error.http_status(),
            &reqwest::header::HeaderMap::new(),
            &error.to_string(),
        );
        Some(
            classified
                .cooldown_with_retry_after(error.retry_after_seconds(), honor_retry_after)
                .as_secs(),
        )
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_key_retry_after_updates_admission_without_cooling_sibling() {
        let hub = KeyHub::new(crate::config::RoutingConfig::default());
        hub.register_provider("loopback", vec![
            serde_yaml::from_str("value: fake-a\ntier: free\n").unwrap(),
            serde_yaml::from_str("value: fake-b\ntier: free\n").unwrap(),
        ]);
        let local = GatewayError::http_error(429, "Rate limited", Some(10));
        assert_eq!(report_real_model_key_cooldown_with(&hub, "loopback", "fake-a", "m", &local, true), Some(10));
        let shared = GatewayError::http_error(429, "upstream_provider_shared_pool: Rate limited", Some(10));
        assert_eq!(report_real_model_key_cooldown_with(&hub, "loopback", "fake-b", "m", &shared, true), None);
        let text_hint = GatewayError::http_error(429, "Rate limited; retry-after: 10", None);
        report_real_model_key_cooldown_with(&hub, "loopback", "fake-b", "m", &text_hint, true);
        report_real_model_key_cooldown_with(&hub, "loopback", "fake-b", "m", &local, false);
        let snapshot = hub.snapshot();
        let keys = &snapshot[0].1;
        let a_id = crate::keyhub::key_fingerprint("fake-a");
        let b_id = crate::keyhub::key_fingerprint("fake-b");
        let a = keys.iter().find(|key| key.key_id == a_id).unwrap();
        let b = keys.iter().find(|key| key.key_id == b_id).unwrap();
        assert_eq!(a.cooldown_source.as_deref(), Some("upstream_retry_after"));
        assert_eq!(a.cooldown_until.unwrap() - a.status_updated_at.unwrap(), 10);
        assert_eq!(a.fail_count, 1);
        assert_eq!(b.cooldown_until, None);
    }

    #[test]
    fn insufficient_balance_429_is_a_key_level_cooldown() {
        // Regression: modelscope answers 429 `insufficient balance` for a key
        // with no credits left. The adaptive path calls this helper first and
        // only falls back to `report_gateway_error` when it returns None, so a
        // 429 that was not recognised here would just get the 1h model cooldown
        // and the next request would hit the same dead key again.
        let error = GatewayError::http_error(
            429,
            r#"{"error":{"message":"insufficient balance","request_id":"81afcfcc"}}"#,
            None,
        );
        assert_eq!(
            real_model_key_cooldown_reason(&error),
            Some("quota_exhausted")
        );
    }

    #[test]
    fn c5_validates_dead_requests_and_sanitizes_null_text_parts() {
        use crate::models::{ChatCompletionRequest, ChatMessage};
        let msg = |content: serde_json::Value| ChatMessage {
            role: "user".into(),
            content,
            name: None,
            tool_calls: None,
            tool_call_id: None,
            extra: serde_json::Map::new(),
        };
        let req = |messages: Vec<ChatMessage>| ChatCompletionRequest {
            model: "m".into(),
            messages,
            temperature: None,
            top_p: None,
            n: None,
            stream: Some(false),
            stop: None,
            max_tokens: None,
            presence_penalty: None,
            frequency_penalty: None,
            user: None,
            request_id: None,
            agent_name: None,
            extra: serde_json::Map::new(),
        };
        // 空 messages → 拦
        assert!(validate_chat_request_shape(&req(vec![])).is_some());
        // 全空 content → 拦
        assert!(validate_chat_request_shape(&req(vec![msg(serde_json::json!(""))])).is_some());
        assert!(validate_chat_request_shape(&req(vec![msg(serde_json::json!([
            {"type": "text", "text": null}
        ]))]))
        .is_some());
        // 正常文本 → 放
        assert!(validate_chat_request_shape(&req(vec![msg(serde_json::json!("hi"))])).is_none());
        // tool_calls 消息 → 放
        let mut tc = msg(serde_json::json!(null));
        tc.tool_calls = Some(serde_json::json!([{"id": "1"}]));
        assert!(validate_chat_request_shape(&req(vec![tc])).is_none());
        // 图像模态 part → 放
        assert!(
            validate_chat_request_shape(&req(vec![msg(serde_json::json!([
                {"type": "image_url", "image_url": {"url": "https://x/y.png"}}
            ]))]))
            .is_none()
        );
        // sanitize：null text part 被删、其他 parts 保留
        let mut mixed = req(vec![msg(serde_json::json!([
            {"type": "text", "text": null},
            {"type": "text", "text": "hi"},
            {"type": "image_url", "image_url": {"url": "u"}}
        ]))]);
        assert!(sanitize_null_text_parts(&mut mixed));
        assert_eq!(
            mixed.messages[0].content,
            serde_json::json!([
                {"type": "text", "text": "hi"},
                {"type": "image_url", "image_url": {"url": "u"}}
            ])
        );
        // 混合清洗后不再算死请求
        assert!(validate_chat_request_shape(&mixed).is_none());
        // 无改动形态（纯字符串）不动
        let mut plain = req(vec![msg(serde_json::json!("hello"))]);
        assert!(!sanitize_null_text_parts(&mut plain));
        assert_eq!(plain.messages[0].content, serde_json::json!("hello"));
    }

    #[test]
    fn attempt_ledger_cooldown_covers_429_quota_and_auth_only() {
        // C2 回归：/v1 账本的 429 冷却值帮助函数。
        // 429 带 Retry-After → 权威值（与分类器基准取大）；
        // 429 无 Retry-After → 分类器基准 60s；
        // 额度耗尽 → 优先上游 Retry-After，其次 provider 重置边界，兜底 1h（不再死板 24h）；
        // 请求侧 400 / WAF 403 不锁 key → None。
        let with_ra = GatewayError::http_error(429, "rate limit exceeded", Some(300));
        assert_eq!(attempt_ledger_cooldown_seconds(&with_ra), Some(300));
        let plain = GatewayError::http_error(429, "rate limit exceeded", None);
        assert_eq!(attempt_ledger_cooldown_seconds(&plain), Some(60));
        let quota = GatewayError::http_error(
            429,
            r#"{"error":{"message":"insufficient balance"}}"#,
            None,
        );
        // Without provider config in test context, falls back to 1h (3600s)
        assert_eq!(attempt_ledger_cooldown_seconds(&quota), Some(3600));
        let bad_req = GatewayError::http_error(400, "Input must have at least 1 token", None);
        assert_eq!(attempt_ledger_cooldown_seconds(&bad_req), None);
        let waf = GatewayError::http_error(
            403,
            r#"{"error":{"message":"Cloudflare blocked the request"}}"#,
            None,
        );
        assert_eq!(attempt_ledger_cooldown_seconds(&waf), None);
    }
}

#[cfg(test)]
mod legacy_function_response_tests {
    use super::*;
    #[test]
    fn legacy_function_requires_complete_named_json_object() {
        for (call, finish, empty) in [
            (serde_json::json!({"name":"lookup","arguments":"{}"}), "function_call", false),
            (serde_json::json!({"name":"lookup","arguments":"{\"city\":\"Tokyo\"}"}), "function_call", false),
            (serde_json::json!({"name":"","arguments":""}), "function_call", true),
            (serde_json::json!({"name":"lookup","arguments":"{"}), "function_call", true),
            (serde_json::json!({"name":"lookup","arguments":"[]"}), "function_call", true),
            (serde_json::json!({"name":"lookup","arguments":{}}), "function_call", true),
            (serde_json::Value::Null, "function_call", true),
            (serde_json::json!({"name":"lookup","arguments":"{}"}), "error", true),
        ] {
            let body = serde_json::json!({"choices":[{"message":{"content":null,"function_call":call},"finish_reason":finish}]});
            assert_eq!(is_empty_completion(&body), empty, "{body}");
        }
    }
    #[test]
    fn legacy_function_does_not_promote_error_payloads() {
        let mut body = serde_json::json!({"choices":[{"message":{"content":null,"function_call":{"name":"lookup","arguments":"{}"}},"finish_reason":"function_call"}]});
        assert!(!is_empty_completion(&body));
        body["choices"][0]["error"] = serde_json::json!({"message":"upstream error"});
        assert!(is_empty_completion(&body));
        body["choices"][0]["error"] = serde_json::Value::Null;
        body["error"] = serde_json::json!({"message":"upstream error"});
        assert!(is_empty_completion(&body));
    }
}
