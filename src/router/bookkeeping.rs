//! 失败记账辅助（自 chat.rs 迁出，2026-11-23 拆分）
use super::*;
use super::stream::StreamCandidate;
use crate::error_classifier::{classify_error, FailureScope};

pub(crate) fn record_stream_failure(
    cb_registry: &Arc<CircuitBreakerRegistry>,
    keyhub: &Arc<KeyHub>,
    model_meta: &Option<ModelMetaStore>,
    route_learning: &Arc<RouteLearning>,
    _disabled_models: &Arc<parking_lot::RwLock<std::collections::HashMap<String, std::collections::HashSet<String>>>>,
    provider_cb_key: &str,
    key_cb_key: &str,
    provider_name: &str,
    api_key: &str,
    model: &str,
    request_id: &str,
    error: &GatewayError,
    honor_retry_after: bool,
    reported_usage: (Option<u32>, Option<u32>),
) {
    if error.is_client_disconnect() { return; }
    let error_kind = classify_error(
        error.http_status(),
        &reqwest::header::HeaderMap::new(),
        &error.to_string(),
    );

    // Route the failure to whichever tracker is actually responsible for it.
    // A bad credential must not bench the whole model, and an upstream 5xx
    // must not burn a healthy key. Request-shape errors penalize nothing.
    if error_kind.penalizes_provider() {
        cb_registry
            .get_or_create(provider_cb_key)
            .record_failure_with_retry_after(error_kind, error.retry_after_seconds());
    }
    if error_kind.penalizes_key() {
        cb_registry
            .get_or_create(key_cb_key)
            .record_key_failure(error_kind, error, honor_retry_after, provider_name, api_key);

        // Feed key state machine (per-key 429/auth handling, cooldowns).
        keyhub.report_gateway_error(provider_name, api_key, error);
    }

    // Provider/model learning is only meaningful for failures they own.
    if error_kind.failure_scope() != FailureScope::None {
        if let Some(meta) = model_meta {
            meta.learn_from_failure_with_reported_usage(
                provider_name,
                model,
                &error.to_string(),
                error.http_status(),
                reported_usage,
            );
        }

        // Feed route learning (threshold-based auto-disable).
        let _ = route_learning.observe_deployment_failure(
            provider_name,
            model,
            api_key,
            error,
            None,
        );
    }
    tracing::warn!(
        request_id,
        provider = provider_name,
        model,
        key = %crate::keyhub::mask_key(api_key),
        http_status = error.http_status(),
        error_kind = ?error_kind,
        error = %crate::error::sanitize_diagnostic(&error.to_string()),
        "Stream candidate failed"
    );
}

/// 把一次尝试的失败写入 attempt 账本（UI 的请求轨迹依赖它）。
///
/// 首块前失败、首块失败、流中途失败都必须走这里：`record_stream_failure`
/// 只做 breaker/key/learning，不写 attempt 账本，漏掉就会让 UI 里只剩
/// 成功请求，用户以为「失败没发生」。

pub(super) fn record_attempt_failure(
    model_meta: &Option<ModelMetaStore>,
    request_id: &str,
    candidate: &StreamCandidate,
    error: &GatewayError,
) {
    record_attempt_failure_with_auth(model_meta, request_id, candidate, error, None)
}

pub(super) fn record_attempt_failure_with_auth(
    model_meta: &Option<ModelMetaStore>,
    request_id: &str,
    candidate: &StreamCandidate,
    error: &GatewayError,
    auth: Option<&crate::metadata::store::AuthAttemptGuard<'_>>,
) {
    crate::router::core::record_request_attempt_with_auth(
        model_meta,
        request_id,
        candidate.attempt_index,
        &candidate.provider_name,
        &candidate.model,
        &candidate.api_key,
        false,
        error.category(),
        Some(error.http_status()),
        Some(&crate::error::sanitize_diagnostic(&error.to_string())),
        crate::router::core::attempt_ledger_cooldown_seconds(error),
        candidate.attempt_index > 1,
        auth,
    );
}

/// F2（11-14 复盘）：候选**未发出**即被丢弃时的哨兵账本行 + WARN。
///
/// 背景：链上某跳因「全部 key 冷却」被跳过时，原先既不落 attempt 账本也不
/// 打日志（11-14 modelscope 双 key 全废 → 账本里只剩 1 attempt，考古无法
/// 归因，见 docs/02-事故/2026-11-14服务中断复盘.md P6/D2'②）。
/// `api_key=""` 表示渠道级无 key；传具体 key 表示预留失败（并发/竞态）。
pub(super) fn record_candidate_dropped(
    model_meta: &Option<ModelMetaStore>,
    request_id: &str,
    attempt_index: i64,
    provider: &str,
    model: &str,
    api_key: &str,
    reason: &str,
    _had_next_candidate: bool,
) {
    crate::router::core::record_request_attempt(
        model_meta,
        request_id,
        attempt_index,
        provider,
        model,
        api_key,
        false,
        "no_available_key",
        None,
        Some(reason),
        None,
        false,
    );
    tracing::warn!(
        request_id = %request_id,
        provider = %provider,
        model = %model,
        stage = "candidate_dropped",
        reason = %reason,
        "Fallback candidate dropped without dispatch (no available key)"
    );
}

