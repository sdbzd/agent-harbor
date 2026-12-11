//! 流打开与候选类型（自 chat.rs 迁出，2026-11-23 拆分）
use super::*;
const FIRST_CHUNK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
use crate::models::ChatCompletionRequest;
use crate::error_classifier::classify_error;
use crate::router::core::{
    blocks_sibling_candidates_for_request, is_request_size_error,
    should_force_key_cooldown_for_stream_body,
};
use super::bookkeeping::*;
use bytes::Bytes;
use crate::providers::traits::StreamResponse;
use futures::StreamExt;

/// A candidate (provider + key) for a streaming request, with circuit
/// breaker identifiers.
#[derive(Clone)]
pub(super) struct StreamCandidate {
    pub(super) provider_name: String,
    pub(super) api_key: String,
    pub(super) key_cb_key: String,
    pub(super) provider_cb_key: String,
    pub(super) attempt_index: i64,
    /// Canonical model name (without provider prefix) - used to build
    /// the upstream model name via model_for_resolved_provider.
    pub(super) model: String,
}

/// Result of opening a failover-aware stream.
pub(super) enum OpenedStream {
    /// A healthy stream plus its validated first chunk and the candidate used.
    Healthy {
        stream: StreamResponse,
        first: Bytes,
        candidate: StreamCandidate,
        in_flight_guard: crate::keyhub::InFlightGuard,
        probe_permits: (crate::circuit_breaker::ProbePermit, crate::circuit_breaker::ProbePermit),
        attempt_started: std::time::Instant,
    },
    /// Every candidate failed.
    Failed(GatewayError),
}

/// Record a stream attempt failure across all learning systems:
/// circuit breakers, key state, model metadata, and route learning.
#[allow(clippy::too_many_arguments)]

/// Try candidates in order until one yields a healthy first chunk.
///
/// Connection failures and first-chunk failures transparently move to the
/// next candidate. Once a healthy first chunk is observed the stream is
/// committed (success reported) and returned for relaying.
#[allow(clippy::too_many_arguments)]
pub(super) async fn open_failover_stream(
    config: &crate::config::LiveConfig,
    providers: &Arc<DashMap<String, BoxedProvider>>,
    keyhub: &Arc<KeyHub>,
    cb_registry: &Arc<CircuitBreakerRegistry>,
    model_meta: &Option<ModelMetaStore>,
    route_learning: &Arc<RouteLearning>,
    disabled_models: &Arc<parking_lot::RwLock<std::collections::HashMap<String, std::collections::HashSet<String>>>>,
    candidates: &[StreamCandidate],
    request: &ChatCompletionRequest,
    _model: &str,
    request_id: &str,
    _allow_rate_limited_keys: bool,
    stream_end_policies: &std::collections::HashMap<String, crate::config::StreamEndPolicy>,
    budget: &mut crate::router::core::AttemptBudget,
) -> OpenedStream {
    let mut last_error: Option<GatewayError> = None;

    let mut failed_deployments = std::collections::HashSet::new();
    for candidate in candidates {
        if !budget.available() { return OpenedStream::Failed(last_error.unwrap_or_else(|| budget.error())); }
        if failed_deployments.contains(&candidate.provider_cb_key) { continue; }
        let provider = match providers.get(&candidate.provider_name) {
            Some(p) => p,
            None => continue,
        };

        // Send the exact name this provider publishes the model under, taken
        // from its refreshed inventory. The synthesized name is only a
        // last-resort fallback for an inventory that has not been refreshed yet.
        let model_for_provider = keyhub
            .resolve_model_for_provider(&candidate.provider_name, &candidate.model)
            .unwrap_or_else(|| {
                crate::router::core::model_for_resolved_provider(
                    &candidate.provider_name,
                    &candidate.model,
                )
            });

        let pricing = {
            let config = config.load();
            crate::router::core::enforce_model_cost(&config.routing, model_meta.as_ref(),
                &candidate.provider_name, provider.base_url(), &model_for_provider, false)
        };
        if let Err(error) = pricing {
            last_error = Some(error);
            continue;
        }
        // Re-check circuit breakers at attempt time.
        let provider_cb = cb_registry.get_or_create(&candidate.provider_cb_key);
        let key_cb = cb_registry.get_or_create(&candidate.key_cb_key);
        let Some(provider_probe) = provider_cb.acquire() else { continue; };
        let Some(key_probe) = key_cb.acquire() else { continue; };

        let Some(mut in_flight_guard) = keyhub.reserve_key_with_tokens(&candidate.provider_name, &candidate.api_key, crate::models::estimate_chat_reservation(request)) else {
            continue;
        };

        let mut attempt_request = request.clone();
        attempt_request.model = model_for_provider;

        let mut dispatched_candidate = candidate.clone();
        dispatched_candidate.attempt_index = budget.dispatch();
        let candidate = &dispatched_candidate;
        let attempt_started = std::time::Instant::now();
        let candidate_deadline = budget.deadline().min(tokio::time::Instant::now() + FIRST_CHUNK_TIMEOUT);
        tracing::info!(request_id, provider = %candidate.provider_name, model = %candidate.model,
            key_id = %crate::keyhub::key_fingerprint(&candidate.api_key), attempt_index = candidate.attempt_index,
            stage = "attempt_start", "Dispatch upstream stream");
        crate::live_flow::attempt(request_id, &candidate.provider_name, &candidate.model, candidate.attempt_index, "waiting");
        in_flight_guard.mark_dispatched();
        let result = match tokio::time::timeout_at(candidate_deadline,
            provider.chat_stream(&candidate.api_key, attempt_request)).await {
            Ok(result) => result,
            Err(_) if tokio::time::Instant::now() >= budget.deadline() => {
                tracing::info!(request_id, attempt_index = candidate.attempt_index,
                    stage = "stream_open_deadline", phase = "response_headers",
                    elapsed_ms = attempt_started.elapsed().as_millis() as u64,
                    "Stream opening exhausted the request budget");
                let error = budget.error();
                crate::live_flow::attempt(request_id, &candidate.provider_name, &candidate.model, candidate.attempt_index, error.category());
                record_attempt_failure(model_meta, request_id, candidate, &error);
                return OpenedStream::Failed(error);
            }
            Err(_) => Err(GatewayError::Timeout("upstream stream open timed out".into())),
        };

        let headers_elapsed = attempt_started.elapsed();
        let mut stream = match result {
            Ok(stream) => crate::providers::sse::normalize_with_policy(
                stream,
                crate::providers::sse::request_end_policy(
                    stream_end_policies.get(&candidate.provider_name).copied().unwrap_or_default(),
                    request,
                ),
                request.n.unwrap_or(1),
            ),
            Err(error) => {
                in_flight_guard.mark_if_rejected(&error);
                // 首块之前的失败也必须落 attempt 账本：否则 429 余额不足、
                // 连接失败这类错误在 UI 的请求轨迹里完全不可见（用户只看到
                // 成功请求，误以为「失败没发生」）。流中途失败走
                // record_stream_failure，这里补首块前失败，二者不重复。
                crate::live_flow::attempt(request_id, &candidate.provider_name, &candidate.model, candidate.attempt_index, error.category());
                record_attempt_failure(model_meta, request_id, candidate, &error);
                // Connection attempt failed.
                let error_kind = classify_error(
                    error.http_status(),
                    &reqwest::header::HeaderMap::new(),
                    &error.to_string(),
                );
                if error_kind.penalizes_provider() {
                    provider_cb.record_failure_with_retry_after(error_kind, error.retry_after_seconds());
                }
                if error_kind.penalizes_key() {
                    key_cb.record_failure(error_kind);
                }

                if error_kind.penalizes_key() {
                    // A key-attributable failure has to reach the key pool, not just the
                    // in-memory breaker: the breaker is discarded on restart while the
                    // key's status and cooldown are persisted. Reporting only stream-body
                    // errors meant a rate-limited key kept `status: Available`, so every
                    // restart put a throttled key straight back into rotation, and the
                    // admin view showed it as healthy.
                    keyhub.report_gateway_error(
                        &candidate.provider_name,
                        &candidate.api_key,
                        &error,
                    );
                    if should_force_key_cooldown_for_stream_body(&error) {
                        keyhub.record_model_error(
                            &candidate.provider_name,
                            &candidate.api_key,
                            &crate::error::sanitize_diagnostic(&error.to_string()),
                        );
                    }
                }

                if blocks_sibling_candidates_for_request(&candidate.provider_name, &error) {
                    failed_deployments.insert(candidate.provider_cb_key.clone());
                    last_error = Some(error);
                    continue;
                }
                if is_request_size_error(&error) {
                    return OpenedStream::Failed(error);
                }

                let kind = classify_error(error.http_status(), &reqwest::header::HeaderMap::new(), &error.to_string());
                let stop_siblings = matches!(kind, crate::error_classifier::ErrorKind::Timeout
                    | crate::error_classifier::ErrorKind::ConnectionError
                    | crate::error_classifier::ErrorKind::UpstreamSharedRateLimit
                    | crate::error_classifier::ErrorKind::ServerError);
                if stop_siblings { failed_deployments.insert(candidate.provider_cb_key.clone()); }
                tracing::info!(request_id, provider = %candidate.provider_name, model = %candidate.model,
                    key_id = %crate::keyhub::key_fingerprint(&candidate.api_key), attempt_index = candidate.attempt_index,
                    stage = "attempt_end", phase = "response_headers", outcome = "error", error_kind = ?kind, stop_siblings,
                    elapsed_ms = attempt_started.elapsed().as_millis() as u64, "Upstream stream attempt ended before commit");
                last_error = Some(error);
                continue;
            }
        };

        // Probe the first chunk before committing to this candidate.
        // Bounded by FIRST_CHUNK_TIMEOUT: a hung upstream must not stall the
        // whole request — it fails over to the next candidate instead.
        let first_chunk = tokio::time::timeout_at(candidate_deadline, stream.next()).await;
        match first_chunk {
            Ok(Some(Ok(first))) => {
                crate::live_flow::attempt(request_id, &candidate.provider_name, &candidate.model, candidate.attempt_index, "upstream_ready");
                // Healthy first chunk: commit. 请求/成功记账**不在首 chunk**——
                // 审查 N1 修复：移到流完成处（chat_stream_with_fallbacks 的转发
                // loop 收尾分支）并带上末 chunk 的 usage token 数；注释原称
                // 「转发 loop 会记」但该调用从未落地（流式账本 token/请求缺失）。
                // 首 chunk 后流死 → record_stream_failure 记 failed，不双记。
                tracing::info!(request_id, provider = %candidate.provider_name, model = %candidate.model,
                    key_id = %crate::keyhub::key_fingerprint(&candidate.api_key), attempt_index = candidate.attempt_index,
                    stage = "stream_commit", first_event_ms = attempt_started.elapsed().as_millis() as u64,
                    response_headers_ms = headers_elapsed.as_millis() as u64,
                    first_event_wait_ms = attempt_started.elapsed().saturating_sub(headers_elapsed).as_millis() as u64,
                    "First usable upstream event");
                return OpenedStream::Healthy {
                    stream,
                    first,
                    candidate: candidate.clone(),
                    in_flight_guard,
                    probe_permits: (provider_probe, key_probe),
                    attempt_started,
                };
            }
            Ok(Some(Err(error))) => {
                // First chunk failed; nothing emitted yet, so failover is safe.
                crate::live_flow::attempt(request_id, &candidate.provider_name, &candidate.model, candidate.attempt_index, error.category());
                record_attempt_failure(model_meta, request_id, candidate, &error);
                record_stream_failure(
                    cb_registry, keyhub, model_meta, route_learning, disabled_models,
                    &candidate.provider_cb_key, &candidate.key_cb_key,
                    &candidate.provider_name, &candidate.api_key, &candidate.model, request_id, &error,
                );
                if blocks_sibling_candidates_for_request(&candidate.provider_name, &error) {
                    failed_deployments.insert(candidate.provider_cb_key.clone());
                    last_error = Some(error);
                    continue;
                }
                if is_request_size_error(&error) {
                    return OpenedStream::Failed(error);
                }
                let kind = classify_error(error.http_status(), &reqwest::header::HeaderMap::new(), &error.to_string());
                let stop_siblings = matches!(kind, crate::error_classifier::ErrorKind::Timeout
                    | crate::error_classifier::ErrorKind::ConnectionError
                    | crate::error_classifier::ErrorKind::UpstreamSharedRateLimit
                    | crate::error_classifier::ErrorKind::ServerError);
                if stop_siblings { failed_deployments.insert(candidate.provider_cb_key.clone()); }
                tracing::info!(request_id, provider = %candidate.provider_name, model = %candidate.model,
                    key_id = %crate::keyhub::key_fingerprint(&candidate.api_key), attempt_index = candidate.attempt_index,
                    stage = "attempt_end", phase = "first_event", outcome = "error", error_kind = ?kind, stop_siblings,
                    elapsed_ms = attempt_started.elapsed().as_millis() as u64, "Upstream stream attempt ended before commit");
                last_error = Some(error);
                continue;
            }
            Ok(None) => {
                // Upstream closed without any data.
                let error = GatewayError::UpstreamError(
                    "upstream closed stream without data".into(),
                );
                crate::live_flow::attempt(request_id, &candidate.provider_name, &candidate.model, candidate.attempt_index, error.category());
                record_attempt_failure(model_meta, request_id, candidate, &error);
                record_stream_failure(
                    cb_registry, keyhub, model_meta, route_learning, disabled_models,
                    &candidate.provider_cb_key, &candidate.key_cb_key,
                    &candidate.provider_name, &candidate.api_key, &candidate.model, request_id, &error,
                );
                let kind = classify_error(error.http_status(), &reqwest::header::HeaderMap::new(), &error.to_string());
                let stop_siblings = matches!(kind, crate::error_classifier::ErrorKind::Timeout
                    | crate::error_classifier::ErrorKind::ConnectionError
                    | crate::error_classifier::ErrorKind::UpstreamSharedRateLimit
                    | crate::error_classifier::ErrorKind::ServerError);
                if stop_siblings { failed_deployments.insert(candidate.provider_cb_key.clone()); }
                tracing::info!(request_id, provider = %candidate.provider_name, model = %candidate.model,
                    key_id = %crate::keyhub::key_fingerprint(&candidate.api_key), attempt_index = candidate.attempt_index,
                    stage = "attempt_end", phase = "first_event", outcome = "error", error_kind = ?kind, stop_siblings,
                    elapsed_ms = attempt_started.elapsed().as_millis() as u64, "Upstream stream attempt ended before commit");
                last_error = Some(error);
                continue;
            }
            Err(_elapsed) if tokio::time::Instant::now() >= budget.deadline() => {
                tracing::info!(request_id, attempt_index = candidate.attempt_index,
                    stage = "stream_open_deadline", phase = "first_event",
                    response_headers_ms = headers_elapsed.as_millis() as u64,
                    elapsed_ms = attempt_started.elapsed().as_millis() as u64,
                    "Stream opening exhausted the request budget");
                let error = budget.error();
                crate::live_flow::attempt(request_id, &candidate.provider_name, &candidate.model, candidate.attempt_index, error.category());
                record_attempt_failure(model_meta, request_id, candidate, &error);
                return OpenedStream::Failed(error);
            }
            Err(_elapsed) => {
                // First chunk did not arrive within FIRST_CHUNK_TIMEOUT:
                // treat as a timeout failure and fail over to the next candidate.
                let error = GatewayError::Timeout(format!(
                    "first stream chunk not received within {}s",
                    FIRST_CHUNK_TIMEOUT.as_secs()
                ));
                crate::live_flow::attempt(request_id, &candidate.provider_name, &candidate.model, candidate.attempt_index, error.category());
                record_attempt_failure(model_meta, request_id, candidate, &error);
                record_stream_failure(
                    cb_registry, keyhub, model_meta, route_learning, disabled_models,
                    &candidate.provider_cb_key, &candidate.key_cb_key,
                    &candidate.provider_name, &candidate.api_key, &candidate.model, request_id, &error,
                );
                // A timeout does not indicate the request itself is oversized;
                // keep trying the remaining candidates.
                let kind = classify_error(error.http_status(), &reqwest::header::HeaderMap::new(), &error.to_string());
                let stop_siblings = matches!(kind, crate::error_classifier::ErrorKind::Timeout
                    | crate::error_classifier::ErrorKind::ConnectionError
                    | crate::error_classifier::ErrorKind::UpstreamSharedRateLimit
                    | crate::error_classifier::ErrorKind::ServerError);
                if stop_siblings { failed_deployments.insert(candidate.provider_cb_key.clone()); }
                tracing::info!(request_id, provider = %candidate.provider_name, model = %candidate.model,
                    key_id = %crate::keyhub::key_fingerprint(&candidate.api_key), attempt_index = candidate.attempt_index,
                    stage = "attempt_end", phase = "first_event", outcome = "error", error_kind = ?kind, stop_siblings,
                    elapsed_ms = attempt_started.elapsed().as_millis() as u64, "Upstream stream attempt ended before commit");
                last_error = Some(error);
                continue;
            }
        }
    }

    OpenedStream::Failed(last_error.unwrap_or(GatewayError::AllProvidersFailed))
}
