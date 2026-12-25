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

#[derive(Debug, PartialEq, Eq)]
struct StreamOpenFailureEvidence {
    reqwest_is_connect: Option<bool>,
    reqwest_is_timeout: Option<bool>,
    reqwest_is_builder: Option<bool>,
    observed_http_error_status: Option<u16>,
}

fn stream_open_failure_evidence(
    error: &GatewayError,
    observed_http_error_status: Option<u16>,
) -> StreamOpenFailureEvidence {
    let (reqwest_is_connect, reqwest_is_timeout, reqwest_is_builder) = match error {
        GatewayError::Reqwest(error) => (
            Some(error.is_connect()),
            Some(error.is_timeout()),
            Some(error.is_builder()),
        ),
        _ => (None, None, None),
    };
    StreamOpenFailureEvidence { reqwest_is_connect, reqwest_is_timeout,
        reqwest_is_builder, observed_http_error_status }
}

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
    pub(super) normalized_raw: Option<String>,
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
        shadow_attempt: Option<crate::tinybrain::Attempt>,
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
    provider_gates: &RwLock<HashMap<String, Vec<String>>>,
    candidates: &[StreamCandidate],
    request: &ChatCompletionRequest,
    _model: &str,
    request_id: &str,
    _allow_rate_limited_keys: bool,
    stream_end_policies: &std::collections::HashMap<String, crate::config::StreamEndPolicy>,
    budget: &mut crate::router::core::AttemptBudget,
    estimate: u64,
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
        let model_for_provider = if candidate.normalized_raw.is_some() {
            candidate.model.clone()
        } else { keyhub
            .resolve_model_for_provider(&candidate.provider_name, &candidate.model)
            .unwrap_or_else(|| {
                crate::router::core::model_for_resolved_provider(
                    &candidate.provider_name,
                    &candidate.model,
                )
            }) };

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
        let recovery=||provider_cb.cooldown_remaining_secs().max(key_cb.cooldown_remaining_secs())
            .max(keyhub.key_recovery_secs(&candidate.provider_name,&candidate.api_key).unwrap_or(0));
        let Some(provider_probe) = provider_cb.acquire() else {
            last_error=Some(GatewayError::CircuitOpen{circuit:candidate.provider_cb_key.clone(),retry_after_seconds:recovery()});continue;
        };
        let Some(key_probe) = key_cb.acquire() else {
            last_error=Some(GatewayError::CircuitOpen{circuit:candidate.key_cb_key.clone(),retry_after_seconds:recovery()});continue;
        };

        let reservation = if let Some(raw) = candidate.normalized_raw.as_deref() {
            super::reserve_normalized_key(provider_gates, keyhub, &candidate.provider_name,
                raw, &candidate.model, &candidate.api_key, estimate)
        } else {
            super::reserve_released_key(provider_gates, keyhub, &candidate.provider_name,
                &candidate.model, &candidate.api_key, estimate,
                super::matching_release_alias(config, &request.model, &candidate.provider_name, &candidate.model))
        };
        let reserved = match reservation {
            Ok(reserved) => reserved,
            Err(error) if candidate.normalized_raw.is_some() => return OpenedStream::Failed(error),
            Err(error) => { last_error = Some(error); continue; }
        };
        let Some(mut in_flight_guard) = reserved else {
            last_error=Some(GatewayError::NoAvailableKeys{provider:candidate.provider_name.clone(),retry_after_seconds:keyhub.key_recovery_secs(&candidate.provider_name,&candidate.api_key)});
            continue;
        };

        let mut attempt_request = request.clone();
        attempt_request.model = model_for_provider;

        let mut dispatched_candidate = candidate.clone();
        dispatched_candidate.attempt_index = budget.dispatch();
        let candidate = &dispatched_candidate;
        let mut shadow_attempt = budget.shadow.as_ref().map(|shadow| {
            shadow.dispatch(candidate.attempt_index,
                shadow.route(&candidate.provider_name, &attempt_request.model, &candidate.api_key),
                || candidates.iter().map(|c| shadow.route(&c.provider_name, &c.model, &c.api_key)).collect())
        });
        let attempt_started = std::time::Instant::now();
        let candidate_deadline = budget.deadline().min(tokio::time::Instant::now() + FIRST_CHUNK_TIMEOUT);
        tracing::info!(request_id, provider = %candidate.provider_name, model = %candidate.model,
            key_id = %crate::keyhub::key_fingerprint(&candidate.api_key), attempt_index = candidate.attempt_index,
            stage = "attempt_start", route = "standard", stream = true, "Dispatch upstream stream");
        crate::live_flow::attempt(&candidate.provider_name, &candidate.model, candidate.attempt_index, "waiting");
        in_flight_guard.mark_dispatched();
        let (result, observed_http_status) = match tokio::time::timeout_at(candidate_deadline,
            crate::live_flow::observe_http_error(provider.chat_stream(&candidate.api_key, attempt_request))).await {
            Ok(result) => result,
            Err(_) if tokio::time::Instant::now() >= budget.deadline() => {
                crate::tinybrain::finish(&mut shadow_attempt, false);
                tracing::info!(request_id, attempt_index = candidate.attempt_index,
                    stage = "stream_open_deadline", phase = "response_headers",
                    elapsed_ms = attempt_started.elapsed().as_millis() as u64,
                    "Stream opening exhausted the request budget");
                let error = budget.error();
                crate::live_flow::attempt(&candidate.provider_name, &candidate.model, candidate.attempt_index, error.category());
                record_attempt_failure(model_meta, request_id, candidate, &error);
                return OpenedStream::Failed(error);
            }
            Err(_) => (Err(GatewayError::Timeout("upstream stream open timed out".into())), None),
        };

        let headers_elapsed = attempt_started.elapsed();
        if result.is_ok() && let Some(attempt) = &mut shadow_attempt {
            attempt.headers(headers_elapsed);
        }
        let mut stream = match result {
            Ok(stream) => crate::providers::sse::normalize_observed(
                stream,
                crate::providers::sse::request_end_policy(
                    stream_end_policies.get(&candidate.provider_name).copied().unwrap_or_default(),
                    request,
                ),
                request.n.unwrap_or(1),
                Some(crate::providers::sse::StreamTrace::new(request_id, candidate.attempt_index,
                    &candidate.provider_name, &candidate.model, &candidate.api_key, "standard",
                    attempt_started, headers_elapsed)),
            ),
            Err(error) => {
                crate::tinybrain::finish(&mut shadow_attempt, false);
                in_flight_guard.mark_if_rejected(&error);
                // 首块之前的失败也必须落 attempt 账本：否则 429 余额不足、
                // 连接失败这类错误在 UI 的请求轨迹里完全不可见（用户只看到
                // 成功请求，误以为「失败没发生」）。流中途失败走
                // record_stream_failure，这里补首块前失败，二者不重复。
                crate::live_flow::attempt_with_http_error(&candidate.provider_name, &candidate.model, candidate.attempt_index, error.category(), observed_http_status);
                // Connection attempt failed.
                {
                let auth = crate::router::core::begin_deployment_attempt(model_meta, &candidate.provider_name, &candidate.api_key, &error, false);
                record_attempt_failure_with_auth(model_meta, request_id, candidate, &error, auth.as_ref());
                let error_kind = classify_error(
                    error.http_status(),
                    &reqwest::header::HeaderMap::new(),
                    &error.to_string(),
                );
                if error_kind.penalizes_provider() {
                    provider_cb.record_failure_with_retry_after(error_kind, error.retry_after_seconds());
                }
                if error_kind.penalizes_key() {
                    key_cb.record_key_failure(error_kind, &error, true, &candidate.provider_name, &candidate.api_key);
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
                let stop_siblings = matches!(kind, crate::error_classifier::ErrorKind::UpstreamSharedRateLimit
                    | crate::error_classifier::ErrorKind::ServerError);
                if stop_siblings { failed_deployments.insert(candidate.provider_cb_key.clone()); }
                let evidence = stream_open_failure_evidence(&error, observed_http_status);
                tracing::info!(request_id, provider = %candidate.provider_name, model = %candidate.model,
                    key_id = %crate::keyhub::key_fingerprint(&candidate.api_key), attempt_index = candidate.attempt_index,
                    stage = "attempt_end", phase = "response_headers", outcome = "error", error_kind = ?kind, stop_siblings,
                    reqwest_is_connect = ?evidence.reqwest_is_connect,
                    reqwest_is_timeout = ?evidence.reqwest_is_timeout,
                    reqwest_is_builder = ?evidence.reqwest_is_builder,
                    upstream_http_error_observed = evidence.observed_http_error_status.is_some(),
                    observed_http_error_status = ?evidence.observed_http_error_status,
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
                crate::live_flow::upstream_frame(&first);
                crate::live_flow::attempt(&candidate.provider_name, &candidate.model, candidate.attempt_index, "upstream_ready");
                // Healthy first chunk: commit. 请求/成功记账**不在首 chunk**——
                // 审查 N1 修复：移到流完成处（chat_stream_with_fallbacks 的转发
                // loop 收尾分支）并带上末 chunk 的 usage token 数；注释原称
                // 「转发 loop 会记」但该调用从未落地（流式账本 token/请求缺失）。
                // 首 chunk 后流死 → record_stream_failure 记 failed，不双记。
                tracing::info!(request_id, provider = %candidate.provider_name, model = %candidate.model,
                    key_id = %crate::keyhub::key_fingerprint(&candidate.api_key), attempt_index = candidate.attempt_index,
                    stage = "stream_commit", route = "standard",
                    commit_ms = attempt_started.elapsed().as_millis() as u64,
                    response_headers_ms = headers_elapsed.as_millis() as u64,
                    "Normalized upstream stream selected; not a completed request");
                return OpenedStream::Healthy {
                    stream,
                    first,
                    candidate: candidate.clone(),
                    in_flight_guard,
                    probe_permits: (provider_probe, key_probe),
                    attempt_started,
                    shadow_attempt,
                };
            }
            Ok(Some(Err(error))) => {
                crate::tinybrain::finish(&mut shadow_attempt, false);
                // First chunk failed; nothing emitted yet, so failover is safe.
                crate::live_flow::attempt(&candidate.provider_name, &candidate.model, candidate.attempt_index, error.category());
                {
                let auth = crate::router::core::begin_deployment_attempt(model_meta, &candidate.provider_name, &candidate.api_key, &error, false);
                record_attempt_failure_with_auth(model_meta, request_id, candidate, &error, auth.as_ref());
                record_stream_failure(
                    cb_registry, keyhub, model_meta, route_learning, disabled_models,
                    &candidate.provider_cb_key, &candidate.key_cb_key,
                    &candidate.provider_name, &candidate.api_key, &candidate.model, request_id, &error, true, (None, None),
                );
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
                let stop_siblings = matches!(kind, crate::error_classifier::ErrorKind::UpstreamSharedRateLimit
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
                crate::tinybrain::finish(&mut shadow_attempt, false);
                // Upstream closed without any data.
                let error = GatewayError::UpstreamError(
                    "upstream closed stream without data".into(),
                );
                crate::live_flow::attempt(&candidate.provider_name, &candidate.model, candidate.attempt_index, error.category());
                record_attempt_failure(model_meta, request_id, candidate, &error);
                record_stream_failure(
                    cb_registry, keyhub, model_meta, route_learning, disabled_models,
                    &candidate.provider_cb_key, &candidate.key_cb_key,
                    &candidate.provider_name, &candidate.api_key, &candidate.model, request_id, &error, true, (None, None),
                );
                let kind = classify_error(error.http_status(), &reqwest::header::HeaderMap::new(), &error.to_string());
                let stop_siblings = matches!(kind, crate::error_classifier::ErrorKind::UpstreamSharedRateLimit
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
                crate::tinybrain::finish(&mut shadow_attempt, false);
                tracing::info!(request_id, attempt_index = candidate.attempt_index,
                    stage = "stream_open_deadline", phase = "first_event",
                    response_headers_ms = headers_elapsed.as_millis() as u64,
                    elapsed_ms = attempt_started.elapsed().as_millis() as u64,
                    "Stream opening exhausted the request budget");
                let error = budget.error();
                crate::live_flow::attempt(&candidate.provider_name, &candidate.model, candidate.attempt_index, error.category());
                record_attempt_failure(model_meta, request_id, candidate, &error);
                return OpenedStream::Failed(error);
            }
            Err(_elapsed) => {
                crate::tinybrain::finish(&mut shadow_attempt, false);
                // First chunk did not arrive within FIRST_CHUNK_TIMEOUT:
                // treat as a timeout failure and fail over to the next candidate.
                let error = GatewayError::Timeout(format!(
                    "first stream chunk not received within {}s",
                    FIRST_CHUNK_TIMEOUT.as_secs()
                ));
                crate::live_flow::attempt(&candidate.provider_name, &candidate.model, candidate.attempt_index, error.category());
                record_attempt_failure(model_meta, request_id, candidate, &error);
                record_stream_failure(
                    cb_registry, keyhub, model_meta, route_learning, disabled_models,
                    &candidate.provider_cb_key, &candidate.key_cb_key,
                    &candidate.provider_name, &candidate.api_key, &candidate.model, request_id, &error, true, (None, None),
                );
                // A timeout does not indicate the request itself is oversized;
                // keep trying the remaining candidates.
                let kind = classify_error(error.http_status(), &reqwest::header::HeaderMap::new(), &error.to_string());
                let stop_siblings = matches!(kind, crate::error_classifier::ErrorKind::UpstreamSharedRateLimit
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

#[cfg(test)]
mod stream_open_diagnostics_tests {
    use super::*;

    #[test]
    fn typed_reqwest_flags_and_observed_status_are_not_inferred() {
        // RequestBuilder::build with invalid URL yields a typed reqwest builder
        // error without dispatch or a network connection.
        let error = reqwest::Client::builder().no_proxy().build().unwrap()
            .get("not a URL").build().unwrap_err();
        let evidence = stream_open_failure_evidence(&GatewayError::Reqwest(error), None);
        assert_eq!(evidence, StreamOpenFailureEvidence {
            reqwest_is_connect: Some(false), reqwest_is_timeout: Some(false),
            reqwest_is_builder: Some(true), observed_http_error_status: None,
        });
        // Gateway-level timeout is not evidence of reqwest timeout/connect.
        let unknown = StreamOpenFailureEvidence { reqwest_is_connect: None,
            reqwest_is_timeout: None, reqwest_is_builder: None,
            observed_http_error_status: None };
        assert_eq!(stream_open_failure_evidence(&GatewayError::Timeout("fixture".into()), None), unknown);
        // An expressed/synthetic status is not proof the adapter received HTTP.
        let http = GatewayError::http_error(429, "fixture", None);
        assert_eq!(stream_open_failure_evidence(&http, None), unknown);
        let observed = stream_open_failure_evidence(&http, Some(429));
        assert_eq!(observed.observed_http_error_status, Some(429));
        assert_eq!(observed.reqwest_is_connect, None);
        assert_eq!(observed.reqwest_is_timeout, None);
        assert_eq!(observed.reqwest_is_builder, None);
    }
}
