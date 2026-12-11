pub mod observations;
pub mod profile;
pub mod quality;
pub mod scoring;
pub mod diagnostics;
pub mod views;
pub mod selection;
pub mod stream;

use selection::*;
use stream::*;

pub use diagnostics::routing_diagnostics;
pub use stream::{AdaptiveStream, chat_stream, status_for_adaptive_error};
pub use views::{routing_groups_summary, routing_routes_summary, scoped_models};



use axum::http::StatusCode;

use crate::AppState;
use crate::config::KeyTier;
use crate::error::{GatewayError, GatewayResult};
use crate::keyhub::key_fingerprint;
use crate::models::{ChatCompletionRequest, ModelInfo};
use crate::providers::traits::ChatResponse;
use crate::router::core::{
    model_deployment_cooldown_seconds_with, record_request_attempt, report_real_model_key_cooldown_with,
};

pub use observations::record_profile_observations;
use profile::build_task_profile;
use scoring::{AdaptiveCandidate, CandidateTier, RouteConstraints, score_candidates};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AdaptiveScope {
    Auto,
    Agent(String),
    Provider(String),
    ProviderGroup(String),
}

#[derive(Debug, Clone)]
pub struct AdaptiveSelection {
    pub(super) allow_paid: bool,
    pub provider: String,
    pub model: String,
    pub api_key: String,
    pub score: i32,
    pub task_kinds: Vec<profile::TaskKind>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct RoutingDiagnostics {
    pub adaptive_enabled: bool,
    pub scope: String,
    pub requested_model: String,
    pub concrete_model: Option<String>,
    pub agent: Option<String>,
    pub task_kinds: Vec<String>,
    pub estimated_prompt_tokens: u32,
    pub candidates: Vec<DiagnosticCandidate>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct DiagnosticCandidate {
    pub provider: String,
    pub model: String,
    pub tier: String,
    pub score: i32,
    pub selected: bool,
    pub supports_vision: Option<bool>,
    pub supports_tools: Option<bool>,
    pub supports_reasoning: Option<bool>,
    pub context_window: Option<i64>,
    pub recent_successes: i64,
    pub recent_errors: i64,
    pub recent_429s: i64,
    pub recent_timeouts: i64,
    pub quota_headroom: u32,
    pub breakdown: DiagnosticScoreBreakdown,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct DiagnosticScoreBreakdown {
    pub capability_match: i32,
    pub reliability: i32,
    pub quota: i32,
    pub provider_priority: i32,
    pub cost: i32,
    pub penalty: i32,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct RoutingGroupSummary {
    pub name: String,
    pub route_prefix: String,
    pub provider_names: Vec<String>,
    pub agents: Vec<String>,
    pub providers: Vec<RoutingGroupProviderSummary>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct RoutingGroupProviderSummary {
    pub name: String,
    pub configured: bool,
    pub enabled: bool,
    pub health_status: Option<String>,
    pub available_keys: usize,
    pub total_keys: usize,
    pub models_count: usize,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct RoutingRouteSummary {
    pub kind: String,
    pub name: String,
    pub route_prefix: String,
    pub models_route: String,
    pub chat_route: String,
    pub enabled: bool,
    pub providers: Vec<String>,
    pub agents: Vec<String>,
}

const RESERVED_PROVIDER_PREFIXES: &[&str] = &[
    "v1",
    "auto",
    "agents",
    "provider-groups",
    "admin",
    "health",
    "status",
    "metrics",
];

pub fn is_reserved_provider_prefix(value: &str) -> bool {
    RESERVED_PROVIDER_PREFIXES
        .iter()
        .any(|reserved| value.eq_ignore_ascii_case(reserved))
}

/// Bound pre-commit adaptive work by the tighter configured budget.
fn effective_adaptive_budget(server_secs: u64, adaptive_ms: u64) -> std::time::Duration {
    let server = std::time::Duration::from_secs(server_secs);
    if adaptive_ms == 0 {
        server
    } else {
        server.min(std::time::Duration::from_millis(adaptive_ms))
    }
}

pub(super) fn adaptive_deadline(state: &AppState) -> tokio::time::Instant {
    let config = state.config.load();
    tokio::time::Instant::now() + effective_adaptive_budget(
        config.server.request_timeout,
        config.adaptive_routing.max_total_ms,
    )
}

pub(super) fn adaptive_budget_error() -> GatewayError {
    GatewayError::Timeout("Adaptive routing total budget exceeded".into())
}

#[cfg(test)]
mod adaptive_budget_tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn uses_tighter_budget_and_zero_disables_only_adaptive_override() {
        assert_eq!(effective_adaptive_budget(60, 1500), Duration::from_millis(1500));
        assert_eq!(effective_adaptive_budget(2, 5000), Duration::from_secs(2));
        assert_eq!(effective_adaptive_budget(8, 0), Duration::from_secs(8));
        assert_eq!(effective_adaptive_budget(0, 200), Duration::ZERO);
    }

    #[tokio::test]
    async fn pending_attempt_cannot_outlive_budget() {
        let deadline = tokio::time::Instant::now() + Duration::from_millis(20);
        assert!(tokio::time::timeout_at(deadline, std::future::pending::<()>()).await.is_err());
    }
}

pub async fn chat(
    state: &AppState,
    scope: AdaptiveScope,
    request: ChatCompletionRequest,
) -> GatewayResult<ChatResponse> {
    ensure_enabled(state)?;
    let mut budget = {
        let cfg = state.config.load();
        crate::router::core::AttemptBudget::new(cfg.server.request_timeout, cfg.routing.retry.as_ref())
    };
    budget.restrict_deadline(adaptive_deadline(state));
    let deadline = budget.deadline();

    // C5（2026-11-19）：死请求发前拦截 + null text parts 清洗——与 /v1 入口
    // 同语义（一处策略多消费点同步，勿只修 router 侧）。
    let mut request = request;
    crate::router::core::sanitize_null_text_parts(&mut request);
    if let Some(reason) = crate::router::core::validate_chat_request_shape(&request) {
        return Err(GatewayError::InvalidRequest(reason));
    }
    let request = state.router.compress_context_if_enabled(&request).await;
    let route_task = route_task(state, &scope, &request.model);
    let agent = scope_agent(&scope).or(request.agent_name.as_deref());
    let profile = build_task_profile(agent, &request, route_task.as_deref());
    let selections = select_model_candidates(state, &scope, &request)?;
    let mut last_error: Option<GatewayError> = None;
    let generated_id = format!("req-{}", uuid::Uuid::new_v4());
    let request_id = request.request_id.as_deref().unwrap_or(&generated_id);
    let attempt_count = selections.len();
    // 质量闸门配置：热加载，一次请求只读一次。
    let quality_config = state.config.load().routing.quality_guard;
    let mut failed_deployments = std::collections::HashSet::new();
    for (attempt_index, selection) in selections.into_iter().enumerate() {
        let deployment = (selection.provider.clone(), selection.model.clone());
        if failed_deployments.contains(&deployment) { continue; }
        if !budget.available() {
            return Err(last_error.unwrap_or_else(|| budget.error()));
        }
        let Some(provider) = state.providers.get(&selection.provider) else {
            last_error = Some(GatewayError::ProviderNotFound(selection.provider));
            continue;
        };
        let pricing = {
            let config = state.config.load();
            crate::router::core::enforce_model_cost(&config.routing, state.model_meta.as_ref(),
                &selection.provider, provider.base_url(), &selection.model, selection.allow_paid)
        };
        if let Err(error) = pricing {
            crate::live_flow::attempt(request_id, &selection.provider, &selection.model, dispatch_id, error.category());
                last_error = Some(error);
            failed_deployments.insert(deployment);
            continue;
        }
        let provider_cb_key = format!("{}::{}", selection.provider, selection.model);
        let key_cb_key = format!("{}::{}::{}", selection.provider, selection.model, key_fingerprint(&selection.api_key));
        let provider_cb = state.circuit_breaker_registry.get_or_create(&provider_cb_key);
        let key_cb = state.circuit_breaker_registry.get_or_create(&key_cb_key);
        let Some(provider_probe) = provider_cb.acquire() else {
            last_error = Some(GatewayError::CircuitOpen { circuit: provider_cb_key, retry_after_seconds: provider_cb.cooldown_remaining_secs() });
            continue;
        };
        let Some(key_probe) = key_cb.acquire() else {
            last_error = Some(GatewayError::CircuitOpen { circuit: key_cb_key, retry_after_seconds: key_cb.cooldown_remaining_secs() });
            continue;
        };
        let Some(mut in_flight_guard) = state.keyhub.reserve_key_with_tokens(&selection.provider, &selection.api_key, crate::models::estimate_chat_reservation(&request)) else {
            // F2（11-14 复盘）：候选因 key 冷却被丢弃也要落 attempt 账本——
            // 否则断链请求在账本里只剩「1 attempt」，考古无法归因（v4 D2'②）。
            record_request_attempt(
                &state.model_meta,
                request_id,
                (attempt_index + 1) as i64,
                &selection.provider,
                &selection.model,
                &selection.api_key,
                false,
                "no_available_key",
                None,
                Some("reserve_key failed: all keys cooling"),
                None,
                attempt_index + 1 < attempt_count,
            );
            tracing::warn!(
                request_id = %request_id,
                provider = %selection.provider,
                model = %selection.model,
                stage = "candidate_dropped",
                "Adaptive candidate dropped: no free key (reserve failed)"
            );
            last_error = Some(GatewayError::NoAvailableKeys {
                provider: selection.provider.clone(),
                retry_after_seconds: state.keyhub.earliest_recovery_secs(&selection.provider),
            });
            continue;
        };

        let mut attempt_request = request.clone();
        attempt_request.model = selection.model.clone();
        attempt_request.agent_name = scope_agent(&scope)
            .map(str::to_string)
            .or(attempt_request.agent_name);
        attempt_request.stream = Some(false);
        let dispatch_id = budget.dispatch();
        let started = std::time::Instant::now();

        tracing::info!(
            provider = %selection.provider,
            model = %selection.model,
            score = selection.score,
            attempt = attempt_index + 1,
            task_kinds = ?selection.task_kinds,
            dispatch_id,
            stage = "adaptive_route_decision",
            "Adaptive route selected candidate"
        );

        crate::live_flow::attempt(request_id, &selection.provider, &selection.model, dispatch_id, "waiting");
        in_flight_guard.mark_dispatched();
        let response = match tokio::time::timeout_at(
            deadline, provider.chat(&selection.api_key, attempt_request),
        ).await {
            Ok(result) => result,
            Err(_) => {
                // This is a request-wide deadline, not proof the provider or key is unhealthy.
                record_request_attempt(
                    &state.model_meta, request_id, (attempt_index + 1) as i64,
                    &selection.provider, &selection.model, &selection.api_key,
                    false, "gateway_deadline", None, Some("adaptive total budget expired"),
                    None, false,
                );
                return Err(adaptive_budget_error());
            }
        };
        match response {
            Ok(response) => {
                in_flight_guard.mark_accounted();
                // 质量闸门：HTTP 200 不代表内容可用。空正文 / 思考耗尽 /
                // 重复循环必须换候选——否则客户端拿到的是一段死循环文本。
                // Quality rejection is independent of already consumed provider tokens.
                if let Some(issue) =
                    quality::detect_response_quality(&response.body, &quality_config)
                {
                    let (prompt_tokens, completion_tokens, reported) = crate::models::extract_usage_or_estimate(
                        &response.body, crate::models::estimate_message_tokens(&request.messages),
                    );
                    report_quality_rejection(
                        state,
                        &scope,
                        &profile,
                        &selection,
                        issue,
                        attempt_index,
                        attempt_count,
                        request_id,
                        started,
                        (prompt_tokens, completion_tokens),
                        reported,
                    );
                    crate::live_flow::attempt(request_id, &selection.provider, &selection.model, dispatch_id, "quality_rejected");
                    last_error = Some(GatewayError::QualityRejected(format!(
                        "{}: {}",
                        selection.model,
                        issue.describe()
                    )));
                    continue;
                }
                let (prompt_tokens, completion_tokens, reported) = crate::models::extract_usage_or_estimate(
                    &response.body, crate::models::estimate_message_tokens(&request.messages),
                );
                state.keyhub.report_reserved_success(
                    &selection.provider,
                    &selection.api_key,
                    prompt_tokens,
                    completion_tokens,
                );
                if let Some(meta) = state.model_meta.as_ref() {
                    meta.learn_from_request_with_token_source(
                        &selection.provider, &selection.model, true,
                        prompt_tokens.map(i64::from), completion_tokens.map(i64::from),
                        reported,
                        started.elapsed().as_millis() as i64,
                    );
                    for task in &selection.task_kinds {
                        let _ = meta.record_task_usage(
                            &selection.provider,
                            &selection.model,
                            scope_agent(&scope),
                            &format!("{task:?}").to_lowercase(),
                            true,
                            started.elapsed().as_millis() as i64,
                            prompt_tokens.map(i64::from),
                            completion_tokens.map(i64::from),
                        );
                    }
                }
                record_profile_observations(
                    state,
                    &selection.provider,
                    &selection.model,
                    &profile,
                    "success",
                );
                record_request_attempt(
                    &state.model_meta,
                    request_id,
                    (attempt_index + 1) as i64,
                    &selection.provider,
                    &selection.model,
                    &selection.api_key,
                    true,
                    "success",
                    Some(response.status),
                    None,
                    None,
                    false,
                );
                provider_probe.success();
                key_probe.success();
                crate::live_flow::attempt(request_id, &selection.provider, &selection.model, dispatch_id, "success");
                return Ok(response);
            }
            Err(error) => {
                in_flight_guard.mark_if_rejected(&error);
                report_adaptive_failure(
                    state,
                    &scope,
                    &profile,
                    &selection,
                    &error,
                    attempt_index,
                    attempt_count,
                    request_id,
                    started,
                )
                .await;
                if skip_sibling_deployment(&error) { failed_deployments.insert(deployment.clone()); }
                crate::live_flow::attempt(request_id, &selection.provider, &selection.model, dispatch_id, error.category());
                last_error = Some(error);
            }
        }
    }

    Err(last_error.unwrap_or_else(|| GatewayError::ModelNotFound(request.model.clone())))
}
pub fn select_model(
    state: &AppState,
    scope: &AdaptiveScope,
    request: &ChatCompletionRequest,
) -> GatewayResult<AdaptiveSelection> {
    select_model_candidates(state, scope, request)?
        .into_iter()
        .next()
        .ok_or_else(|| GatewayError::ModelNotFound(request.model.clone()))
}

fn skip_sibling_deployment(error: &GatewayError) -> bool {
    use crate::error_classifier::{classify_error, ErrorKind};
    matches!(classify_error(error.http_status(), &reqwest::header::HeaderMap::new(), &error.to_string()),
        ErrorKind::Timeout | ErrorKind::ConnectionError | ErrorKind::ServerError | ErrorKind::UpstreamSharedRateLimit)
}
