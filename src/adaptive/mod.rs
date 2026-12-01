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

pub async fn chat(
    state: &AppState,
    scope: AdaptiveScope,
    request: ChatCompletionRequest,
) -> GatewayResult<ChatResponse> {
    ensure_enabled(state)?;

    // C5（2026-11-19）：死请求发前拦截 + null text parts 清洗——与 /v1 入口
    // 同语义（一处策略多消费点同步，勿只修 router 侧）。
    let mut request = request;
    crate::router::core::sanitize_null_text_parts(&mut request);
    if let Some(reason) = crate::router::core::validate_chat_request_shape(&request) {
        return Err(GatewayError::InvalidRequest(reason));
    }
    let route_task = route_task(state, &scope, &request.model);
    let agent = scope_agent(&scope).or(request.agent_name.as_deref());
    let profile = build_task_profile(agent, &request, route_task.as_deref());
    let selections = select_model_candidates(state, &scope, &request)?;
    let mut last_error: Option<GatewayError> = None;
    let request_id = request.request_id.as_deref().unwrap_or("adaptive");
    let attempt_count = selections.len();
    // 质量闸门配置：热加载，一次请求只读一次。
    let quality_config = state.config.load().routing.quality_guard;
    // 总预算（P1-4）：candidate_limit 只限制「候选数」，不限制「总耗时」。
    // 20 个候选 × 首包 30s 超时最坏 10 分钟。用户要的是「榨干每个 key」，
    // 不是「无限等」；所以再加一个总时长上限，到点后剩余候选直接放弃，
    // 返回最后一个错误（而不是让客户端一直挂着）。
    let max_total_ms = state.config.load().adaptive_routing.max_total_ms;
    let deadline = if max_total_ms == 0 {
        None
    } else {
        Some(std::time::Instant::now() + std::time::Duration::from_millis(max_total_ms))
    };

    for (attempt_index, selection) in selections.into_iter().enumerate() {
        if deadline.is_some_and(|deadline| std::time::Instant::now() >= deadline) {
            tracing::warn!(
                request_id,
                attempt_index,
                attempt_count,
                max_total_ms,
                "adaptive routing total budget exhausted; stopping failover"
            );
            break;
        }
        let Some(provider) = state.providers.get(&selection.provider) else {
            last_error = Some(GatewayError::ProviderNotFound(selection.provider));
            continue;
        };
        let Some(_in_flight_guard) = state.keyhub.reserve_key_guard(&selection.provider, &selection.api_key) else {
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
        let started = std::time::Instant::now();

        tracing::info!(
            provider = %selection.provider,
            model = %selection.model,
            score = selection.score,
            attempt = attempt_index + 1,
            task_kinds = ?selection.task_kinds,
            stage = "adaptive_route_decision",
            "Adaptive route selected candidate"
        );

        match provider.chat(&selection.api_key, attempt_request).await {
            Ok(response) => {
                // 质量闸门：HTTP 200 不代表内容可用。空正文 / 思考耗尽 /
                // 重复循环必须换候选——否则客户端拿到的是一段死循环文本。
                // 这里**不锁 key、不扣额度**：模型能力问题不是渠道问题。
                if let Some(issue) =
                    quality::detect_response_quality(&response.body, &quality_config)
                {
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
                    );
                    last_error = Some(GatewayError::QualityRejected(format!(
                        "{}: {}",
                        selection.model,
                        issue.describe()
                    )));
                    continue;
                }
                let (prompt_tokens, completion_tokens) =
                    crate::models::extract_usage(&response.body);
                state.keyhub.report_reserved_success(
                    &selection.provider,
                    &selection.api_key,
                    prompt_tokens,
                    completion_tokens,
                );
                if let Some(meta) = state.model_meta.as_ref() {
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
                return Ok(response);
            }
            Err(error) => {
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
