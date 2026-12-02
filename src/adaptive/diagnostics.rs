//! 路由诊断视图（2026-11-23 拆分）
use super::*;
use super::selection::*;

pub fn routing_diagnostics(
    state: &AppState,
    scope: &AdaptiveScope,
    request: &ChatCompletionRequest,
) -> GatewayResult<RoutingDiagnostics> {
    ensure_enabled(state)?;
    if let AdaptiveScope::Provider(provider) = scope
        && is_reserved_provider_prefix(provider)
    {
        return Err(GatewayError::InvalidRequest(format!(
            "'{provider}' is a reserved gateway route prefix"
        )));
    }

    let route_task = route_task(state, scope, &request.model);
    let agent = scope_agent(scope).or(request.agent_name.as_deref());
    let profile = build_task_profile(agent, request, route_task.as_deref());
    let constraints = constraints_for_scope(state, scope)?;
    let concrete_model = concrete_requested_model(state, &request.model);
    let candidates = collect_candidates(state, concrete_model.as_deref(), &constraints, true);
    let mut scored = rank_candidates(state, &profile, candidates, &constraints, concrete_model.as_deref());
    // 诊断视图必须和真实路径（select_model_candidates）走同一套去重 + 轮次交错，
    // 否则它展示的是原始顺序（6 个 key 连排），跟真实请求的尝试顺序对不上，
    // 排查时会被误导成「去重没生效」。
    if concrete_model.is_none() {
        let limit = constraints
            .candidate_limit
            .unwrap_or_else(|| state.config.load().adaptive_routing.candidate_limit);
        scored = dedupe_by_model(scored, limit, |item| {
            (item.candidate.provider.clone(), item.candidate.model.clone())
        });
    }

    Ok(RoutingDiagnostics {
        adaptive_enabled: state.config.load().adaptive_routing.enabled,
        scope: scope_label(scope),
        requested_model: request.model.clone(),
        concrete_model,
        agent: agent.map(str::to_string),
        task_kinds: profile.task_kinds.iter().map(task_kind_name).collect(),
        estimated_prompt_tokens: profile.estimated_prompt_tokens,
        candidates: scored
            .into_iter()
            .enumerate()
            .map(|(index, scored)| DiagnosticCandidate {
                provider: scored.candidate.provider,
                model: scored.candidate.model,
                tier: candidate_tier_name(scored.candidate.tier).into(),
                score: scored.score,
                selected: index == 0,
                supports_vision: scored.candidate.supports_vision,
                supports_tools: scored.candidate.supports_tools,
                supports_reasoning: scored.candidate.supports_reasoning,
                context_window: scored.candidate.context_window,
                recent_successes: scored.candidate.recent_successes,
                recent_errors: scored.candidate.recent_errors,
                recent_429s: scored.candidate.recent_429s,
                recent_timeouts: scored.candidate.recent_timeouts,
                quota_headroom: scored.candidate.quota_headroom.unwrap_or(50),
                quota_headroom_known: scored.candidate.quota_headroom.is_some(),
                known_request_slots: scored.candidate.quota.request_slots(profile.reservation_tokens),
                daily_reset_in_secs: scored.candidate.quota.daily_reset_in_secs,
                estimated_reservation_tokens: profile.reservation_tokens,
                recent_effective_samples: scored.candidate.runtime.recent_samples(),
                task_effective_samples: scored.candidate.runtime.task_samples(),
                similar_request_samples: scored.candidate.runtime.performance_samples(),
                estimated_completion_ms: scored.candidate.runtime.completion_ms(),
                estimated_first_usable_ms: scored.candidate.runtime.first_usable_ms(),
                effective_completion_tokens_per_second: scored.candidate.runtime.effective_tps(),
                breakdown: DiagnosticScoreBreakdown {
                    capability_match: scored.breakdown.capability_match,
                    reliability: scored.breakdown.reliability,
                    task_fit: scored.breakdown.task_fit,
                    performance: scored.breakdown.performance,
                    quota: scored.breakdown.quota,
                    provider_priority: scored.breakdown.provider_priority,
                    cost: scored.breakdown.cost,
                    penalty: scored.breakdown.penalty,
                },
            })
            .collect(),
    })
}
