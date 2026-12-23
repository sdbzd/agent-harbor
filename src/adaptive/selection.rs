//! 候选收集与约束过滤（2026-11-23 拆分）
use super::*;
use super::stream::COLD_START_RETRY_AFTER_SECONDS;

pub(super) fn select_model_candidates(
    state: &AppState,
    scope: &AdaptiveScope,
    request: &ChatCompletionRequest,
) -> GatewayResult<Vec<AdaptiveSelection>> {
    let route_task = route_task(state, scope, &request.model);
    let agent = scope_agent(scope).or(request.agent_name.as_deref());
    let profile = build_task_profile(agent, request, route_task.as_deref());
    select_model_candidates_with_profile(state, scope, request, &profile, None)
}

pub(super) fn select_model_candidates_with_profile(
    state: &AppState,
    scope: &AdaptiveScope,
    request: &ChatCompletionRequest,
    profile: &profile::TaskProfile,
    request_id: Option<&str>,
) -> GatewayResult<Vec<AdaptiveSelection>> {
    ensure_enabled(state)?;
    if let AdaptiveScope::Provider(provider) = scope
        && is_reserved_provider_prefix(provider)
    {
        return Err(GatewayError::InvalidRequest(format!(
            "'{provider}' is a reserved gateway route prefix"
        )));
    }

    let constraints = constraints_for_scope(state, scope)?;
    let exact_model = concrete_requested_model(state, &request.model);
    let candidates = collect_candidates(state, exact_model.as_deref(), &constraints, false);
    let mut audit = request_id
        .filter(|_| exact_model.is_none() && tracing::enabled!(tracing::Level::INFO))
        .map(|_| ProviderPlanAudit::from_collected(&candidates));
    let ranked = rank_candidates(state, profile, candidates, &constraints, exact_model.as_deref());
    if let Some(audit) = &mut audit {
        audit.note_ranked(&ranked);
    }
    let mut selections = ranked.into_iter().filter_map(|entry| Some(AdaptiveSelection {
        allow_paid: constraints.allow_paid && entry.candidate.tier == CandidateTier::Paid,
        provider: entry.candidate.provider,
        model: entry.candidate.model,
        api_key: entry.candidate.api_key?,
        score: entry.score,
        task_kinds: profile.task_kinds.clone(),
    })).collect::<Vec<_>>();
    if exact_model.is_none() {
        // Bound the plan by distinct (provider, model) deployments, not Keys.
        // Exact-model requests keep their original complete candidate order.
        let limit = constraints.candidate_limit.unwrap_or(usize::MAX);
        selections = dedupe_by_model(selections, limit, |entry| {
            (entry.provider.clone(), entry.model.clone())
        });
    }
    if let Some((audit, request_id)) = audit.zip(request_id) {
        audit.log(request_id, &selections, constraints.candidate_limit);
    }

    if selections.is_empty() {
        // A cold start is not a miss: before the first discovery pass no pool
        // holds any model, so every model would look like a 404. Answer with a
        // retryable 503 so the client keeps the model instead of dropping it.
        if !state.keyhub.any_inventory_loaded() {
            return Err(GatewayError::CatalogNotReady {
                retry_after_seconds: COLD_START_RETRY_AFTER_SECONDS,
            });
        }
        // A virtual Auto alias is never a missing concrete model.
        // A known concrete model may be temporarily unavailable. Keep 404
        // for genuinely absent models; do not invent a Retry-After time.
        let Some(requested) = exact_model.as_deref() else {
            return Err(GatewayError::AllProvidersFailed);
        };
        let inventory = state.keyhub.known_free_models();
        let mut known = inventory.iter().filter(|(provider, model)|
            provider_allowed(provider, &constraints) && model == requested).peekable();
        if known.peek().is_none() {
            // A credential rejected by upstream still has known exact model
            // inventory. Do not turn temporary unavailability (manual Key
            // recovery) into model deletion. This is only error classification;
            // candidate collection and the effective model catalog are unchanged.
            if has_released_auth_disabled_model(state, requested, &constraints) {
                return Err(GatewayError::AllProvidersFailed);
            }
            return Err(GatewayError::ModelNotFound(request.model.clone()));
        }
        let gates = state.provider_gates.read();
        // A known exact model that has no release in this route's providers
        // is denied by operator policy, not by an upstream error. Retain the
        // ordinary 503 if any matching provider still permits the model.
        return Err(if known.any(|(provider, model)| gate_permits(&gates, provider, model)) {
            GatewayError::AllProvidersFailed
        } else {
            GatewayError::ModelNotAllowed(request.model.clone())
        });
    }

    Ok(selections)
}

/// Diagnose an exact released free model that has only auth-disabled
/// credential evidence. Do not reveal policy-excluded or unconfirmed models.
fn has_released_auth_disabled_model(state: &AppState, requested: &str, constraints: &RouteConstraints) -> bool {
    let providers = state.keyhub.auth_disabled_free_model_providers(requested);
    if providers.is_empty() { return false; }
    let config = state.config.load();
    let gates = state.provider_gates.read().clone();
    let allowlist = crate::model_allowlist::allowlist();
    providers.into_iter().any(|provider| {
        if !provider_allowed(&provider, constraints)
            || !constraints.group_allows_model(&provider, requested)
            || crate::provider_blocked_by_disabled_group(state, &provider)
            || crate::model_blocked_by_disabled_group(state, requested)
            || !gate_permits(&gates, &provider, requested)
            || !crate::router::core::model_confirmed_free(&config.routing, &provider, requested)
            || (allowlist.is_enabled() && !allowlist.permits_on(requested, &provider)) {
            return false;
        }
        let Some(pcfg) = config.providers.get(&provider).filter(|p| p.enabled) else {
            return false;
        };
        if crate::providers::openai_compatible::is_openrouter(&provider, &pcfg.base_url)
            && !crate::providers::openai_compatible::is_openrouter_free_model(requested) {
            return false;
        }
        // Unlike try_get_model, this bounded pricing reader distinguishes a
        // missing row from a busy lock or failed query. Never disclose model
        // knowledge if a present metadata store cannot establish the price.
        match state.model_meta.as_ref() {
            Some(store) => matches!(store.model_has_positive_price(&provider, requested), Ok(false)),
            None => true,
        }
    })
}

/// Log virtual Auto plans, not secrets or request inputs. Counts are
/// candidate entries (not requests), and rank predates late lease admission.
#[derive(Default)]
struct ProviderPlanAudit {
    providers: std::collections::BTreeMap<String, ProviderRow>,
}

#[derive(Default)]
struct ProviderRow {
    collected: usize,
    ranked: usize,
    planned: usize,
    rank: Option<usize>,
    first_in_plan: Option<usize>,
    score: Option<i32>,
    parts: Option<[i32; 8]>,
}

impl ProviderPlanAudit {
    fn from_collected(items: &[AdaptiveCandidate]) -> Self {
        let mut audit = Self::default();
        for item in items {
            audit.providers.entry(item.provider.clone()).or_default().collected += 1;
        }
        audit
    }

    fn note_ranked(&mut self, ranked: &[scoring::ScoredCandidate]) {
        for (index, item) in ranked.iter().filter(|item| item.candidate.api_key.is_some()).enumerate() {
            let row = self.providers.entry(item.candidate.provider.clone()).or_default();
            row.ranked += 1;
            if row.rank.is_none() {
                row.rank = Some(index + 1);
                row.score = Some(item.score);
                let b = &item.breakdown;
                row.parts = Some([b.capability_match, b.reliability, b.task_fit, b.performance,
                    b.quota, b.provider_priority, b.cost, b.penalty]);
            }
        }
    }

    fn summarize(mut self, planned: &[AdaptiveSelection]) -> (usize, Vec<serde_json::Value>) {
        const MAX_PROVIDERS: usize = 12;
        for (index, item) in planned.iter().enumerate() {
            let row = self.providers.entry(item.provider.clone()).or_default();
            row.planned += 1;
            row.first_in_plan.get_or_insert(index + 1);
        }
        let provider_count = self.providers.len();
        let mut rows = self.providers.into_iter().collect::<Vec<_>>();
        rows.sort_by_key(|(_, row)| (row.first_in_plan.unwrap_or(usize::MAX), row.rank.unwrap_or(usize::MAX)));
        let rows = rows.into_iter().take(MAX_PROVIDERS).map(|(provider, row)| {
            let breakdown = row.parts.map(|[capability, reliability, task_fit, performance, quota, priority, cost, penalty]| {
                serde_json::json!({
                    "capability": capability, "reliability": reliability, "task_fit": task_fit,
                    "performance": performance, "quota": quota, "priority": priority, "cost": cost,
                    "penalty": penalty,
                })
            });
            serde_json::json!({
                "provider": provider.chars().take(64).collect::<String>(), "collected": row.collected,
                "ranked": row.ranked, "planned": row.planned, "rank": row.rank,
                "first_in_plan": row.first_in_plan, "score": row.score, "breakdown": breakdown,
            })
        }).collect();
        (provider_count, rows)
    }

    fn log(self, request_id: &str, planned: &[AdaptiveSelection], candidate_limit: Option<usize>) {
        let (provider_count, rows) = self.summarize(planned);
        tracing::info!(request_id, stage = "adaptive_candidate_plan", provider_count,
            candidate_limit = ?candidate_limit, planned_entries = planned.len(),
            providers = %serde_json::Value::Array(rows),
            "Auto provider plan before lease admission");
    }
}

/// 按 (provider, model) 去重 + 组内轮次交错。
///
/// 去重键必须是 (provider, model) 而不是 model：同名模型在不同渠道是不同上游，
/// 必须在候选池里各自保留，否则会吞掉跨渠道的兜底能力。
///
/// 交错顺序：第 0 轮取每个模型的最佳 key，第 1 轮取每个模型的第二把 key……
/// 这样「换模型」优先于「换 key」，而所有 key 仍然全部保留在候选池里。
///
/// 诊断视图（routing_diagnostics）必须走同一个函数，否则它展示的是原始顺序
/// （6 个 key 连排），跟真实请求的尝试顺序对不上，会误导排查。
pub(super) fn dedupe_by_model<T>(items: Vec<T>, limit: usize, key: impl Fn(&T) -> (String, String)) -> Vec<T>
where
    T: Clone,
{
    let mut groups: Vec<(String, String, Vec<T>)> = Vec::new();
    for item in items {
        let (provider, model) = key(&item);
        match groups.iter_mut().find(|g| g.0 == provider && g.1 == model) {
            Some(group) => group.2.push(item),
            None => groups.push((provider, model, vec![item])),
        }
    }
    groups.truncate(limit);
    let mut interleaved = Vec::new();
    let mut round = 0;
    loop {
        let mut added = false;
        for group in &groups {
            if let Some(item) = group.2.get(round) {
                interleaved.push(item.clone());
                added = true;
            }
        }
        if !added {
            break;
        }
        round += 1;
    }
    interleaved
}

pub(super) fn ensure_enabled(state: &AppState) -> GatewayResult<()> {
    if state.config.load().adaptive_routing.enabled {
        Ok(())
    } else {
        Err(GatewayError::InvalidRequest(
            "adaptive routing is disabled in config".into(),
        ))
    }
}

pub(super) fn scope_agent(scope: &AdaptiveScope) -> Option<&str> {
    match scope {
        AdaptiveScope::Agent(agent) => Some(agent),
        _ => None,
    }
}

pub(super) fn scope_label(scope: &AdaptiveScope) -> String {
    match scope {
        AdaptiveScope::Auto => "auto".into(),
        AdaptiveScope::Agent(agent) => format!("agent:{agent}"),
        AdaptiveScope::Provider(provider) => format!("provider:{provider}"),
        AdaptiveScope::ProviderGroup(group) => format!("provider_group:{group}"),
    }
}

pub(super) fn task_kind_name(task: &profile::TaskKind) -> String {
    format!("{task:?}").to_lowercase()
}

pub(super) fn candidate_tier_name(tier: CandidateTier) -> &'static str {
    match tier {
        CandidateTier::Free => "free",
        CandidateTier::Paid => "paid",
        CandidateTier::Unknown => "unknown",
    }
}

pub(super) fn route_task(state: &AppState, scope: &AdaptiveScope, requested_model: &str) -> Option<String> {
    state
        .config.load()
        .adaptive_routing
        .auto_models
        .get(requested_model)
        .map(|auto| auto.task.clone())
        .or_else(|| match scope {
            AdaptiveScope::Agent(agent) => state
                .config.load()
                .adaptive_routing
                .agent_profiles
                .get(agent)
                .filter(|profile| profile.enabled)
                .and_then(|profile| {
                    state
                        .config.load()
                        .adaptive_routing
                        .auto_models
                        .get(&profile.default_auto_model)
                        .map(|auto| auto.task.clone())
                }),
            _ => None,
        })
}

pub(super) fn constraints_for_scope(
    state: &AppState,
    scope: &AdaptiveScope,
) -> GatewayResult<RouteConstraints> {
    let config = state.config.load();
    constraints_from_config(&config.adaptive_routing, scope)
}

fn constraints_from_config(ar: &crate::config::AdaptiveRoutingConfig,
    scope: &AdaptiveScope) -> GatewayResult<RouteConstraints> {
    let global_allow_paid = ar.allow_paid;
    let global_limit = ar.candidate_limit;
    // 该作用域是否「明确归属唯一一个组」——只有这种情况组级覆盖才不含糊地生效：
    // ProviderGroup 作用域本身，或只引用了一个组的 agent。跨多组 / 未指定组一律
    // 跟随全局。这是唯一不需臆造优先级的读法（用户反感硬编码策略）。
    let sole_group: Option<&crate::config::RoutingGroupConfig> = match scope {
        AdaptiveScope::ProviderGroup(name) => ar.routing_groups.get(name),
        AdaptiveScope::Agent(agent) => {
            let groups = ar
                .agent_profiles
                .get(agent)
                .filter(|p| p.enabled)
                .map(|p| p.provider_groups.clone())
                .unwrap_or_default();
            if groups.len() == 1 {
                ar.routing_groups.get(&groups[0])
            } else {
                None
            }
        }
        _ => None,
    };
    let allow_paid = sole_group.map_or(global_allow_paid, |g| g.eff_allow_paid(global_allow_paid));
    let candidate_limit = sole_group.map_or(global_limit, |g| g.eff_candidate_limit(global_limit));
    match scope {
        AdaptiveScope::Auto => Ok(RouteConstraints {
            allow_paid,
            candidate_limit: Some(candidate_limit),
            ..RouteConstraints::default()
        }),
        AdaptiveScope::Agent(agent) => {
            let profile = ar.agent_profiles.get(agent).filter(|p| p.enabled)
                .ok_or_else(|| GatewayError::InvalidRequest("unknown or disabled agent".into()))?;
            let groups = &profile.provider_groups;
            let providers = groups.iter()
                .filter_map(|group| ar.routing_groups.get(group).filter(|g| g.enabled))
                .flat_map(|group| group.providers.clone()).collect::<Vec<_>>();
            Ok(RouteConstraints {
                provider_group: if groups.is_empty() {
                    None
                } else {
                    Some(providers)
                },
                groups: if groups.is_empty() { None } else { Some(groups.iter()
                    .filter_map(|name| ar.routing_groups.get(name).filter(|g| g.enabled))
                    .cloned().collect()) },
                allow_paid,
                candidate_limit: Some(candidate_limit),
                ..RouteConstraints::default()
            })
        }
        AdaptiveScope::Provider(provider) => Ok(RouteConstraints {
            provider: Some(provider.clone()),
            allow_paid,
            candidate_limit: Some(candidate_limit),
            ..RouteConstraints::default()
        }),
        AdaptiveScope::ProviderGroup(group) => {
            let Some(group) = ar.routing_groups.get(group).filter(|g| g.enabled) else {
                return Err(GatewayError::InvalidRequest(
                    "unknown or disabled provider group".into(),
                ));
            };
            Ok(RouteConstraints {
                provider_group: Some(group.providers.clone()),
                groups: Some(vec![group.clone()]),
                allow_paid,
                candidate_limit: Some(candidate_limit),
                ..RouteConstraints::default()
            })
        }
    }
}

pub(super) fn concrete_requested_model(state: &AppState, requested_model: &str) -> Option<String> {
    if requested_model == "auto"
        || state
            .config.load()
            .adaptive_routing
            .auto_models
            .contains_key(requested_model)
    {
        return None;
    }
    state
        .config.load()
        .models
        .get(requested_model)
        .map(|alias| alias.model.clone())
        .or_else(|| Some(requested_model.to_string()))
}

/// 放行闸：`provider_gates` 是**唯一准入事实源**（与 `/v1/models` 的 ⑰终裁 同源）。
///
/// 未配置名单的渠道 = 不放行；配置了名单的渠道 = 名单内模型才可路由。
/// 这条闸之前完全没被 `/auto` 读：`collect_candidates` 只看 `model_allowlist`
/// （一个默认关闭的文件闸，日志里 "No model allowlist file"），
/// 于是控制台里没勾选的模型照样能进候选池 —— openrouter 目录 429 个模型
/// 里只有 5 个放行，`/auto` 却能把未放行的收费模型排进候选。
/// 用户明确要求：全自动模式也必须遵守放行清单，任何自动化不得绕过。
pub(super) fn gate_permits(
    gates: &std::collections::HashMap<String, Vec<String>>,
    provider: &str,
    model: &str,
) -> bool {
    match gates.get(provider) {
        Some(list) => list.iter().any(|x| x == model || x == "*"),
        None => false,
    }
}

fn realtime_preview_enabled() -> bool {
    matches!(std::env::var("HARBOR_REALTIME_PREVIEW").as_deref(), Ok("1"))
}

pub(super) fn realtime_throughput_guard_enabled() -> bool {
    realtime_preview_enabled()
        && matches!(std::env::var("HARBOR_REALTIME_THROUGHPUT_GUARD").as_deref(), Ok("1"))
}

pub(super) fn collect_candidates(
    state: &AppState,
    exact_model: Option<&str>,
    constraints: &RouteConstraints,
    diagnostic: bool,
) -> Vec<AdaptiveCandidate> {
    // Candidates come from the release list: it is the single control now, so a model
    // that is not released for a provider must not be offered as a candidate.
    let allowlist = crate::model_allowlist::allowlist();
    // 放行闸快照：克隆一份，避免在循环体内持有读锁（与 config.load() 的锁序无关）。
    let gates = state.provider_gates.read().clone();
    // 路由学习禁用名单（P1-2 修复）：`observe_chat_failure` 一直在往
    // `state.disabled_models` 写，但 `collect_candidates` 从不读取——学习机制
    // 判定为禁用的模型在 /auto 里照样会被选中。这里补上读取，与 /v1 的
    // `visible_models` 用同一份数据（provider -> {model}）。
    let disabled = state.disabled_models.read().clone();
    // Historical telemetry is a soft snapshot, never a per-request report query.
    // Live KeyHub/circuit admission remains authoritative.
    let history = state.model_meta.as_ref().and_then(|store| store.routing_history());
    let now = chrono::Utc::now().timestamp();
    // 自动路由排除名单（用户 2026-11-10 裁定）：只保留一份放行清单
    // （provider_gates），自动模式在它之上再减一层。默认空 = 放行清单内全部
    // 参与；条目写 `model` 或 `provider/model` 均可。用减法而不是加法：
    // 新增模型默认参与，不会因为忘记勾选而静默消失。
    let config = state.config.load();
    let exclude_models = &config.adaptive_routing.exclude_models;
    let mut candidates = Vec::new();
    let mut metadata_cache = std::collections::HashMap::new();

    let key_infos = match (realtime_preview_enabled(), diagnostic) {
        (true, true) => state.keyhub.routing_candidate_infos_without_ranking(false, true),
        (true, false) => state.keyhub.routing_candidate_infos_without_ranking(false, false),
        (false, true) => state.keyhub.routing_candidate_infos_preview(constraints.allow_paid),
        (false, false) => state.keyhub.routing_candidate_infos_ordered(constraints.allow_paid),
    };
    for (provider, keys) in key_infos {
        if !provider_allowed(&provider, constraints) {
            continue;
        }
        if !config.providers.get(&provider).is_some_and(|p| p.enabled) { continue; }
        let openrouter = config.providers.get(&provider).is_some_and(|pcfg| {
            crate::providers::openai_compatible::is_openrouter(&provider, &pcfg.base_url)
        });
        for key in keys {
            for model in &key.models {
                if !constraints.group_allows_model(&provider, model) { continue; }
                if !crate::router::core::model_confirmed_free(&config.routing, &provider, model) {
                    continue;
                }
                if openrouter && !crate::providers::openai_compatible::is_openrouter_free_model(model) {
                    continue;
                }
                if exact_model.is_some_and(|requested| requested != model) {
                    continue;
                }
                if allowlist.is_enabled() && !allowlist.permits_on(model, &provider) {
                    continue;
                }
                // 放行闸：用户没在控制台勾选的模型，一律不进候选池。
                // 显式指定模型名也绕不过去 —— 用户裁定「任何自动化不得绕过放行清单」。
                if !gate_permits(&gates, &provider, model) {
                    tracing::debug!(
                        provider = %provider,
                        model = %model,
                        stage = "adaptive_candidate_filter",
                        "Skipping model that is not in the provider release list"
                    );
                    continue;
                }
                // 自动路由排除名单：放行清单内、但用户明确不参与自动路由的模型。
                // 只对 auto 生效（显式指定模型时必须放行，那是用户点名的请求）。
                if exact_model.is_none()
                    && exclude_models.iter().any(|entry| {
                        entry == model || entry == &format!("{provider}/{model}")
                    })
                {
                    tracing::debug!(
                        provider = %provider,
                        model = %model,
                        stage = "adaptive_candidate_filter",
                        "Skipping model excluded from auto routing"
                    );
                    continue;
                }
                // 路由学习禁用名单（P1-2 修复）：/v1/models 已经把它过滤掉，
                // /auto 必须同样过滤，否则「学习到禁用」的模型仍会被自动选中。
                // 显式 model 不受影响（用户点名，沿用 /v1 的语义）。
                if exact_model.is_none()
                    && disabled
                        .get(&provider)
                        .is_some_and(|set| set.contains(model))
                {
                    tracing::debug!(
                        provider = %provider,
                        model = %model,
                        stage = "adaptive_candidate_filter",
                        "Skipping disabled model for auto routing"
                    );
                    continue;
                }
                let key_id = key_fingerprint(&key.key);
                let deployment_state =
                    history.as_ref().and_then(|h| h.deployments.get(&(provider.clone(), model.clone(), key_id.clone())));
                if deployment_state
                    .and_then(|state| state.cooldown_until)
                    .is_some_and(|cooldown_until| cooldown_until > now)
                {
                    tracing::debug!(
                        provider = %provider,
                        model = %model,
                        key_id = %key_id,
                        stage = "adaptive_candidate_filter",
                        "Skipping adaptive candidate: deployment_state cooldown is active"
                    );
                    continue;
                }
                let meta = metadata_cache.entry((provider.clone(), model.clone()))
                    .or_insert_with(|| state.model_meta.as_ref()
                        .and_then(|store| store.try_get_model(&provider, model).ok().flatten()));
                if is_paid_catalog_model(meta.as_ref())
                    && !(constraints.allow_paid && key.tier == KeyTier::Paid)
                {
                    continue;
                }
                if exact_model.is_none()
                    && is_non_chat_catalog_model(meta.as_ref(), model)
                {
                    tracing::debug!(
                        provider = %provider,
                        model = %model,
                        stage = "adaptive_candidate_filter",
                        "Skipping non-chat catalog model for auto routing"
                    );
                    continue;
                }
                let (model_successes, model_errors) = history.as_ref()
                    .and_then(|h| h.models.get(&(provider.clone(), model.clone())))
                    .copied()
                    .unwrap_or((0, 0));
                let (model_429s, model_timeouts) = deployment_state
                    .map_or((0, 0), |d| recent_failure_signals(now, d.last_error_at,
                        d.last_success_at, d.consecutive_failures, d.last_http_status,
                        d.last_error_category.as_deref()));
                candidates.push(AdaptiveCandidate {
                    provider: provider.clone(),
                    model: model.clone(),
                    api_key: Some(key.key.clone()),
                    tier: match key.tier {
                        KeyTier::Free => CandidateTier::Free,
                        KeyTier::Paid => CandidateTier::Paid,
                        KeyTier::Unknown => CandidateTier::Unknown,
                    },
                    supports_vision: meta.as_ref().and_then(|row| row.supports_vision),
                    supports_tools: meta.as_ref().and_then(|row| row.supports_tools),
                    supports_reasoning: meta.as_ref().and_then(|row| row.supports_reasoning),
                    context_window: meta.as_ref().and_then(|row| row.context_window),
                    recent_successes: model_successes,
                    recent_errors: model_errors,
                    recent_429s: model_429s,
                    recent_timeouts: model_timeouts,
                    quota_headroom: key.quota_headroom,
                    quota: key.quota,
                    provider_priority: config
                        .providers
                        .get(&provider)
                        .map(|provider| provider.priority.min(i32::MAX as u32) as i32)
                        .unwrap_or(0),
                    prompt_price: meta.as_ref().and_then(|row| row.pricing_prompt),
                    runtime: super::learning::RuntimeEstimate::default(),
                });
            }
        }
    }


    candidates
}

/// Apply explicit provider/group preference after selecting the dispatch policy.
/// Diagnostics use the same order. The Preview has no score-based selection;
/// its zero-valued score fields remain only for compatibility.
pub(super) fn rank_candidates(
    state: &AppState,
    profile: &profile::TaskProfile,
    mut candidates: Vec<AdaptiveCandidate>,
    constraints: &RouteConstraints,
    exact_model: Option<&str>,
) -> Vec<scoring::ScoredCandidate> {
    let realtime = realtime_preview_enabled();
    let guard = realtime && profile.streaming && exact_model.is_none()
        && realtime_throughput_guard_enabled();
    if !realtime || guard {
        // One estimate per provider/model per selection pass, not per credential.
        let mut estimates = std::collections::HashMap::new();
        for candidate in &mut candidates {
            candidate.runtime = *estimates.entry((candidate.provider.clone(), candidate.model.clone()))
                .or_insert_with(|| state.scoring.adaptive_learning.estimate(
                    &candidate.provider, &candidate.model, profile));
        }
    }
    let mut ranked = if realtime {
        let mut leases = std::collections::HashMap::new();
        let mut providers = std::collections::HashMap::new();
        scoring::realtime_candidates(profile, candidates, constraints, guard, |candidate| {
            use scoring::PreviewCircuit as State;
            let key_id = key_fingerprint(candidate.api_key.as_deref()?);
            let (cap, live) = leases.entry(candidate.provider.clone()).or_insert_with(||
                state.keyhub.dispatch_load_by_provider(&candidate.provider));
            let count = live.get(&key_id).copied()?;
            let circuit = if guard {
                let registry = &state.circuit_breaker_registry;
                let view = |name: &str| {
                    match registry.get(name).map(|cb| cb.peek()) {
                        Some((false, _)) => State::Blocked,
                        Some((true, crate::circuit_breaker::CircuitState::Open
                            | crate::circuit_breaker::CircuitState::HalfOpen)) => State::ProbeReady,
                        _ => State::Closed,
                    }
                };
                let provider_cb = format!("{}::{}", candidate.provider, candidate.model);
                let provider_state = *providers.entry(provider_cb.clone())
                    .or_insert_with(|| view(&provider_cb));
                if provider_state == State::Blocked { State::Blocked } else {
                    let key_state = view(&format!("{provider_cb}::{key_id}"));
                    if key_state == State::Closed { provider_state } else { key_state }
                }
            } else { State::Closed };
            // These are read-only hints: only the later actual dispatch may
            // claim a circuit probe and reserve a Key.
            Some((count, *cap, circuit))
        })
    } else {
        score_candidates(profile, candidates, constraints)
    };
    let Some(requested) = exact_model else { return ranked; };
    let cfg = state.config.load();
    let routing = &cfg.adaptive_routing.model_routing;
    // Exact rule wins; otherwise prefer the most specific matching wildcard.
    let pref = routing.iter().filter(|(pat, _)| {
        if let Some(pre) = pat.strip_suffix('*') {
            requested.starts_with(pre)
        } else if let Some(suf) = pat.strip_prefix('*') {
            requested.ends_with(suf)
        } else {
            requested == pat.as_str()
        }
    }).max_by(|(a, _), (b, _)| {
        let specificity = |p: &str| (p == requested, p.len());
        specificity(a).cmp(&specificity(b)).then_with(|| b.cmp(a))
    });
    if let Some((_, pref)) = pref {
        ranked.sort_by_key(|c| {
            let provider = &c.candidate.provider;
            let preferred = pref.preferred_providers.iter().any(|p| p == provider)
                || pref.preferred_groups.iter().any(|g| {
                    cfg.adaptive_routing.routing_groups.get(g)
                        .is_some_and(|group| group.enabled && group.contains_provider(provider))
                });
            !preferred
        });
    }
    ranked
}

pub(super) fn is_paid_catalog_model(meta: Option<&crate::metadata::ModelMetaRow>) -> bool {
    meta.is_some_and(|row| {
        let prompt = row.pricing_prompt.unwrap_or(0.0);
        let completion = row.pricing_completion.unwrap_or(0.0);
        prompt > 0.0 || completion > 0.0
    })
}

pub(super) fn is_non_chat_catalog_model(meta: Option<&crate::metadata::ModelMetaRow>, model: &str) -> bool {
    let model = model.to_ascii_lowercase();
    if [
        "embed",
        "embedding",
        "rerank",
        "moderation",
        "guard",
        "audio",
        "image",
        "tts",
        "whisper",
        "clip",
        // A1a：A1 放开 success_count 闸门后，这些非对话模型会进候选池。
        // 必须在这里拦住，否则 /auto 会把奖励模型/视频模型当对话模型调用。
        // 实测 nvidia/nemotron-4-340b-reward、agnes_ai/agnes-video-2.5 在
        // model_meta 里没有行（meta=None），下面 architecture_modality 分支的
        // unwrap_or(false) 兜不住，只能靠关键词拦住。
        "reward",
        "video",
        "classifier",
        "ranking",
        "score",
    ]
    .iter()
    .any(|needle| model.contains(needle))
    {
        return true;
    }

    meta.and_then(|row| row.architecture_modality.as_deref())
        .map(|modality| {
            let modality = modality.to_ascii_lowercase();
            !(modality.contains("text") || modality.contains("chat"))
        })
        .unwrap_or(false)
}

/// Recheck operator policy at dispatch, especially after a bounded wait.
pub(super) fn selection_still_allowed(state: &AppState, scope: &AdaptiveScope,
    requested_model: &str, selection: &AdaptiveSelection) -> bool {
    let Ok(constraints) = constraints_for_scope(state, scope) else { return false; };
    let config = state.config.load();
    if !config.adaptive_routing.enabled || !provider_allowed(&selection.provider, &constraints)
        || !config.providers.get(&selection.provider).is_some_and(|p| p.enabled)
        || !constraints.group_allows_model(&selection.provider, &selection.model)
        || (selection.allow_paid && !constraints.allow_paid)
        || !gate_permits(&state.provider_gates.read(), &selection.provider, &selection.model) {
        return false;
    }
    let allowlist = crate::model_allowlist::allowlist();
    if allowlist.is_enabled() && !allowlist.permits_on(&selection.model, &selection.provider) {
        return false;
    }
    if let Some(exact) = concrete_requested_model(state, requested_model) {
        return exact == selection.model;
    }
    !state.disabled_models.read().get(&selection.provider).is_some_and(|models| models.contains(&selection.model))
        && !config.adaptive_routing.exclude_models.iter().any(|entry|
            entry == &selection.model || entry == &format!("{}/{}", selection.provider, selection.model))
}

pub(super) fn provider_allowed(provider: &str, constraints: &RouteConstraints) -> bool {
    if let Some(only_provider) = &constraints.provider
        && only_provider != provider
    {
        return false;
    }
    if let Some(group) = &constraints.provider_group
        && !group.iter().any(|candidate| candidate == provider)
    {
        return false;
    }
    true
}

/// Do not punish healthy siblings, future timestamps, or recovered deployments.
fn recent_failure_signals(
    now: i64, last_error: Option<i64>, last_success: Option<i64>,
    consecutive_failures: i64, status: Option<i64>, category: Option<&str>,
) -> (i64, i64) {
    let Some(at) = last_error else { return (0, 0); };
    if consecutive_failures <= 0 || at > now || now.saturating_sub(at) > 300
        || last_success.is_some_and(|success| success >= at) {
        return (0, 0);
    }
    (if status == Some(429) { consecutive_failures.min(5) } else { 0 },
     i64::from(category == Some("timeout")))
}

#[cfg(test)]
mod kernel_signal_tests {
    use super::*;
    #[test]
    fn recent_signals_expire_and_recovery_clears_them() {
        assert_eq!(recent_failure_signals(1000, Some(999), None, 2, Some(429), None), (2,0));
        assert_eq!(recent_failure_signals(1000, Some(999), Some(1000), 2, Some(429), None), (0,0));
        assert_eq!(recent_failure_signals(1000, Some(699), None, 2, Some(429), None), (0,0));
        assert_eq!(recent_failure_signals(1000, Some(1001), None, 2, Some(429), None), (0,0));
        assert_eq!(recent_failure_signals(1000, Some(999), None, 0, Some(429), None), (0,0));
    }

    #[test]
    fn grouping_keeps_cross_provider_models_and_interleaves_keys() {
        let entries = vec![("p1","m","a"),("p1","m","b"),("p2","m","c"),("p3","n","d")];
        let ranked = dedupe_by_model(entries, 2, |x| (x.0.into(), x.1.into()));
        assert_eq!(ranked, vec![("p1","m","a"),("p2","m","c"),("p1","m","b")]);
    }
}

#[cfg(test)]
mod kernel_scope_tests {
    use super::*;
    #[test]
    fn disabled_or_missing_groups_never_expand_agent_scope() {
        let mut ar = crate::config::AdaptiveRoutingConfig::default();
        let mut agent = crate::config::AdaptiveAgentProfile::default();
        agent.provider_groups = vec!["gone".into(), "off".into()];
        ar.agent_profiles.insert("a".into(), agent);
        ar.routing_groups.insert("off".into(), crate::config::RoutingGroupConfig {
            enabled:false, providers:vec!["p".into()], ..Default::default()
        });
        let c=constraints_from_config(&ar,&AdaptiveScope::Agent("a".into())).unwrap();
        assert!(!provider_allowed("p",&c));
        assert!(constraints_from_config(&ar,&AdaptiveScope::ProviderGroup("off".into())).is_err());
        assert!(constraints_from_config(&ar,&AdaptiveScope::Agent("unknown".into())).is_err());
        ar.agent_profiles.get_mut("a").unwrap().enabled=false;
        assert!(constraints_from_config(&ar,&AdaptiveScope::Agent("a".into())).is_err());
    }
    #[test]
    fn group_membership_is_a_union_of_pairs_not_cross_product() {
        let mut ar = crate::config::AdaptiveRoutingConfig::default();
        for (name,provider,model) in [("a","p","m"),("b","q","n")] {
            ar.routing_groups.insert(name.into(), crate::config::RoutingGroupConfig {
                enabled:true,providers:vec![provider.into()],models:vec![model.into()],..Default::default()
            });
        }
        ar.agent_profiles.insert("agent".into(),crate::config::AdaptiveAgentProfile {
            provider_groups:vec!["a".into(),"b".into()],..Default::default()
        });
        let c=constraints_from_config(&ar,&AdaptiveScope::Agent("agent".into())).unwrap();
        assert!(c.group_allows_model("p","m")); assert!(c.group_allows_model("q","n"));
        assert!(!c.group_allows_model("p","n")); assert!(!c.group_allows_model("q","m"));
    }
}

#[cfg(test)]
mod provider_plan_audit_tests {
    use super::*;

    #[test]
    fn reports_not_ranked_and_cutoff_separately_without_serializing_credentials() {
        let mut audit = ProviderPlanAudit::default();
        audit.providers.insert("first".into(), ProviderRow {
            collected: 3, ranked: 2, rank: Some(1), score: Some(40),
            parts: Some([20, 5, 5, 5, 5, 5, 0, 5]), ..Default::default()
        });
        audit.providers.insert("filtered".into(), ProviderRow { collected: 2, ..Default::default() });
        audit.providers.insert("cutoff".into(), ProviderRow {
            collected: 1, ranked: 1, rank: Some(3), score: Some(20), ..Default::default()
        });
        let selected = vec![AdaptiveSelection {
            allow_paid: false, provider: "first".into(), model: "synthetic-internal-model".into(),
            api_key: "not-to-be-logged-key".into(), score: 40, task_kinds: Vec::new(),
        }];
        let (count, rows) = audit.summarize(&selected);
        assert_eq!(count, 3);
        assert_eq!(rows[0]["first_in_plan"], 1);
        assert_eq!(rows[1]["provider"], "cutoff");
        assert_eq!(rows[1]["planned"], 0);
        assert_eq!(rows[2]["provider"], "filtered");
        assert_eq!(rows[2]["ranked"], 0);
        let data = serde_json::to_string(&rows).unwrap();
        assert!(!data.contains("not-to-be-logged-key"));
        assert!(!data.contains("synthetic-internal-model"));
    }
}
