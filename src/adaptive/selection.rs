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
    select_model_candidates_with_profile(state, scope, request, &profile)
}

pub(super) fn select_model_candidates_with_profile(
    state: &AppState,
    scope: &AdaptiveScope,
    request: &ChatCompletionRequest,
    profile: &profile::TaskProfile,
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
    let candidates = collect_candidates(state, exact_model.as_deref(), &constraints);
    let scored = rank_candidates(state, profile, candidates, &constraints, exact_model.as_deref());
    let mut selections = scored
        .into_iter()
        .filter_map(|candidate| {
            let api_key = candidate.candidate.api_key?;
            Some(AdaptiveSelection {
                allow_paid: constraints.allow_paid && candidate.candidate.tier == CandidateTier::Paid,
                provider: candidate.candidate.provider,
                model: candidate.candidate.model,
                api_key,
                score: candidate.score,
                task_kinds: profile.task_kinds.clone(),
            })
        })
        .collect::<Vec<_>>();

    if selections.is_empty() {
        // A cold start is not a miss: before the first discovery pass no pool
        // holds any model, so every model would look like a 404. Answer with a
        // retryable 503 so the client keeps the model instead of dropping it.
        if !state.keyhub.any_inventory_loaded() {
            return Err(GatewayError::CatalogNotReady {
                retry_after_seconds: COLD_START_RETRY_AFTER_SECONDS,
            });
        }
        return Err(GatewayError::ModelNotFound(request.model.clone()));
    }

    // candidate_limit 到此才真正封顶兜底深度（此前只在诊断视图 take 过，真实路径没读）。
    //
    // ⚠️ candidate_limit 的语义是「不同模型数」，不是「候选数」。
    //
    // ⚠️ 去重键是 (provider, model)，不是 (model)。同一个模型名在不同渠道是
    // 不同的上游（不同端点、不同 key 池、不同额度），必须保留成独立候选：
    // 全池现在有 11 个同名跨渠道模型（nvidia + openrouter），按 model 去重会
    // 把两条独立兜底合并成一条，用户就没法用 nvidia 的额度兜底 openrouter 的。
    // 渠道前缀在候选里始终保留，调用和区分不受影响。
    //
    // 旧实现按候选截断，每个 key 都占一个槽位：openrouter/free 有 6 把 key，
    // 就占 6 个槽位，candidate_limit=20 的池子里只剩 7 个不同模型。实测
    // req-3b1a9a3f 连续 6 次打同一个模型，第 7 次才换模型——「换模型」实际
    // 退化成「换 key 重试同一模型」。
    //
    // 现在改为：同一 (provider, model) 只占 1 个 candidate_limit 槽位，该模型
    // 的所有 key 保留，但按「轮次」交错——第 0 轮试每个模型的最佳 key，第 1 轮
    // 试每个模型的第二把 key。保证「换模型」优先于「换 key」，同时不丢
    // 「同一模型换 key 榨干额度」的能力。
    //
    // 锁定模型（exact_model 为 Some）时不截断、不交错：候选池就是「所有提供该
    // 模型的渠道 × 每把 key」，数量天然有界（渠道数 × key 数），全部试完才叫榨干。
    if let Some(limit) = constraints.candidate_limit
        && exact_model.is_none()
    {
        selections = dedupe_by_model(selections, limit, |selection| {
            (selection.provider.clone(), selection.model.clone())
        });
    }
    Ok(selections)
}


fn preference_pattern_matches(pattern: &str, requested: &str) -> bool {
    pattern == requested
        || pattern.strip_suffix('*').is_some_and(|p| requested.starts_with(p))
        || pattern.strip_prefix('*').is_some_and(|p| requested.ends_with(p))
}

#[cfg(test)]
mod kernel_preference_tests {
    use super::preference_pattern_matches;
    #[test]
    fn exact_prefix_suffix_and_global_patterns() {
        assert!(preference_pattern_matches("model-a", "model-a"));
        assert!(preference_pattern_matches("model-*", "model-a"));
        assert!(preference_pattern_matches("*-a", "model-a"));
        assert!(preference_pattern_matches("*", ""));
        assert!(!preference_pattern_matches("model-b", "model-a"));
        assert!(!preference_pattern_matches("model-*", ""));
    }
}

/// Apply the same policy order after scoring for execution and diagnostics.
/// A preference is not an allowlist; it cannot reintroduce rejected candidates.
/// Exact matches win; overlapping wildcard rules are resolved deterministically
/// by specificity, then by pattern, rather than HashMap iteration order.
pub(super) fn rank_candidates(
    state: &AppState,
    profile: &profile::TaskProfile,
    candidates: Vec<AdaptiveCandidate>,
    constraints: &RouteConstraints,
    exact_model: Option<&str>,
) -> Vec<scoring::ScoredCandidate> {
    let mut scored = score_candidates(profile, candidates, constraints);
    let requested = exact_model.unwrap_or_default();
    let config = state.config.load();
    let ar = &config.adaptive_routing;
    let matching = ar.model_routing.iter().filter(|(pattern, _)| {
        let pattern = pattern.as_str();
        preference_pattern_matches(pattern, requested)
    }).max_by(|(left, _), (right, _)| {
        (left.as_str() == requested, left.len(), left.as_str())
            .cmp(&(right.as_str() == requested, right.len(), right.as_str()))
    });
    if let Some((_, pref)) = matching {
        scored.sort_by_key(|item| {
            let provider = &item.candidate.provider;
            let preferred = pref.preferred_providers.iter().any(|p| p == provider)
                || pref.preferred_groups.iter().any(|name| {
                    ar.routing_groups.get(name).is_some_and(|group| {
                        group.enabled && group.contains_provider(provider)
                    })
                });
            !preferred
        });
    }
    scored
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
    let ar = &config.adaptive_routing;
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
            let groups = ar
                .agent_profiles
                .get(agent)
                .filter(|p| p.enabled)
                .map(|profile| profile.provider_groups.clone())
                .unwrap_or_default();
            let providers = groups
                .iter()
                .filter_map(|group| ar.routing_groups.get(group))
                .flat_map(|group| group.providers.clone())
                .collect::<Vec<_>>();
            Ok(RouteConstraints {
                provider_group: if providers.is_empty() {
                    None
                } else {
                    Some(providers)
                },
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
            let Some(group) = ar.routing_groups.get(group) else {
                return Err(GatewayError::InvalidRequest(
                    "unknown provider group".into(),
                ));
            };
            Ok(RouteConstraints {
                provider_group: Some(group.providers.clone()),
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

pub(super) fn collect_candidates(
    state: &AppState,
    exact_model: Option<&str>,
    constraints: &RouteConstraints,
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
    let deployment_states = state
        .model_meta
        .as_ref()
        .and_then(|store| store.get_deployment_states().ok())
        .unwrap_or_default();
    let deployment_states = deployment_states
        .into_iter()
        .map(|state| {
            (
                (
                    state.provider.clone(),
                    state.model_id.clone(),
                    state.key_id.clone(),
                ),
                state,
            )
        })
        .collect::<std::collections::HashMap<_, _>>();
    let now = chrono::Utc::now().timestamp();
    // Key-level history is not evidence about the model: two keys of the same
    // model must score identically, or the key that happened to serve first keeps
    // outranking its idle siblings and the pool never rotates. Aggregate the
    // deployment history per (provider, model) so the score ranks the model and
    // the key order decides which key carries the request.
    let mut model_history: std::collections::HashMap<(String, String), (i64, i64, i64, i64)> =
        std::collections::HashMap::new();
    for deployment in deployment_states.values() {
        let entry = model_history
            .entry((deployment.provider.clone(), deployment.model_id.clone()))
            .or_insert((0, 0, 0, 0));
        // ⚠️ 成功/失败不再在这里累加。deployment_state 的 success_count /
        // error_count 是「尝试级」计数（每次重试都算一次），见下面请求级口径的说明。
        // ⚠️ 「最近」必须按时间窗判定，不能只看 last_error_category 是什么。
        // deployment_state 里的 last_http_status / last_error_category 是「最后一次
        // 错误」留下的快照，不会随时间清空。实测 glm-5.3-flash 有 3 把 key 的最后
        // 一次错误是 1.5 小时前的 timeout（cooldown 早已过期），按「最后一次错误」
        // 统计会白扣 15 分，把 glm 从第 1 名压到第 7 名。只认 5 分钟内的错误。
        const SIGNAL_WINDOW_SECS: i64 = 300;
        if deployment.last_http_status == Some(429)
            && deployment
                .last_error_at
                .is_some_and(|at| now - at <= SIGNAL_WINDOW_SECS)
        {
            entry.2 += deployment.consecutive_failures.max(1);
        }
        // ⚠️ recent_timeouts 以前硬编码 0（scoring.rs 的惩罚项因此永远为 0，
        // 超时惩罚是死代码）。超时是「当前仍在阻断」的信号，和 429 同口径：
        // 只统计最近一次错误是 timeout 且仍在窗口内的部署，不累计终身次数
        // （否则用得越久的模型惩罚越重，会重演「谁最少被用过谁第一」）。
        if deployment.last_error_category.as_deref() == Some("timeout")
            && deployment.consecutive_failures > 0
            && deployment
                .last_error_at
                .is_some_and(|at| now - at <= SIGNAL_WINDOW_SECS)
        {
            entry.3 += 1;
        }
    }
    // ⚠️ 成功率必须用「请求级」口径，不能用 deployment_state 的「尝试级」计数。
    //
    // 一次请求重试 N 次 = N 次失败 + 1 次成功，所以重试越多、失败数越多，
    // 请求量越大的模型越吃亏。实测 glm-5.3-flash：309 次请求 / 743 次尝试，
    // model_usage 口径 94.2% 成功，deployment_state 口径只有 40.1%，
    // 失败数被放大 24.7 倍（18 vs 445）。
    //
    // 而且 deployment_state 是终身累计、从不重置：11-09 那天的旧错误
    // （prompt_cache_key 400 等）至今还在分母里，会把「当前分数」
    // 算成「历史平均分」。这与本函数上面 recent_429s / recent_timeouts
    // 只认 300 秒窗口的口径自相矛盾。
    //
    // 改用 model_usage（按请求、按天、7 天窗口）——与「最近 429/超时」
    // 同口径，只认近期数据，不把历史包袱算进当前分数。
    // 429 / 超时仍走 deployment_state：那是「当前是否仍在阻断」的实时信号。
    const USAGE_WINDOW_DAYS: i64 = 7;
    let usage_rows = state
        .model_meta
        .as_ref()
        .and_then(|store| store.get_usage_summary(USAGE_WINDOW_DAYS).ok())
        .unwrap_or_default();
    for row in usage_rows {
        let entry = model_history
            .entry((row.provider.clone(), row.model_id.clone()))
            .or_insert((0, 0, 0, 0));
        entry.0 = row.total_success.max(0);
        entry.1 = row.total_errors.max(0);
    }
    // 自动路由排除名单（用户 2026-11-10 裁定）：只保留一份放行清单
    // （provider_gates），自动模式在它之上再减一层。默认空 = 放行清单内全部
    // 参与；条目写 `model` 或 `provider/model` 均可。用减法而不是加法：
    // 新增模型默认参与，不会因为忘记勾选而静默消失。
    let config = state.config.load();
    let exclude_models = &config.adaptive_routing.exclude_models;
    let mut candidates = Vec::new();

    for (provider, keys) in state
        .keyhub
        .routing_candidate_infos_ordered(constraints.allow_paid)
    {
        if !provider_allowed(&provider, constraints) {
            continue;
        }
        let openrouter = config.providers.get(&provider).is_some_and(|pcfg| {
            crate::providers::openai_compatible::is_openrouter(&provider, &pcfg.base_url)
        });
        for key in keys {
            for model in &key.models {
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
                    deployment_states.get(&(provider.clone(), model.clone(), key_id.clone()));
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
                let meta = state
                    .model_meta
                    .as_ref()
                    .and_then(|store| store.try_get_model(&provider, model).ok().flatten());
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
                let (model_successes, model_errors, model_429s, model_timeouts) = model_history
                    .get(&(provider.clone(), model.clone()))
                    .copied()
                    .unwrap_or((0, 0, 0, 0));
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
                    quota_has_known_limit: key.quota_has_known_limit,
                    quota_capacity: key.quota_capacity,
                    provider_priority: state
                        .config.load()
                        .providers
                        .get(&provider)
                        .map(|provider| provider.priority.min(i32::MAX as u32) as i32)
                        .unwrap_or(0),
                    prompt_price: meta.as_ref().and_then(|row| row.pricing_prompt),
                });
            }
        }
    }


    candidates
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
