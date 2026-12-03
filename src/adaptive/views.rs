//! 模型视图/分组摘要（2026-11-23 拆分）
use super::*;
use super::selection::*;

pub fn routing_groups_summary(state: &AppState) -> Vec<RoutingGroupSummary> {
    let snapshot = state.keyhub.snapshot();
    let health = state
        .health_registry
        .snapshot()
        .into_iter()
        .map(|health| (health.provider.clone(), health))
        .collect::<std::collections::HashMap<_, _>>();
    let now = chrono::Utc::now().timestamp() as u64;

    let mut groups = state
        .config.load()
        .adaptive_routing
        .routing_groups
        .iter()
        .map(|(name, group)| {
            let providers = group
                .providers
                .iter()
                .map(|provider| {
                    let configured = state.config.load().providers.contains_key(provider);
                    let enabled = state
                        .config.load()
                        .providers
                        .get(provider)
                        .map(|config| config.enabled)
                        .unwrap_or(false);
                    let keys = snapshot
                        .iter()
                        .find(|(name, _)| name == provider)
                        .map(|(_, keys)| keys.as_slice())
                        .unwrap_or(&[]);
                    let available_keys = keys
                        .iter()
                        .filter(|key| {
                            key.status == crate::models::KeyStatus::Available
                                && !key.is_rate_limited(now)
                        })
                        .count();
                    let models_count = keys
                        .iter()
                        .flat_map(|key| key.models.iter())
                        .collect::<std::collections::BTreeSet<_>>()
                        .len();

                    RoutingGroupProviderSummary {
                        name: provider.clone(),
                        configured,
                        enabled,
                        health_status: health.get(provider).map(|row| row.status.clone()),
                        available_keys,
                        total_keys: keys.len(),
                        models_count,
                    }
                })
                .collect::<Vec<_>>();
            let agents = state
                .config.load()
                .adaptive_routing
                .agent_profiles
                .iter()
                .filter(|(_, profile)| {
                    profile.enabled && profile.provider_groups.iter().any(|group| group == name)
                })
                .map(|(agent, _)| agent.clone())
                .collect::<Vec<_>>();

            RoutingGroupSummary {
                name: name.clone(),
                route_prefix: format!("/provider-groups/{name}/v1"),
                provider_names: group.providers.clone(),
                agents,
                providers,
            }
        })
        .collect::<Vec<_>>();

    groups.sort_by(|left, right| left.name.cmp(&right.name));
    groups
}

pub fn routing_routes_summary(state: &AppState) -> Vec<RoutingRouteSummary> {
    let adaptive_enabled = state.config.load().adaptive_routing.enabled;
    let auto_providers = state
        .config.load()
        .providers
        .iter()
        .filter(|(provider, config)| config.enabled && !is_reserved_provider_prefix(provider))
        .map(|(provider, _)| provider.clone())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect::<Vec<_>>();
    let mut routes = vec![RoutingRouteSummary {
        kind: "auto".into(),
        name: "auto".into(),
        route_prefix: "/auto/v1".into(),
        models_route: "/auto/v1/models".into(),
        chat_route: "/auto/v1/chat/completions".into(),
        enabled: adaptive_enabled,
        providers: auto_providers,
        agents: Vec::new(),
    }];

    let mut agents = state
        .config.load()
        .adaptive_routing
        .agent_profiles
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    agents.sort();
    for agent in agents {
        let prefix = format!("/agents/{agent}/v1");
        let providers = state
            .config.load()
            .adaptive_routing
            .agent_profiles
            .get(&agent)
            .map(|profile| {
                let config = state.config.load();
                profile
                    .provider_groups
                    .iter()
                    .filter_map(|group| config.adaptive_routing.routing_groups.get(group))
                    .flat_map(|group| group.providers.clone())
                    .collect::<std::collections::BTreeSet<_>>()
                    .into_iter()
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        routes.push(RoutingRouteSummary {
            kind: "agent".into(),
            name: agent.clone(),
            route_prefix: prefix.clone(),
            models_route: format!("{prefix}/models"),
            chat_route: format!("{prefix}/chat/completions"),
            enabled: adaptive_enabled
                && state
                    .config
                    .load()
                    .adaptive_routing
                    .agent_profiles
                    .get(&agent)
                    .map(|p| p.enabled)
                    .unwrap_or(false),
            providers,
            agents: vec![agent],
        });
    }

    let mut providers = state.config.load().providers.keys().cloned().collect::<Vec<_>>();
    providers.sort();
    for provider in providers {
        if is_reserved_provider_prefix(&provider) {
            continue;
        }
        let prefix = format!("/{provider}/v1");
        routes.push(RoutingRouteSummary {
            kind: "provider".into(),
            name: provider.clone(),
            route_prefix: prefix.clone(),
            models_route: format!("{prefix}/models"),
            chat_route: format!("{prefix}/chat/completions"),
            enabled: adaptive_enabled
                && state
                    .config.load()
                    .providers
                    .get(&provider)
                    .map(|config| config.enabled)
                    .unwrap_or(false),
            providers: vec![provider],
            agents: Vec::new(),
        });
    }

    for group in routing_groups_summary(state) {
        let prefix = group.route_prefix.clone();
        routes.push(RoutingRouteSummary {
            kind: "provider_group".into(),
            name: group.name,
            route_prefix: prefix.clone(),
            models_route: format!("{prefix}/models"),
            chat_route: format!("{prefix}/chat/completions"),
            enabled: adaptive_enabled,
            providers: group.provider_names,
            agents: group.agents,
        });
    }

    routes
}

pub fn scoped_models(state: &AppState, scope: &AdaptiveScope) -> GatewayResult<Vec<ModelInfo>> {
    ensure_enabled(state)?;
    if let AdaptiveScope::Provider(provider) = scope
        && is_reserved_provider_prefix(provider)
    {
        return Err(GatewayError::InvalidRequest(format!(
            "'{provider}' is a reserved gateway route prefix"
        )));
    }

    // /auto/v1/models 只公布「自动模型名」：客户端（尤其那些必须填 model 的
    // agent）只需要一个能填进 model 字段的名字，底层挑哪个渠道/模型由 auto 决定。
    // 完整目录仍在 /providers/{p}/v1/models 与 /admin/models/available。
    if matches!(scope, AdaptiveScope::Auto) {
        return Ok(auto_models_list(state));
    }

    let constraints = constraints_for_scope(state, scope)?;
    // Candidates come from the release list: it is the single control now, so a model
    // that is not released for a provider must not be offered as a candidate.
    let allowlist = crate::model_allowlist::allowlist();
    // 放行闸快照：`/auto/v1/models` 只公布用户放行的模型。
    let gates = state.provider_gates.read().clone();
    let created = chrono::Utc::now().timestamp();
    let now = created as u64;
    let mut models = Vec::new();

    for (provider, keys) in state.keyhub.snapshot() {
        if !provider_allowed(&provider, &constraints) {
            continue;
        }
        for key in keys {
            if key.tier != KeyTier::Free
                || key.status != crate::models::KeyStatus::Available
                || key.is_rate_limited(now)
            {
                continue;
            }
            for model in &key.models {
                if !constraints.group_allows_model(&provider, model) { continue; }
                if allowlist.is_enabled() && !allowlist.permits_on(model, &provider) {
                    continue;
                }
                // 放行闸：与 `/v1/models` 的 ⑰终裁 同一份事实源。
                if !gate_permits(&gates, &provider, model) {
                    continue;
                }
                models.push(ModelInfo {
                    id: model.clone(),
                    object: "model".into(),
                    created,
                    owned_by: provider.clone(),
                    provider: Some(provider.clone()),
                    context_window: None,
                    supports_vision: None,
                    supports_tools: None,
                    supports_reasoning: None,
                    pricing_prompt: None,
                    pricing_completion: None,
                    response_latency_ms: None,
                    generation_tokens_per_second: None,
                    performance_samples: None,
                });
            }
        }
    }

    models = crate::api::models::merge_model_families(models);
    models.sort_by(|left, right| {
        model_list_rank(left).cmp(&model_list_rank(right)).then(
            left.id
                .cmp(&right.id)
                .then(left.owned_by.cmp(&right.owned_by)),
        )
    });
    models.dedup_by(|left, right| left.id == right.id && left.owned_by == right.owned_by);
    Ok(models)
}

fn auto_model_info(created: i64) -> ModelInfo {
    ModelInfo {
        id: "auto".into(),
        object: "model".into(),
        created,
        owned_by: "free-agent-gateway".into(),
        provider: Some("auto".into()),
        context_window: None,
        supports_vision: None,
        supports_tools: None,
        supports_reasoning: None,
        pricing_prompt: Some(0.0),
        pricing_completion: Some(0.0),
        response_latency_ms: None,
        generation_tokens_per_second: None,
        performance_samples: None,
    }
}

fn auto_model_info_named(id: &str, created: i64) -> ModelInfo {
    let mut info = auto_model_info(created);
    info.id = id.to_string();
    info
}

/// `/auto/v1/models` 的清单：`auto` + 配置里 `auto_models` 的每个任务名。
///
/// 不列底层目录——这些名字是「可填进 model 字段」的完整集合，选中哪个由
/// 网关按请求内容预判（task profile）后自行决定。
fn auto_models_list(state: &AppState) -> Vec<ModelInfo> {
    let created = chrono::Utc::now().timestamp();
    let mut models = vec![auto_model_info(created)];
    for name in state.config.load().adaptive_routing.auto_models.keys() {
        models.push(auto_model_info_named(name, created));
    }
    models.sort_by(|a, b| {
        model_list_rank(a)
            .cmp(&model_list_rank(b))
            .then_with(|| a.id.cmp(&b.id))
    });
    models
}

fn model_list_rank(model: &ModelInfo) -> u8 {
    if model.id == "auto" && model.provider.as_deref() == Some("auto") {
        0
    } else {
        1
    }
}
