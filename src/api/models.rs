/// Models list handler: GET /v1/models
///
/// Returns OpenAI-compatible model list combining aliases and discovered models.
use std::collections::{HashMap, HashSet};

use axum::{extract::State, response::Json};
use serde_json::json;

use crate::AppState;
use crate::metadata::ModelMetaRow;
use crate::models::{ModelInfo, ModelsResponse};

/// GET /v1/models
pub async fn list_models(State(state): State<AppState>) -> Json<ModelsResponse> {
    // 统一启用闸：操作者在 UI 启用的模型就是目录。空集 = 未裁决（fail-open，
    // 退回发现目录）；非空集 = 公布与准入的单一事实来源。
    // ⑰修订公布（默认允许语义）：各 enabled 渠道的「有效目录」并集——
    // 未配置名单的渠道公布其目录；配置了名单的渠道公布 名单∩目录。
    // 与路由 4a serving 同源（目录 ∧ gates），公布=可被路由。
    let gates = state.provider_gates.read().clone();
    let catalog = state.keyhub.known_free_models();
    let priced = match &state.model_meta {
        Some(store) => match store.positive_price_models() {
            Ok(models) => models,
            Err(error) => {
                tracing::warn!(%error, "Cannot read price catalog for inference model list");
                return Json(ModelsResponse { object: "list".into(), data: Vec::new() });
            }
        },
        None => HashSet::new(),
    };
    let config = state.config.load();
    let mut published: Vec<(String, String)> = Vec::new(); // (model, provider)
    for (provider, pcfg) in config.providers.iter() {
        let provider = provider.clone();
        if !pcfg.enabled {
            continue;
        }
        // ⑱ 组闸：渠道停用组 → 不公布
        if crate::provider_blocked_by_disabled_group(&state, &provider) {
            continue;
        }
        let openrouter = crate::providers::openai_compatible::is_openrouter(&provider, &pcfg.base_url);
        let dir: Vec<String> = catalog
            .iter()
            .filter(|(p, _)| p == &provider)
            .filter(|entry| !priced.contains(*entry))
            .map(|(_, m)| m.clone())
            .filter(|m| crate::router::core::model_confirmed_free(&config.routing, &provider, m))
            .filter(|m| !openrouter || crate::providers::openai_compatible::is_openrouter_free_model(m))
            // ⑱ 组闸：模型命中停用模型组 → 不公布
            .filter(|m| !crate::model_blocked_by_disabled_group(&state, m))
            .collect();
        match gates.get(provider.as_str()) {
            Some(list) => {
                for m in dir {
                    if list.iter().any(|x| x == &m || x == "*") {
                        published.push((m, provider.clone()));
                    }
                }
            }
            // ⑰终裁（用户 2026-11-02）：未配置名单的渠道=不放行=不公布。
            None => {}
        }
    }
    published.sort();
    published.dedup_by(|a, b| a.0 == b.0);
    if !published.is_empty() {
        let mut model_list: Vec<ModelInfo> = published
            .iter()
            .map(|(model, provider)| {
                // ⑰ owner=放行渠道本身（不再按目录探测——名单即意图）
                let owner = provider.clone();
                ModelInfo {
                    id: model.clone(),
                    object: "model".into(),
                    created: chrono::Utc::now().timestamp(),
                    owned_by: owner.clone(),
                    provider: Some(owner),
                    context_window: None,
                    supports_vision: None,
                    supports_tools: None,
                    supports_reasoning: None,
                    pricing_prompt: None,
                    pricing_completion: None,
                    response_latency_ms: None,
                    generation_tokens_per_second: None,
                    performance_samples: None,
                }
            })
            .collect();

        // ④ 命名链以 auto:<name> 进目录：链内至少一个已放行成员才公布；
        // owned_by 标 chain——这是可调用的虚拟模型，不是渠道实体模型。
        {
            let chains = state.fallback_chains.read();
            for (name, members) in chains.iter() {
                if members.iter().any(|m| crate::model_permitted_in_snapshot(&config, &gates, m)) {
                    model_list.push(ModelInfo {
                        id: format!("auto:{name}"),
                        object: "model".into(),
                        created: chrono::Utc::now().timestamp(),
                        owned_by: "chain".into(),
                        provider: Some("chain".into()),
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

        return Json(ModelsResponse {
            object: "list".into(),
            data: model_list,
        });
    }
    // ⑰修订：此分支仅在「无任何 enabled 渠道」时到达——公布空列表
    // （fail-open 的「退回发现目录」已退役：防收费模型偷混）。
    Json(ModelsResponse {
        object: "list".into(),
        data: Vec::new(),
    })
}


/// Whether a released entry is servable right now.
///
/// `/v1/models` and the staleness report both use this one predicate, so the
/// advertised catalogue and the "these are gone" warning can never disagree —
/// which they did while each had its own notion of availability.
///
/// Two sources, because neither is complete on its own: the known-model set is
/// authoritative for what a provider advertises, and `provider_lists_model` reads
/// each key's raw discovered inventory.
///
/// Deliberately *not* `resolve_model_for_provider`: that one now returns a name for a
/// released model even when no inventory lists it (the operator asked for it, so the
/// catalogue must not veto it). Asking it here would call every released model
/// servable and silence this report.
fn entry_is_servable(
    state: &AppState,
    known_free: &[(String, String)],
    entry: &crate::model_allowlist::AllowlistEntry,
) -> bool {
    match entry.provider.as_deref() {
        Some(provider) => {
            known_free
                .iter()
                .any(|(owner, candidate)| owner == provider && candidate == &entry.model)
                || state.keyhub.provider_lists_model(provider, &entry.model)
        }
        None => {
            known_free
                .iter()
                .any(|(_, candidate)| candidate == &entry.model)
                || state.providers.iter().any(|provider| {
                    state
                        .keyhub
                        .provider_lists_model(provider.key(), &entry.model)
                })
        }
    }
}

// The retired `entry_is_disabled` helper stood here: it filtered the advertised
// catalogue by the per-model disabled set. That set is no longer a control — the
// release list is — and filtering by it hid released models from `/v1/models`
// whenever a stale disabled entry happened to remain.

/// GET /admin/models/allowlist
///
/// The operator's released-model list, plus any entry the providers no longer
/// offer so the UI can point it out and let the operator drop it.
///
/// `stale` is only computed once availability is actually known: before
/// discovery has populated an inventory, every entry would look gone, and
/// warning the operator about a list that is merely not loaded yet would train
/// them to ignore the warning.
pub async fn admin_model_allowlist(State(state): State<AppState>) -> Json<serde_json::Value> {
    let list = crate::model_allowlist::allowlist();
    let known_free = state.keyhub.known_free_models();
    let inventory_known = !known_free.is_empty();

    // Whether each provider's catalogue is populated at all. An empty catalogue is
    // not evidence that a model was dropped — it usually means the provider could not
    // be reached (a region block, a timeout) — and reporting that as "stale" invited
    // the operator to delete a release that is perfectly valid.
    let inventory_by_provider: std::collections::HashMap<String, usize> = {
        let snapshot = state.keyhub.snapshot();
        snapshot
            .iter()
            .map(|(provider, keys)| {
                let discovered: usize = keys.iter().map(|key| key.models.len()).sum();
                (provider.clone(), discovered)
            })
            .collect()
    };
    let provider_reachable = |entry: &crate::model_allowlist::AllowlistEntry| -> bool {
        match entry.provider.as_deref() {
            Some(provider) => inventory_by_provider
                .get(provider)
                .is_some_and(|discovered| *discovered > 0),
            // An unbound release applies everywhere, so it is only unreachable when no
            // provider has a catalogue at all.
            None => inventory_by_provider.values().any(|discovered| *discovered > 0),
        }
    };

    // A provider-bound release is judged against its own provider: if the
    // operator chose nvidia and nvidia dropped the model, that is worth
    // reporting even though another provider still carries the id.
    let (stale, unreachable) = if inventory_known {
        let missing: Vec<_> = list
            .stale(|entry| entry_is_servable(&state, &known_free, entry))
            .into_iter()
            .collect();
        missing
            .into_iter()
            .partition(|entry| provider_reachable(entry))
    } else {
        (Vec::new(), Vec::new())
    };

    let entries_json: Vec<serde_json::Value> = list
        .entries_sorted()
        .iter()
        .map(|entry| json!({ "model": entry.model, "provider": entry.provider }))
        .collect();
    let stale_json: Vec<serde_json::Value> = stale
        .iter()
        .map(|entry| json!({ "model": entry.model, "provider": entry.provider }))
        .collect();
    let unreachable_json: Vec<serde_json::Value> = unreachable
        .iter()
        .map(|entry| json!({ "model": entry.model, "provider": entry.provider }))
        .collect();

    Json(json!({
        "success": true,
        "enabled": list.is_enabled(),
        "count": list.len(),
        "entries": entries_json,
        "inventory_known": inventory_known,
        "stale": stale_json,
        "stale_count": stale.len(),
        "unreachable": unreachable_json,
        "unreachable_count": unreachable.len(),
        "note": if inventory_known {
            ""
        } else {
            "Model inventory not populated yet; staleness not evaluated to avoid a false alarm"
        },
    }))
}

#[derive(serde::Deserialize)]
pub struct AllowlistRemovalRequest {
    pub model: String,
    /// Restrict the removal to one provider's release. Model ids can be released for
    /// several providers, and withdrawing one must not drop the others.
    #[serde(default)]
    pub provider: Option<String>,
}

/// POST /admin/models/allowlist/remove
///
/// Drops one released model. Takes the id in the body rather than the path
/// because model ids contain slashes. Reloads immediately, so the model stops
/// being served and advertised without a restart.
pub async fn admin_model_allowlist_remove(
    Json(payload): Json<AllowlistRemovalRequest>,
) -> Json<serde_json::Value> {
    match crate::model_allowlist::remove_entry_on(&payload.model, payload.provider.as_deref()) {
        Ok(true) => {
            let list = crate::model_allowlist::allowlist();
            let entries_json: Vec<serde_json::Value> = list
                .entries_sorted()
                .iter()
                .map(|entry| json!({ "model": entry.model, "provider": entry.provider }))
                .collect();
            Json(json!({
                "success": true,
                "removed": payload.model,
                "count": list.len(),
                "entries": entries_json,
            }))
        }
        Ok(false) => Json(json!({
            "success": false,
            "model": payload.model,
            "error": "Model is not on the allowlist",
        })),
        Err(error) => Json(json!({
            "success": false,
            "model": payload.model,
            "error": error.to_string(),
        })),
    }
}

#[derive(serde::Deserialize)]
pub struct AllowlistAddRequest {
    pub model: String,
    #[serde(default)]
    pub provider: Option<String>,
}

/// POST /admin/models/allowlist/add
///
/// Releases one model for one provider. Takes the id in the body because model ids
/// contain slashes. This is an explicit control even though enabling a model
/// already releases it: the operator sometimes has to authorise a model that the
/// provider's own inventory does not list yet.
pub async fn admin_model_allowlist_add(
    Json(payload): Json<AllowlistAddRequest>,
) -> Json<serde_json::Value> {
    let provider = payload.provider.unwrap_or_default();
    if provider.trim().is_empty() {
        return Json(json!({
            "success": false,
            "model": payload.model,
            "error": "A provider is required: a release names the provider it applies to",
        }));
    }
    match crate::model_allowlist::add_entry(&payload.model, &provider) {
        Ok(added) => {
            let list = crate::model_allowlist::allowlist();
            Json(json!({
                "success": true,
                "model": payload.model,
                "provider": provider,
                "added": added,
                "count": list.len(),
                "note": if added { "" } else { "Already released for this provider" },
            }))
        }
        Err(error) => Json(json!({
            "success": false,
            "model": payload.model,
            "error": error.to_string(),
        })),
    }
}

/// GET /admin/models/families
///
/// Browser/admin-only grouped model view. This does not change the
/// OpenAI-compatible `/v1/models` response or chat routing semantics.
pub async fn admin_model_families(State(state): State<AppState>) -> Json<serde_json::Value> {
    let disabled_map = state.disabled_models.read();
    let mut model_list = visible_models(&state.config.load(), &state.keyhub, &disabled_map);
    enrich_model_metadata(&mut model_list, state.model_meta.as_ref());
    Json(model_families_json(&model_list))
}

fn enrich_model_metadata(
    model_list: &mut [ModelInfo],
    model_meta: Option<&crate::metadata::ModelMetaStore>,
) {
    let Some(meta) = model_meta else {
        return;
    };
    let Ok(rows) = meta.list_models(None) else {
        return;
    };
    let performance = meta
        .get_model_performance_summary(7)
        .unwrap_or_default()
        .into_iter()
        .map(|row| ((row.provider.clone(), row.model_id.clone()), row))
        .collect::<HashMap<_, _>>();
    let meta_lookup: HashMap<(String, String), ModelMetaRow> = rows
        .into_iter()
        .map(|row| ((row.provider.clone(), row.model_id.clone()), row))
        .collect();
    for m in model_list {
        let provider = m.provider.as_deref().unwrap_or(&m.owned_by);
        if let Some(row) = meta_lookup.get(&(provider.to_string(), m.id.clone())) {
            m.context_window = row.context_window;
            m.supports_vision = row.supports_vision;
            m.supports_tools = row.supports_tools;
            m.supports_reasoning = row.supports_reasoning;
            m.pricing_prompt = row.pricing_prompt;
            m.pricing_completion = row.pricing_completion;
        }
        let model_key = (provider.to_string(), m.id.clone());
        if let Some(row) = performance.get(&model_key)
            && row.success_count > 0
        {
            let latency = row.total_latency_ms.max(0) as u64 / row.success_count as u64;
            m.response_latency_ms = Some(latency);
            m.performance_samples = Some(row.success_count as u64);
            if row.total_latency_ms > 0 && row.completion_tokens > 0 {
                m.generation_tokens_per_second =
                    Some((row.completion_tokens as f64 * 1000.0) / row.total_latency_ms as f64);
            }
        }
    }
}

fn model_families_json(models: &[ModelInfo]) -> serde_json::Value {
    let mut grouped: HashMap<String, Vec<&ModelInfo>> = HashMap::new();
    for model in models {
        let (family_id, _) = model_family_id(&model.id);
        grouped.entry(family_id).or_default().push(model);
    }

    let mut families: Vec<serde_json::Value> = grouped
        .into_iter()
        .map(|(family_id, mut variants)| {
            variants.sort_by(|left, right| {
                let left_provider = left.provider.as_deref().unwrap_or(&left.owned_by);
                let right_provider = right.provider.as_deref().unwrap_or(&right.owned_by);
                left_provider
                    .cmp(right_provider)
                    .then(left.id.cmp(&right.id))
            });
            let providers: HashSet<String> = variants
                .iter()
                .map(|model| {
                    model
                        .provider
                        .clone()
                        .unwrap_or_else(|| model.owned_by.clone())
                })
                .collect();
            let tiers: HashSet<String> = variants
                .iter()
                .map(|model| model_family_id(&model.id).1)
                .collect();
            let max_context_window = variants
                .iter()
                .filter_map(|model| model.context_window)
                .max();
            let capability = |f: fn(&ModelInfo) -> Option<bool>| {
                let known: Vec<bool> = variants.iter().filter_map(|model| f(model)).collect();
                if known.iter().any(|value| *value) {
                    Some(true)
                } else if !known.is_empty() {
                    Some(false)
                } else {
                    None
                }
            };
            let recommended = variants
                .iter()
                .min_by(|left, right| {
                    model_variant_rank(left)
                        .cmp(&model_variant_rank(right))
                        .then(left.id.cmp(&right.id))
                })
                .map(|model| model_variant_json(model));
            json!({
                "id": family_id,
                "object": "model_family",
                "variant_count": variants.len(),
                "provider_count": providers.len(),
                "providers": sorted_strings(providers),
                "tiers": sorted_strings(tiers),
                "max_context_window": max_context_window,
                "supports_vision": capability(|model| model.supports_vision),
                "supports_tools": capability(|model| model.supports_tools),
                "supports_reasoning": capability(|model| model.supports_reasoning),
                "recommended_variant": recommended,
                "variants": variants.into_iter().map(model_variant_json).collect::<Vec<_>>(),
            })
        })
        .collect();
    families.sort_by(|left, right| {
        right["variant_count"]
            .as_u64()
            .cmp(&left["variant_count"].as_u64())
            .then_with(|| {
                left["id"]
                    .as_str()
                    .unwrap_or_default()
                    .cmp(right["id"].as_str().unwrap_or_default())
            })
    });
    let multi_variant_count = families
        .iter()
        .filter(|family| family["variant_count"].as_u64().unwrap_or(0) > 1)
        .count();
    let cross_provider_count = families
        .iter()
        .filter(|family| family["provider_count"].as_u64().unwrap_or(0) > 1)
        .count();
    json!({
        "object": "list",
        "summary": {
            "total_models": models.len(),
            "total_families": families.len(),
            "multi_variant_families": multi_variant_count,
            "cross_provider_families": cross_provider_count,
            "grouping_rule": "strip_openrouter_pricing_suffix_only",
        },
        "families": families,
    })
}

fn model_variant_json(model: &ModelInfo) -> serde_json::Value {
    let provider = model
        .provider
        .clone()
        .unwrap_or_else(|| model.owned_by.clone());
    let (_, tier) = model_family_id(&model.id);
    json!({
        "id": model.id,
        "object": model.object,
        "provider": provider,
        "owned_by": model.owned_by,
        "tier": tier,
        "context_window": model.context_window,
        "supports_vision": model.supports_vision,
        "supports_tools": model.supports_tools,
        "supports_reasoning": model.supports_reasoning,
        "pricing_prompt": model.pricing_prompt,
        "pricing_completion": model.pricing_completion,
        "response_latency_ms": model.response_latency_ms,
        "generation_tokens_per_second": model.generation_tokens_per_second,
        "performance_samples": model.performance_samples,
    })
}

fn model_family_id(model_id: &str) -> (String, String) {
    for suffix in [":free", ":paid", ":extended"] {
        if let Some(base) = model_id.strip_suffix(suffix) {
            return (base.to_string(), suffix.trim_start_matches(':').to_string());
        }
    }
    (model_id.to_string(), "default".to_string())
}

fn sorted_strings(values: HashSet<String>) -> Vec<String> {
    let mut values: Vec<String> = values.into_iter().collect();
    values.sort();
    values
}

pub(crate) fn merge_model_families(models: Vec<ModelInfo>) -> Vec<ModelInfo> {
    let mut grouped: HashMap<String, Vec<ModelInfo>> = HashMap::new();
    for model in models {
        let (family_id, _) = model_family_id(&model.id);
        grouped.entry(family_id).or_default().push(model);
    }

    let mut merged: Vec<ModelInfo> = grouped
        .into_iter()
        .map(|(family_id, mut variants)| {
            variants.sort_by(|left, right| {
                model_variant_rank(left)
                    .cmp(&model_variant_rank(right))
                    .then(left.id.cmp(&right.id))
                    .then(left.owned_by.cmp(&right.owned_by))
            });
            let mut chosen = variants.remove(0);
            chosen.id = family_id;
            chosen
        })
        .collect();
    merged.sort_by(|left, right| {
        left.id
            .cmp(&right.id)
            .then(left.owned_by.cmp(&right.owned_by))
    });
    merged.dedup_by(|left, right| left.id == right.id);
    merged
}

fn model_variant_rank(model: &ModelInfo) -> (u8, String) {
    let (_, tier) = model_family_id(&model.id);
    let provider = model
        .provider
        .clone()
        .unwrap_or_else(|| model.owned_by.clone());
    let tier_rank = match tier.as_str() {
        "default" => 0,
        "free" => 1,
        "extended" => 2,
        "paid" => 3,
        _ => 4,
    };
    (tier_rank, provider)
}

fn visible_models(
    config: &crate::config::Config,
    keyhub: &crate::keyhub::KeyHub,
    disabled_models: &std::collections::HashMap<String, HashSet<String>>,
) -> Vec<ModelInfo> {
    // Keep the public catalog stable across temporary key cooldowns. Routing
    // still uses `available_free_models`/candidate selection and will return a
    // typed availability error when no free key can currently serve a model.
    // Visibility remains limited to manually enabled models below and to
    // models observed on configured free-tier keys.
    let available = keyhub.known_free_models();
    let mut model_list: Vec<ModelInfo> = available
        .iter()
        .filter(|(provider, model)| {
            disabled_models
                .get(provider)
                .map(|set| !set.contains(model))
                .unwrap_or(true)
        })
        .map(|(provider, model)| ModelInfo {
            id: model.clone(),
            object: "model".into(),
            created: chrono::Utc::now().timestamp(),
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
        })
        .collect();

    for (alias_name, alias) in &config.models {
        if let Some((provider, _)) = available.iter().find(|(provider, model)| {
            model == &alias.model && (alias.provider.is_empty() || provider == &alias.provider)
        }) {
            // Also skip alias if the underlying model is disabled
            let alias_disabled = disabled_models
                .get(provider)
                .map(|set| set.contains(&alias.model))
                .unwrap_or(false);
            if alias_disabled {
                continue;
            }
            model_list.push(ModelInfo {
                id: alias_name.clone(),
                object: "model".into(),
                created: chrono::Utc::now().timestamp(),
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
    model_list.sort_by(|left, right| {
        left.id
            .cmp(&right.id)
            .then(left.owned_by.cmp(&right.owned_by))
    });
    model_list.dedup_by(|left, right| left.id == right.id && left.owned_by == right.owned_by);
    model_list
}

#[cfg(test)]
mod tests {
    use std::collections::{HashMap, HashSet};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::Instant;

    use async_trait::async_trait;
    use axum::extract::State;
    use dashmap::DashMap;
    use parking_lot::Mutex as ParkingMutex;

    use super::list_models;
    use super::merge_model_families;
    use super::model_families_json;
    use super::model_family_id;
    use super::visible_models;
    use crate::AppState;
    use crate::config::{
        Config, CorsConfig, KeyConfig, KeyTier, ModelAlias, ProviderConfig, ProviderType,
        RoutingConfig, RoutingStrategy, ServerConfig, StateConfig, WatcherConfig,
    };
    use crate::error::GatewayResult;
    use crate::health::HealthRegistry;
    use crate::keyhub::KeyHub;
    use crate::models::ChatCompletionRequest;
    use crate::models::ModelInfo;
    use crate::providers::traits::{ChatResponse, Provider, StreamResponse};
    use crate::router::Router;
    use crate::state::PersistedState;

    #[derive(Debug)]
    struct CountingProvider {
        calls: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Provider for CountingProvider {
        fn name(&self) -> &str {
            "cached"
        }

        fn base_url(&self) -> &str {
            "http://cached"
        }

        async fn list_models(&self, _api_key: &str, _account_id: Option<&str>) -> GatewayResult<Vec<String>> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            Ok(vec!["fresh-model".into()])
        }

        async fn chat(
            &self,
            _api_key: &str,
            _request: ChatCompletionRequest,
        ) -> GatewayResult<ChatResponse> {
            unreachable!()
        }

        async fn chat_stream(
            &self,
            _api_key: &str,
            _request: ChatCompletionRequest,
        ) -> GatewayResult<StreamResponse> {
            unreachable!()
        }

        async fn health_check(&self, _api_key: &str) -> GatewayResult<u64> {
            Ok(1)
        }

        fn health_check_model(&self) -> &str {
            "cached-model"
        }

        fn timeout_seconds(&self) -> u64 {
            1
        }

        fn priority(&self) -> u32 {
            0
        }
    }

    fn base_config() -> Config {
        Config {
            degradation: Default::default(),
            keys_file: String::new(),
            server: ServerConfig {
                host: "127.0.0.1".into(),
                port: 9000,
                log_level: "info".into(),
                request_timeout: 30,
                sse_keepalive: 15,
                max_request_body_bytes: 4 * 1024 * 1024,
                max_concurrent_requests: 64,
            },
            routing: RoutingConfig {
                strategy: RoutingStrategy::LeastFailed,
                fail_threshold: 3,
                cooldown_seconds: 60,
                auto_discover: true,
                ..Default::default()
            },
            fallback: vec!["cached".into()],
            agents: HashMap::new(),
            models: HashMap::new(),
            model_fallbacks: HashMap::new(),
            providers: HashMap::from([(
                "cached".into(),
                ProviderConfig {
                    provider_type: ProviderType::OpenaiCompatible,
                    enabled: true,
                    key_tier: None,
                    key_rpm_limit: None,
                    base_url: "http://cached".into(),
                    proxy_url: None,
                    keys: vec![KeyConfig::detailed("cached-key", KeyTier::Free)],
                    health_check_model: "cached-model".into(),
                    timeout_seconds: 5,
                    priority: 0,
                    auth_header: None,
                    disabled_keys: Vec::new(),
                    strip_reasoning_content: false,
                    strip_extra_fields: Vec::new(),
            request_stream_usage: None,
                },
            )]),
            watcher: WatcherConfig::default(),
            state: StateConfig::default(),
            cors: CorsConfig::default(),
            adaptive_routing: Default::default(),
            context_compression: Default::default(),
            logging: Default::default(),
            auth: Default::default(),
        }
    }

    #[tokio::test]
    async fn list_models_uses_cached_inventory_without_provider_discovery() {
        let config = Arc::new(base_config());
        let providers = Arc::new(DashMap::new());
        let calls = Arc::new(AtomicUsize::new(0));
        providers.insert(
            "cached".into(),
            Box::new(CountingProvider {
                calls: calls.clone(),
            }) as crate::providers::BoxedProvider,
        );
        let keyhub = Arc::new(KeyHub::new(config.routing.clone()));
        keyhub.register_provider("cached", config.providers["cached"].keys.clone());
        keyhub.update_models("cached", "cached-key", vec!["cached-model".into()]);
        let disabled_models = Arc::new(parking_lot::RwLock::new(
            HashMap::<String, HashSet<String>>::new(),
        ));
        let enabled_models = Arc::new(parking_lot::RwLock::new(HashSet::new()));
        let degradation = Arc::new(crate::degradation::Degradation::new(
            Default::default(),
        ));
        let live_config = crate::config::LiveConfig::new(config.clone());
let provider_gates = Arc::new(parking_lot::RwLock::new(std::collections::HashMap::from([(
        // ⑰ fail-closed：名单放行后公布才可见（渠道名=cached）
        "cached".to_string(),
        vec!["cached-model".to_string()],
    )])));
        let router = Arc::new(Router::new(
                            live_config.clone(),
                            providers.clone(),
                            keyhub.clone(),
                            disabled_models.clone(),
                            enabled_models.clone(),
                            Arc::new(parking_lot::RwLock::new(std::collections::HashMap::new())),
                            provider_gates.clone(),
                            Arc::new(parking_lot::RwLock::new(std::collections::HashMap::new())),
                            degradation.clone(),
                            Arc::new(crate::scoring::ScoringEngine::new()),
                            None,
                            Arc::new(crate::route_learning::RouteLearning::new()),
                            Arc::new(crate::circuit_breaker::CircuitBreakerRegistry::new(
                                crate::circuit_breaker::CircuitBreakerConfig::default(),
                            )),
                        ));
        let (sse_tx, _) = tokio::sync::broadcast::channel::<String>(16);
        let state = AppState {
            config: live_config,
            state: Arc::new(parking_lot::RwLock::new(PersistedState::new())),
            http_client: reqwest::Client::new(),
            providers,
            keyhub,
            router,
            health_registry: Arc::new(HealthRegistry::new()),
            request_counter: Arc::new(AtomicU64::new(0)),
            error_counter: Arc::new(AtomicU64::new(0)),
            mirror_sent: Arc::new(AtomicU64::new(0)),
            mirror_errors: Arc::new(AtomicU64::new(0)),
            drift_state: Arc::new(crate::drift::DriftState::new()),
            start_time: Instant::now(),
            sse_tx,
            disabled_models,
            enabled_models,
            provider_gates: provider_gates.clone(),
            logs: std::sync::Arc::new(crate::log_ring::LogRing::new()),
            scoring: Arc::new(crate::scoring::ScoringEngine::new()),

            fallback_chains: Arc::new(parking_lot::RwLock::new(std::collections::HashMap::new())),            degradation: degradation.clone(),
            model_fallbacks: Arc::new(parking_lot::RwLock::new(std::collections::HashMap::new())),
            model_meta: None,
            provider_rules: std::sync::Arc::new(
                crate::provider_rules::ProviderRuleStore::open(std::path::Path::new(":memory:"))
                    .expect("in-memory rules store"),
            ),
            route_learning: Arc::new(crate::route_learning::RouteLearning::new()),
            circuit_breaker_registry: Arc::new(crate::circuit_breaker::CircuitBreakerRegistry::new(
                crate::circuit_breaker::CircuitBreakerConfig::default(),
            )),
            hot_reloader: None,
            request_semaphore: Arc::new(tokio::sync::Semaphore::new(64)),
            _sync_handle: Arc::new(ParkingMutex::new(None)),
        };

        let response = list_models(State(state)).await;

        assert_eq!(calls.load(Ordering::Relaxed), 0);
        assert_eq!(response.data.len(), 1);
        assert_eq!(response.data[0].id, "cached-model");
    }

    #[test]
    fn visible_models_exclude_paid_and_unknown_only_models() {
        let config = Config {
            degradation: Default::default(),
            keys_file: String::new(),
            server: ServerConfig {
                host: "127.0.0.1".into(),
                port: 9000,
                log_level: "info".into(),
                request_timeout: 30,
                sse_keepalive: 15,
                max_request_body_bytes: 4 * 1024 * 1024,
                max_concurrent_requests: 64,
            },
            routing: RoutingConfig {
                strategy: RoutingStrategy::LeastFailed,
                fail_threshold: 3,
                cooldown_seconds: 60,
                auto_discover: true,
                ..Default::default()
            },
            fallback: vec!["shared".into()],
            agents: HashMap::new(),
            models: HashMap::from([
                (
                    "free-alias".into(),
                    ModelAlias {
                        provider: String::new(),
                        model: "free-model".into(),
                    },
                ),
                (
                    "paid-alias".into(),
                    ModelAlias {
                        provider: String::new(),
                        model: "paid-model".into(),
                    },
                ),
            ]),
            model_fallbacks: HashMap::new(),
            providers: HashMap::from([(
                "shared".into(),
                ProviderConfig {
                    provider_type: ProviderType::OpenaiCompatible,
                    enabled: true,
                    key_tier: None,
                    key_rpm_limit: None,
                    base_url: "http://example".into(),
                    proxy_url: None,
                    keys: vec![
                        KeyConfig::detailed("free", KeyTier::Free),
                        KeyConfig::detailed("paid", KeyTier::Paid),
                        KeyConfig::Legacy("unknown".into()),
                    ],
                    health_check_model: String::new(),
                    timeout_seconds: 5,
                    priority: 0,
                    auth_header: None,
                    disabled_keys: Vec::new(),
                    strip_reasoning_content: false,
                    strip_extra_fields: Vec::new(),
            request_stream_usage: None,
                },
            )]),
            watcher: WatcherConfig::default(),
            state: StateConfig::default(),
            cors: CorsConfig::default(),
            adaptive_routing: Default::default(),
            context_compression: Default::default(),
            logging: Default::default(),
            auth: Default::default(),
        };
        let keyhub = KeyHub::new(config.routing.clone());
        keyhub.register_provider("shared", config.providers["shared"].keys.clone());
        keyhub.update_models("shared", "free", vec!["free-model".into()]);
        keyhub.update_models("shared", "paid", vec!["paid-model".into()]);
        keyhub.update_models("shared", "unknown", vec!["unknown-model".into()]);

        let disabled = HashMap::<String, HashSet<String>>::new();
        let ids: Vec<String> = visible_models(&config, &keyhub, &disabled)
            .into_iter()
            .map(|model| model.id)
            .collect();

        assert_eq!(ids, vec!["free-alias", "free-model"]);
    }

    #[test]
    fn visible_models_respect_alias_provider() {
        let config = Config {
            degradation: Default::default(),
            keys_file: String::new(),
            server: ServerConfig {
                host: "127.0.0.1".into(),
                port: 9000,
                log_level: "info".into(),
                request_timeout: 30,
                sse_keepalive: 15,
                max_request_body_bytes: 4 * 1024 * 1024,
                max_concurrent_requests: 64,
            },
            routing: RoutingConfig {
                strategy: RoutingStrategy::LeastFailed,
                fail_threshold: 3,
                cooldown_seconds: 60,
                auto_discover: true,
                ..Default::default()
            },
            fallback: vec!["first".into(), "second".into()],
            agents: HashMap::new(),
            models: HashMap::from([(
                "second-alias".into(),
                ModelAlias {
                    provider: "second".into(),
                    model: "same-model".into(),
                },
            )]),
            model_fallbacks: HashMap::new(),
            providers: HashMap::from([
                (
                    "first".into(),
                    ProviderConfig {
                        provider_type: ProviderType::OpenaiCompatible,
                        enabled: true,
                        key_tier: None,
                        key_rpm_limit: None,
                        base_url: "http://first.example".into(),
                        proxy_url: None,
                        keys: vec![KeyConfig::detailed("first-key", KeyTier::Free)],
                        health_check_model: String::new(),
                        timeout_seconds: 5,
                        priority: 0,
                        auth_header: None,
                        disabled_keys: Vec::new(),
                        strip_reasoning_content: false,
                        strip_extra_fields: Vec::new(),
            request_stream_usage: None,
                    },
                ),
                (
                    "second".into(),
                    ProviderConfig {
                        provider_type: ProviderType::OpenaiCompatible,
                        enabled: true,
                        key_tier: None,
                        key_rpm_limit: None,
                        base_url: "http://second.example".into(),
                        proxy_url: None,
                        keys: vec![KeyConfig::detailed("second-key", KeyTier::Free)],
                        health_check_model: String::new(),
                        timeout_seconds: 5,
                        priority: 0,
                        auth_header: None,
                        disabled_keys: Vec::new(),
                        strip_reasoning_content: false,
                        strip_extra_fields: Vec::new(),
            request_stream_usage: None,
                    },
                ),
            ]),
            watcher: WatcherConfig::default(),
            state: StateConfig::default(),
            cors: CorsConfig::default(),
            adaptive_routing: Default::default(),
            context_compression: Default::default(),
            logging: Default::default(),
            auth: Default::default(),
        };
        let keyhub = KeyHub::new(config.routing.clone());
        keyhub.register_provider("first", config.providers["first"].keys.clone());
        keyhub.register_provider("second", config.providers["second"].keys.clone());
        keyhub.update_models("first", "first-key", vec!["same-model".into()]);
        keyhub.update_models("second", "second-key", vec!["same-model".into()]);

        let disabled = HashMap::<String, HashSet<String>>::new();
        let alias = visible_models(&config, &keyhub, &disabled)
            .into_iter()
            .find(|model| model.id == "second-alias")
            .expect("alias should be visible");

        assert_eq!(alias.owned_by, "second");
        assert_eq!(alias.provider.as_deref(), Some("second"));
    }

    #[test]
    fn model_families_group_openrouter_suffix_without_collapsing_variants() {
        let models = vec![
            ModelInfo {
                id: "nvidia/nemotron-3-super-120b-a12b".into(),
                object: "model".into(),
                created: 1,
                owned_by: "nvidia".into(),
                provider: Some("nvidia".into()),
                context_window: None,
                supports_vision: None,
                supports_tools: None,
                supports_reasoning: None,
                pricing_prompt: None,
                pricing_completion: None,
                response_latency_ms: None,
                generation_tokens_per_second: None,
                performance_samples: None,
            },
            ModelInfo {
                id: "nvidia/nemotron-3-super-120b-a12b:free".into(),
                object: "model".into(),
                created: 1,
                owned_by: "openrouter".into(),
                provider: Some("openrouter".into()),
                context_window: Some(1_000_000),
                supports_vision: Some(false),
                supports_tools: Some(true),
                supports_reasoning: Some(true),
                pricing_prompt: Some(0.0),
                pricing_completion: Some(0.0),
                response_latency_ms: None,
                generation_tokens_per_second: None,
                performance_samples: None,
            },
        ];

        let grouped = model_families_json(&models);
        assert_eq!(grouped["summary"]["total_models"], 2);
        assert_eq!(grouped["summary"]["total_families"], 1);
        assert_eq!(grouped["summary"]["cross_provider_families"], 1);
        let family = &grouped["families"][0];
        assert_eq!(family["id"], "nvidia/nemotron-3-super-120b-a12b");
        assert_eq!(family["variant_count"], 2);
        assert_eq!(family["provider_count"], 2);
        assert_eq!(family["tiers"][0], "default");
        assert_eq!(family["tiers"][1], "free");
        assert_eq!(
            family["recommended_variant"]["id"],
            "nvidia/nemotron-3-super-120b-a12b"
        );
        assert_eq!(
            family["variants"][1]["id"],
            "nvidia/nemotron-3-super-120b-a12b:free"
        );
    }

    #[test]
    fn merge_model_families_collapses_pricing_suffixes_for_model_list() {
        let models = vec![
            ModelInfo {
                id: "nvidia/nemotron-3-super-120b-a12b:free".into(),
                object: "model".into(),
                created: 1,
                owned_by: "openrouter".into(),
                provider: Some("openrouter".into()),
                context_window: Some(1_000_000),
                supports_vision: None,
                supports_tools: Some(true),
                supports_reasoning: Some(true),
                pricing_prompt: Some(0.0),
                pricing_completion: Some(0.0),
                response_latency_ms: None,
                generation_tokens_per_second: None,
                performance_samples: None,
            },
            ModelInfo {
                id: "nvidia/nemotron-3-super-120b-a12b".into(),
                object: "model".into(),
                created: 1,
                owned_by: "nvidia".into(),
                provider: Some("nvidia".into()),
                context_window: None,
                supports_vision: None,
                supports_tools: None,
                supports_reasoning: None,
                pricing_prompt: None,
                pricing_completion: None,
                response_latency_ms: None,
                generation_tokens_per_second: None,
                performance_samples: None,
            },
        ];

        let merged = merge_model_families(models);

        assert_eq!(merged.len(), 1);
        assert_eq!(merged[0].id, "nvidia/nemotron-3-super-120b-a12b");
        assert_eq!(merged[0].provider.as_deref(), Some("nvidia"));
    }

    #[test]
    fn model_family_id_only_strips_openrouter_pricing_suffixes() {
        assert_eq!(
            model_family_id("qwen/qwen3-next-80b-a3b-instruct:free"),
            (
                "qwen/qwen3-next-80b-a3b-instruct".to_string(),
                "free".to_string()
            )
        );
        assert_eq!(
            model_family_id("deepseek-v4-flash-free"),
            ("deepseek-v4-flash-free".to_string(), "default".to_string())
        );
    }
}
