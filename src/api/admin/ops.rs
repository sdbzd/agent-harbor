use super::*;
use std::collections::HashMap;
use axum::extract::{Path, State};
use axum::extract::Json as RequestJson;
use axum::response::Json;
use serde::Deserialize;
use serde_json::json;
use crate::AppState;
use crate::models::KeyStatus;

/// GET /admin/circuit-breakers — Get all circuit breaker states.
pub async fn admin_circuit_breakers(State(state): State<AppState>) -> Json<serde_json::Value> {
    let all = state.circuit_breaker_registry.all();
    let breakers: Vec<serde_json::Value> = all
        .iter()
        .map(|(key, cb_state, failures)| {
            json!({
                "key": key,
                "state": cb_state.to_string(),
                "failure_count": failures,
            })
        })
        .collect();

    let open_count = breakers
        .iter()
        .filter(|b| b["state"] == "open")
        .count();
    let half_open_count = breakers
        .iter()
        .filter(|b| b["state"] == "half_open")
        .count();

    Json(json!({
        "circuit_breakers": breakers,
        "total": all.len(),
        "open": open_count,
        "half_open": half_open_count,
    }))
}

/// POST /admin/circuit-breakers/{key}/reset — Reset a specific circuit breaker.
pub async fn admin_circuit_breaker_reset(
    State(state): State<AppState>,
    Path(key): Path<String>,
) -> Json<serde_json::Value> {
    match state.circuit_breaker_registry.get(&key) {
        Some(cb) => {
            cb.reset();
            Json(json!({ "success": true, "key": key }))
        }
        None => Json(json!({
            "success": false,
            "key": key,
            "error": "circuit breaker not found"
        })),
    }
}

/// POST /admin/circuit-breakers/reset-all — Reset all circuit breakers.
pub async fn admin_circuit_breakers_reset_all(
    State(state): State<AppState>,
) -> Json<serde_json::Value> {
    state.circuit_breaker_registry.reset_all();
    Json(json!({ "success": true, "message": "All circuit breakers reset" }))
}

/// POST /admin/circuit-breakers/{key}/force-open — Force open a circuit breaker.
pub async fn admin_circuit_breaker_force_open(
    State(state): State<AppState>,
    Path(key): Path<String>,
) -> Json<serde_json::Value> {
    let cb = state.circuit_breaker_registry.get_or_create(&key);
    cb.force_open();
    Json(json!({ "success": true, "key": key }))
}

/// GET /admin/hot-reload — Hot reload status and manual trigger.
pub async fn admin_hot_reload_status(State(state): State<AppState>) -> Json<serde_json::Value> {
    let Some(reloader) = state.hot_reloader.clone() else {
        return Json(json!({
            "enabled": false,
            "message": "hot reload not initialized"
        }));
    };

    Json(json!({
        "enabled": true,
        "reload_count": reloader.reload_count.load(std::sync::atomic::Ordering::Relaxed),
        "message": "config.yaml is polled every 10s; provider/key changes apply without restart"
    }))
}

/// POST /admin/hot-reload/reload — Force an immediate config reload attempt.
pub async fn admin_hot_reload_reload(State(state): State<AppState>) -> Json<serde_json::Value> {
    let Some(reloader) = state.hot_reloader.clone() else {
        return Json(json!({
            "success": false,
            "message": "hot reload not initialized"
        }));
    };

    match reloader.reload_now_locked() {
        Ok(()) => Json(json!({"success": true, "reload_count": reloader.reload_count.load(std::sync::atomic::Ordering::Relaxed)})),
        Err(error) => Json(json!({"success": false, "message": error})),
    }
}

// ─── Routing group management (provider-groups) ────────────────────
//
// Groups are stored in config.yaml under `adaptive_routing.routing_groups`
// and applied via the config hot-reloader, so edits take effect without a
// gateway restart. Each group g exposes `/provider-groups/{g}/v1/*`
// OpenAI-compatible endpoints.

#[derive(Debug, Deserialize)]
pub struct RoutingGroupUpsertRequest {
    /// Provider names in this group.
    pub providers: Vec<String>,
}

fn read_config_yaml() -> Result<serde_yaml::Value, String> {
    let source = std::fs::read_to_string("config.yaml")
        .map_err(|error| format!("read config.yaml: {error}"))?;
    serde_yaml::from_str(&source).map_err(|error| format!("parse config.yaml: {error}"))
}

pub(crate) fn write_config_yaml(document: &serde_yaml::Value) -> Result<(), String> {
    let serialized = serde_yaml::to_string(document)
        .map_err(|error| format!("serialize config.yaml: {error}"))?;
    let tmp = "config.yaml.tmp";
    std::fs::write(tmp, &serialized)
        .map_err(|error| format!("write config.yaml.tmp: {error}"))?;
    std::fs::rename(tmp, "config.yaml")
        .map_err(|error| format!("rename config.yaml: {error}"))
}

fn routing_groups_mapping_mut(
    document: &mut serde_yaml::Value,
) -> Result<&mut serde_yaml::Mapping, String> {
    // Ensure adaptive_routing exists as a mapping.
    if document
        .get("adaptive_routing")
        .and_then(serde_yaml::Value::as_mapping)
        .is_none()
    {
        if let Some(root) = document.as_mapping_mut() {
            root.insert(
                serde_yaml::Value::String("adaptive_routing".into()),
                serde_yaml::Value::Mapping(serde_yaml::Mapping::new()),
            );
        } else {
            return Err("config.yaml root is not a mapping".into());
        }
    }
    let adaptive = document
        .get_mut("adaptive_routing")
        .and_then(serde_yaml::Value::as_mapping_mut)
        .ok_or_else(|| "adaptive_routing is not a mapping".to_string())?;
    // Ensure routing_groups exists as a mapping.
    if adaptive
        .get("routing_groups")
        .and_then(serde_yaml::Value::as_mapping)
        .is_none()
    {
        adaptive.insert(
            serde_yaml::Value::String("routing_groups".into()),
            serde_yaml::Value::Mapping(serde_yaml::Mapping::new()),
        );
    }
    adaptive
        .get_mut("routing_groups")
        .and_then(serde_yaml::Value::as_mapping_mut)
        .ok_or_else(|| "routing_groups is not a mapping".to_string())
}

/// GET /admin/routing-groups — list all routing groups with endpoint info.
pub async fn admin_routing_groups_list(
    State(state): State<AppState>,
) -> Json<serde_json::Value> {
    let groups: Vec<serde_json::Value> = state
        .config.load()
        .adaptive_routing
        .routing_groups
        .iter()
        .map(|(name, group)| {
            json!({
                "name": name,
                "providers": group.providers,
                "endpoint": format!("/provider-groups/{name}/v1"),
            })
        })
        .collect();
    Json(json!({
        "success": true,
        "groups": groups,
        "total": groups.len(),
    }))
}

/// PUT /admin/routing-groups/{name} — create or update a routing group.
pub async fn admin_routing_groups_upsert(
    State(state): State<AppState>,
    Path(name): Path<String>,
    RequestJson(request): RequestJson<RoutingGroupUpsertRequest>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, Json<serde_json::Value>)> {
    let name = name.trim().to_string();
    if name.is_empty()
        || !name
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
    {
        return Err((
            axum::http::StatusCode::BAD_REQUEST,
            Json(json!({
                "success": false,
                "error": "group name must be non-empty alphanumeric/-/_"
            })),
        ));
    }
    let providers: Vec<String> = request
        .providers
        .into_iter()
        .map(|p| p.trim().to_string())
        .filter(|p| !p.is_empty())
        .collect();
    if providers.is_empty() {
        return Err((
            axum::http::StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "error": "group needs at least one provider" })),
        ));
    }
    // Reject unknown providers early for a friendly error.
    for provider in &providers {
        if !state.config.load().providers.contains_key(provider) {
            return Err((
                axum::http::StatusCode::BAD_REQUEST,
                Json(json!({
                    "success": false,
                    "error": format!("unknown provider '{provider}'"),
                })),
            ));
        }
    }

    let mut document =
        read_config_yaml().map_err(|error| internal_error_response(error))?;
    let groups = routing_groups_mapping_mut(&mut document)
        .map_err(|error| internal_error_response(error))?;
    let mut group_map = serde_yaml::Mapping::new();
    let mut providers_seq = serde_yaml::Sequence::new();
    for provider in &providers {
        providers_seq.push(serde_yaml::Value::String(provider.clone()));
    }
    group_map.insert(
        serde_yaml::Value::String("providers".into()),
        serde_yaml::Value::Sequence(providers_seq),
    );
    let existed = groups
        .insert(
            serde_yaml::Value::String(name.clone()),
            serde_yaml::Value::Mapping(group_map),
        )
        .is_some();
    write_config_yaml(&document).map_err(|error| internal_error_response(error))?;

    Json(json!({
        "success": true,
        "created": !existed,
        "name": name,
        "providers": providers,
        "endpoint": format!("/provider-groups/{name}/v1"),
        "message": "saved to config.yaml; hot reload applies it within ~30s",
    }))
    .into_ok_response()
}

/// DELETE /admin/routing-groups/{name} — remove a routing group.
pub async fn admin_routing_groups_delete(
    Path(name): Path<String>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, Json<serde_json::Value>)> {
    let mut document =
        read_config_yaml().map_err(|error| internal_error_response(error))?;
    let groups = routing_groups_mapping_mut(&mut document)
        .map_err(|error| internal_error_response(error))?;
    let removed = groups
        .remove(serde_yaml::Value::String(name.clone()))
        .is_some();
    if !removed {
        return Err((
            axum::http::StatusCode::NOT_FOUND,
            Json(json!({ "success": false, "error": format!("group '{name}' not found") })),
        ));
    }
    write_config_yaml(&document).map_err(|error| internal_error_response(error))?;
    Json(json!({ "success": true, "name": name })).into_ok_response()
}

/// GET /admin/models/available — Independent available-models page API.
///
/// Aggregates the model catalog with live key-state, quota usage, provider
/// health, and per-model error status. Returned for the separate
/// "/admin/models/available" UI page so a user can see which models are
/// genuinely usable, instead of only seeing a static catalog.
pub async fn admin_available_models(State(state): State<AppState>) -> Json<serde_json::Value> {
    let now = chrono::Utc::now().timestamp() as u64;
    let gates = state.provider_gates.read();
    let keyhub = &state.keyhub;
    let health_states = state.health_registry.snapshot();

    // Provider name -> config lookup (for health_check_model, provider_type).
    let live_config = state.config.load();
    let config_providers: HashMap<String, &crate::config::ProviderConfig> =
        live_config.providers.iter().map(|(k, v)| (k.clone(), v)).collect();

    // Keyhub snapshot -> provider name -> KeyState.
    let key_snapshots: std::collections::HashMap<String, Vec<crate::models::KeyState>> = keyhub
        .snapshot()
        .into_iter()
        .map(|(name, keys)| (name.clone(), keys))
        .collect();

    // Build a lookup: model_id -> info with per-key availability.
    let mut model_index: HashMap<(String, String), AvailableModelInfo> = HashMap::new();

    // 模型级错误计数：来自 `deployment_state`（真实调用结果）。
    //
    // 为什么不用 `k.last_error_status`：那是「key 级」的最近一次错误，会被挂到
    // 该 key 上的**每一个**模型上。一个 key 因为一次 429 被限流，它支持的 30 个
    // 模型就会全部显示「429×1」，哪怕这些模型从未被调用过 —— 这是假状态。
    // `deployment_state` 按 (provider, model, key) 记录真实调用次数，所以这里按
    // 模型聚合，UI 才能看到「这个模型到底失败过几次」。
    let deploy_errors: HashMap<(String, String), Vec<(u16, usize)>> = state
        .model_meta
        .as_ref()
        .and_then(|meta| meta.get_deployment_states().ok())
        .map(|rows| {
            let mut map: HashMap<(String, String), Vec<(u16, usize)>> = HashMap::new();
            for row in rows {
                if row.error_count <= 0 {
                    continue;
                }
                let code = row.last_http_status.unwrap_or(0) as u16;
                map.entry((row.provider.clone(), row.model_id.clone()))
                    .or_default()
                    .push((code, row.error_count as usize));
            }
            map
        })
        .unwrap_or_default();

    for (provider_name, keys) in &key_snapshots {
        let Some(provider_config) = config_providers.get(provider_name) else {
            continue;
        };
        for k in keys {
            let status = &k.status;
            if status == &KeyStatus::Disabled {
                continue;
            }
            let mut models = if k.models.is_empty() {
                // Fall back to the provider-configured health_check_model.
                let hcm = provider_config.health_check_model.as_str();
                if !hcm.trim().is_empty() {
                    vec![hcm.trim().to_string()]
                } else {
                    continue;
                }
            } else {
                k.models.clone()
            };
            // De-duplicate while preserving insertion order.
            models.sort();
            models.dedup();

            let blocked_by_status = matches!(
                k.status,
                KeyStatus::RateLimited | KeyStatus::Cooldown
            );

            for model in models {
                let model_str: String = model;
                let key = (provider_name.clone(), model_str.clone());
                let entry = model_index
                    .entry(key)
                    .or_insert_with(|| AvailableModelInfo {
                        provider: provider_name.clone(),
                        model: model_str,
                        provider_status: Default::default(),
                        health_check_model: provider_config.health_check_model.clone(),
                        enabled: Default::default(),
                        supported_keys: 0,
                        available_keys: 0,
                        keys: Default::default(),
                        errors: Default::default(),
                        context_window: None,
                        supports_vision: None,
                        supports_tools: None,
                        supports_reasoning: None,
                        overall_status: Default::default(),
                    });
                entry.supported_keys += 1;
                if *status == KeyStatus::Available
                    && !blocked_by_status
                    && !k.is_rate_limited(now)
                {
                    entry.available_keys += 1;
                }
                entry
                    .keys
                    .push((k.key_id.clone(), k.last_error_status, k.last_error_at));
                // ⚠️ 这里**不要**用 k.last_error_status 往 entry.errors 里加计数。
                // 那是 key 级错误，会污染该 key 上所有模型（见上面 deploy_errors 的注释）。
                // errors 在下面统一从 deployment_state 按 (provider, model) 填充。
            }
        }
    }

    // Merge per-provider health + metadata into each model.
    let mut models: Vec<AvailableModelInfo> = model_index.into_values().collect();

    // 用真实模型级错误填充 errors（见上面 deploy_errors 注释）。
    // 注意：deployment_state 里 error_count 是「该模型该 key 的总失败次数」，
    // last_http_status 是「最近一次失败的 HTTP 码」，所以这里聚合出的是
    // 「该模型共 N 次失败，最近一次 HTTP 429」—— 比把 key 级错误复制到每个模型
    // 诚实得多。若某模型没有 deployment_state 记录，errors 保持为空（不虚报）。
    for m in &mut models {
        if let Some(counts) = deploy_errors.get(&(m.provider.clone(), m.model.clone())) {
            for (code, count) in counts {
                if *count > 0 {
                    *m.errors.entry(*code).or_insert(0) += *count;
                }
            }
        }
    }
    for m in &mut models {
if let Some(hs) = health_states.iter().find(|hs| hs.provider == m.provider) {
                    m.provider_status = hs.status.clone();
                }
                if m.provider_status.is_empty() {
                    m.provider_status = "unknown".to_string();
                }
                // enabled = 该渠道放行名单里含此模型（或 "*" 通配）。
                // 未配置名单 = 不放行（fail-closed），与 /v1/models 公布同源。
                m.enabled = gates
                    .get(&m.provider)
                    .map(|list| list.iter().any(|x| x == &m.model || x == "*"))
                    .unwrap_or(false);
            }

            // ── 合并已学习的模型元数据（上下文窗口 / 视觉 / 工具 / 推理）──────────
            // 为什么必须有这一步：model_meta 表里明明是真实数据（context_window、
            // supports_vision、supports_tools、supports_reasoning、architecture_modality），
            // 但这里如果不去读，AvailableModelInfo 的字段就会一直是 null，
            // 于是控制台的模型列表永远显示不出能力图标，自适应路由的 capability_score
            // 也恒为 0（能力权重完全失效）。数据来源：metadata_sync 拉取的 OpenRouter
            // 公开目录 + 运行时 learner。不要删掉这段，否则能力判定会静默失效。
            if let Some(meta) = &state.model_meta {
                match meta.list_models(None) {
                    Ok(rows) => {
                        let mut by_provider: HashMap<String, HashMap<String, crate::metadata::ModelMetaRow>> =
                            HashMap::new();
                        for row in rows {
                            by_provider
                                .entry(row.provider.clone())
                                .or_default()
                                .insert(row.model_id.clone(), row);
                        }
                        for m in &mut models {
                            if let Some(row) = by_provider
                                .get(&m.provider)
                                .and_then(|models| models.get(&m.model))
                            {
                                m.context_window = row
                                    .context_window
                                    .map(|v| v.clamp(0, u32::MAX as i64) as u32);
                                m.supports_vision = row.supports_vision;
                                m.supports_tools = row.supports_tools;
                                m.supports_reasoning = row.supports_reasoning;
                            }
                        }
                    }
                    Err(err) => {
                        tracing::warn!(
                            error = %err,
                            "available models: could not read model metadata"
                        );
                    }
                }
            }

            // Compute overall status per model.
            for m in &mut models {
                m.overall_status = m.compute_overall_status();
            }

            models.sort_by(|a, b| {
                a.model
                    .cmp(&b.model)
                    .then(a.provider.cmp(&b.provider))
            });

            Json(json!({
                "object": "available_models",
                "generated_at": chrono::Utc::now().to_rfc3339(),
                "summary": {
                    "total_models": models.len(),
                    "enabled_models": models.iter().filter(|m| m.enabled).count(),
                    "disabled_models": models.iter().filter(|m| !m.enabled).count(),
                    "fully_available": models.iter().filter(|m| m.overall_status == "available").count(),
                    "partially_available": models.iter().filter(|m| m.overall_status == "partial").count(),
                    "unavailable": models.iter().filter(|m| m.overall_status == "unavailable").count(),
                },
                "models": models
                    .into_iter()
                    .map(|m| m.into_json())
                    .collect::<Vec<_>>(),
            }))
        }

trait IntoOkResponse {
    fn into_ok_response(self) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, Json<serde_json::Value>)>;
}

impl IntoOkResponse for Json<serde_json::Value> {
    fn into_ok_response(self) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, Json<serde_json::Value>)> {
        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use crate::api::admin::{
        build_attempt_analysis_prompt, dedupe_enabled_models, is_validation_model_mismatch,
        key_rate_usage_json, record_admin_validation_attempt, summarize_attempts_for_routing,
        validation_error_should_update_key_state, validation_failure_status,
    };
    use crate::config::KeyTier;
    use crate::error::GatewayError;
    use crate::metadata::RequestAttemptRow;
    use crate::models::{KeyState, KeyStatus};
    use std::collections::HashSet;

    #[test]
    fn rate_limited_key_keeps_observed_usage_separate_from_scheduling_block() {
        let now = chrono::Utc::now().timestamp() as u64;
        let mut key = KeyState::with_tier("limited-key".to_string(), KeyTier::Free);
        key.status = KeyStatus::RateLimited;
        key.rpd_limit = Some(100);
        key.rpd_limit_source = Some("config".into());
        key.rpd_count = 8;
        key.rpd_window_start = now / 86400;

        let usage = key_rate_usage_json(&key);

        assert_eq!(usage["blocked_by_status"], true);
        // Legacy combined scheduling indicator is retained for API clients.
        assert_eq!(usage["exhausted"], true);
        assert_eq!(usage["counter_exhausted"], false);
        assert_eq!(usage["display_percent"].as_f64(), Some(8.0));
        assert_eq!(usage["max_percent"].as_f64(), Some(8.0));
        assert_eq!(usage["headroom_percent"].as_f64(), Some(92.0));
        assert_eq!(usage["axes"]["rpd"]["remaining"], 92);
        assert_eq!(usage["axes"]["rpd"]["limit_source"], "config");
        assert_eq!(usage["axes"]["rpd"]["remaining_source"], "gateway_calculated");
    }

    #[test]
    fn unknown_quota_remains_unknown_during_cooldown() {
        let mut key = KeyState::with_tier("unknown-key".to_string(), KeyTier::Free);
        key.status = KeyStatus::Cooldown;
        let usage = key_rate_usage_json(&key);
        assert_eq!(usage["blocked_by_status"], true);
        assert_eq!(usage["counter_exhausted"], false);
        assert!(usage["display_percent"].is_null());
        assert!(usage["headroom_percent"].is_null());
        assert!(usage["axes"]["rpm"]["limit"].is_null());
        assert!(usage["axes"]["rpm"]["remaining"].is_null());
    }

    #[test]
    fn region_unavailable_403_is_model_candidate_mismatch() {
        let error =
            GatewayError::http_error(403, "This model is not available in your region.", None);

        assert!(is_validation_model_mismatch(&error));
    }

    #[test]
    fn validation_candidates_are_deduped_and_skip_disabled_models() {
        let disabled = HashSet::from(["bad-model".to_string()]);
        let candidates = dedupe_enabled_models(
            vec![
                "bad-model".into(),
                "working-model".into(),
                "working-model".into(),
                "fallback-model".into(),
            ],
            &disabled,
        );

        assert_eq!(
            candidates,
            vec!["working-model".to_string(), "fallback-model".to_string()]
        );
    }

    #[test]
    fn validation_transient_errors_are_inconclusive_not_key_state_updates() {
        let upstream = GatewayError::UpstreamError("error decoding response body".into());
        let timeout = GatewayError::Timeout("validation timed out".into());
        let http_500 = GatewayError::http_error(500, "provider failed", None);

        assert!(!validation_error_should_update_key_state(&upstream));
        assert!(!validation_error_should_update_key_state(&timeout));
        assert!(!validation_error_should_update_key_state(&http_500));
        assert_eq!(validation_failure_status(&upstream), "inconclusive");
    }

    #[test]
    fn validation_confirmed_auth_or_rate_limit_updates_key_state() {
        let auth = GatewayError::http_error(401, "invalid api key", None);
        let forbidden = GatewayError::http_error(403, "invalid api key", None);
        let limited = GatewayError::http_error(429, "rate limited", Some(60));

        assert!(validation_error_should_update_key_state(&auth));
        assert!(validation_error_should_update_key_state(&forbidden));
        assert!(validation_error_should_update_key_state(&limited));
        assert_eq!(
            validation_failure_status(&limited),
            "key_limited_or_invalid"
        );
    }

    #[test]
    fn admin_validation_attempts_update_deployment_state() {
        let path = std::env::temp_dir().join(format!(
            "free-agent-gateway-admin-validation-{}.db",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&path);
        let store = crate::metadata::ModelMetaStore::open(&path).unwrap();
        let meta = Some(store.clone());

        record_admin_validation_attempt(
            &meta,
            "validate-1",
            1,
            "openrouter",
            "google/gemma:free",
            "sk-test-a",
            Ok(200),
            false,
        );
        record_admin_validation_attempt(
            &meta,
            "validate-1",
            2,
            "openrouter",
            "restricted-model",
            "sk-test-a",
            Err(&GatewayError::http_error(
                403,
                "This model is not available in your region.",
                None,
            )),
            true,
        );

        let attempts = store.get_recent_attempts(10).unwrap();
        assert_eq!(attempts.len(), 2);
        assert!(attempts.iter().any(|attempt| attempt.success));
        assert!(attempts.iter().any(|attempt| {
            attempt.error_category.as_deref() == Some("region_forbidden")
                && attempt.model_id == "restricted-model"
        }));

        let states = store.get_deployment_states().unwrap();
        assert!(states.iter().any(|state| {
            state.model_id == "google/gemma:free"
                && state.success_count == 1
                && state.consecutive_failures == 0
        }));
        assert!(states.iter().any(|state| {
            state.model_id == "restricted-model"
                && state.last_error_category.as_deref() == Some("region_forbidden")
                && state.consecutive_failures == 1
        }));

        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn attempt_analysis_identifies_rate_limited_and_flaky_deployments() {
        let attempts = vec![
            attempt_row(
                "req-1",
                1,
                "openrouter",
                "model-a",
                "key-a",
                false,
                "rate_limited",
            ),
            attempt_row(
                "req-2",
                1,
                "openrouter",
                "model-a",
                "key-a",
                false,
                "rate_limited",
            ),
            attempt_row(
                "req-3",
                1,
                "nvidia",
                "model-b",
                "key-b",
                false,
                "upstream_error",
            ),
            attempt_row(
                "req-4",
                1,
                "nvidia",
                "model-b",
                "key-b",
                false,
                "upstream_error",
            ),
            attempt_row("req-5", 1, "opencode", "model-c", "key-c", true, "success"),
        ];

        let analysis = summarize_attempts_for_routing(&attempts);

        assert_eq!(analysis.total_attempts, 5);
        assert_eq!(analysis.failed_attempts, 4);
        assert_eq!(analysis.top_error_categories[0].category, "rate_limited");
        assert!(analysis.recommendations.iter().any(|item| {
            item.contains("openrouter/model-a/key-a") && item.contains("cooldown")
        }));
        assert!(analysis.recommendations.iter().any(|item| {
            item.contains("nvidia/model-b/key-b") && item.contains("deprioritize")
        }));
    }

    #[test]
    fn attempt_analysis_groups_distinct_rate_limited_key_ids_by_provider_model() {
        let attempts = vec![
            attempt_row(
                "req-1",
                1,
                "openrouter",
                "model-a",
                "key-a",
                false,
                "rate_limited",
            ),
            attempt_row(
                "req-2",
                1,
                "openrouter",
                "model-a",
                "key-b",
                false,
                "rate_limited",
            ),
            attempt_row(
                "req-3",
                1,
                "openrouter",
                "model-a",
                "key-c",
                false,
                "rate_limited",
            ),
            attempt_row("req-4", 1, "opencode", "model-a", "key-d", true, "success"),
            // A repeated failure on the same key is another attempt, not
            // evidence for another key or a distinct billing/quota account.
            attempt_row("req-5", 2, "openrouter", "model-a", "key-a", false, "rate_limited"),
        ];

        let analysis = summarize_attempts_for_routing(&attempts);

        assert_eq!(analysis.total_attempts, 5);
        assert_eq!(analysis.successful_attempts, 1);
        assert_eq!(analysis.failed_attempts, 4);
        assert_eq!(analysis.top_error_categories[0].category, "rate_limited");
        assert_eq!(analysis.top_error_categories[0].count, 4);
        let multi_key_findings: Vec<_> = analysis.recommendations.iter()
            .filter(|item| item.contains("distinct key IDs"))
            .collect();
        assert_eq!(multi_key_findings.len(), 1);
        let finding = multi_key_findings[0];
        assert!(finding.contains("openrouter/model-a"));
        assert!(finding.contains("3 distinct key IDs"));
        assert!(finding.contains("account/quota-pool independence is unknown"));
        assert!(finding.contains("Check the current limit scope and available routes"));
        assert!(!analysis.recommendations.iter().any(|item| {
            item.contains("independent account keys")
                || item.contains("switch provider")
                || item.contains("should stay in cooldown")
        }));
    }

    #[test]
    fn attempt_analysis_prompt_is_redacted_and_mentions_real_quota_cost() {
        let attempts = vec![attempt_row(
            "req-1",
            1,
            "openrouter",
            "model-a",
            "key-fingerprint-only",
            false,
            "rate_limited",
        )];
        let prompt = build_attempt_analysis_prompt(&attempts, 1);

        assert!(prompt.contains("This diagnostic model call is a real upstream request"));
        assert!(prompt.contains("key-fingerprint-only"));
        assert!(!prompt.contains("sk-"));
        assert!(prompt.contains("openrouter"));
    }

    fn attempt_row(
        request_id: &str,
        attempt_index: i64,
        provider: &str,
        model_id: &str,
        key_id: &str,
        success: bool,
        category: &str,
    ) -> RequestAttemptRow {
        RequestAttemptRow {
            id: attempt_index,
            request_id: request_id.to_string(),
            attempt_index,
            provider: provider.to_string(),
            model_id: model_id.to_string(),
            key_id: key_id.to_string(),
            success,
            error_category: (!success).then(|| category.to_string()),
            http_status: (!success).then_some(if category == "rate_limited" { 429 } else { 500 }),
            error_message: (!success).then(|| category.to_string()),
            cooldown_seconds: None,
            fallback: false,
            created_at: 1_700_000_000 + attempt_index,
        }
    }
}
