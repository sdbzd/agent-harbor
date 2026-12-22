use super::*;
use std::collections::HashSet;
use std::time::Instant;
use axum::extract::{Path, State};
use axum::extract::Json as RequestJson;
use axum::response::Json;
use serde_json::json;
use crate::AppState;
use crate::keyhub::key_fingerprint;
use crate::metadata::ModelMetaStore;
use crate::models::KeyStatus;
use crate::providers::traits::{ChatResponse, Provider};


/// POST /admin/providers/:name/proxy — Persist a provider proxy setting.
///
/// The file, not the runtime, is the source of truth: the setting is written to
/// `config.yaml` and hot reload rebuilds the provider instance from it. A
/// restart is only needed when the gateway was started without hot reload,
/// which is why `restart_required` is derived from the reloader rather than
/// hard-coded.
pub async fn admin_provider_proxy(
    State(state): State<AppState>,
    Path(provider_name): Path<String>,
    RequestJson(request): RequestJson<ProxyUpdateRequest>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, Json<serde_json::Value>)> {
    let proxy_url = request
        .proxy_url
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    if let Some(value) = &proxy_url {
        let parsed = url::Url::parse(value).map_err(|error| {
            (
                axum::http::StatusCode::BAD_REQUEST,
                Json(json!({ "success": false, "error": format!("invalid proxy URL: {error}") })),
            )
        })?;
        if !matches!(parsed.scheme(), "http" | "https" | "socks5" | "socks5h") {
            return Err((
                axum::http::StatusCode::BAD_REQUEST,
                Json(
                    json!({ "success": false, "error": "proxy must use http, https, socks5, or socks5h" }),
                ),
            ));
        }
        if parsed.host_str().is_none() {
            return Err((
                axum::http::StatusCode::BAD_REQUEST,
                Json(json!({ "success": false, "error": "proxy URL must include a host" })),
            ));
        }
    }

    let config_path = std::path::Path::new("config.yaml");
    let source = tokio::fs::read_to_string(config_path)
        .await
        .map_err(|error| {
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "success": false, "error": format!("read config.yaml: {error}") })),
            )
        })?;
    let mut document: serde_yaml::Value = serde_yaml::from_str(&source).map_err(|error| {
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "success": false, "error": format!("parse config.yaml: {error}") })),
        )
    })?;
    let providers = document
        .get_mut("providers")
        .and_then(serde_yaml::Value::as_mapping_mut)
        .ok_or_else(|| {
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "success": false, "error": "config.yaml has no providers mapping" })),
            )
        })?;
    let provider_key = serde_yaml::Value::String(provider_name.clone());
    let provider = providers.get_mut(&provider_key).ok_or_else(|| {
        (
            axum::http::StatusCode::NOT_FOUND,
            Json(json!({ "success": false, "error": "provider not found in config.yaml" })),
        )
    })?;
    let provider_map = provider.as_mapping_mut().ok_or_else(|| {
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "success": false, "error": "provider config is not a mapping" })),
        )
    })?;
    let proxy_key = serde_yaml::Value::String("proxy_url".into());
    match &proxy_url {
        Some(value) => {
            provider_map.insert(proxy_key, serde_yaml::Value::String(value.clone()));
        }
        None => {
            provider_map.remove(&proxy_key);
        }
    }
    let serialized = serde_yaml::to_string(&document).map_err(|error| {
        (
            axum::http::StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "success": false, "error": format!("serialize config.yaml: {error}") })),
        )
    })?;
    tokio::fs::write(config_path, serialized)
        .await
        .map_err(|error| {
            (
                axum::http::StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "success": false, "error": format!("write config.yaml: {error}") })),
            )
        })?;

    tracing::info!(provider = %provider_name, proxy_configured = proxy_url.is_some(), "Provider proxy setting updated from admin UI");
    let hot_reload = state.hot_reloader.is_some();
    Ok(Json(
        serde_json::to_value(ProxyUpdateResponse {
            success: true,
            provider: provider_name,
            proxy_url,
            restart_required: !hot_reload,
            message: if hot_reload {
                "Saved to config.yaml. Hot reload will rebuild the provider instance.".into()
            } else {
                "Saved to config.yaml. Restart the gateway to apply it.".into()
            },
        })
        .expect("proxy update response is serializable"),
    ))
}


/// POST /admin/providers/:name/refresh — Refresh a provider's model list and health.

pub async fn admin_provider_refresh(
    State(state): State<AppState>,
    Path(provider_name): Path<String>,
) -> Json<serde_json::Value> {
    // Find and check this provider
    let provider = match state.providers.get(&provider_name) {
        Some(p) => p,
        None => {
            return Json(json!({
                "success": false,
                "error": format!("Provider '{}' not found", provider_name),
            }));
        }
    };

    // Run health check for this provider
    let check_timeout = std::time::Duration::from_secs(state.config.load().watcher.check_timeout_seconds);
    let mut successful_keys = 0usize;
    let mut total_latency = 0u64;
    let mut provider_models = std::collections::BTreeSet::new();
    let mut newly_discovered_models = std::collections::BTreeSet::new();
    let mut last_error = String::new();

    for (api_key, _tier) in state.keyhub.model_probe_keys(&provider_name) {
        let Some(status) = state.keyhub.model_probe_status(&provider_name, &api_key) else { continue; };
        let is_disabled_probe = status == KeyStatus::Disabled;
        let reserved = if is_disabled_probe {
            false
        } else {
            state.keyhub.reserve_key(&provider_name, &api_key)
        };
        if !reserved && !is_disabled_probe {
            continue;
        }
        let started = Instant::now();
        // Get account_id for Cloudflare provider
        let account_id = state.keyhub.key_account_id(&provider_name, &api_key);
        match tokio::time::timeout(check_timeout, provider.list_models(&api_key, account_id.as_deref())).await {
            Ok(Ok(models)) => {
                total_latency += started.elapsed().as_millis() as u64;
                successful_keys += 1;
                provider_models.extend(models.iter().cloned());
                {
                    // Newly discovered models are *reported*, not disabled.
                    //
                    // Writing them into `disabled_models` used to hide every
                    // model that appeared upstream until the operator found it
                    // in the release list — the very models a free-quota gateway
                    // exists to serve would be invisible on the endpoint meant
                    // to advertise them. The release list is what decides
                    // availability; `disabled_models` now carries only route
                    // learning's "this route is dead" verdict, which is a health
                    // signal, not a release control.
                    let newly_discovered = state
                        .keyhub
                        .newly_discovered_provider_models(&provider_name, &models);
                    newly_discovered_models.extend(newly_discovered);
                }
                state.keyhub.update_models(&provider_name, &api_key, models);
                if reserved {
                    state
                        .keyhub
                        .report_reserved_success(&provider_name, &api_key, None, None);
                }
            }
            Ok(Err(error)) => {
                state
                    .keyhub
                    .report_gateway_error(&provider_name, &api_key, &error);
                last_error = error.to_string();
                state.keyhub.record_model_error(
                    &provider_name,
                    &api_key,
                    &crate::error::sanitize_diagnostic(&last_error),
                );
            }
            Err(_) => {
                last_error = "Model discovery timed out".into();
                state
                    .keyhub
                    .record_model_error(&provider_name, &api_key, &last_error);
            }
        }
    }

    let available = state.keyhub.available_count(&provider_name);
    let total = state
        .config.load()
        .providers
        .get(&provider_name)
        .map(|pc| pc.keys.len())
        .unwrap_or(0);

    if successful_keys > 0 {
        let avg_latency = total_latency / successful_keys as u64;
        state.health_registry.update(
            &provider_name,
            "healthy",
            avg_latency,
            provider_models.len(),
            available,
            total,
        );
    } else {
        state.health_registry.record_error_with_counts(
            &provider_name,
            if last_error.is_empty() {
                "No configured keys"
            } else {
                &last_error
            },
            available,
            total,
        );
    }

    // Broadcast event
    let _ = state.sse_tx.send(json!({
        "type": "health_update",
        "data": { "provider": &provider_name, "status": if successful_keys > 0 { "healthy" } else { "unhealthy" } },
        "timestamp": chrono::Utc::now().timestamp(),
    }).to_string());

    // Get updated health state
    let health_snapshot = state.health_registry.snapshot();
    let updated = health_snapshot
        .into_iter()
        .find(|h| h.provider == provider_name);

    Json(json!({
        "success": true,
        "provider": provider_name,
        "models_found": provider_models.len(),
        "new_models_count": newly_discovered_models.len(),
        "new_models": newly_discovered_models.into_iter().collect::<Vec<_>>(),
        "health": updated,
    }))
}

/// GET /admin/routing/learning — Return auditable automatic-routing evidence.
pub async fn admin_route_learning(State(state): State<AppState>) -> Json<serde_json::Value> {
    Json(json!({
        "evidence": state.route_learning.snapshot(),
        "disabled_models": state.disabled_models.read().clone(),
    }))
}

/// POST /admin/providers/:name/test — Test a provider with a real chat completion.
pub(crate) fn admin_test_model_candidates(
    state: &AppState,
    provider_name: &str,
    api_key: Option<&str>,
    key_id: Option<&str>,
) -> Vec<String> {
    let disabled = state
        .disabled_models
        .read()
        .get(provider_name)
        .cloned()
        .unwrap_or_default();
    let mut candidates = Vec::new();
    if let Some(key_id) = key_id {
        candidates.extend(state.keyhub.models_for_key_id(provider_name, key_id));
    }
    if let Some(api_key) = api_key {
        candidates.extend(state.keyhub.models_for_key(provider_name, api_key));
    }
    if let Some(model) = state
        .config.load()
        .providers
        .get(provider_name)
        .map(|pc| pc.health_check_model.trim())
        .filter(|model| !model.is_empty())
    {
        candidates.push(model.to_string());
    }
    dedupe_enabled_models(candidates, &disabled)
}

pub(crate) fn dedupe_enabled_models(candidates: Vec<String>, disabled: &HashSet<String>) -> Vec<String> {
    let mut seen = HashSet::new();
    candidates
        .into_iter()
        .filter(|model| !model.trim().is_empty())
        .filter(|model| !disabled.contains(model))
        .filter(|model| seen.insert(model.clone()))
        .collect()
}

fn validation_test_request(model: &str) -> crate::models::ChatCompletionRequest {
    crate::models::ChatCompletionRequest {
        model: model.to_string(),
        messages: vec![crate::models::ChatMessage {
            role: "user".to_string(),
            content: serde_json::Value::String("Reply with OK".to_string()),
            name: None,
            tool_calls: None,
            tool_call_id: None,
            extra: serde_json::Map::new(),
        }],
        temperature: None,
        top_p: None,
        n: None,
        stream: Some(false),
        stop: None,
        max_tokens: Some(20),
        presence_penalty: None,
        frequency_penalty: None,
        user: None,
        request_id: None,
        agent_name: None,
        extra: serde_json::Map::new(),
    }
}

pub(crate) async fn send_admin_probe(
    state: &AppState,
    provider_name: &str,
    provider: &dyn Provider,
    api_key: &str,
    model: &str,
    timeout_dur: std::time::Duration,
) -> Result<(ChatResponse, u64), crate::error::GatewayError> {
    let started = Instant::now();
    {
        let config = state.config.load();
        crate::router::core::enforce_model_cost(&config.routing, state.model_meta.as_ref(),
            provider_name, provider.base_url(), model, false)?;
    }
    let request = validation_test_request(model);
    let response = tokio::time::timeout(timeout_dur, provider.chat(api_key, request))
        .await
        .map_err(|_| crate::error::GatewayError::Timeout("admin validation timed out".into()))??;
    Ok((response, started.elapsed().as_millis() as u64))
}

pub(crate) fn is_validation_model_mismatch(error: &crate::error::GatewayError) -> bool {
    let status = error.http_status();
    let message = error.to_string().to_lowercase();
    status == 404
        || (status == 403
            && (message.contains("not available in your region")
                || message.contains("model is not available")
                || message.contains("model not available")
                || message.contains("model_not_found")))
}

pub(crate) fn validation_error_should_update_key_state(error: &crate::error::GatewayError) -> bool {
    error.http_status() == 429 || error.is_auth_failure()
}

pub(crate) fn validation_failure_status(error: &crate::error::GatewayError) -> &'static str {
    if validation_error_should_update_key_state(error) {
        "key_limited_or_invalid"
    } else {
        "inconclusive"
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn record_admin_validation_attempt(
    model_meta: &Option<ModelMetaStore>,
    request_id: &str,
    attempt_index: i64,
    provider_name: &str,
    model: &str,
    api_key: &str,
    result: Result<u16, &crate::error::GatewayError>,
    fallback: bool,
) {
    let Some(meta) = model_meta else {
        return;
    };
    let (success, category, status, message, cooldown_seconds) = match result {
        Ok(status) => (true, "success", Some(status), None, None),
        Err(error) => (
            false,
            error.category(),
            Some(error.http_status()),
            Some(error.to_string()),
            error.retry_after_seconds().map(|seconds| seconds as i64),
        ),
    };
    if let Err(error) = meta.record_request_attempt(
        request_id,
        attempt_index,
        provider_name,
        model,
        &key_fingerprint(api_key),
        success,
        category,
        status,
        message.as_deref(),
        cooldown_seconds,
        fallback,
    ) {
        tracing::warn!(
            request_id,
            provider = %provider_name,
            model,
            error = %crate::error::sanitize_diagnostic(&error.to_string()),
            "Failed to record admin validation attempt"
        );
    }
}

pub(crate) fn response_model_and_preview(
    body: &serde_json::Value,
    fallback_model: &str,
) -> (String, Option<String>) {
    let model = body
        .get("model")
        .and_then(|v| v.as_str())
        .unwrap_or(fallback_model)
        .to_string();
    let content_preview = body
        .get("choices")
        .and_then(|c| c.as_array())
        .and_then(|arr| arr.first())
        .and_then(|c| c.get("message"))
        .and_then(|m| m.get("content"))
        .and_then(|v| v.as_str())
        .map(|s| {
            // Char-boundary safe: slicing a String by byte index panics when the
            // index lands inside a multi-byte character.
            let mut preview: String = s.chars().take(100).collect();
            if s.chars().count() > 100 {
                preview.push_str("...");
            }
            preview
        });
    (model, content_preview)
}

pub async fn admin_provider_test(
    State(state): State<AppState>,
    Path(provider_name): Path<String>,
) -> Json<serde_json::Value> {
    let provider = match state.providers.get(&provider_name) {
        Some(p) => p,
        None => {
            return Json(json!({
                "success": false,
                "error": format!("Provider '{}' not found", provider_name),
            }));
        }
    };

    // Get an API key
    let api_key = match state.keyhub.acquire_key(&provider_name) {
        Ok(key) => key,
        Err(e) => {
            return Json(json!({
                "success": false,
                "error": format!("No available key: {}", e),
            }));
        }
    };
    if !state.keyhub.reserve_key(&provider_name, &api_key) {
        return Json(json!({
            "success": false,
            "error": "Selected key is no longer available",
        }));
    }

    let timeout_dur = std::time::Duration::from_secs(
        state
            .config.load()
            .providers
            .get(&provider_name)
            .map(|pc| pc.timeout_seconds)
            .unwrap_or(30),
    );
    let candidates = admin_test_model_candidates(&state, &provider_name, Some(&api_key), None);
    let validation_request_id = format!(
        "admin-test-{}-{}",
        provider_name,
        chrono::Utc::now().timestamp_millis()
    );
    let mut skipped_models = Vec::new();
    for (attempt_index, test_model) in candidates.iter().enumerate() {
        match send_admin_probe(&state, &provider_name, provider.as_ref(), &api_key, test_model, timeout_dur).await {
            Ok((response, latency)) => {
                record_admin_validation_attempt(
                    &state.model_meta,
                    &validation_request_id,
                    (attempt_index + 1) as i64,
                    &provider_name,
                    test_model,
                    &api_key,
                    Ok(response.status),
                    false,
                );
                state
                    .keyhub
                    .report_reserved_success(&provider_name, &api_key, None, None);

                let _ = state.sse_tx.send(
                    json!({
                        "type": "provider_test",
                        "data": { "provider": &provider_name, "success": true, "latency_ms": latency, "model": test_model },
                        "timestamp": chrono::Utc::now().timestamp(),
                    })
                    .to_string(),
                );

                let (model, content_preview) =
                    response_model_and_preview(&response.body, test_model);
                return Json(json!({
                    "success": true,
                    "provider": provider_name,
                    "model": model,
                    "attempted_models": candidates,
                    "skipped_models": skipped_models,
                    "latency_ms": latency,
                    "status": response.status,
                    "response_preview": content_preview,
                }));
            }
            Err(e) if is_validation_model_mismatch(&e) => {
                record_admin_validation_attempt(
                    &state.model_meta,
                    &validation_request_id,
                    (attempt_index + 1) as i64,
                    &provider_name,
                    test_model,
                    &api_key,
                    Err(&e),
                    attempt_index + 1 < candidates.len(),
                );
                skipped_models.push(json!({
                    "model": test_model,
                    "http_status": e.http_status(),
                    "error": e.to_string(),
                }));
                continue;
            }
            Err(e) => {
                record_admin_validation_attempt(
                    &state.model_meta,
                    &validation_request_id,
                    (attempt_index + 1) as i64,
                    &provider_name,
                    test_model,
                    &api_key,
                    Err(&e),
                    false,
                );
                let status = e.http_status();
                let key_state_updated = validation_error_should_update_key_state(&e);
                if validation_error_should_update_key_state(&e) {
                    state
                        .keyhub
                        .report_gateway_error(&provider_name, &api_key, &e);
                }
                return Json(json!({
                    "success": false,
                    "provider": provider_name,
                    "model": test_model,
                    "attempted_models": candidates,
                    "skipped_models": skipped_models,
                    "error": e.to_string(),
                    "http_status": status,
                    "validation_status": validation_failure_status(&e),
                    "key_state_updated": key_state_updated,
                }));
            }
        }
    }

    if let Some(last) = skipped_models.last() {
        Json(json!({
            "success": false,
            "provider": provider_name,
            "attempted_models": candidates,
            "skipped_models": skipped_models,
            "error": last.get("error").cloned().unwrap_or_else(|| json!("No validation model succeeded")),
            "http_status": last.get("http_status").cloned().unwrap_or_else(|| json!(400)),
        }))
    } else {
        let e = crate::error::GatewayError::InvalidRequest(
            "No enabled validation models available".into(),
        );
        state
            .keyhub
            .report_gateway_error(&provider_name, &api_key, &e);
        Json(json!({
            "success": false,
            "provider": provider_name,
            "error": e.to_string(),
            "http_status": e.http_status(),
        }))
    }
}

/// GET /admin/providers/{name}/models — List models with enabled/disabled status.
pub async fn admin_provider_models_get(
    State(state): State<AppState>,
    Path(provider_name): Path<String>,
) -> Json<serde_json::Value> {
    // Collect all models for this provider from the keyhub snapshot,
    // aggregating per-key rate limits for each model.
    let snapshot = state.keyhub.snapshot();
    // "Enabled" is derived from the release list now. The release list is the single
    // control, so keeping a second per-model flag meant two switches for one
    // decision — and the flag was not even the gate that decided whether a model
    // could be served.
    // enabled = 该渠道放行名单里含此模型（或 "*" 通配）。未配置名单 = 不放行。
    // 与 /v1/models 公布、/admin/models/available 同源，不再读已退役的启用集。
    let gates = state.provider_gates.read();
    let gate = gates.get(&provider_name);

    // model -> aggregated info
    use std::collections::BTreeMap;
    let mut model_map: BTreeMap<String, serde_json::Value> = BTreeMap::new();

    for (pname, keys) in &snapshot {
        if pname != &provider_name {
            continue;
        }
        for key in keys {
            for model in &key.models {
                let entry = model_map.entry(model.clone()).or_insert_with(|| {
                    json!({
                        "id": model,
                        "enabled": gate
                            .map(|list| list.iter().any(|x| x == model || x == "*"))
                            .unwrap_or(false),
                        "key_count": 0,
                        "rpm_limit": null,
                        "rpd_limit": null,
                        "tpm_limit": null,
                        "tpd_limit": null,
                        "effective_rpm_limit": null,
                        "effective_rpd_limit": null,
                        "effective_tpm_limit": null,
                        "effective_tpd_limit": null,
                        "rpm_remaining": null,
                        "rpd_remaining": null,
                        "tpm_remaining": null,
                        "tpd_remaining": null,
                        "rpm_unconstrained": false,
                        "rpd_unconstrained": false,
                        "tpm_unconstrained": false,
                        "tpd_unconstrained": false,
                        "keys_healthy": 0,
                        "available": false,
                        "unavailable_reason": null,
                    })
                });
                entry["key_count"] = json!(entry["key_count"].as_u64().unwrap_or(0) + 1);
                // Sum rate limits from all keys serving this model
                if let Some(rpm) = key.rpm_limit {
                    let current = entry["rpm_limit"].as_u64().unwrap_or(0);
                    entry["rpm_limit"] = json!(current + rpm as u64);
                }
                if let Some(rpd) = key.rpd_limit {
                    let current = entry["rpd_limit"].as_u64().unwrap_or(0);
                    entry["rpd_limit"] = json!(current + rpd as u64);
                }
                if let Some(tpm) = key.tpm_limit {
                    let current = entry["tpm_limit"].as_u64().unwrap_or(0);
                    entry["tpm_limit"] = json!(current + tpm as u64);
                }
                if let Some(tpd) = key.tpd_limit {
                    let current = entry["tpd_limit"].as_u64().unwrap_or(0);
                    entry["tpd_limit"] = json!(current + tpd as u64);
                }
                let now_secs = chrono::Utc::now().timestamp() as u64;
                if key.status == crate::models::KeyStatus::Available
                    && !key.is_rate_limited(now_secs)
                {
                    entry["keys_healthy"] = json!(entry["keys_healthy"].as_u64().unwrap_or(0) + 1);
                    add_effective_model_capacity(entry, key, now_secs);
                }
            }
        }
    }

    for model in model_map.values_mut() {
        let enabled = model["enabled"].as_bool().unwrap_or(false);
        let healthy = model["keys_healthy"].as_u64().unwrap_or(0);
        let available = enabled && healthy > 0;
        model["available"] = json!(available);
        model["unavailable_reason"] = if !enabled {
            json!("disabled")
        } else if healthy == 0 {
            json!("no_available_key")
        } else {
            serde_json::Value::Null
        };
        // 错误提示（用户裁定：错误上 UI，用户手动裁决）——最近 7 天错误分布摘要
        if let Some(meta) = &state.model_meta {
            let model_id = model["id"].as_str().unwrap_or_default();
            if let Ok(dist) =
                meta.get_model_error_distribution(&provider_name, model_id, 7)
            {
                let total: i64 = dist.iter().map(|r| r.total).sum();
                if total > 0 {
                    let top = dist
                        .iter()
                        .max_by_key(|r| r.total)
                        .map(|r| r.category.clone())
                        .unwrap_or_default();
                    let last_at = dist.iter().filter_map(|r| r.last_error_at).max();
                    model["errors"] = json!({
                        "total": total,
                        "top_category": top,
                        "last_error_at": last_at,
                    });
                }
            }
        }
    }

    let models: Vec<serde_json::Value> = model_map.into_values().collect();
    let enabled_count = models
        .iter()
        .filter(|m| m["enabled"].as_bool().unwrap_or(false))
        .count();
    let disabled_count = models.len() - enabled_count;

    Json(json!({
        "provider": provider_name,
        "models": models,
        "total": models.len(),
        "enabled_count": enabled_count,
        "disabled_count": disabled_count,
    }))
}

fn add_effective_model_capacity(
    entry: &mut serde_json::Value,
    key: &crate::models::KeyState,
    now_secs: u64,
) {
    let now_min = now_secs / 60;
    let now_day = now_secs / 86400;
    let axes = [
        (
            "rpm",
            key.rpm_limit,
            if key.rpm_window_start == now_min {
                key.rpm_count
            } else {
                0
            },
        ),
        (
            "rpd",
            key.rpd_limit,
            if key.rpd_window_start == now_day {
                key.rpd_count
            } else {
                0
            },
        ),
        (
            "tpm",
            key.tpm_limit,
            if key.rpm_window_start == now_min {
                key.tpm_prompt_count
                    .saturating_add(key.tpm_completion_count)
            } else {
                0
            },
        ),
        (
            "tpd",
            key.tpd_limit,
            if key.rpd_window_start == now_day {
                key.tpd_prompt_count
                    .saturating_add(key.tpd_completion_count)
            } else {
                0
            },
        ),
    ];

    for (axis, limit, used) in axes {
        if let Some(limit) = limit {
            add_u64_field(entry, &format!("effective_{axis}_limit"), limit as u64);
            add_u64_field(
                entry,
                &format!("{axis}_remaining"),
                limit.saturating_sub(used) as u64,
            );
        } else {
            entry[format!("{axis}_unconstrained")] = json!(true);
        }
    }
}

fn add_u64_field(entry: &mut serde_json::Value, field: &str, value: u64) {
    let current = entry[field].as_u64().unwrap_or(0);
    entry[field] = json!(current + value);
}

/// POST /admin/providers/{name}/models/{model}/toggle — Release or withdraw a model.
///
/// The release list is the single control: switching a model on releases it for this
/// provider, switching it off withdraws that release. The old per-model "disabled"
/// set is no longer written here — it duplicated the release list, and it was not
/// even the gate that decided whether a model could be served.
pub async fn admin_provider_models_toggle(
    State(state): State<AppState>,
    Path((provider_name, model_id)): Path<(String, String)>,
) -> Json<serde_json::Value> {
    let runtime = super::super::routes::runtime_relay_lease();
    match tokio::task::spawn_blocking(move || {
        let _runtime = runtime;
        toggle_released_model(&state, provider_name, model_id)
    }).await {
        Ok(result) => result,
        Err(error) => {
            tracing::error!(%error, "Model gate toggle worker did not complete");
            Json(json!({"success": false, "message": "Toggle result unavailable; refresh before retrying"}))
        }
    }
}

fn toggle_released_model(
    state: &AppState,
    provider_name: String,
    model_id: String,
) -> Json<serde_json::Value> {
    // 准入闸只有一个：provider_gates（渠道 → 放行名单）。未配置名单 = 该渠道
    // 不放行（fail-closed，用户 2026-11-02 裁定）。这个开关直接改这份名单：
    // 开 = 加入名单，关 = 移出名单。写完立即落盘 state.json，热生效。
    // Preserve ordering of mutation, persistence and events between toggles.
    // The generation read lease separately excludes structural changes.
    static MODEL_TOGGLE: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
    let _toggle = MODEL_TOGGLE.lock();
    let mut gates = state.provider_gates.write();
    let list = gates.entry(provider_name.clone()).or_default();
    let was_enabled = list.iter().any(|m| m == &model_id || m == "*");
    let now_enabled = if was_enabled {
        // 名单是 "*" 通配时先展开成该渠道的目录再删，避免「关一个 = 全关」。
        if list.iter().any(|m| m == "*") {
            let snapshot = state.keyhub.snapshot();
            let mut expanded: Vec<String> = snapshot
                .iter()
                .filter(|(pname, _)| pname == &provider_name)
                .flat_map(|(_, keys)| keys.iter().flat_map(|k| k.models.iter().cloned()))
                .collect();
            expanded.sort();
            expanded.dedup();
            *list = expanded;
        }
        // A configured alias for this exact deployment must not keep the
        // withdrawn model reachable. Aliases on other providers stay intact.
        let config = state.config.load();
        let qualified = format!("{provider_name}/{model_id}");
        list.retain(|m| {
            m != &model_id && m != &qualified
                && !config.models.get(m).is_some_and(|alias| {
                    alias.provider == provider_name && alias.model == model_id
                })
        });
        false
    } else {
        list.push(model_id.clone());
        true
    };
    drop(gates);
    let persisted = match crate::api::admin::state::persist_state(state) {
        Ok(()) => true,
        Err(error) => {
            tracing::warn!(%error, "Failed to persist provider gates after model toggle");
            false
        }
    };

    // Broadcast SSE event
    let _ = state.sse_tx.send(
        json!({
            "type": "model_toggle",
            "data": {
                "provider": &provider_name,
                "model": &model_id,
                "enabled": now_enabled,
                "released": now_enabled,
            },
            "timestamp": chrono::Utc::now().timestamp(),
        })
        .to_string(),
    );

    tracing::info!(
        provider = %provider_name,
        model = %model_id,
        enabled = now_enabled,
        "Model gate toggled"
    );

    Json(json!({
        "success": true,
        "provider": provider_name,
        "model": model_id,
        "enabled": now_enabled,
        "released": now_enabled,
        "persisted": persisted,
    }))
}

// ── ⑲ 放行名单（provider_gates）读写 ─────────────────────────────
// UI 交接需求（console 仓 docs/UI档案/UI需求交接.md（2026-11-18 随 egui 文档迁出本仓））：渠道放行名单
// 增删改+热生效。数据源=AppState.provider_gates（唯一事实源），持久走
// persist_state（state.json）。语义（⑰终裁）：未配置名单=不对外。

/// GET /admin/providers/gates —— 全渠道放行名单
pub async fn admin_provider_gates_get(
    State(state): State<crate::AppState>,
) -> Json<serde_json::Value> {
    let gates = state.provider_gates.read();
    Json(json!({"gates": gates.clone()}))
}

/// PUT /admin/providers/gates —— 全量替换 {provider: [models]}
/// 显式空数组=操作者明确全禁；"*"=渠道全放。
pub async fn admin_provider_gates_put(
    State(state): State<crate::AppState>,
    RequestJson(body): RequestJson<std::collections::HashMap<String, Vec<String>>>,
) -> Json<serde_json::Value> {
    let cfg = state.config.load();
    let known: std::collections::HashSet<&String> = cfg.providers.keys().collect();
    for name in body.keys() {
        if !known.contains(name) {
            return Json(json!({"error": "unknown provider", "provider": name}));
        }
    }
    *state.provider_gates.write() = body;
    if let Err(e) = crate::api::admin::state::persist_state(&state) {
        return Json(json!({"error": e}));
    }
    Json(json!({"ok": true}))
}

/// GET /admin/providers/{name}/gates —— 单渠道名单
pub async fn admin_provider_gate_get(
    State(state): State<crate::AppState>,
    Path(name): Path<String>,
) -> Json<serde_json::Value> {
    let gates = state.provider_gates.read();
    match gates.get(name.as_str()) {
        Some(list) => Json(json!({"configured": true, "models": list})),
        None => Json(json!({"configured": false, "models": []})),
    }
}

/// PUT /admin/providers/{name}/gates —— 单渠道名单替换（body: ["model", "*"]）
pub async fn admin_provider_gate_put(
    State(state): State<crate::AppState>,
    Path(name): Path<String>,
    RequestJson(body): RequestJson<Vec<String>>,
) -> Json<serde_json::Value> {
    let cfg = state.config.load();
    if !cfg.providers.contains_key(name.as_str()) {
        return Json(json!({"error": "unknown provider", "provider": name}));
    }
    state.provider_gates.write().insert(name, body);
    if let Err(e) = crate::api::admin::state::persist_state(&state) {
        return Json(json!({"error": e}));
    }
    Json(json!({"ok": true}))
}
// ── ㉑ key 状态只读 + 禁用开关 ────────────────────────────────────

/// GET /admin/providers/{name}/keys/status — masked keys and current admission state.
pub async fn admin_provider_keys_status(
    State(state): State<crate::AppState>,
    Path(name): Path<String>,
) -> Json<serde_json::Value> {
    let snap = state.keyhub.snapshot();
    let entry = snap.iter().find(|(p, _)| p == &name);
    let mut keys = Vec::new();
    if let Some((_, ks)) = entry {
        for k in ks {
            // 指纹=注册时烘焙的 key_id（snapshot 的 key 已掩码，不能重算）
            let fp = k.key_id.clone();
            keys.push(json!({
                "key": k.key,
                "fingerprint": fp,
                "status": k.status,
                "availability_reason": k.availability_reason,
                "operator_disabled": k.admission_disabled(),
                "disabled_by_config": k.disabled_by_config,
                "in_flight": k.in_flight.load(std::sync::atomic::Ordering::Relaxed),
                "tier": k.tier,
                "cooldown_until": k.cooldown_until,
                "fail_count": k.fail_count,
                "last_error_status": k.last_error_status,
                "last_error_at": k.last_error_at,
                "availability_reason": k.availability_reason,
                "models_count": k.models.len(),
                "models_last_error": k.models_last_error,
            }));
        }
    }
    Json(json!({"provider": name, "keys": keys}))
}

/// PUT /admin/providers/{name}/keys/{fingerprint}/disabled  body: {"disabled": true}
pub async fn admin_provider_key_disable(
    State(state): State<crate::AppState>,
    Path((name, fingerprint)): Path<(String, String)>,
    RequestJson(body): RequestJson<serde_json::Value>,
) -> Json<serde_json::Value> {
    let Some(disabled) = body.get("disabled").and_then(|value| value.as_bool()) else {
        return Json(json!({"error": "disabled must be a boolean"}));
    };
    let runtime = super::super::routes::runtime_relay_lease();
    match tokio::task::spawn_blocking(move || {
        let _runtime = runtime;
        set_runtime_key_disabled(&state, name, fingerprint, disabled)
    }).await {
        Ok(reply) => reply,
        Err(error) => {
            tracing::error!(%error, "Key toggle worker did not complete");
            Json(json!({"error": "Toggle result unavailable; refresh before retrying"}))
        }
    }
}

fn set_runtime_key_disabled(
    state: &AppState,
    name: String,
    fingerprint: String,
    disabled: bool,
) -> Json<serde_json::Value> {
    // Keep acknowledged switch updates and their durable writes in order.
    static KEY_TOGGLE: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
    let _toggle = KEY_TOGGLE.lock();
    let Some(key) = state.keyhub.set_key_disabled(&name, &fingerprint, disabled) else {
        return Json(json!({"error": "key not found", "provider": name}));
    };
    if !disabled && key.disabled_by_config {
        return Json(json!({"error": "key is disabled by configuration", "disabled_by_config": true}));
    }
    let persisted = match crate::api::admin::state::persist_state(state) {
        Ok(()) => true,
        Err(error) => {
            tracing::warn!(%error, "Key switch applied but could not be persisted");
            false
        }
    };
    Json(json!({
        "ok": true,
        "disabled": key.admission_disabled(),
        "fingerprint": fingerprint,
        "persisted": persisted,
        "in_flight": key.in_flight.load(std::sync::atomic::Ordering::Relaxed),
        "disabled_by_config": key.disabled_by_config,
    }))
}

/// ─── 渠道规则库（provider-rules.db）────────────────────────────────
/// 规则迁出代码后的唯一管理入口：GET 全量（平台级 + 各渠道显式行），
/// PUT 名字级 upsert（source=manual，优先于平台级预制行）。

fn provider_rule_json(row: &crate::provider_rules::RuleRow) -> serde_json::Value {
    json!({
        "provider": row.provider,
        "platform": row.platform,
        "rule_key": row.rule_key,
        "rule_value": row.rule_value,
        "source": row.source,
        "url": row.url,
        "verified_at": row.verified_at,
        "updated_at": row.updated_at,
    })
}

#[derive(serde::Deserialize)]
pub struct ProviderRuleUpsert {
    pub provider: String,
    pub rule_key: String,
    pub rule_value: String,
}

/// GET /admin/provider-rules
pub async fn admin_provider_rules_get(State(state): State<AppState>) -> Json<serde_json::Value> {
    let platform: Vec<serde_json::Value> = state
        .provider_rules
        .all_platform_rules()
        .iter()
        .map(provider_rule_json)
        .collect();
    let mut providers = serde_json::Map::new();
    for name in state.config.load().providers.keys() {
        let rows: Vec<serde_json::Value> = state
            .provider_rules
            .all_for_provider(name)
            .iter()
            .map(provider_rule_json)
            .collect();
        providers.insert(name.clone(), serde_json::Value::Array(rows));
    }
    Json(json!({ "platform_rules": platform, "providers": providers }))
}

/// PUT /admin/provider-rules
pub async fn admin_provider_rules_put(
    State(state): State<AppState>,
    Json(body): Json<ProviderRuleUpsert>,
) -> Json<serde_json::Value> {
    if body.provider.trim().is_empty() || body.rule_key.trim().is_empty() {
        return Json(json!({ "error": "provider and rule_key are required" }));
    }
    if let Err(e) = state.provider_rules.set(
        body.provider.trim(),
        body.rule_key.trim(),
        body.rule_value.trim(),
        "manual",
    ) {
        return Json(json!({ "error": e.to_string() }));
    }
    // 同步循环每周期重读规则库：改库即生效，无需重启（无需推送刷新）。
    Json(json!({ "ok": true, "provider": body.provider, "rule_key": body.rule_key }))
}
