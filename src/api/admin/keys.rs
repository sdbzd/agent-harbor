use super::*;

use axum::extract::{Path, State};
use axum::response::Json;
use serde_json::json;
use crate::AppState;

/// POST /admin/providers/{name}/keys/{key_id}/restore — Manually restore a disabled key.
pub async fn admin_provider_key_restore(
    State(state): State<AppState>,
    Path((provider_name, key_id)): Path<(String, String)>,
) -> Json<serde_json::Value> {
    // Serialize only credential-auth observations with explicit restore. Each
    // prior observation has finished its authority update and FIFO enqueue;
    // each later observation is outside this restore generation.
    let restored = {
        let auth_transition = state.model_meta.as_ref().map(|meta| meta.lock_auth_restore());
        let auth_restore = state.circuit_breaker_registry.begin_key_auth_restore(&provider_name, &key_id);
        state.keyhub.restore_key(&provider_name, &key_id).map(|key| {
            let available = key.status == crate::models::KeyStatus::Available;
            let auth_circuit_resets = if available { auth_restore.complete() } else { 0 };
            let history_restore = if available {
                auth_transition.as_ref().map(|guard| guard.queue(&provider_name, &key_id))
            } else { None };
            (key, auth_circuit_resets, history_restore)
        })
    };
    match restored {
        Ok((key, auth_circuit_resets, history_restore)) => {
            // No async/network/SQLite wait while holding the auth transition,
            // KeyHub or breaker locks. A timed-out FIFO restore remains explicitly
            // pending; it cannot erase a newer auth event queued behind it.
            let mut auth_deployment_resets = None;
            let auth_deployment_recovery = match history_restore {
                Some(Ok(receipt)) => match tokio::time::timeout(std::time::Duration::from_secs(3), receipt).await {
                    Ok(Ok(Ok(count))) => {
                        auth_deployment_resets = Some(count);
                        let days = state.config.load().adaptive_routing.learning_window_days;
                        let meta = state.model_meta.as_ref().expect("history receipt has store").clone();
                        match tokio::time::timeout(std::time::Duration::from_secs(3),
                            tokio::task::spawn_blocking(move || meta.refresh_routing_history(days))).await {
                            Ok(Ok(Ok(()))) => "committed",
                            _ => "committed_snapshot_pending",
                        }
                    }
                    Err(_) => "queued",
                    _ => "failed",
                },
                Some(Err(error)) => {
                    tracing::warn!(%error, provider=%provider_name, key_id=%key_id,
                        "Auth deployment history restore was not queued");
                    "not_queued"
                }
                None => "not_applicable",
            };
            let _ = state.sse_tx.send(
                json!({
                    "type": "key_restore",
                    "data": {
                        "provider": &provider_name,
                        "key_id": &key_id,
                        "status": key.status,
                    },
                    "timestamp": chrono::Utc::now().timestamp(),
                })
                .to_string(),
            );

            Json(json!({
                "success": true,
                "provider": provider_name,
                "key_id": key_id,
                "auth_circuit_resets": auth_circuit_resets,
                "auth_deployment_resets": auth_deployment_resets,
                "auth_deployment_recovery": auth_deployment_recovery,
                "key": {
                    "key_id": key.key_id,
                    "key": key.masked_key(),
                    "status": key.status,
                    "fail_count": key.fail_count,
                    "last_error_at": key.last_error_at,
                    "last_error_status": key.last_error_status,
                    "status_updated_at": key.status_updated_at,
                    "last_recovered_at": key.last_recovered_at,
                    "availability_reason": key.availability_reason,
                    "availability_model": key.availability_model,
                    "next_probe_at": key.next_probe_at,
                },
            }))
        }
        Err(error) => Json(json!({
            "success": false,
            "provider": provider_name,
            "key_id": key_id,
            "error": error.to_string(),
        })),
    }
    }

    /// POST /admin/providers/{name}/keys — Add a new key to a provider.
pub async fn admin_provider_key_add(
    State(state): State<AppState>,
    Path(provider_name): Path<String>,
    Json(payload): Json<serde_json::Value>,
) -> Json<serde_json::Value> {
    let key = match payload.get("key").and_then(|v| v.as_str()) {
        Some(k) if !k.trim().is_empty() => k.trim().to_string(),
        _ => {
            return Json(json!({
                "success": false,
                "provider": provider_name,
                "error": "Key is required and cannot be empty",
            }));
        }
    };

    if !state.providers.contains_key(&provider_name) {
        return Json(json!({
            "success": false,
            "provider": provider_name,
            "error": format!("Provider '{}' not found", provider_name),
        }));
    }

    let tier = payload.get("tier").and_then(|v| v.as_str()).unwrap_or("free");
    let key_config = crate::config::KeyConfig::Detailed {
        value: key.clone(),
        tier: match tier {
            "paid" => crate::config::KeyTier::Paid,
            _ => crate::config::KeyTier::Free,
        },
        account_id: None,
        rpm_limit: None,
        rpd_limit: None,
        tpm_limit: None,
        tpd_limit: None,
            daily_reset_utc_offset_secs: None,
        disabled: false,
    };

    // Append to the configured list. Siblings keep their tier, account binding,
    // limits and runtime state; rebuilding the list from the runtime pool used
    // to reset every one of them to Free with no limits.
    if let Err(error) = mutate_provider_keys(&state, &provider_name, move |keys| {
        keys.push(key_config);
        Ok(())
    }) {
        return Json(json!({
            "success": false,
            "provider": provider_name,
            "error": error,
        }));
    }

    let _ = state.sse_tx.send(
        json!({
            "type": "key_added",
            "data": {
                "provider": &provider_name,
                "key_id": crate::keyhub::key_fingerprint(&key),
            },
            "timestamp": chrono::Utc::now().timestamp(),
        })
        .to_string(),
    );

    Json(json!({
        "success": true,
        "provider": provider_name,
        "key_id": crate::keyhub::key_fingerprint(&key),
        "message": "Key added successfully",
    }))
}

/// Read one provider's key list straight from `config.yaml`.
///
/// The file is the authoritative store. `AppState.config` is a startup
/// snapshot (`Arc<Config>`) that is never rewritten: hot reload applies
/// changes to the *runtime* provider instances and key pool, but the snapshot
/// stays as it was at boot. Reading the snapshot back after an edit therefore
/// yields a stale list and silently reverts the previous change. Reading the
/// file also keeps `${ENV}` references in untouched keys byte-for-byte intact,
/// which is what gets written back.
fn configured_provider_keys(provider_name: &str) -> Result<Vec<crate::config::KeyConfig>, String> {
    let path = "config.yaml";
    let text = std::fs::read_to_string(path).map_err(|error| format!("read {path}: {error}"))?;
    let document: serde_yaml::Value =
        serde_yaml::from_str(&text).map_err(|error| format!("parse {path}: {error}"))?;
    let keys = document
        .get("providers")
        .and_then(|providers| providers.get(provider_name))
        .and_then(|provider| provider.get("keys"))
        .ok_or_else(|| format!("provider '{provider_name}' has no keys in {path}"))?;
    serde_yaml::from_value(keys.clone())
        .map_err(|error| format!("parse keys for '{provider_name}': {error}"))
}

/// Resolve `${ENV}` references for the runtime pool, while the file keeps the
/// reference text so a rewrite cannot bake a secret into `config.yaml`.
fn resolved_for_runtime(keys: &[crate::config::KeyConfig]) -> Vec<crate::config::KeyConfig> {
    keys.iter()
        .map(|key| {
            let value = crate::config::expand_env_vars(key.value());
            match key {
                crate::config::KeyConfig::Legacy(_) => crate::config::KeyConfig::Legacy(value),
                crate::config::KeyConfig::Detailed {
                    tier,
                    account_id,
                    rpm_limit,
                    rpd_limit,
                    tpm_limit,
                    tpd_limit,
                    daily_reset_utc_offset_secs,
                    disabled,
                    ..
                } => crate::config::KeyConfig::Detailed {
                    value,
                    tier: *tier,
                    account_id: account_id.clone(),
                    rpm_limit: *rpm_limit,
                    rpd_limit: *rpd_limit,
                    tpm_limit: *tpm_limit,
                    tpd_limit: *tpd_limit,
                    daily_reset_utc_offset_secs: *daily_reset_utc_offset_secs,
                    disabled: *disabled,
                },
            }
        })
        .collect()
}

/// Apply a change to one provider's configured key list, losslessly.
///
/// `keyhub.update_provider_keys` preserves the runtime state (cooldowns,
/// counters, discovered inventory) of every key still present and creates fresh
/// state only for genuinely new keys, so an edit to one key never disturbs its
/// siblings.
fn mutate_provider_keys<F>(
    state: &AppState,
    provider_name: &str,
    mutate: F,
) -> Result<Vec<crate::config::KeyConfig>, String>
where
    F: FnOnce(&mut Vec<crate::config::KeyConfig>) -> Result<(), String>,
{
    // Start from the file. Reading `state.config` here meant that editing key B
    // after adding key A rewrote the file from a list captured at startup, which
    // dropped A and reverted B.
    let mut keys = configured_provider_keys(provider_name)?;
    mutate(&mut keys)?;

    persist_provider_keys(provider_name, &keys)?;
    if let Some(reloader) = &state.hot_reloader {
        reloader.reload_now_locked()?;
    } else {
        state.keyhub.update_provider_keys(provider_name, resolved_for_runtime(&keys));
    }

    Ok(keys)
}

/// Write one provider's key list back into `config.yaml`, leaving the rest of
/// the document alone.
///
/// Reads the raw file rather than the expanded config so `${ENV}` references in
/// other keys are preserved verbatim. The document is re-serialized, so a
/// timestamped backup is taken first: hand-written comments are reformatted by
/// this path.
fn persist_provider_keys(
    provider_name: &str,
    keys: &[crate::config::KeyConfig],
) -> Result<(), String> {
    let path = "config.yaml";
    let text = std::fs::read_to_string(path).map_err(|error| format!("read {path}: {error}"))?;

    let mut document: serde_yaml::Value =
        serde_yaml::from_str(&text).map_err(|error| format!("parse {path}: {error}"))?;

    let providers = document
        .get_mut("providers")
        .and_then(serde_yaml::Value::as_mapping_mut)
        .ok_or_else(|| "config.yaml has no providers mapping".to_string())?;
    let entry = providers
        .get_mut(serde_yaml::Value::String(provider_name.to_string()))
        .ok_or_else(|| format!("provider '{provider_name}' is missing from config.yaml"))?;
    let mapping = entry
        .as_mapping_mut()
        .ok_or_else(|| format!("provider '{provider_name}' is not a mapping"))?;

    mapping.insert(
        serde_yaml::Value::String("keys".to_string()),
        serde_yaml::to_value(keys).map_err(|error| format!("serialize keys: {error}"))?,
    );

    let backup = format!("{path}.bak-keys-edit");
    std::fs::copy(path, &backup).map_err(|error| format!("backup {backup}: {error}"))?;

    write_config_yaml(&document)
}

/// DELETE /admin/providers/{name}/keys/{key_id} — Delete a key from a provider.
pub async fn admin_provider_key_delete(
    State(state): State<AppState>,
    Path((provider_name, key_id)): Path<(String, String)>,
) -> Json<serde_json::Value> {
    if !state.providers.contains_key(&provider_name) {
        return Json(json!({
            "success": false,
            "provider": provider_name,
            "key_id": key_id,
            "error": format!("Provider '{}' not found", provider_name),
        }));
    }

    // Find the actual key by fingerprint
    let key_opt = state.keyhub.key_by_id(&provider_name, &key_id);
    if key_opt.is_err() {
        return Json(json!({
            "success": false,
            "provider": provider_name,
            "key_id": key_id,
            "error": "Key not found",
        }));
    }
    let key = key_opt.unwrap().clone();

    // Remove the key from the pool
    let removed = state.keyhub.remove_key(&provider_name, &key);
    if !removed {
        return Json(json!({
            "success": false,
            "provider": provider_name,
            "key_id": key_id,
            "error": "Failed to remove key",
        }));
    }

    // Persist the deletion. Without this the runtime pool dropped the key but
    // config.yaml still listed it, so it came back on the next restart.
    if let Err(error) = mutate_provider_keys(&state, &provider_name, move |keys| {
        let target = crate::keyhub::key_fingerprint(&key);
        let before = keys.len();
        keys.retain(|entry| crate::keyhub::key_fingerprint(entry.value()) != target);
        if keys.len() == before {
            return Err("Key not found in configuration".to_string());
        }
        Ok(())
    }) {
        return Json(json!({
            "success": false,
            "provider": provider_name,
            "key_id": key_id,
            "error": error,
        }));
    }

    let _ = state.sse_tx.send(
        json!({
            "type": "key_deleted",
            "data": {
                "provider": &provider_name,
                "key_id": &key_id,
            },
            "timestamp": chrono::Utc::now().timestamp(),
        })
        .to_string(),
    );

    Json(json!({
        "success": true,
        "provider": provider_name,
        "key_id": key_id,
        "message": "Key deleted successfully",
    }))
}

/// PUT /admin/providers/{name}/keys/{key_id} — Update a key.
pub async fn admin_provider_key_update(
    State(state): State<AppState>,
    Path((provider_name, key_id)): Path<(String, String)>,
    Json(payload): Json<serde_json::Value>,
) -> Json<serde_json::Value> {
    let new_key = match payload.get("key").and_then(|v| v.as_str()) {
        Some(k) if !k.trim().is_empty() => k.trim().to_string(),
        _ => {
            return Json(json!({
                "success": false,
                "provider": provider_name,
                "key_id": key_id,
                "error": "Key is required and cannot be empty",
            }));
        }
    };

    if !state.providers.contains_key(&provider_name) {
        return Json(json!({
            "success": false,
            "provider": provider_name,
            "key_id": key_id,
            "error": format!("Provider '{}' not found", provider_name),
        }));
    }

    // Find the actual key by fingerprint
    let key_opt = state.keyhub.key_by_id(&provider_name, &key_id);
    if key_opt.is_err() {
        return Json(json!({
            "success": false,
            "provider": provider_name,
            "key_id": key_id,
            "error": "Key not found",
        }));
    }
    let old_key = key_opt.unwrap().clone();

    // Replace only this key. The previous implementation called
    // `register_provider(&provider_name, vec![key_config])`, which discarded
    // every other key of the provider. Account binding and limits carry over
    // from the entry being replaced.
    let tier = payload.get("tier").and_then(|v| v.as_str()).unwrap_or("free");
    let requested_tier = match tier {
        "paid" => crate::config::KeyTier::Paid,
        _ => crate::config::KeyTier::Free,
    };
    let carried = configured_provider_keys(&provider_name)
        .unwrap_or_default()
        .into_iter()
        .find(|entry| entry.value() == old_key);
    let replacement = match carried {
        Some(crate::config::KeyConfig::Detailed {
            account_id,
            rpm_limit,
            rpd_limit,
            tpm_limit,
            tpd_limit,
            daily_reset_utc_offset_secs,
            disabled,
            ..
        }) => crate::config::KeyConfig::Detailed {
            value: new_key.clone(),
            tier: requested_tier,
            account_id,
            rpm_limit,
            rpd_limit,
            tpm_limit,
            tpd_limit,
            daily_reset_utc_offset_secs,
            disabled,
        },
        _ => crate::config::KeyConfig::Detailed {
            value: new_key.clone(),
            tier: requested_tier,
            account_id: None,
            rpm_limit: None,
            rpd_limit: None,
            tpm_limit: None,
            tpd_limit: None,
            daily_reset_utc_offset_secs: None,
            disabled: false,
        },
    };

    if let Err(error) = mutate_provider_keys(&state, &provider_name, move |keys| {
        let target = crate::keyhub::key_fingerprint(&old_key);
        let position = keys
            .iter()
            .position(|entry| crate::keyhub::key_fingerprint(entry.value()) == target)
            .ok_or_else(|| "Key not found in configuration".to_string())?;
        keys[position] = replacement;
        Ok(())
    }) {
        return Json(json!({
            "success": false,
            "provider": provider_name,
            "key_id": key_id,
            "error": error,
        }));
    }

    let _ = state.sse_tx.send(
        json!({
            "type": "key_updated",
            "data": {
                "provider": &provider_name,
                "key_id": crate::keyhub::key_fingerprint(&new_key),
            },
            "timestamp": chrono::Utc::now().timestamp(),
        })
        .to_string(),
    );

    Json(json!({
        "success": true,
        "provider": provider_name,
        "key_id": crate::keyhub::key_fingerprint(&new_key),
        "message": "Key updated successfully",
    }))
}

/// GET /admin/providers/{name}/keys/{key_id} — Get a single key with full unmasked value.
pub async fn admin_provider_key_get(
    State(state): State<AppState>,
    Path((provider_name, key_id)): Path<(String, String)>,
) -> Json<serde_json::Value> {
    if !state.providers.contains_key(&provider_name) {
        return Json(json!({
            "success": false,
            "provider": provider_name,
            "key_id": key_id,
            "error": format!("Provider '{}' not found", provider_name),
        }));
    }

    let key_opt = state.keyhub.key_state_by_id(&provider_name, &key_id);
    if key_opt.is_err() {
        return Json(json!({
            "success": false,
            "provider": provider_name,
            "key_id": key_id,
            "error": "Key not found",
        }));
    }
    let key = key_opt.unwrap();

    // Plaintext readback by operator directive: this gateway is a local,
    // single-user deployment and the operator wants to inspect and replace keys
    // directly. The masked preview and revision fingerprint are returned
    // alongside for convenience, and the raw value stays available for the
    // copy/show/edit flows in the admin UI.
    let masked = crate::keyhub::mask_key(&key.key);
    let mut map = serde_json::Map::new();
    map.insert("success".to_string(), json!(true));
    map.insert("provider".to_string(), json!(provider_name));
    map.insert("key_id".to_string(), json!(key_id));
    // Raw value, as requested: the operator inspects and replaces keys by hand.
    map.insert("key".to_string(), json!(key.key));
    map.insert("key_masked".to_string(), json!(masked));
    map.insert(
        "secret_revision".to_string(),
        json!(crate::keyhub::key_fingerprint(&key.key)),
    );
    map.insert("tier".to_string(), json!(format!("{:?}", key.tier)));
    map.insert("status".to_string(), json!(format!("{:?}", key.status)));
    map.insert("models".to_string(), json!(key.models));

    Json(json!(map))
}

/// A successful HTTP status alone can be an empty/malformed provider response.
/// The recovery probe asks for "OK"; require its exact model and visible reply.
/// Conservative false negatives here leave the configured aggregate timer intact
/// without changing the existing validation endpoint's result or accounting.
fn validates_aggregate_recovery(status: u16, body: &serde_json::Value, model: &str) -> bool {
    status == 200
        && body.get("model").and_then(|v| v.as_str()) == Some(model)
        && body.get("error").is_none()
        // Some compatible providers report an error inside the first choice
        // despite HTTP 200. A null/absent optional error is not a failure.
        && body.pointer("/choices/0/error").is_none_or(serde_json::Value::is_null)
        && body.pointer("/choices/0/finish_reason").and_then(|v| v.as_str())
            .is_none_or(|reason| !reason.eq_ignore_ascii_case("error"))
        && body.pointer("/choices/0/message/role").and_then(|v| v.as_str()) == Some("assistant")
        && body.pointer("/choices/0/message/content").and_then(|v| v.as_str())
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("OK"))
}

/// POST /admin/providers/{name}/keys/{key_id}/validate — Validate one key with a real chat request.
pub async fn admin_provider_key_validate(
    State(state): State<AppState>,
    Path((provider_name, key_id)): Path<(String, String)>,
) -> Json<serde_json::Value> {
    let provider = match state.providers.get(&provider_name) {
        Some(p) => p,
        None => {
            return Json(json!({
                "success": false,
                "provider": provider_name,
                "key_id": key_id,
                "error": format!("Provider '{}' not found", provider_name),
            }));
        }
    };

    let api_key = match state.keyhub.key_by_id(&provider_name, &key_id) {
        Ok(key) => key,
        Err(error) => {
            return Json(json!({
                "success": false,
                "provider": provider_name,
                "key_id": key_id,
                "error": error.to_string(),
            }));
        }
    };

    let timeout_dur = std::time::Duration::from_secs(
        state
            .config.load()
            .providers
            .get(&provider_name)
            .map(|pc| pc.timeout_seconds)
            .unwrap_or(30)
            .clamp(5, 60),
    );
    let candidates =
        admin_test_model_candidates(&state, &provider_name, Some(&api_key), Some(&key_id));
    let validation_request_id = format!(
        "admin-validate-{}-{}-{}",
        provider_name,
        key_id,
        chrono::Utc::now().timestamp_millis()
    );
    let mut skipped_models = Vec::new();
    for (attempt_index, test_model) in candidates.iter().enumerate() {
        // The probe dispatches directly to this provider and Key, not through
        // normal admission or a cached model-list response.
        let aggregate_probe = state.keyhub.begin_aggregate_recovery_validation(&provider_name, &api_key);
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
                    .report_success(&provider_name, &api_key, None, None);
                if let Some(probe) = aggregate_probe {
                    if validates_aggregate_recovery(response.status, &response.body, test_model) {
                        state.keyhub.finish_aggregate_recovery_validation(&provider_name, &api_key, probe);
                    }
                }

                let _ = state.sse_tx.send(
                    json!({
                        "type": "key_validate",
                        "data": {
                            "provider": &provider_name,
                            "key_id": &key_id,
                            "success": true,
                            "latency_ms": latency,
                            "model": test_model,
                        },
                        "timestamp": chrono::Utc::now().timestamp(),
                    })
                    .to_string(),
                );

                let (model, content_preview) =
                    response_model_and_preview(&response.body, test_model);
                return Json(json!({
                    "success": true,
                    "provider": provider_name,
                    "key_id": key_id,
                    "model": model,
                    "attempted_models": candidates,
                    "skipped_models": skipped_models,
                    "latency_ms": latency,
                    "status": response.status,
                    "response_preview": content_preview,
                }));
            }
            Err(error) if is_validation_model_mismatch(&error) => {
                record_admin_validation_attempt(
                    &state.model_meta,
                    &validation_request_id,
                    (attempt_index + 1) as i64,
                    &provider_name,
                    test_model,
                    &api_key,
                    Err(&error),
                    attempt_index + 1 < candidates.len(),
                );
                skipped_models.push(json!({
                    "model": test_model,
                    "http_status": error.http_status(),
                    "error": error.to_string(),
                }));
                continue;
            }
            Err(error) => {
                record_admin_validation_attempt(
                    &state.model_meta,
                    &validation_request_id,
                    (attempt_index + 1) as i64,
                    &provider_name,
                    test_model,
                    &api_key,
                    Err(&error),
                    false,
                );
                let status = error.http_status();
                let key_state_updated = validation_error_should_update_key_state(&error);
                if validation_error_should_update_key_state(&error) {
                    state
                        .keyhub
                        .report_gateway_error(&provider_name, &api_key, &error);
                }
                return Json(json!({
                    "success": false,
                    "provider": provider_name,
                    "key_id": key_id,
                    "model": test_model,
                    "attempted_models": candidates,
                    "skipped_models": skipped_models,
                    "error": error.to_string(),
                    "http_status": status,
                    "validation_status": validation_failure_status(&error),
                    "key_state_updated": key_state_updated,
                }));
            }
        }
    }

    if let Some(last) = skipped_models.last() {
        Json(json!({
            "success": false,
            "provider": provider_name,
            "key_id": key_id,
            "attempted_models": candidates,
            "skipped_models": skipped_models,
            "error": last.get("error").cloned().unwrap_or_else(|| json!("No validation model succeeded")),
            "http_status": last.get("http_status").cloned().unwrap_or_else(|| json!(400)),
        }))
    } else {
        let error = crate::error::GatewayError::InvalidRequest(
            "No enabled validation models available".into(),
        );
        state
            .keyhub
            .report_gateway_error(&provider_name, &api_key, &error);
        Json(json!({
            "success": false,
            "provider": provider_name,
            "key_id": key_id,
            "error": error.to_string(),
            "http_status": error.http_status(),
        }))
    }
}

#[cfg(test)]
mod aggregate_recovery_validation_tests {
    use super::*;

    #[test]
    fn exact_real_visible_probe_reply_is_required_for_early_recovery() {
        let ok = json!({"model":"eligible","choices":[{"message":{"role":"assistant","content":"OK"}}]});
        assert!(validates_aggregate_recovery(200, &ok, "eligible"));
        assert!(!validates_aggregate_recovery(204, &ok, "eligible"));
        assert!(!validates_aggregate_recovery(200, &ok, "other"));
        assert!(!validates_aggregate_recovery(200, &json!({"model":"eligible","choices":[]}), "eligible"));
        let mut invalid = ok.clone();
        invalid["choices"][0]["message"]["content"] = json!("");
        assert!(!validates_aggregate_recovery(200, &invalid, "eligible"));
        let mut contradiction = ok.clone();
        contradiction["error"] = json!({"message":"failed"});
        assert!(!validates_aggregate_recovery(200, &contradiction, "eligible"));

        // Neither an explicit first-choice error nor an error finish reason
        // may be treated as recovery just because visible content says OK.
        let mut choice_error = ok.clone();
        choice_error["choices"][0]["error"] = json!({"code":502,"message":"upstream failed"});
        assert!(!validates_aggregate_recovery(200, &choice_error, "eligible"));
        let mut finish_error = ok.clone();
        finish_error["choices"][0]["finish_reason"] = json!("error");
        assert!(!validates_aggregate_recovery(200, &finish_error, "eligible"));

        // Providers need not emit these optional fields; null is also valid.
        let mut optional = ok;
        optional["choices"][0]["error"] = serde_json::Value::Null;
        assert!(validates_aggregate_recovery(200, &optional, "eligible"));
        optional["choices"][0]["finish_reason"] = serde_json::Value::Null;
        assert!(validates_aggregate_recovery(200, &optional, "eligible"));
        optional["choices"][0]["finish_reason"] = json!("stop");
        assert!(validates_aggregate_recovery(200, &optional, "eligible"));
    }
}
