use axum::extract::State;
use axum::response::Json;
use axum::response::sse::{Event, Sse};
use futures::stream::Stream;
use serde_json::json;
use tokio_stream::StreamExt;
use tokio_stream::wrappers::BroadcastStream;
use crate::AppState;
use crate::models::KeyStatus;


/// GET /admin/config — Return masked configuration.

pub async fn admin_config_get(State(state): State<AppState>) -> Json<serde_json::Value> {
    let config = state.config.load();
    let mut providers = serde_json::Map::new();

    for (name, pc) in &config.providers {
        let masked_keys: Vec<serde_json::Value> = pc
            .keys
            .iter()
            .map(|k| json!(crate::keyhub::mask_key(k.value())))
            .collect();

        providers.insert(
            name.clone(),
            json!({
                "type": format!("{:?}", pc.provider_type),
                "enabled": pc.enabled,
                "base_url": pc.base_url,
                "proxy_url": pc.proxy_url.as_deref().and_then(|v| url::Url::parse(v).ok()).and_then(|mut u| { let _ = u.set_username(""); let _ = u.set_password(None); u.set_query(None); u.set_fragment(None); Some(u.to_string()) }),
                "keys": masked_keys,
                "keys_count": pc.keys.len(),
                "health_check_model": pc.health_check_model,
                "timeout_seconds": pc.timeout_seconds,
                "priority": pc.priority,
            }),
        );
    }

    Json(json!({
        "server": {
            "host": config.server.host,
            "port": config.server.port,
            "log_level": config.server.log_level,
            "request_timeout": config.server.request_timeout,
            "sse_keepalive": config.server.sse_keepalive,
            "max_request_body_bytes": config.server.max_request_body_bytes,
            "max_concurrent_requests": config.server.max_concurrent_requests,
        },
        "routing": {
            "strategy": format!("{:?}", config.routing.strategy),
            "fail_threshold": config.routing.fail_threshold,
            "cooldown_seconds": config.routing.cooldown_seconds,
            "auto_discover": config.routing.auto_discover,
        },
        "fallback": config.fallback,
        "agents": config.agents,
        "models": config.models,
        "providers": providers,
        "watcher": {
            "enabled": config.watcher.enabled,
            "interval_seconds": config.watcher.interval_seconds,
            "check_timeout_seconds": config.watcher.check_timeout_seconds,
        },
        "adaptive_routing": config.adaptive_routing,
    }))
}

/// GET /admin/status — Full gateway status with per-key rate data.
#[derive(Debug, serde::Deserialize)]
pub struct AdminStatusQuery {
    // Preserve the complete response for existing web and API clients.
    #[serde(default = "default_include_key_waste")]
    include_key_waste: bool,
}

fn default_include_key_waste() -> bool { true }

pub async fn admin_status(
    State(state): State<AppState>,
    axum::extract::Query(query): axum::extract::Query<AdminStatusQuery>,
) -> Json<serde_json::Value> {
    let status_started = std::time::Instant::now();
    let health_states = state.health_registry.snapshot();
    let uptime = state.start_time.elapsed().as_secs();
    let total_requests = state
        .request_counter
        .load(std::sync::atomic::Ordering::Relaxed);
    let total_errors = state
        .error_counter
        .load(std::sync::atomic::Ordering::Relaxed);

    // Build a lookup: provider_name -> key snapshots (real-time from keyhub)
    // ⑰ 用户裁定 2026-11-02：未使用的模型不进 state.json——keys 里的 models 是
    // 运行时目录发现的动态缓存，不属于持久态；写盘时清空，冷启动由发现任务重建。
    let key_snapshots: std::collections::HashMap<String, Vec<crate::models::KeyState>> = state
        .keyhub
        .snapshot()
        .into_iter()
        .map(|(name, keys)| {
            (
                name.clone(),
                keys.into_iter()
                    .map(|mut k| {
                        k.models = Vec::new();
                        k
                    })
                    .collect(),
            )
        })
        .collect();

    // Build real-time available key count from keyhub snapshot
    let now_secs = chrono::Utc::now().timestamp() as u64;
    let real_available: std::collections::HashMap<String, usize> = key_snapshots
        .iter()
        .map(|(name, keys)| {
            let avail = keys
                .iter()
                .filter(|k| k.status == KeyStatus::Available && !k.is_rate_limited(now_secs))
                .count();
            (name.clone(), avail)
        })
        .collect();

    let mut providers_detail = Vec::new();
    let mut healthy = 0usize;
    let mut degraded = 0usize;
    let mut exhausted = 0usize;
    let mut unhealthy = 0usize;
    let mut unknown = 0usize;

    let live_config = state.config.load();
    for hs in &health_states {
        let config = live_config.providers.get(&hs.provider);
        let keys_for_provider = key_snapshots.get(&hs.provider).cloned().unwrap_or_default();
        let real_available_keys = real_available.get(&hs.provider).copied().unwrap_or(0);
        let total_keys = hs.total_keys;

        // Compute live status: health_registry knows about provider reachability,
        // keyhub knows about real-time key availability.
        let computed_status = match hs.status.as_str() {
            "unknown" => {
                unknown += 1;
                "unknown"
            }
            "unhealthy" => {
                unhealthy += 1;
                "unhealthy"
            }
            "disabled" => {
                unhealthy += 1;
                "disabled"
            }
            _ if real_available_keys == 0 && total_keys > 0 => {
                exhausted += 1;
                "exhausted"
            }
            _ if real_available_keys > 0 && real_available_keys < total_keys => {
                degraded += 1;
                "degraded"
            }
            _ if real_available_keys > 0 => {
                healthy += 1;
                "healthy"
            }
            _ => {
                healthy += 1;
                &hs.status
            }
        };

        providers_detail.push(json!({
            "name": hs.provider,
            "status": hs.status,
            "computed_status": computed_status,
            "latency_ms": hs.latency_ms,
            "success_count": hs.success_count,
            "fail_count": hs.fail_count,
            "models_count": hs.models_count,
            "available_keys": real_available_keys,
            "total_keys": total_keys,
            "last_check_at": hs.last_check_at,
            "type": config.map(|c| format!("{:?}", c.provider_type)).unwrap_or_default(),
            "base_url": config.map(|c| &c.base_url),
            "proxy_url": config.and_then(|c| c.proxy_url.as_deref()),
            "priority": config.map(|c| c.priority).unwrap_or(0),
            "last_error": if hs.last_error.is_empty() { serde_json::Value::Null } else { json!(hs.last_error) },
            "keys": keys_for_provider.into_iter().map(admin_key_status_json).collect::<Vec<_>>(),
        }));
    }

    // Console's frequent snapshot does not consume the seven-day SQL aggregate.
    // Keep it available to existing clients, but never run the SQL on an async worker.
    let waste = if query.include_key_waste {
        let state_for_stats = state.clone();
        tokio::task::spawn_blocking(move || crate::api::admin::key_waste_stats_7d(&state_for_stats.model_meta))
            .await.unwrap_or_else(|_| json!({}))
    } else {
        serde_json::Value::Null
    };
    let elapsed_ms = status_started.elapsed().as_millis() as u64;
    if elapsed_ms >= 1000 {
        tracing::warn!(elapsed_ms, include_key_waste = query.include_key_waste, "Slow admin status snapshot");
    }
    Json(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "uptime_seconds": uptime,
        "total_requests": total_requests,
        "total_errors": total_errors,
        "providers": providers_detail,
        // F6（11-14 复盘）：key 级 7 天内容废率——把"假健康"暴露给管理员
        // （11-14: 0bc8a 废 217 次 fail_count=0，面板曾显示全部 available）
        "key_waste_stats_7d": waste,
        "key_waste_stats_included": query.include_key_waste,
        "status_build_ms": elapsed_ms,
        "telemetry": state.model_meta.as_ref().map(|meta| meta.telemetry_status_json()),
        "fallback_chain": state.config.load().fallback,
        "healthy_count": healthy + degraded,
        "degraded_count": degraded,
        "unhealthy_count": unhealthy + exhausted,
        "unknown_count": unknown,
        "exhausted_count": exhausted,
        "total_providers": health_states.len(),
        "routing_strategy": format!("{:?}", state.config.load().routing.strategy),
        "context_compression": {
            "enabled": state.config.load().context_compression.enabled,
            "metrics": crate::context_compression::metrics_snapshot(),
        },
    }))
}


/// Write the current state — key metadata, enabled/disabled models, routing
/// evidence and circuit breakers — to the state file.
///
/// Shared by `/admin/save` and by the model toggle. The enabled/disabled set is
/// operator *intent*, so it has to survive a restart on its own; requiring a
/// separate save click meant a restart silently reverted it.
pub fn persist_state(state: &AppState) -> Result<(), String> {
    static SNAPSHOT_LOCK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());
    let _snapshot_lock = SNAPSHOT_LOCK.lock();
    let keyhub_snapshot = state.keyhub.snapshot();

    let mut persisted = crate::state::PersistedState::new();
    for (provider, keys) in keyhub_snapshot {
        // ⑰ 用户裁定 2026-11-02：未使用的模型不进 state.json——keys 里的 models
        // 是运行时目录发现的动态缓存，不属于持久态；写盘清空，冷启动由发现任务重建。
        let keys = keys
            .into_iter()
            .map(|mut k| {
                k.models = Vec::new();
                k
            })
            .collect();
        persisted
            .providers
            .insert(provider, crate::state::ProviderKeyState { keys });
    }

    // Collect disabled models
    {
        let dm = state.disabled_models.read();
        persisted.disabled_models = dm
            .iter()
            .map(|(provider, models)| (provider.clone(), models.iter().cloned().collect()))
            .collect();
    }

    // ⑰修订（默认允许语义）：空 gates=全部渠道回默认允许=合法态，无固化风险，
    // 防固化护栏删除；透传保持直拷。
    persisted.provider_gates = state.provider_gates.read().clone();
    // ㉑ key 禁用集持久（provider → 指纹列表）
    persisted.disabled_keys = state
        .config
        .load()
        .providers
        .iter()
        .map(|(n, p)| (n.clone(), p.disabled_keys.clone()))
        .filter(|(_, v)| !v.is_empty())
        .collect();

    persisted.model_fallbacks = state.model_fallbacks.read().clone();
    persisted.route_learning = state.route_learning.snapshot();

    // Sync circuit breaker states so manual saves persist them too.
    persisted.circuit_breakers = state.circuit_breaker_registry.persistence_snapshot();

    // UI 策略覆盖（routing）与统一启用闸：从内存缓存透传——本函数从零重建
    // PersistedState，不透传会把刚写入的覆盖抹掉（2026-10-30 PUT 落盘丢失根因）。
    {
        let guard = state.state.read();
        // 空启用集防固化护栏：内存空但盘上非空 = 数据事故而非用户意图
        // （空集语义是 fail-open「未配置=不设限」，一旦固化会把全目录放行）。
        // 此时保留盘上值并告警；用户真要清空走显式禁用路径。
        if guard.enabled_models.is_empty() && !persisted.enabled_models.is_empty() {
            tracing::warn!(
                kept = persisted.enabled_models.len(),
                "In-memory enabled_models is empty while disk has entries; keeping disk values to avoid wiping the gate"
            );
        } else {
            persisted.enabled_models = guard.enabled_models.clone();
        }
        persisted.routing = guard.routing.clone();
        persisted.fallback_chains = guard.fallback_chains.clone();
    }

    // Update the in-memory cached state too
    {
        let mut guard = state.state.write();
        *guard = persisted.clone();
    }

    persisted
        .save(&state.config.load().state.state_file)
        .map_err(|e| e.to_string())
}

/// POST /admin/save — Persist current state, including routing evidence, to state.json.
pub async fn admin_save(State(state): State<AppState>) -> Json<serde_json::Value> {
    let snapshot = state.clone();
    let runtime = super::super::routes::runtime_relay_lease();
    let result = tokio::task::spawn_blocking(move || {
        let _runtime = runtime;
        persist_state(&snapshot)
    }).await.map_err(|e| e.to_string()).and_then(|result| result);
    match result {
        Ok(_) => {
            tracing::info!("State saved to {}", state.config.load().state.state_file);
            Json(json!({ "success": true, "message": "State saved" }))
        }
        Err(e) => {
            tracing::warn!(error = %e, "Failed to save state");
            Json(json!({ "success": false, "message": format!("Save failed: {}", e) }))
        }
    }
}

/// GET /admin/keys — Detailed per-key rate and quota information.
pub async fn admin_keys(State(state): State<AppState>) -> Json<serde_json::Value> {
    let snapshot = state.keyhub.snapshot();
    let mut providers = serde_json::Map::new();
    for (provider_name, keys) in snapshot {
        let key_list: Vec<serde_json::Value> = keys
            .into_iter()
            .map(|k| {
                let now_secs = chrono::Utc::now().timestamp() as u64;
                let now_min = now_secs / 60;
                let now_day = (now_secs as i64).saturating_add(k.daily_reset_offset_secs).max(0) as u64 / 86400;
                let rpm_window_active = k.rpm_window_start == now_min;
                let rpd_window_active = k.rpd_window_start == now_day;
                let rpm_used = if rpm_window_active { k.rpm_count } else { 0 };
                let rpd_used = if rpd_window_active { k.rpd_count } else { 0 };
                let tpm_used = if rpm_window_active {
                    k.tpm_prompt_count.saturating_add(k.tpm_completion_count)
                } else {
                    0
                };
                let tpd_used = if rpd_window_active {
                    k.tpd_prompt_count.saturating_add(k.tpd_completion_count)
                } else {
                    0
                };

                let rpm_pct = k.rpm_limit.map(|lim| {
                    if lim > 0 {
                        (rpm_used as f64 / lim as f64) * 100.0
                    } else {
                        100.0
                    }
                });
                let rpd_pct = k.rpd_limit.map(|lim| {
                    if lim > 0 {
                        (rpd_used as f64 / lim as f64) * 100.0
                    } else {
                        100.0
                    }
                });
                let tpm_pct = k.tpm_limit.map(|lim| {
                    if lim > 0 {
                        (tpm_used as f64 / lim as f64) * 100.0
                    } else {
                        100.0
                    }
                });
                let tpd_pct = k.tpd_limit.map(|lim| {
                    if lim > 0 {
                        (tpd_used as f64 / lim as f64) * 100.0
                    } else {
                        100.0
                    }
                });

                json!({
                    "key_id": k.key_id,
                    "key": k.masked_key(),
                    "tier": k.tier,
                    "status": k.status,
                    "success_count": k.success_count,
                    "fail_count": k.fail_count,
                    "total_fail_count": k.total_fail_count,
                    "last_success_at": k.last_success_at,
                    "last_error_at": k.last_error_at,
                    "success_since_last_error": match (k.last_success_at, k.last_error_at) {
                        (Some(success), Some(error)) => success > error,
                        (Some(_), None) => true,
                        _ => false,
                    },
                    "last_error_status": k.last_error_status,
                    "status_updated_at": k.status_updated_at,
                    "last_recovered_at": k.last_recovered_at,
                    "availability_reason": k.availability_reason,
                    "availability_model": k.availability_model,
                    "next_probe_at": k.next_probe_at,
                    "cooldown_until": k.cooldown_until,
                    "cooldown_source": k.cooldown_source,
                    "cooldown_remaining_seconds": k.cooldown_until.map(|until| until.saturating_sub(now_secs)),
                    "observed_at": now_secs,
                    "in_flight": k.in_flight.load(std::sync::atomic::Ordering::Relaxed),
                    "pending_estimated_tokens": state.keyhub.pending_tokens_for_key_id(&provider_name, &k.key_id),
                    "models": k.models,
                    "rate_limits": {
                        "rpm": { "configured_limit": k.quota_constraints.rpm.configured, "official_limit": k.quota_constraints.rpm.official, "header_limit": k.quota_constraints.rpm.response_header, "limit": k.rpm_limit, "used": rpm_used, "percent": rpm_pct, "source": k.rpm_limit_source.clone() },
                        "rpd": { "configured_limit": k.quota_constraints.rpd.configured, "official_limit": k.quota_constraints.rpd.official, "header_limit": k.quota_constraints.rpd.response_header, "limit": k.rpd_limit, "used": rpd_used, "percent": rpd_pct, "source": k.rpd_limit_source.clone() },
                        "tpm": { "recovered_uncertain_tokens": if rpm_window_active { k.recovered_tpm_hold } else { 0 }, "configured_limit": k.quota_constraints.tpm.configured, "official_limit": k.quota_constraints.tpm.official, "header_limit": k.quota_constraints.tpm.response_header, "limit": k.tpm_limit, "used": tpm_used, "percent": tpm_pct, "source": k.tpm_limit_source.clone() },
                        "tpd": { "recovered_uncertain_tokens": if rpd_window_active { k.recovered_tpd_hold } else { 0 }, "configured_limit": k.quota_constraints.tpd.configured, "official_limit": k.quota_constraints.tpd.official, "header_limit": k.quota_constraints.tpd.response_header, "limit": k.tpd_limit, "used": tpd_used, "percent": tpd_pct, "source": k.tpd_limit_source.clone() },
                    },
                    "rate_usage": key_rate_usage_json(&k),
                })
            })
            .collect();
        providers.insert(provider_name, json!(key_list));
    }

    Json(json!({
        "providers": providers,
        "rtk_enabled": state.config.load().context_compression.enabled,
        "rtk_totals": state.model_meta.as_ref().and_then(|meta| meta.rtk_totals_json().ok()),
    }))
}

/// GET /admin/providers/{name}/keys — one provider's keys, in the same shape as `/admin/keys`.
///
/// The path is also used for adding a key (POST), but GET was never registered on it, so
/// the natural "show me this provider's keys" request answered `405 Method Not Allowed`
/// with an empty body — which reads like a broken endpoint rather than a missing method.
pub async fn admin_provider_keys_list(
    State(state): State<AppState>,
    axum::extract::Path(provider_name): axum::extract::Path<String>,
) -> Result<Json<serde_json::Value>, crate::error::GatewayError> {
    // Reuse the canonical per-key shape instead of building a second one that could drift.
    let all = admin_keys(State(state)).await.0;
    let keys = all
        .get("providers")
        .and_then(|providers| providers.get(&provider_name))
        .cloned()
        .ok_or_else(|| crate::error::GatewayError::ProviderNotFound(provider_name.clone()))?;
    Ok(Json(json!({
        "provider": provider_name,
        "keys": keys,
    })))
}

pub(crate) fn key_rate_usage_json(k: &crate::models::KeyState) -> serde_json::Value {
    let now_secs = chrono::Utc::now().timestamp() as u64;
    let now_min = now_secs / 60;
    let now_day = (now_secs as i64).saturating_add(k.daily_reset_offset_secs).max(0) as u64 / 86400;
    let blocked_by_status = matches!(
        k.status,
        crate::models::KeyStatus::RateLimited | crate::models::KeyStatus::Cooldown
    );
    let rpm_used = if k.rpm_window_start == now_min {
        k.rpm_count
    } else {
        0
    };
    let rpd_used = if k.rpd_window_start == now_day {
        k.rpd_count
    } else {
        0
    };
    let tpm_used = if k.rpm_window_start == now_min {
        k.tpm_prompt_count.saturating_add(k.tpm_completion_count)
    } else {
        0
    };
    let tpd_used = if k.rpd_window_start == now_day {
        k.tpd_prompt_count.saturating_add(k.tpd_completion_count)
    } else {
        0
    };

    let axes = [
        ("rpm", k.rpm_limit, rpm_used, k.rpm_window_start == now_min),
        ("rpd", k.rpd_limit, rpd_used, k.rpd_window_start == now_day),
        ("tpm", k.tpm_limit, tpm_used, k.rpm_window_start == now_min),
        ("tpd", k.tpd_limit, tpd_used, k.rpd_window_start == now_day),
    ];
    let mut axis_json = serde_json::Map::new();
    let mut max_percent = 0.0_f64;
    let mut constrained = false;
    let mut exhausted = false;

    for (name, limit, used, window_active) in axes {
        let hold = if window_active { match name {
            "tpm" => k.recovered_tpm_hold,
            "tpd" => k.recovered_tpd_hold,
            _ => 0,
        }} else { 0 };
        let accounted = used.saturating_add(hold);
        let remaining = limit.map(|limit| limit.saturating_sub(accounted));
        let percent = limit.map(|limit| {
            if limit == 0 {
                100.0
            } else {
                ((accounted as f64 / limit as f64) * 100.0).min(100.0)
            }
        });
        if let Some(percent) = percent {
            constrained = true;
            max_percent = max_percent.max(percent);
        }
        let axis_exhausted = limit.is_some_and(|limit| accounted >= limit);
        exhausted = exhausted || axis_exhausted;
        axis_json.insert(
            name.to_string(),
            json!({
                "limit": limit,
                "used": used,
                "remaining": remaining,
                "recovered_uncertain_tokens": if window_active { match name {
                    "tpm" => k.recovered_tpm_hold,
                    "tpd" => k.recovered_tpd_hold,
                    _ => 0,
                }} else { 0 },
                "constraint_evidence": match name {
                    "rpm" => Some(&k.quota_constraints.rpm),
                    "rpd" => Some(&k.quota_constraints.rpd),
                    "tpm" => Some(&k.quota_constraints.tpm),
                    "tpd" => Some(&k.quota_constraints.tpd),
                    _ => None,
                },
                "limit_source": match name {
                    "rpm" => k.rpm_limit_source.as_deref(),
                    "rpd" => k.rpd_limit_source.as_deref(),
                    "tpm" => k.tpm_limit_source.as_deref(),
                    "tpd" => k.tpd_limit_source.as_deref(),
                    _ => None,
                },
                "remaining_source": "gateway_calculated",
                "usage_source": "gateway_tracked",
                "percent": percent,
                "window_active": window_active,
                "exhausted": axis_exhausted,
            }),
        );
    }

    let display_percent = if constrained {
        Some(max_percent)
    } else {
        None
    };
    let exhausted_for_display = exhausted || blocked_by_status;

    json!({
        "axes": axis_json,
        "constrained": constrained,
        "exhausted": exhausted_for_display,
        "counter_exhausted": exhausted,
        "blocked_by_status": blocked_by_status,
        "display_percent": display_percent,
        "max_percent": if constrained { Some(max_percent) } else { None },
        "headroom_percent": if constrained {
            Some((100.0 - max_percent).max(0.0))
        } else {
            None
        },
    })
}

fn admin_key_status_json(k: crate::models::KeyState) -> serde_json::Value {
    let key = k.masked_key();
    let tpm_total = k.tpm_prompt_count.saturating_add(k.tpm_completion_count);
    let tpd_total = k.tpd_prompt_count.saturating_add(k.tpd_completion_count);
    let rate_usage = key_rate_usage_json(&k);
    json!({
        "key_id": k.key_id,
        "key": key,
        "tier": k.tier,
        "status": k.status,
        "success_count": k.success_count,
        "fail_count": k.fail_count,
        "total_fail_count": k.total_fail_count,
        "last_success_at": k.last_success_at,
        "last_error_at": k.last_error_at,
        "last_error_status": k.last_error_status,
        "status_updated_at": k.status_updated_at,
        "last_recovered_at": k.last_recovered_at,
        "availability_reason": k.availability_reason,
        "availability_model": k.availability_model,
        "next_probe_at": k.next_probe_at,
        "rpm_limit": k.rpm_limit,
        "rpd_limit": k.rpd_limit,
        "rpm_limit_source": k.rpm_limit_source,
        "rpd_limit_source": k.rpd_limit_source,
        "tpm_limit": k.tpm_limit,
        "tpd_limit": k.tpd_limit,
        "rpm_count": k.rpm_count,
        "rpd_count": k.rpd_count,
        "tpm_total": tpm_total,
        "tpd_total": tpd_total,
        "rate_usage": rate_usage,
        "cooldown_until": k.cooldown_until,
        "models": k.models,
    })
}

/// GET /admin/events — SSE endpoint for real-time dashboard updates.
pub async fn admin_events(
    State(state): State<AppState>,
) -> Sse<impl Stream<Item = Result<Event, std::convert::Infallible>>> {
    let rx = state.sse_tx.subscribe();
    let stream = BroadcastStream::new(rx).filter_map(|result| {
        match result {
            Ok(msg) => Some(Ok(Event::default().data(msg))),
            Err(_) => None, // Lagged events: skip
        }
    });

    Sse::new(stream).keep_alive(
        axum::response::sse::KeepAlive::new()
            .interval(std::time::Duration::from_secs(15))
            .text("ping"),
    )
}

// ─── Model Metadata API endpoints ─────────────────────────────────────
