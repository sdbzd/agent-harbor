//! The HTTP route table.
//!
//! Kept out of `main.rs` so the process entry point stays about wiring
//! (config → state → background tasks → serve) and the list of endpoints is
//! one readable table. Every route here is a handler re-exported from
//! [`super`], so adding a route is a one-line change in this file.

use axum::{
    Router,
    extract::{Request, State},
    http::StatusCode,
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post, put},
};
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;

use super::*;
use crate::AppState;

#[doc(hidden)]
pub mod owned_drain;
use std::sync::Arc;
use crate::config::Config;

/// Take a concurrency slot before running the handler.
///
/// The auth guard runs *before* this, so an unauthenticated caller cannot
/// occupy a slot.
async fn concurrency_guard(
    State((state, gate)): State<(AppState, Option<Arc<owned_drain::Gate>>)>,
    request: Request,
    next: Next,
) -> Response {
    // Keep management available even when long-running inference saturates the pool.
    if !request.uri().path().split('/').any(|segment| matches!(segment, "v1" | "v1beta")) {
        return next.run(request).await;
    }
    let permit = match state.request_semaphore.clone().try_acquire_owned() {
        Ok(permit) => permit,
        Err(_) => return (StatusCode::SERVICE_UNAVAILABLE, "Gateway busy").into_response(),
    };

    let lease = match gate {
        Some(gate) => match gate.enter(std::time::Instant::now()) {
            Some(lease) => Some(lease),
            None => return (StatusCode::SERVICE_UNAVAILABLE, "Gateway draining").into_response(),
        },
        None => None,
    };
    use futures::StreamExt;
    let response = match lease.clone() {
        Some(active) => DRAIN.scope(active, next.run(request)).await,
        None => next.run(request).await,
    };
    let (parts, body) = response.into_parts();
    let stream = async_stream::stream! {
        let _permit = permit;
        let _drain = lease;
        let mut body = body.into_data_stream();
        while let Some(chunk) = body.next().await {
            yield chunk;
        }
    };
    Response::from_parts(parts, axum::body::Body::from_stream(stream))
}

type RuntimeRead = std::sync::Arc<tokio::sync::OwnedRwLockReadGuard<()>>;

tokio::task_local! {
    static RUNTIME_READ: RuntimeRead;
    static DRAIN: Arc<owned_drain::Lease>;
}
pub(super) struct RuntimeRelayLease {
    _runtime: Option<RuntimeRead>,
    _drain: Option<Arc<owned_drain::Lease>>,
}

/// Detached inference relays keep the old runtime until they settle or cancel.
pub(super) fn runtime_relay_lease() -> RuntimeRelayLease {
    RuntimeRelayLease {
        _runtime: RUNTIME_READ.try_with(Arc::clone).ok(),
        _drain: DRAIN.try_with(Arc::clone).ok(),
    }
}

fn writes_runtime(request: &Request) -> bool {
    use axum::http::Method;
    let method = request.method();
    let path = request.extensions().get::<axum::extract::MatchedPath>()
        .map(|matched| matched.as_str()).unwrap_or_else(|| request.uri().path());
    // These exact endpoints change admission under independent locks, not
    // credentials or pool generations. Structural changes stay exclusive.
    if matches!((method, path),
        (&Method::POST, "/admin/providers/{name}/models/{model}/toggle")
        | (&Method::PUT, "/admin/providers/{name}/keys/{fingerprint}/disabled"))
    {
        return false;
    }
    matches!(*method, Method::POST | Method::PUT | Method::DELETE | Method::PATCH)
        && path.starts_with("/admin/")
        && !matches!(path, "/admin/save" | "/admin/providers/{name}/refresh"
            | "/admin/providers/{name}/test" | "/admin/providers/{name}/keys/{key_id}/validate")
}

async fn runtime_guard(State(state): State<AppState>, request: Request, next: Next) -> Response {
    if request.method() == axum::http::Method::OPTIONS
        || matches!(request.uri().path(), "/health/live" | "/console")
    {
        return next.run(request).await;
    }
    if writes_runtime(&request) {
        let _write = match state.config.runtime_write().await {
            Ok(guard) => guard,
            Err(message) => {
                return (StatusCode::SERVICE_UNAVAILABLE, axum::Json(serde_json::json!({
                    "success": false, "message": message,
                }))).into_response();
            }
        };
        return next.run(request).await;
    }
    let read = std::sync::Arc::new(state.config.runtime_read().await);
    RUNTIME_READ.scope(read, next.run(request)).await
}

/// Build the full application router.
///
/// Layers run outermost-last, so the auth guard executes before the
/// concurrency permit is taken: an unauthenticated caller cannot occupy a
/// request slot.
pub fn build(state: AppState, config: &Config) -> Router {
    build_with_owned_drain(state, config, None)
}

#[doc(hidden)]
pub fn build_with_owned_drain(state: AppState, config: &Config, gate: Option<Arc<owned_drain::Gate>>) -> Router {
    Router::new()
        // ── OpenAI-compatible inference ──────────────────────────────
        .route("/v1/chat/completions", post(chat_completions))
        .route("/v1/completions", post(completions))
        .route("/v1/responses", post(responses))
        .route("/v1/embeddings", post(embeddings))
        .route("/v1/models", get(list_models))
        // ── Anthropic Messages API (native protocol) ─────────────────
        .route("/anthropic/v1/messages", post(anthropic_messages))
        .route("/anthropic/v1/messages/count_tokens", post(super::anthropic::count_tokens))
        .route("/v1/messages", post(anthropic_messages))
        .route("/v1/messages/count_tokens", post(super::anthropic::count_tokens))
        .route("/v1beta/models", get(gemini::models))
        .route("/v1beta/models/{*operation}", get(gemini::get_model).post(gemini::generate))
        .route("/auto/v1beta/models", get(gemini::models))
        .route("/auto/v1beta/models/{*operation}", get(gemini::get_model).post(gemini::generate))
        .route("/agents/{agent}/v1beta/models", get(gemini::models))
        .route("/agents/{agent}/v1beta/models/{*operation}", get(gemini::get_model).post(gemini::generate))
        .route("/provider-groups/{group}/v1beta/models", get(gemini::models))
        .route("/provider-groups/{group}/v1beta/models/{*operation}", get(gemini::get_model).post(gemini::generate))
        .route("/{provider}/v1beta/models", get(gemini::models))
        .route("/{provider}/v1beta/models/{*operation}", get(gemini::get_model).post(gemini::generate))
        .route("/auto/v1/responses", post(responses))
        .route("/auto/v1/messages", post(anthropic_messages))
        .route("/auto/v1/messages/count_tokens", post(super::anthropic::count_tokens))
        .route("/agents/{agent}/v1/responses", post(responses))
        .route("/agents/{agent}/v1/messages", post(anthropic_messages))
        .route("/agents/{agent}/v1/messages/count_tokens", post(super::anthropic::count_tokens))
        .route("/provider-groups/{group}/v1/responses", post(responses))
        .route("/provider-groups/{group}/v1/messages", post(anthropic_messages))
        .route("/provider-groups/{group}/v1/messages/count_tokens", post(super::anthropic::count_tokens))
        .route("/{provider}/v1/responses", post(responses))
        .route("/{provider}/v1/messages", post(anthropic_messages))
        .route("/{provider}/v1/messages/count_tokens", post(super::anthropic::count_tokens))
        // ── Adaptive routing namespaces ──────────────────────────────
        .route("/auto/v1/chat/completions", post(adaptive_chat_completions))
        .route("/auto/v1/models", get(adaptive_models))
        .route(
            "/agents/{agent}/v1/chat/completions",
            post(adaptive_agent_chat_completions),
        )
        .route("/agents/{agent}/v1/models", get(adaptive_agent_models))
        .route(
            "/provider-groups/{group}/v1/chat/completions",
            post(adaptive_provider_group_chat_completions),
        )
        .route(
            "/provider-groups/{group}/v1/models",
            get(adaptive_provider_group_models),
        )
        .route(
            "/{provider}/v1/chat/completions",
            post(adaptive_provider_chat_completions),
        )
        .route("/{provider}/v1/models", get(adaptive_provider_models))
        // ── Health / metrics ─────────────────────────────────────────
        .route("/health", get(health))
        .route("/health/live", get(|| async { axum::Json(serde_json::json!({"status": "ok"})) }))
        .route("/status", get(status))
        .route("/metrics", get(metrics))
        .route("/metrics/prometheus", get(metrics_prometheus))
        .route("/providers", get(providers))
        // ── Admin dashboard ──────────────────────────────────────────
        .route("/console", get(super::admin_html::console_index))
        .route("/admin", get(admin_index))
        .route("/admin/usage", get(admin_usage_index))
        .route("/admin/usage/report", get(admin_usage_report))
        .route("/admin/drift", get(admin_drift_index))
        .route("/admin/config", get(admin_config_get))
        .route("/admin/status", get(admin_status))
        .route("/admin/radar/resources", get(crate::radar::resources))
        .route("/admin/events", get(admin_events))
        // 控制台日志页：进程内 tracing 环形缓冲（真实事件，非缓存文件）
        .route("/admin/logs", get(admin_logs))
        .route("/admin/live-flow", get(crate::live_flow::snapshot))
        .route("/admin/keys", get(admin_keys))
        .route(
            "/admin/provider-rules",
            get(crate::api::admin::providers::admin_provider_rules_get)
                .put(crate::api::admin::providers::admin_provider_rules_put),
        )
        .route("/admin/save", post(admin_save))
        // ── Providers ────────────────────────────────────────────────
        .route(
            "/admin/providers/{name}/refresh",
            post(admin_provider_refresh),
        )
        .route("/admin/providers/{name}/test", post(admin_provider_test))
        .route("/admin/providers/{name}/proxy", post(admin_provider_proxy))
        .route(
            "/admin/providers/{name}/keys",
            get(admin_provider_keys_list).post(admin_provider_key_add),
        )
        .route(
            "/admin/providers/{name}/keys/{key_id}",
            get(admin_provider_key_get)
                .put(admin_provider_key_update)
                .delete(admin_provider_key_delete),
        )
        .route(
            "/admin/providers/{name}/keys/{key_id}/restore",
            post(admin_provider_key_restore),
        )
        .route(
            "/admin/providers/{name}/keys/{key_id}/validate",
            post(admin_provider_key_validate),
        )
        .route(
            "/admin/providers/{name}/models",
            get(admin_provider_models_get),
        )
        .route(
            "/admin/providers/{name}/models/{model}/toggle",
            post(admin_provider_models_toggle),
        )
        // ⑲ 放行名单（provider_gates）——热生效+持久（state.json）
        // ㉑ key 状态与禁用
        .route(
            "/admin/providers/{name}/keys/status",
            get(admin_provider_keys_status),
        )
        .route(
            "/admin/providers/{name}/keys/{fingerprint}/disabled",
            put(admin_provider_key_disable),
        )
        .route(
            "/admin/routing/fallbacks",
            get(admin_routing_fallbacks_get).put(admin_routing_fallbacks_put),
        )
        .route(
            "/admin/routing/diagnostics/resolve",
            get(admin_routing_diagnostics_resolve),
        )
        .route("/admin/providers/gates", get(admin_provider_gates_get))
        .route("/admin/providers/gates", put(admin_provider_gates_put))
        .route("/admin/providers/{name}/gates", get(admin_provider_gate_get))
        .route("/admin/providers/{name}/gates", put(admin_provider_gate_put))
        // ── Models ───────────────────────────────────────────────────
        .route("/admin/models/families", get(admin_model_families))
        .route("/admin/models/available", get(admin_available_models))
        .route("/admin/models/allowlist", get(admin_model_allowlist))
        .route(
            "/admin/models/allowlist/add",
            post(admin_model_allowlist_add),
        )
        .route(
            "/admin/models/allowlist/remove",
            post(admin_model_allowlist_remove),
        )
        // ── Metadata ─────────────────────────────────────────────────
        .route("/admin/metadata", get(admin_metadata_stats))
        .route("/admin/metadata/models", get(admin_metadata_models))
        .route("/admin/metadata/attempts", get(admin_metadata_attempts))
        // 控制台「请求轨迹」页数据面(㉕)
        .route("/admin/metadata/attempts/recent", get(admin_metadata_request_traces))
        .route(
            "/admin/metadata/request-traces/by-observation/{id}",
            get(crate::api::admin::metadata::admin_metadata_observed_request_trace),
        )
        .route(
            "/admin/metadata/attempts/analyze",
            get(admin_metadata_attempts_analyze),
        )
        .route(
            "/admin/metadata/deployments",
            get(admin_metadata_deployments),
        )
        .route("/admin/metadata/usage", get(admin_metadata_usage))
        .route(
            "/admin/metadata/usage/daily",
            get(admin_metadata_usage_daily),
        )
        .route(
            "/admin/metadata/usage/hourly",
            get(admin_metadata_usage_hourly),
        )
        .route(
            "/admin/metadata/usage/lifetime",
            get(admin_metadata_usage_lifetime),
        )
        .route("/admin/metadata/tasks", get(admin_metadata_tasks))
        .route(
            "/admin/metadata/capabilities",
            get(admin_metadata_capabilities),
        )
        .route("/admin/metadata/errors", get(admin_metadata_errors))
        .route("/admin/metadata/sync", get(admin_metadata_sync_status))
        // ── Routing ──────────────────────────────────────────────────
        .route(
            "/admin/routing/adaptive",
            get(admin_adaptive_routing_diagnostics),
        )
        .route("/admin/routing/groups", get(admin_adaptive_routing_groups))
        .route("/admin/routing/routes", get(admin_adaptive_routing_routes))
        .route("/admin/routing/learning", get(admin_route_learning))
        // ⑬ 策略可视化/调整（控制台「策略」页数据面）
        .route(
            "/admin/routing/strategy",
            get(admin_routing_strategy_get).put(admin_routing_strategy_put),
        )
        .route("/admin/routing-groups", get(admin_routing_groups_list))
        .route(
            "/admin/routing/chains",
            get(admin_routing_chains_get).put(admin_routing_chains_put),
        )
        .route(
            "/admin/routing-groups/{name}",
            post(admin_routing_groups_upsert).delete(admin_routing_groups_delete),
        )
        // ── Circuit breakers ─────────────────────────────────────────
        .route("/admin/circuit-breakers", get(admin_circuit_breakers))
        .route(
            "/admin/circuit-breakers/reset-all",
            post(admin_circuit_breakers_reset_all),
        )
        .route(
            "/admin/circuit-breakers/{key}/reset",
            post(admin_circuit_breaker_reset),
        )
        .route(
            "/admin/circuit-breakers/{key}/force-open",
            post(admin_circuit_breaker_force_open),
        )
        // ── Hot reload ───────────────────────────────────────────────
        .route("/admin/hot-reload", get(admin_hot_reload_status))
        .route("/admin/hot-reload/reload", post(admin_hot_reload_reload))
        // ── Layers ───────────────────────────────────────────────────
        .layer(build_cors_layer(config))
        .layer(tower_http::limit::RequestBodyLimitLayer::new(
            config.server.max_request_body_bytes,
        ))
        .layer(middleware::from_fn_with_state(
            (state.clone(), gate),
            concurrency_guard,
        ))
        // Verify authorization again inside the runtime lease if a credential changed
        // while this already authenticated request waited for the lease.
        .layer(middleware::from_fn_with_state(state.clone(), require_auth))
        .layer(middleware::from_fn_with_state(state.clone(), runtime_guard))
        .layer(middleware::from_fn_with_state(state.clone(), require_auth))
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

fn build_cors_layer(config: &Config) -> CorsLayer {
    use tower_http::cors::{AllowHeaders, AllowMethods, AllowOrigin, Any};

    let all_wildcard = config.cors.allowed_origins.iter().any(|o| o == "*");
    let layer = CorsLayer::new()
        .allow_methods(AllowMethods::list(parse_cors_methods(
            &config.cors.allowed_methods,
        )))
        .allow_headers(AllowHeaders::list(parse_cors_headers(
            &config.cors.allowed_headers,
        )));

    if all_wildcard {
        layer.allow_origin(Any)
    } else {
        let origins = config.cors.allowed_origins.iter().filter_map(|origin| {
            origin
                .parse()
                .map_err(|error| {
                    tracing::warn!(origin, %error, "Ignoring invalid CORS origin");
                })
                .ok()
        });
        layer.allow_origin(AllowOrigin::list(origins))
    }
}

fn parse_cors_methods(values: &[String]) -> Vec<axum::http::Method> {
    values
        .iter()
        .filter_map(|value| {
            axum::http::Method::from_bytes(value.as_bytes())
                .map_err(|error| {
                    tracing::warn!(method = value, %error, "Ignoring invalid CORS method");
                })
                .ok()
        })
        .collect()
}

fn parse_cors_headers(values: &[String]) -> Vec<axum::http::HeaderName> {
    values
        .iter()
        .filter_map(|value| {
            axum::http::HeaderName::from_bytes(value.as_bytes())
                .map_err(|error| {
                    tracing::warn!(header = value, %error, "Ignoring invalid CORS header");
                })
                .ok()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::{parse_cors_headers, parse_cors_methods};
    use axum::http::{Method, header};

    #[test]
    fn cors_methods_follow_configuration_and_ignore_invalid_values() {
        let methods = parse_cors_methods(&["GET".into(), "POST".into(), "not a method".into()]);

        assert_eq!(methods, vec![Method::GET, Method::POST]);
    }

    #[test]
    fn cors_headers_follow_configuration_and_ignore_invalid_values() {
        let headers = parse_cors_headers(&[
            "Authorization".into(),
            "Content-Type".into(),
            "bad header".into(),
        ]);

        assert_eq!(headers, vec![header::AUTHORIZATION, header::CONTENT_TYPE]);
    }
}
