pub mod adaptive;
/// API handlers: OpenAI-compatible endpoints + admin/management endpoints.
///
/// Endpoints:
/// - GET  /v1/models              — List models (OpenAI-compatible)
/// - POST /v1/chat/completions    — Chat completion (OpenAI-compatible)
/// - GET  /health                 — Health check
/// - GET  /status                 — Gateway status
/// - GET  /metrics                — Detailed JSON metrics
/// - GET  /metrics/prometheus     — Prometheus text metrics
/// - GET  /providers              — Provider status list
/// - GET  /admin                  — Admin dashboard HTML
/// - GET  /admin/config           — Get configuration
/// - GET  /admin/status           — Full gateway status
/// - GET  /admin/routing/learning — Automatic-routing evidence
/// - POST /admin/providers/:name/refresh — Refresh provider
/// - POST /admin/providers/:name/test    — Test provider
/// - POST /admin/providers/:name/keys/:key_id/restore — Restore key
/// - GET  /admin/events           — SSE real-time events
pub mod admin;
pub mod admin_html;
pub mod chat;
pub mod compat;
pub mod anthropic;
mod protocol_stream;
mod protocol_route;
mod responses_codec;
pub mod gemini;
pub mod models;
pub mod routes;
pub mod mirror;
pub mod status;

// ─── Authentication guard ────────────────────────────────────────────
//
// One middleware covers every route family so no handler can be reached
// through a path that skipped the check. Anonymous access is limited to
// minimal liveness, plus loopback callers when the operator opts in.

use axum::extract::{ConnectInfo, Request, State};
use axum::http::{Method, StatusCode};
use axum::middleware::Next;
use axum::response::{IntoResponse, Response};
use std::net::SocketAddr;

/// Route families that require the management token.
const MANAGEMENT_PREFIXES: &[&str] = &["/admin", "/status", "/metrics", "/providers", "/health"];

/// Minimal liveness and a static console shell (no runtime data).
const ANONYMOUS_PATHS: &[&str] = &["/health/live", "/console"];

#[derive(Clone, Copy, PartialEq, Eq)]
enum Guard {
    /// Reachable without credentials.
    Anonymous,
    Management,
    Inference,
}

/// Which credential a path requires.
///
/// `/v1/*`, `/auto/*`, `/{provider}/v1/*` and **anything unrecognised** map to
/// the inference guard, so a route can never become anonymously reachable just
/// because it was not listed here.
fn guard_for_path(path: &str) -> Guard {
    if ANONYMOUS_PATHS.contains(&path) {
        return Guard::Anonymous;
    }
    if MANAGEMENT_PREFIXES
        .iter()
        .any(|prefix| path == *prefix || path.starts_with(prefix) && path.as_bytes().get(prefix.len()) == Some(&b'/'))
    {
        return Guard::Management;
    }
    Guard::Inference
}

/// Length-independent comparison so a wrong token cannot be recovered by timing.
fn tokens_match(expected: &str, supplied: &str) -> bool {
    let (expected, supplied) = (expected.as_bytes(), supplied.as_bytes());
    if expected.len() != supplied.len() {
        return false;
    }
    let mut diff = 0u8;
    for (left, right) in expected.iter().zip(supplied.iter()) {
        diff |= left ^ right;
    }
    diff == 0
}

/// Reject unauthenticated access to management and inference surfaces.
pub async fn require_auth(
    State(state): State<crate::AppState>,
    ConnectInfo(peer): ConnectInfo<SocketAddr>,
    request: Request,
    next: Next,
) -> Response {
    // CORS preflight carries no body and mutates nothing: let the CORS layer
    // answer it, otherwise every browser preflight would surface as a 401.
    if request.method() == Method::OPTIONS {
        return next.run(request).await;
    }

    let path = request.uri().path().to_string();
    let guard = guard_for_path(&path);

    if matches!(guard, Guard::Anonymous) {
        return next.run(request).await;
    }

    let config = state.config.load();
    let auth = &config.auth;
    let expected = match guard {
        Guard::Management => auth.management(),
        Guard::Inference => auth.inference(),
        Guard::Anonymous => None,
    };
    if expected.is_none() && peer.ip().is_loopback() && auth.allow_loopback_anonymous {
        return next.run(request).await;
    }

    let supplied = request
        .headers()
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::trim)
        .or_else(|| {
            // Native protocol authentication uses the same inference token,
            // never the management token or a provider credential.
            if guard != Guard::Inference { return None; }
            let header = if (path.ends_with("/v1/messages") || path.ends_with("/v1/messages/count_tokens")) { "x-api-key" }
                else if path.split('/').any(|segment| segment == "v1beta") { "x-goog-api-key" }
                else { return None; };
            request.headers().get(header).and_then(|v| v.to_str().ok()).map(str::trim)
        });

    if let (Some(expected), Some(supplied)) = (expected, supplied)
        && tokens_match(expected, supplied)
    {
        return next.run(request).await;
    }

    let (surface, field) = match guard {
        Guard::Management => ("management", "auth.management_token"),
        _ => ("inference", "auth.inference_token"),
    };
    tracing::warn!(
        path = %path,
        surface,
        peer = %peer,
        configured = expected.is_some(),
        "Rejected unauthenticated request"
    );

    let message = if expected.is_some() {
        format!(
            "Missing or invalid credentials for this {surface} endpoint; \
             send 'Authorization: Bearer <token>'."
        )
    } else {
        format!(
            "This {surface} endpoint requires credentials, but {field} is not configured."
        )
    };
    let body = if path.split('/').any(|s| s == "v1beta") {
        serde_json::json!({"error":{"code":401,"status":"UNAUTHENTICATED","message":message}})
    } else if path.ends_with("/v1/messages") || path.ends_with("/v1/messages/count_tokens") {
        serde_json::json!({"type":"error","error":{"type":"authentication_error","message":message}})
    } else { serde_json::json!({
        "error": {
            "code": "unauthorized",
            "message": message,
            "type": "unauthorized",
            "param": null,
        }
    }) };
    (StatusCode::UNAUTHORIZED, axum::Json(body)).into_response()
}

pub use adaptive::{
    adaptive_agent_chat_completions, adaptive_agent_models, adaptive_chat_completions,
    adaptive_models, adaptive_provider_chat_completions, adaptive_provider_group_chat_completions,
    adaptive_provider_group_models, adaptive_provider_models,
};
pub use admin::{
    admin_adaptive_routing_diagnostics, admin_adaptive_routing_groups,
    admin_adaptive_routing_routes, admin_available_models, admin_config_get, admin_events, admin_keys,
    admin_metadata_attempts, admin_metadata_attempts_analyze, admin_metadata_capabilities,
    admin_metadata_request_traces,
    admin_metadata_deployments, admin_metadata_errors, admin_metadata_models, admin_metadata_stats,
    admin_metadata_sync_status, admin_metadata_tasks, admin_metadata_usage,
    admin_metadata_usage_daily, admin_metadata_usage_hourly, admin_metadata_usage_lifetime,
    admin_provider_key_add, admin_provider_key_delete, admin_provider_key_get,
    admin_provider_key_update, admin_provider_key_restore, admin_provider_key_validate,
    admin_provider_keys_list,
    admin_provider_models_get, admin_provider_models_toggle, admin_provider_proxy,
    admin_provider_gates_get, admin_provider_gates_put, admin_provider_keys_status, admin_provider_key_disable, admin_provider_gate_get, admin_provider_gate_put,
    admin_provider_refresh, admin_provider_test, admin_route_learning, admin_save, admin_status,
    admin_circuit_breakers, admin_circuit_breaker_reset, admin_circuit_breakers_reset_all,
    admin_circuit_breaker_force_open,
    admin_hot_reload_status, admin_hot_reload_reload,
    admin_routing_groups_list, admin_routing_groups_upsert, admin_routing_groups_delete,
    admin_routing_strategy_get, admin_routing_strategy_put,
    admin_routing_chains_get, admin_routing_fallbacks_get, admin_routing_fallbacks_put, admin_routing_diagnostics_resolve, admin_routing_chains_put,
};
pub use admin_html::{admin_index, admin_usage_index};
pub use admin::usage::admin_usage_report;
pub use admin::usage::admin_drift_index;
pub use admin::logs::admin_logs;
pub use anthropic::anthropic_messages;
pub use chat::chat_completions;
pub use compat::{completions, embeddings, responses};
pub use models::{
    admin_model_allowlist, admin_model_allowlist_add, admin_model_allowlist_remove,
    admin_model_families, list_models,
};
pub use status::{health, metrics, metrics_prometheus, providers, status};

/// Sensitive header names that must never appear in logs.
pub const SECURITY_REDACT_HEADERS: &[&str] = &[
    "authorization",
    "cookie",
    "set-cookie",
    "api-key",
    "apikey",
    "x-api-key",
    "x-goog-api-key",
    "token",
    "x-token",
];
