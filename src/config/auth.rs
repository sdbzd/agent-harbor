//! 访问控制配置（2026-11-23 拆分）
use serde::{Deserialize, Serialize};

// ─── Auth ───────────────────────────────────────────────────────────

/// Access control for the HTTP surface.
///
/// Loopback callers are exempt by default so local development keeps working
/// without ceremony. Any non-loopback bind refuses to start without a
/// management token, so the gateway can never be exposed unauthenticated.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AuthConfig {
    /// Bearer token guarding management endpoints (`/admin/*`, `/status`,
    /// `/metrics`, `/providers`). Supports `${ENV_VAR}` references.
    #[serde(default)]
    pub management_token: Option<String>,
    /// Bearer token guarding inference endpoints (`/v1/*`, `/auto/*`,
    /// `/{provider}/v1/*`). Falls back to `management_token` when unset, so a
    /// single token can cover both surfaces.
    #[serde(default)]
    pub inference_token: Option<String>,
    /// Allow unauthenticated local development only when the relevant token
    /// is unset. Configured tokens always apply, including through a local proxy.
    #[serde(default = "default_allow_loopback_anonymous")]
    pub allow_loopback_anonymous: bool,
}

fn default_allow_loopback_anonymous() -> bool {
    true
}

impl Default for AuthConfig {
    fn default() -> Self {
        Self {
            management_token: None,
            inference_token: None,
            allow_loopback_anonymous: default_allow_loopback_anonymous(),
        }
    }
}

impl AuthConfig {
    /// Token that guards management routes (empty values are treated as unset).
    pub fn management(&self) -> Option<&str> {
        self.management_token
            .as_deref()
            .map(str::trim)
            .filter(|token| !token.is_empty())
    }

    /// Token that guards inference routes, falling back to the management one.
    pub fn inference(&self) -> Option<&str> {
        self.inference_token
            .as_deref()
            .map(str::trim)
            .filter(|token| !token.is_empty())
            .or_else(|| self.management())
    }
}

/// Whether a bind address keeps the listener on the local machine.
pub fn is_loopback_host(host: &str) -> bool {
    let host = host.trim().trim_start_matches('[').trim_end_matches(']');
    if host.eq_ignore_ascii_case("localhost") {
        return true;
    }
    match host.parse::<std::net::IpAddr>() {
        Ok(ip) => ip.is_loopback(),
        Err(_) => false,
    }
}

pub(super) fn default_cors_origins() -> Vec<String> {
    // Same-origin requests (the bundled admin UI) need no CORS entry at all,
    // so the default stays on loopback rather than exposing a
    // credential-carrying gateway to every origin. Add your real origin here
    // (or "*") only if you deliberately serve the UI from somewhere else.
    vec![
        "http://127.0.0.1:9000".into(),
        "http://localhost:9000".into(),
    ]
}
pub(super) fn default_cors_methods() -> Vec<String> {
    // PUT and DELETE are both used by the management CRUD surface.
    vec![
        "GET".into(),
        "POST".into(),
        "PUT".into(),
        "DELETE".into(),
        "OPTIONS".into(),
    ]
}
pub(super) fn default_cors_headers() -> Vec<String> {
    vec![
        "Authorization".into(),
        "Content-Type".into(),
        "X-Request-Id".into(),
        "X-Agent-Name".into(),
    ]
}
