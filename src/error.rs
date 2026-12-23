use axum::{
    http::StatusCode,
    response::{IntoResponse, Response},
};
use thiserror::Error;

/// Unified error type for the gateway.
#[derive(Debug, Error)]
pub enum GatewayError {
    #[error("Configuration error: {0}")]
    Config(String),

    #[error("Provider not found: {0}")]
    ProviderNotFound(String),

    #[error("Model not found: {0}")]
    ModelNotFound(String),

    /// 池内无可用 key（全部冷却/禁用）。`retry_after_seconds` 是**事实**：
    /// 最早恢复时刻 − now（G1，2026-11-20），未知则 None——不发明数字。
    /// 终局 503 带 `Retry-After` 头与 body `error.retry_after`（与 CircuitOpen
    /// 同规格），让客户端精确退避而不是盲等阶梯（网关已知冷却档 600s，
    /// Hermes 阶梯总等待 225s 注定必败、白烧免费额度）。
    #[error("No available keys for provider: {provider}")]
    NoAvailableKeys {
        provider: String,
        retry_after_seconds: Option<u64>,
    },

    /// The model exists upstream but the operator has not released it. Kept
    /// distinct from `ModelNotFound` so a blocked model is never chased as a
    /// missing one, and distinct from `NoAvailableKeys` so an authorisation
    /// decision is never misreported as a key shortage.
    #[error("Model not released by the operator allowlist: {0}")]
    ModelNotAllowed(String),

    /// The model exists, but only a paid (or unclassified) key holds it and this
    /// gateway serves free tiers only.
    ///
    /// Kept distinct from both neighbours: `ModelNotFound` would claim the model does
    /// not exist when the inventory plainly lists it, and `NoAvailableKeys` would send
    /// the operator looking for a key shortage while the pool is healthy and simply not
    /// entitled. The caller needs to know that reaching this model means paying for it.
    #[error("Model requires a paid account: {0}")]
    PaidModel(String),

    #[error("Model not confirmed free for this provider: {0}")]
    FreeModelUnconfirmed(String),

    /// The provider could not be reached at all: its model lookup failed on every key.
    ///
    /// Kept distinct from `NoAvailableKeys`, which says the *key pool* is the problem. An
    /// operator who reads that goes looking at (and burning) credentials, when the truth is
    /// that nothing ever left this host — the endpoint is down, DNS/TLS failed, or a WAF
    /// refused us. The two need different fixes.
    #[error("Provider unreachable: {0}")]
    ProviderUnreachable(String),

    /// Every candidate for this model was skipped because the
    /// provider+model circuit breaker is open. Reported separately from
    /// `NoAvailableKeys` so an open circuit is never misreported as a
    /// missing-key problem.
    #[error("Circuit open for {circuit}; retry in {retry_after_seconds}s")]
    CircuitOpen {
        circuit: String,
        retry_after_seconds: u64,
    },

    /// The model inventory is still empty: the gateway has not finished
    /// discovering providers, so *no* model can be routed yet.
    ///
    /// Kept distinct from `ModelNotFound` because the two need opposite
    /// client behaviour: a 404 tells the caller the model is gone for good,
    /// while a 503 + `Retry-After` tells it to ask again in a few seconds.
    /// Reporting a cold start as 404 makes a client drop a model that is
    /// about to become available.
    #[error("Model catalog is warming up; retry in {retry_after_seconds}s")]
    CatalogNotReady { retry_after_seconds: u64 },

    #[error("All providers failed, including fallbacks")]
    AllProvidersFailed,

    #[error("Upstream request failed: {0}")]
    UpstreamError(String),

    /// 上游返回了 200，但正文不可用（空正文 / 思考耗尽 / 重复循环）。
    ///
    /// 与 `UpstreamError` 分开：上游没坏，是模型能力不足以完成这个任务。
    /// 与 `HttpError` 分开：HTTP 层是成功的，用状态码头会误导排查方向。
    /// 只在 `/auto` 的候选池全部耗尽时才会冒到客户端；详见
    /// `src/adaptive/quality.rs` 模块头。
    #[error("Model output unusable: {0}")]
    QualityRejected(String),

    #[error("HTTP error {status}: {message}")]
    HttpError {
        status: u16,
        message: String,
        #[allow(dead_code)]
        retry_after_seconds: Option<u64>,
    },

    #[error("Timeout: {0}")]
    Timeout(String),

    #[error("Invalid request: {0}")]
    InvalidRequest(String),

    #[error("State persistence error: {0}")]
    StateError(String),

    #[error("Rate limited by upstream")]
    RateLimited,

    #[error("Authentication failed with upstream")]
    AuthFailed,

    #[error("Provider disabled: {0}")]
    ProviderDisabled(String),

    #[error("Serialization error: {0}")]
    Serialization(String),

    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    #[error("Reqwest error: {0}")]
    Reqwest(#[from] reqwest::Error),

    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    #[error("YAML error: {0}")]
    Yaml(#[from] serde_yaml::Error),

    #[error("Database error: {0}")]
    Database(String),
}

impl From<rusqlite::Error> for GatewayError {
    fn from(e: rusqlite::Error) -> Self {
        Self::Database(e.to_string())
    }
}

impl IntoResponse for GatewayError {
    fn into_response(self) -> Response {
        // A full half-open probe window has no known recovery timestamp.
        // The deadline may also have elapsed between refusal and inspection.
        // Neither is an instruction for the client to retry immediately.
        let recovery_pending = matches!(&self, Self::CircuitOpen { retry_after_seconds: 0, .. });
        let (status, error_type, message) = match &self {
            Self::Config(msg) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "config_error",
                msg.clone(),
            ),
            Self::ProviderNotFound(msg) => {
                (StatusCode::NOT_FOUND, "provider_not_found", msg.clone())
            }
            Self::ModelNotFound(msg) => (StatusCode::NOT_FOUND, "model_not_found", msg.clone()),
            Self::NoAvailableKeys { provider, .. } => {
                (StatusCode::SERVICE_UNAVAILABLE, "no_keys", provider.clone())
            }
            Self::ModelNotAllowed(msg) => {
                (StatusCode::FORBIDDEN, "model_not_allowed", msg.clone())
            }
            Self::PaidModel(msg) => (StatusCode::PAYMENT_REQUIRED, "paid_model", msg.clone()),
            Self::FreeModelUnconfirmed(msg) => (StatusCode::FORBIDDEN, "free_model_unconfirmed", msg.clone()),
            Self::ProviderUnreachable(msg) => (
                StatusCode::SERVICE_UNAVAILABLE,
                "provider_unreachable",
                msg.clone(),
            ),
            Self::CircuitOpen {
                circuit,
                retry_after_seconds,
            } => (
                StatusCode::SERVICE_UNAVAILABLE,
                "circuit_open",
                if recovery_pending {
                    format!("Circuit recovery pending for {circuit}; retry with backoff")
                } else {
                    format!("Circuit open for {circuit}; retry in {retry_after_seconds}s")
                },
            ),
            Self::CatalogNotReady {
                retry_after_seconds,
            } => (
                StatusCode::SERVICE_UNAVAILABLE,
                "catalog_not_ready",
                format!("Model catalog is warming up; retry in {retry_after_seconds}s"),
            ),
            Self::AllProvidersFailed => (
                StatusCode::SERVICE_UNAVAILABLE,
                "all_providers_failed",
                "All providers and fallbacks exhausted".into(),
            ),
            Self::UpstreamError(_) => (
                StatusCode::BAD_GATEWAY,
                "upstream_error",
                "Upstream provider request failed".into(),
            ),
            // 上游 200 但正文不可用：上游没坏，是模型能力问题。
            // 只在 `/auto` 候选池全部耗尽时才会走到这里。
            Self::QualityRejected(msg) => (
                StatusCode::BAD_GATEWAY,
                "quality_rejected",
                msg.clone(),
            ),
            Self::HttpError {
                status, message, ..
            } => (
                StatusCode::from_u16(*status).unwrap_or(StatusCode::BAD_GATEWAY),
                "http_error",
                format!("Upstream provider returned HTTP {status}: {message}"),
            ),
            Self::Timeout(msg) => (StatusCode::GATEWAY_TIMEOUT, "timeout", msg.clone()),
            Self::InvalidRequest(msg) => (StatusCode::BAD_REQUEST, "invalid_request", msg.clone()),
            Self::StateError(msg) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "state_error",
                msg.clone(),
            ),
            Self::RateLimited => (
                StatusCode::TOO_MANY_REQUESTS,
                "rate_limited",
                "Rate limited by upstream provider".into(),
            ),
            Self::AuthFailed => (
                StatusCode::UNAUTHORIZED,
                "auth_failed",
                "Authentication failed with upstream provider".into(),
            ),
            Self::ProviderDisabled(msg) => {
                (StatusCode::FORBIDDEN, "provider_disabled", msg.clone())
            }
            Self::Serialization(msg) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "serialization_error",
                msg.clone(),
            ),
            Self::Io(_) | Self::Reqwest(_) | Self::Json(_) | Self::Yaml(_) | Self::Database(_) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                self.to_string(),
            ),
        };

        let retry_after = match &self {
            Self::CircuitOpen { .. } if recovery_pending => None,
            // G1：全池冷却终局——有确切恢复时刻才发头（如实反映，不预判）。
            Self::NoAvailableKeys {
                retry_after_seconds,
                ..
            } => *retry_after_seconds,
            Self::CatalogNotReady {
                retry_after_seconds,
            } => Some(*retry_after_seconds),
            // F8（11-14 复盘）：熔断与内容废终局也带 Retry-After——
            // CircuitOpen 的 message 里有精确秒数（"retry in {n}s"），
            // 客户端（如 Hermes agent）应能拿到精确退避，而不是盲目重试。
            Self::CircuitOpen {
                retry_after_seconds,
                ..
            } => Some(*retry_after_seconds),
            // Forward only the explicitly supplied 429 delay. Do not infer one
            // from the diagnostic text or change routing/cooldown policy.
            Self::HttpError {
                status: 429,
                retry_after_seconds,
                ..
            } => *retry_after_seconds,
            Self::QualityRejected(_) => Some(5),
            _ => None,
        };

        let mut body = serde_json::json!({
            "error": {
                "type": error_type,
                "message": message,
                "param": serde_json::Value::Null,
                "code": error_type,
            }
        });
        if recovery_pending {
            body["error"]["reason"] = serde_json::json!("recovery_pending");
        }
        if let Some(seconds) = retry_after {
            body["error"]["retry_after"] = serde_json::json!(seconds);
        }

        let mut response = (status, axum::Json(body)).into_response();
        if let Some(seconds) = retry_after {
            response.headers_mut().insert(
                axum::http::header::RETRY_AFTER,
                seconds.to_string().parse().expect("u64 is a valid header value"),
            );
        }
        response
    }
}

impl GatewayError {
    pub fn http_error(
        status: u16,
        message: impl Into<String>,
        retry_after_seconds: Option<u64>,
    ) -> Self {
        Self::HttpError {
            status,
            message: message.into(),
            retry_after_seconds,
        }
    }

    /// 模型级可重试错误：换一个（已放行的）模型可能成功的那类失败。
    ///
    /// 会触发跨模型 fallback：上游 4xx/5xx（含模型饱和 429、目录有但后端
    /// 不服务的 400）、无可用 key、provider 不可达、熔断、超时、目录未收录。
    /// 不会触发：放行拒绝(403)、付费(402)、本地参数错误——这些换模型也不会变好。
    pub fn model_level_retryable(&self) -> bool {
        match self {
            Self::NoAvailableKeys { .. }
            | Self::ProviderUnreachable(_)
            | Self::CircuitOpen { .. }
            | Self::Timeout(_)
            | Self::ModelNotFound(_)
            | Self::PaidModel(_)
            | Self::FreeModelUnconfirmed(_)
            | Self::AllProvidersFailed
            | Self::RateLimited
            | Self::UpstreamError(_) => true,
            Self::Reqwest(e) => !e.is_builder(),
            Self::HttpError { status, .. } => (400..=599).contains(status),
            _ => false,
        }
    }

    pub fn http_status(&self) -> u16 {
        match self {
            Self::HttpError { status, .. } => *status,
            Self::RateLimited => 429,
            Self::AuthFailed => 401,
            Self::Timeout(_) => 504,
            // The caller is being told to pay — not that the gateway broke. 500 would
            // hide a deliberate, actionable refusal behind "internal error".
            Self::PaidModel(_) => 402,
            Self::FreeModelUnconfirmed(_) => 403,
            // The request never reached the provider: a gateway-side reachability fault,
            // not a bad request and not an upstream refusal.
            Self::ProviderUnreachable(_) => 503,
            // The catalog is still warming up: a retryable, gateway-side condition.
            Self::CatalogNotReady { .. } => 503,
            // 上游 200 但正文不可用：上游没坏，是模型能力问题。502 比 500
            // 更准确——这是「上游给了个坏响应」，不是「网关自己坏了」。
            Self::QualityRejected(_) => 502,
            _ => 500,
        }
    }

    pub fn retry_after_seconds(&self) -> Option<u64> {
        match self {
            Self::HttpError {
                retry_after_seconds: Some(seconds),
                ..
            } => Some(*seconds),
            Self::HttpError { message, .. } => parse_retry_after_seconds(message),
            Self::CatalogNotReady {
                retry_after_seconds,
            } => Some(*retry_after_seconds),
            _ => None,
        }
    }

    pub fn is_auth_failure(&self) -> bool {
        match self {
            Self::AuthFailed => true,
            // A provider may explicitly deny a model with HTTP 401 while
            // accepting the credential on other models. Use the same typed
            // entitlement evidence as the router; a bare 401 still means auth.
            Self::HttpError { status: 401, message, .. } =>
                is_401_credential_failure(message),
            Self::HttpError { status: 403, message, .. } => {
                classify_forbidden(message) == ForbiddenKind::Credential
            }
            _ => false,
        }
    }

    /// Whether this error was caused by the downstream client disconnecting
    /// (request cancelled/aborted) rather than by an upstream problem.
    /// Client disconnects must NOT penalize the key/provider state.
    pub fn is_client_disconnect(&self) -> bool {
        match self {
            Self::Reqwest(e) => {
                matches!(
                    e.status(),
                    None | Some(reqwest::StatusCode::REQUEST_TIMEOUT)
                ) && e.to_string().to_lowercase().contains("cancel")
                    || e.to_string().to_lowercase().contains("operation was cancelled")
            }
            Self::Io(e) => matches!(
                e.kind(),
                std::io::ErrorKind::ConnectionReset | std::io::ErrorKind::BrokenPipe
            ),
            Self::UpstreamError(message) => {
                let m = message.to_lowercase();
                (m.contains("operation was cancelled") || m.contains("operation aborted"))
                    || (m.contains("body: connection closed") && m.contains("incomplete"))
            }
            _ => false,
        }
    }

    pub fn is_key_attributable_failure(&self) -> bool {
        match self {
            Self::AuthFailed => true,
            Self::HttpError { status: 401, .. } => self.is_auth_failure(),
            Self::HttpError { status: 403, message, .. } => matches!(
                classify_forbidden(message),
                ForbiddenKind::Credential | ForbiddenKind::Quota
            ),
            // A 429 normally means this key's own quota is spent — unless the
            // provider is throttling its *shared pool*, in which case the key
            // is blameless and must stay in rotation.
            Self::HttpError {
                status: 429,
                message,
                ..
            } => !is_upstream_shared_rate_limit_message(message),
            Self::HttpError { status, .. } => *status >= 500,
            Self::Timeout(_) | Self::Reqwest(_) | Self::UpstreamError(_) => true,
            _ => false,
        }
    }

    pub fn category(&self) -> &'static str {
        match self {
            Self::Config(_) => "config_error",
            Self::ProviderNotFound(_) => "provider_not_found",
            Self::ModelNotFound(_) => "model_not_found",
            Self::NoAvailableKeys { .. } => "no_keys",
            Self::ModelNotAllowed(_) => "model_not_allowed",
            Self::PaidModel(_) => "paid_model",
            Self::FreeModelUnconfirmed(_) => "free_model_unconfirmed",
            Self::ProviderUnreachable(_) => "provider_unreachable",
            Self::CircuitOpen { .. } => "circuit_open",
            Self::CatalogNotReady { .. } => "catalog_not_ready",
            Self::AllProvidersFailed => "all_providers_failed",
            Self::UpstreamError(message) if is_empty_response_error(message) => "empty_response",
            Self::UpstreamError(message) if is_malformed_stream_error(message) => {
                "malformed_stream"
            }
            Self::UpstreamError(_) | Self::Reqwest(_) => "upstream_error",
            // A 429 that says the account is out of credits is not a rate
            // limit: the key cannot serve anything until the window resets.
            // Classify it before the generic 429 arm so the caller can bench
            // the key instead of applying a short escalating cooldown.
            Self::HttpError {
                status: 429,
                message,
                ..
            } if is_quota_exhausted(message) => "quota_exhausted",
            Self::HttpError { status: 429, .. } => "rate_limited",
            Self::HttpError { status: 401, .. } if !self.is_auth_failure() => "model_forbidden",
            Self::HttpError { status: 401, .. } => "auth_failed",
            Self::HttpError { status: 403, message, .. } => match classify_forbidden(message) {
                ForbiddenKind::Credential => "auth_failed",
                ForbiddenKind::Quota => "quota_exhausted",
                ForbiddenKind::Waf => "waf_blocked",
                ForbiddenKind::Region => "region_forbidden",
                ForbiddenKind::Model => "model_forbidden",
                ForbiddenKind::Unattributed => "provider_forbidden",
            },
            Self::HttpError {
                status: 400,
                message,
                ..
            } if is_invalid_model_id(message) => "model_not_found",
            Self::HttpError { status: 503, .. } => "upstream_error",
            Self::HttpError { .. } => "upstream_http_error",
            Self::QualityRejected(_) => "quality_rejected",
            Self::Timeout(_) => "timeout",
            Self::InvalidRequest(_) => "invalid_request",
            Self::StateError(_) => "state_error",
            Self::RateLimited => "rate_limited",
            Self::AuthFailed => "auth_failed",
            Self::ProviderDisabled(_) => "provider_disabled",
            Self::Serialization(_) | Self::Json(_) | Self::Yaml(_) => "serialization_error",
            Self::Io(_) => "io_error",
            Self::Database(_) => "database_error",
        }
    }
}

pub fn is_cloudflare_or_waf_block(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("cloudflare")
        || lower.contains("error code: 1009")
        || lower.contains("error code 1009")
        || lower.contains("cf-error")
        || lower.contains("access denied")
        || lower.contains("the owner of this website has banned")
        || lower.contains("waf")
}

pub fn is_model_or_region_forbidden(message: &str) -> bool {
    is_region_forbidden(message) || is_model_forbidden(message)
}

pub fn is_region_forbidden(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("not available in your region")
        || lower.contains("region restricted")
        || lower.contains("region is not supported")
        || lower.contains("not supported in your region")
}

pub fn is_model_forbidden(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("do not have access to model")
        || lower.contains("model is not available")
        || lower.contains("model not available")
        || lower.contains("model is not accessible")
        || lower.contains("model_not_found")
        || lower.contains("does not have access to model")
        || lower.contains("not authorized for model")
}

/// Upstream *shared-pool* rate limits (OpenRouter's
/// `"limit_source":"upstream_provider_shared_pool"`) are provider-scoped: the
/// credential is not at fault, so it must not be cooled down or disabled.
pub fn is_upstream_shared_rate_limit_message(message: &str) -> bool {
    crate::error_classifier::is_upstream_shared_rate_limit(&message.to_ascii_lowercase())
}

/// A provider can return 403 when a key has exhausted credits or a free
/// allocation. This is key-attributable, but it is not a credential failure:
/// permanently disabling the key would incorrectly remove a usable free key
/// after the provider's quota resets.
pub fn is_quota_exhausted(message: &str) -> bool {
    crate::error_classifier::is_quota_exhausted_body(&message.to_ascii_lowercase())
}

/// A bare 403/Forbidden response does not identify a bad credential. Some
/// providers use it for WAF, region, or account-level blocking, so preserve
/// the key and let provider health/fallback handling deal with it.
pub fn is_generic_forbidden(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    let compact: String = lower
        .chars()
        .filter(|character| !character.is_whitespace())
        .collect();
    compact == "forbidden"
        || compact == "{\"error\":{\"message\":\"forbidden\"}}"
        || compact.contains("\"message\":\"forbidden\"")
}

pub fn is_invalid_model_id(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("not a valid model id")
        || lower.contains("invalid model id")
        || lower.contains("model id is invalid")
        || lower.contains("unknown model")
}

pub fn is_malformed_stream_error(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("error decoding response body")
        || lower.contains("incomplete streaming tool call arguments")
        || lower.contains("invalid tool call")
        || lower.contains("malformed sse")
        || lower.contains("malformed stream")
        || lower.contains("invalid streaming")
}

pub fn is_empty_response_error(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("empty chat completion response")
        || lower.contains("empty streaming chat completion response")
        || lower.contains("empty upstream response")
}

/// 403 alone is not credential evidence. Keep KeyHub, diagnostics and
/// breaker scope aligned so a healthy key cannot be retired by an ambiguous refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ForbiddenKind {
    Credential,
    Quota,
    Waf,
    Region,
    Model,
    Unattributed,
}

pub(crate) fn classify_forbidden(body: &str) -> ForbiddenKind {
    let lower = body.to_ascii_lowercase();
    if is_region_forbidden(&lower)
        || lower.contains("not available in your country")
        || lower.contains("regionerror")
    {
        ForbiddenKind::Region
    } else if is_model_forbidden(&lower)
        || crate::error_classifier::is_model_entitlement_denied(&lower)
    {
        ForbiddenKind::Model
    } else if is_cloudflare_or_waf_block(&lower) {
        ForbiddenKind::Waf
    } else if is_quota_exhausted(&lower) {
        ForbiddenKind::Quota
    } else if explicit_credential_evidence_403(body, &lower) {
        ForbiddenKind::Credential
    } else {
        ForbiddenKind::Unattributed
    }
}

/// HTTP 401 defaults to credential failure. Only affirmative model entitlement
/// evidence without affirmative credential evidence exempts the key. The raw
/// streaming body and the router's Display form use the same typed decision.
pub(crate) fn is_401_credential_failure(body: &str) -> bool {
    let body = body.strip_prefix("HTTP error 401: ").unwrap_or(body);
    match serde_json::from_str::<serde_json::Value>(body) {
        Ok(value) => has_explicit_401_credential_evidence(&value)
            || !has_401_entitlement_evidence(&value),
        Err(_) => credential_phrase(&body.to_ascii_lowercase())
            || !crate::error_classifier::is_model_entitlement_denied(&body.to_lowercase()),
    }
}

fn credential_phrase(lower: &str) -> bool {
    lower.contains("invalid api key")
        || lower.starts_with("invalid upstream credential: ")
        || lower.contains("incorrect api key")
        || lower.contains("invalid bearer token")
        || lower.contains("expired bearer token")
        || lower.contains("api key has expired")
        || lower.contains("api key was revoked")
        || lower.contains("api key is invalid")
        || lower.contains("api key is expired")
        || lower.contains("api key is revoked")
        || is_standalone_invalid_token(lower)
}

// Preserve the existing 403 evidence and precedence exactly.
fn explicit_credential_evidence_403(body: &str, lower: &str) -> bool {
    credential_phrase(lower)
        || (lower.trim_start().starts_with('{')
            && serde_json::from_str::<serde_json::Value>(body).is_ok_and(|value| {
                has_explicit_credential_code(&value)
                    || value["error"]["message"].as_str().is_some_and(|message| {
                        is_standalone_invalid_token(&message.to_ascii_lowercase())
                    })
            }))
}

fn is_standalone_invalid_token(message_lower: &str) -> bool {
    message_lower.trim().trim_end_matches(['.', '!']) == "invalid token"
}

pub(crate) fn has_explicit_credential_code(body: &serde_json::Value) -> bool {
    fn matches_code(code: &serde_json::Value) -> bool {
        code.as_str().is_some_and(|s| matches!(
            s.to_ascii_lowercase().as_str(),
            "invalid_api_key" | "api_key_invalid" | "incorrect_api_key" | "invalid_key"
                | "invalid_token" | "expired_token" | "token_expired" | "api_key_expired"
                | "api_key_revoked" | "revoked_api_key"
        ))
    }
    matches_code(&body["error"]["code"]) || matches_code(&body["error"]["type"])
        || matches_code(&body["code"]) || matches_code(&body["type"])
}

// Limit positive 401 evidence to recognized codes and known credential
// phrases in actual error messages, including the single raw provider
// error object already used by the OpenAI-compatible JSON adapter.
// Arbitrary metadata is not credential evidence.
pub(crate) fn has_explicit_401_credential_evidence(body: &serde_json::Value) -> bool {
    fn direct(value: &serde_json::Value) -> bool {
        has_explicit_credential_code(value)
            || [value["error"]["message"].as_str(), value["message"].as_str(),
                value["error"].as_str(), value.as_str()]
                .into_iter().flatten()
                .any(|message| credential_phrase(&message.to_ascii_lowercase()))
    }
    direct(body)
        || selected_401_raw_error(body).is_some_and(|raw| direct(&raw))
}

fn selected_401_raw_error(body: &serde_json::Value) -> Option<serde_json::Value> {
    body["error"]["metadata"]["raw"].as_str()
        .and_then(|raw| serde_json::from_str::<serde_json::Value>(raw).ok())
        .filter(|raw| raw["error"]["message"].is_string())
}

// For entitlement evidence, respect the JSON adapter's selected provider
// message before outer message. Permit only exact known error codes/types
// (not substrings of arbitrary JSON metadata). Credential evidence still
// wins, even when present in the other recognized error object.
pub(crate) fn has_401_entitlement_evidence(body: &serde_json::Value) -> bool {
    fn known_code(value: &serde_json::Value) -> bool {
        [&value["error"]["code"], &value["error"]["type"], &value["code"], &value["type"]]
            .into_iter().any(|code| code.as_str().is_some_and(|code| matches!(
                code.to_ascii_lowercase().as_str(),
                "freetiererror" | "regionerror" | "model_access_disabled" | "require_workers_paid"
            )))
    }
    let raw = selected_401_raw_error(body);
    known_code(body) || raw.as_ref().is_some_and(known_code)
        || raw.as_ref().and_then(|raw| raw["error"]["message"].as_str())
            .or_else(|| body["error"]["message"].as_str())
            .or_else(|| body["message"].as_str())
            .or_else(|| body["error"].as_str())
            .or_else(|| body.as_str())
            .is_some_and(|message| crate::error_classifier::is_model_entitlement_denied(&message.to_lowercase()))
}

/// Convenient Result alias.
pub type GatewayResult<T> = Result<T, GatewayError>;

pub fn parse_retry_after_value(value: &str) -> Option<u64> {
    let trimmed = value.trim();
    if let Ok(seconds) = trimmed.parse::<u64>() {
        return Some(seconds);
    }

    let parsed = chrono::DateTime::parse_from_rfc2822(trimmed)
        .or_else(|_| chrono::DateTime::parse_from_rfc3339(trimmed))
        .ok()?;
    let now = chrono::Utc::now();
    let seconds = parsed.with_timezone(&chrono::Utc) - now;
    Some(seconds.num_seconds().max(0) as u64)
}

pub fn parse_retry_after_seconds(text: &str) -> Option<u64> {
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(text)
        && let Some(seconds) = retry_after_from_json(&value)
    {
        return Some(seconds);
    }

    let patterns = [
        r"(?i)(?:retry|try again|reset|available).{0,40}?(\d+)\s*(second|seconds|sec|s|minute|minutes|min|m|hour|hours|hr|h|day|days|d)\b",
        r"(?i)(\d+)\s*(second|seconds|sec|s|minute|minutes|min|m|hour|hours|hr|h|day|days|d).{0,40}?(?:retry|try again|reset|available)",
    ];

    for pattern in patterns {
        let Ok(regex) = regex::Regex::new(pattern) else {
            continue;
        };
        let Some(captures) = regex.captures(text) else {
            continue;
        };
        let amount = captures.get(1)?.as_str().parse::<u64>().ok()?;
        let unit = captures.get(2)?.as_str().to_ascii_lowercase();
        return Some(match unit.as_str() {
            "s" | "sec" | "second" | "seconds" => amount,
            "m" | "min" | "minute" | "minutes" => amount.saturating_mul(60),
            "h" | "hr" | "hour" | "hours" => amount.saturating_mul(3600),
            "d" | "day" | "days" => amount.saturating_mul(86400),
            _ => continue,
        });
    }

    None
}

fn retry_after_from_json(value: &serde_json::Value) -> Option<u64> {
    match value {
        serde_json::Value::Object(map) => {
            for field in [
                "retry_after",
                "retry_after_seconds",
                "cooldown_seconds",
                "reset_after",
                "reset_after_seconds",
            ] {
                if let Some(seconds) = map.get(field).and_then(json_retry_after_value) {
                    return Some(seconds);
                }
            }
            map.values().find_map(retry_after_from_json)
        }
        serde_json::Value::Array(items) => items.iter().find_map(retry_after_from_json),
        _ => None,
    }
}

fn json_retry_after_value(value: &serde_json::Value) -> Option<u64> {
    value
        .as_u64()
        .or_else(|| value.as_str().and_then(parse_retry_after_value))
}

pub fn sanitize_diagnostic(message: &str) -> String {
    ["Bearer ", "key=", "token="]
        .into_iter()
        .fold(message.to_string(), |value, marker| {
            redact_marker_value(&value, marker)
        })
}

fn redact_marker_value(input: &str, marker: &str) -> String {
    let mut output = String::with_capacity(input.len());
    let mut rest = input;

    while let Some(position) = rest.find(marker) {
        let value_start = position + marker.len();
        output.push_str(&rest[..value_start]);
        let value = &rest[value_start..];
        let value_end = value
            .find(|character: char| {
                character.is_whitespace() || matches!(character, ',' | '&' | '"' | '\'' | '}' | ']')
            })
            .unwrap_or(value.len());
        output.push_str("[REDACTED]");
        rest = &value[value_end..];
    }

    output.push_str(rest);
    output
}

#[cfg(test)]
mod tests {

    #[test]
    fn g1_no_available_keys_503_carries_explicit_retry_after() {
        use axum::response::IntoResponse;
        let err = GatewayError::NoAvailableKeys {
            provider: "nvidia".into(),
            retry_after_seconds: Some(600),
        };
        let resp = err.into_response();
        assert_eq!(resp.status(), 503);
        let header = resp
            .headers()
            .get(axum::http::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok());
        assert_eq!(header, Some(600));
    }

    #[test]
    fn g1_no_available_keys_without_known_cooldown_omits_header() {
        use axum::response::IntoResponse;
        let err = GatewayError::NoAvailableKeys {
            provider: "amd_api".into(),
            retry_after_seconds: None,
        };
        let resp = err.into_response();
        assert!(
            resp.headers()
                .get(axum::http::header::RETRY_AFTER)
                .is_none(),
            "未知恢复时刻时不得出现 Retry-After 头（不发明数字）"
        );
    }
    use axum::{body::to_bytes, response::IntoResponse};

    use super::GatewayError;
    use super::sanitize_diagnostic;

    #[tokio::test]
    async fn upstream_rate_limit_forwards_only_explicit_retry_after() {
        for (status, supplied, expected) in [
            (429, Some(3), Some(3u64)),
            (429, None, None),
            (502, Some(3), None),
        ] {
            let response = GatewayError::http_error(status, "retry in 9 seconds", supplied)
                .into_response();
            assert_eq!(response.status().as_u16(), status);
            let header = response
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse::<u64>().ok());
            assert_eq!(header, expected);
            let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
            let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(json["error"]["code"], "http_error");
            assert_eq!(json["error"].get("retry_after").and_then(|n| n.as_u64()), expected);
        }
    }

    #[tokio::test]
    async fn error_response_uses_openai_compatible_envelope() {
        let response = GatewayError::ModelNotFound("missing".into()).into_response();
        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

        assert_eq!(json["error"]["type"], "model_not_found");
        assert_eq!(json["error"]["code"], "model_not_found");
        assert!(json["error"]["param"].is_null());
        assert!(json["error"]["message"].is_string());
    }

    #[tokio::test]
    async fn circuit_response_distinguishes_open_from_saturated_probes() {
        use crate::circuit_breaker::{CircuitBreaker, CircuitBreakerConfig, CircuitState};
        use std::sync::Arc;

        // A genuine cooldown is still communicated identically to clients.
        let cooling = Arc::new(CircuitBreaker::new("mock::m", CircuitBreakerConfig {
            timeout_seconds: 60, ..Default::default()
        }));
        cooling.force_open();
        assert!(cooling.acquire().is_none());
        let seconds = cooling.cooldown_remaining_secs();
        assert!(seconds > 0);
        let response = GatewayError::CircuitOpen {
            circuit: "mock::m".into(), retry_after_seconds: seconds,
        }.into_response();
        assert_eq!(response.status(), 503);
        assert_eq!(response.headers()[axum::http::header::RETRY_AFTER], seconds.to_string());
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["error"]["code"], "circuit_open");
        assert_eq!(json["error"]["retry_after"], seconds);
        assert!(json["error"].get("reason").is_none());

        // Expiry alone allows the first three probes. Only the fourth sees
        // backpressure. Probe completion has no reliable wall-clock ETA.
        let cb = Arc::new(CircuitBreaker::new("mock::m", CircuitBreakerConfig {
            timeout_seconds: 0, half_open_max_requests: 3, ..Default::default()
        }));
        cb.force_open();
        assert_eq!(cb.peek(), (true, CircuitState::Open));
        let mut permits: Vec<_> = (0..3).map(|_| cb.acquire().unwrap()).collect();
        assert_eq!(cb.peek(), (false, CircuitState::HalfOpen));
        assert!(cb.acquire().is_none());
        assert_eq!(cb.cooldown_remaining_secs(), 0);
        let response = GatewayError::CircuitOpen {
            circuit: "mock::m".into(), retry_after_seconds: cb.cooldown_remaining_secs(),
        }.into_response();
        assert_eq!(response.status(), 503);
        assert!(!response.headers().contains_key(axum::http::header::RETRY_AFTER));
        let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(json["error"]["type"], "circuit_open");
        assert_eq!(json["error"]["code"], "circuit_open");
        assert_eq!(json["error"]["reason"], "recovery_pending");
        assert!(json["error"].get("retry_after").is_none());
        assert!(!json["error"]["message"].as_str().unwrap().contains("retry in 0s"));
        assert!(cb.acquire().is_none());
        drop(permits.pop());
        assert!(cb.acquire().is_some());
    }

    #[tokio::test]
    async fn catalog_not_ready_is_retryable_503_with_retry_after_header() {
        let response = GatewayError::CatalogNotReady {
            retry_after_seconds: 5,
        }
        .into_response();

        assert_eq!(
            response.status(),
            axum::http::StatusCode::SERVICE_UNAVAILABLE
        );
        assert_eq!(
            response
                .headers()
                .get(axum::http::header::RETRY_AFTER)
                .expect("Retry-After header"),
            "5"
        );

        let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["error"]["type"], "catalog_not_ready");
        assert_eq!(json["error"]["retry_after"], 5);
    }

    #[test]
    fn diagnostic_sanitizer_removes_sensitive_values() {
        let sanitized = sanitize_diagnostic(
            "Authorization: Bearer secret-token key=secret-key token=secret-token-2",
        );

        assert!(!sanitized.contains("secret-token"));
        assert!(!sanitized.contains("secret-key"));
        assert!(sanitized.contains("Bearer [REDACTED]"));
        assert!(sanitized.contains("key=[REDACTED]"));
        assert!(sanitized.contains("token=[REDACTED]"));
    }

    #[test]
    fn cloudflare_403_is_not_auth_failure() {
        let error = GatewayError::http_error(
            403,
            "Access denied | api.groq.com used Cloudflare to restrict access. Error code: 1009",
            None,
        );

        assert_eq!(error.category(), "waf_blocked");
        assert!(!error.is_auth_failure());
        assert!(!error.is_key_attributable_failure());
    }

    #[test]
    fn region_model_403_is_not_key_attributable() {
        let error =
            GatewayError::http_error(403, "This model is not available in your region.", None);

        assert_eq!(error.category(), "region_forbidden");
        assert!(!error.is_auth_failure());
        assert!(!error.is_key_attributable_failure());
    }

    #[test]
    fn model_forbidden_403_is_distinct_from_region_forbidden() {
        let error = GatewayError::http_error(403, "You do not have access to model foo.", None);

        assert_eq!(error.category(), "model_forbidden");
        assert!(!error.is_auth_failure());
        assert!(!error.is_key_attributable_failure());
    }

    #[test]
    fn malformed_stream_errors_have_specific_category() {
        let decode = GatewayError::UpstreamError("error decoding response body".into());
        let tool = GatewayError::UpstreamError("incomplete streaming tool call arguments".into());

        assert_eq!(decode.category(), "malformed_stream");
        assert_eq!(tool.category(), "malformed_stream");
    }

    #[test]
    fn empty_upstream_response_has_specific_category() {
        let error = GatewayError::UpstreamError("empty streaming chat completion response".into());

        assert_eq!(error.category(), "empty_response");
    }

    #[test]
    fn explicit_403_remains_auth_failure() {
        let error = GatewayError::http_error(403, "invalid api key", None);

        assert_eq!(error.category(), "auth_failed");
        assert!(error.is_auth_failure());
        assert!(error.is_key_attributable_failure());
    }

    #[test]
    fn insufficient_balance_403_is_a_transient_quota_failure() {
        let error =
            GatewayError::http_error(403, "Sorry, your account balance is insufficient", None);

        assert_eq!(error.category(), "quota_exhausted");
        assert!(!error.is_auth_failure());
        assert!(error.is_key_attributable_failure());
    }

    #[test]
    fn insufficient_balance_429_is_quota_exhausted_not_rate_limited() {
        // The exact upstream shape modelscope returned: a 429 whose body says
        // the balance is gone. It must not be reported as a transient throttle.
        let error = GatewayError::http_error(
            429,
            r#"{"error":{"message":"insufficient balance","request_id":"81afcfcc"}}"#,
            None,
        );

        assert_eq!(error.category(), "quota_exhausted");
        assert!(error.is_key_attributable_failure());
    }

    #[test]
    fn generic_forbidden_403_does_not_disable_a_key() {
        let error = GatewayError::http_error(403, r#"{"error":{"message":"Forbidden"}}"#, None);

        assert_eq!(error.category(), "provider_forbidden");
        assert!(!error.is_auth_failure());
        assert!(!error.is_key_attributable_failure());
    }
    #[test]
    fn typed_401_entitlement_keeps_key_available_without_weakening_auth_or_quota() {
        use crate::error_classifier::{ErrorKind, classify_error};
        use crate::{config::RoutingConfig, keyhub::KeyHub, models::KeyStatus};
        use ErrorKind::*;
        use KeyStatus::{Available, Disabled, RateLimited};

        // The generic OpenAI route directly calls report_gateway_error, unlike
        // chat's typed prefilter. The shared error/key-state contract must agree.
        for (status, body, kind, category, key_status) in [
            (401, "You do not have access to this model", ModelNotEntitled, "model_forbidden", Available),
            (401, r#"{"error":{"message":"Model access is disabled"}}"#, ModelNotEntitled, "model_forbidden", Available),
            (401, "Invalid API key", AuthenticationFailed, "auth_failed", Disabled),
            (401, "Invalid API key; model access is disabled", AuthenticationFailed, "auth_failed", Disabled),
            (401, r#"{"error":{"code":"invalid_api_key","message":"You do not have access to this model"}}"#, AuthenticationFailed, "auth_failed", Disabled),
            (401, r#"{"error":{"message":"Model access is disabled","metadata":{"raw":"{\"error\":{\"type\":\"invalid_token\",\"message\":\"Model access is disabled\"}}"}}}"#, AuthenticationFailed, "auth_failed", Disabled),
            (401, r#"{"error":{"message":"Model access is disabled","metadata":{"code":"invalid_api_key"}}}"#, ModelNotEntitled, "model_forbidden", Available),
            (401, r#"{"error":{"message":"Model access is disabled","metadata":{"debug":"Invalid API key"}}}"#, ModelNotEntitled, "model_forbidden", Available),
            (401, r#"{"error":{"message":"Invalid API key","metadata":{"raw":"{\"error\":{\"message\":\"Model access is disabled\"}}"}}}"#, AuthenticationFailed, "auth_failed", Disabled),
            (401, "Unauthorized", AuthenticationFailed, "auth_failed", Disabled),
            (401, r#"{"error":{"message":"Unauthorized","metadata":{"debug":"Model access is disabled"}}}"#, AuthenticationFailed, "auth_failed", Disabled),
            (401, r#"{"error":{"message":"Model access is disabled","metadata":{"raw":"{\"error\":{\"message\":\"Unauthorized\"}}"}}}"#, AuthenticationFailed, "auth_failed", Disabled),
            (401, r#"{"error":{"code":"model_access_disabled","message":"Unauthorized"}}"#, ModelNotEntitled, "model_forbidden", Available),
            (401, r#"{"error":{"message":"Unauthorized","metadata":{"raw":"{\"error\":{\"type\":\"FreeTierError\",\"message\":\"Unauthorized\"}}"}}}"#, ModelNotEntitled, "model_forbidden", Available),
            (401, r#"{"error":{"code":"model_access_disabled","message":"Invalid API key"}}"#, AuthenticationFailed, "auth_failed", Disabled),
            (403, "You do not have access to this model", ModelNotEntitled, "model_forbidden", Available),
            (403, r#"{"error":{"code":"invalid_api_key","message":"You do not have access to this model"}}"#, ModelNotEntitled, "model_forbidden", Available),
            (403, "Invalid API key", AuthenticationFailed, "auth_failed", Disabled),
            (403, "Your account balance is insufficient", QuotaExhausted, "quota_exhausted", RateLimited),
            (429, "insufficient balance", QuotaExhausted, "quota_exhausted", RateLimited),
            (429, "Rate limit exceeded", RateLimitTransient, "rate_limited", RateLimited),
            (429, r#"{"error":{"message":"shared pool","metadata":{"limit_source":"upstream_provider_shared_pool"}}}"#, UpstreamSharedRateLimit, "rate_limited", Available),
        ] {
            let error = GatewayError::http_error(status, body, Some(90));
            let headers = reqwest::header::HeaderMap::new();
            assert_eq!(classify_error(status, &headers, body), kind, "{body}");
            assert_eq!(classify_error(status, &headers, &error.to_string()), kind, "{body}");
            assert_eq!(error.category(), category, "{body}");
            assert_eq!(error.is_auth_failure(), kind == AuthenticationFailed, "{body}");
            assert_eq!(error.is_key_attributable_failure(), key_status != Available, "{body}");
            assert_eq!(error.http_status(), status, "{body}");
            assert_eq!(error.retry_after_seconds(), Some(90), "{body}");

            let hub = KeyHub::new(RoutingConfig::default());
            hub.register_provider("fixture", vec![
                serde_yaml::from_str("value: fake-for-fixture\ntier: free\n").unwrap(),
            ]);
            assert_eq!(hub.key_status("fixture", "fake-for-fixture"), Some(Available), "{body}");
            hub.report_gateway_error("fixture", "fake-for-fixture", &error);
            assert_eq!(hub.key_status("fixture", "fake-for-fixture"), Some(key_status), "{body}");
        }
        let error = GatewayError::AuthFailed;
        assert!(error.is_auth_failure() && error.is_key_attributable_failure());
    }

    #[test]
    fn forbidden_scope_matches_raw_and_router_error_paths() {
        use crate::error_classifier::{ErrorKind, FailureScope, classify_error};
        use ErrorKind::*;
        use FailureScope::{Key, None as NoPenalty, Provider};

        for (body, kind, scope, category) in [
            (r#"{"error":{"message":"Forbidden"}}"#, RequestInvalid, NoPenalty, "provider_forbidden"),
            ("Forbidden: this route is temporarily restricted", RequestInvalid, NoPenalty, "provider_forbidden"),
            ("authentication service temporarily unavailable", RequestInvalid, NoPenalty, "provider_forbidden"),
            ("Permission denied", RequestInvalid, NoPenalty, "provider_forbidden"),
            ("Invalid token count", RequestInvalid, NoPenalty, "provider_forbidden"),
            ("Access denied | Cloudflare Error code: 1009", RequestInvalid, NoPenalty, "waf_blocked"),
            ("This model is not available in your region.", ModelNotEntitled, Provider, "region_forbidden"),
            ("You do not have access to this model", ModelNotEntitled, Provider, "model_forbidden"),
            ("Your account balance is insufficient", QuotaExhausted, Key, "quota_exhausted"),
            ("Invalid API key", AuthenticationFailed, Key, "auth_failed"),
            (r#"{"error":{"code":"invalid_token","message":"Forbidden"}}"#, AuthenticationFailed, Key, "auth_failed"),
            (r#"{"error":{"message":"Invalid token."}}"#, AuthenticationFailed, Key, "auth_failed"),
        ] {
            let error = GatewayError::http_error(403, body, None);
            let headers = reqwest::header::HeaderMap::new();
            assert_eq!(classify_error(403, &headers, body), kind, "{body}");
            assert_eq!(classify_error(403, &headers, &error.to_string()), kind, "{body}");
            assert_eq!(error.category(), category, "{body}");
            assert_eq!(error.is_key_attributable_failure(), scope == Key, "{body}");
            assert_eq!(error.is_auth_failure(), kind == AuthenticationFailed, "{body}");
            assert_eq!(kind.failure_scope(), scope, "{body}");
        }
    }

}
