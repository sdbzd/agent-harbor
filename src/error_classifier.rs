/// Error classification for intelligent retry/fallback/circuit breaker decisions.
/// Based on Portkey/LiteLLM/Bifrost best practices.

use std::time::Duration;

// ⑥ 派生 serde：per-kind 熔断阈值/冷却可在 config 里用枚举名字符串覆盖
// （serde 默认变体名=枚举名，如 "rate_limit_transient"），未知名拒绝解析并告警
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum ErrorKind {
    /// Transient rate limit on this key's own quota (429).
    RateLimitTransient,
    /// Upstream shared-pool rate limit (429 where the limit belongs to the
    /// provider's shared pool, not to our key). Switching keys cannot help,
    /// so this must never penalize an individual key.
    UpstreamSharedRateLimit,
    /// Quota exhausted (429 with "quota exhausted"/"monthly limit" in body, long cooldown or mark unavailable)
    QuotaExhausted,
    /// Server errors (5xx), standard backoff
    ServerError,
    /// Timeout (client/gateway timeout)
    Timeout,
    /// Content policy violation (400 with "content policy"/"refusal"), switch model
    ContentPolicy,
    /// Context window exceeded (400 with "context length"/"max tokens"), switch to larger context model
    ContextWindowExceeded,
    /// Malformed/unsupported request shape (e.g. an unsupported JSON-Schema
    /// keyword inside a tool definition). The *caller* is at fault: this must
    /// never penalize a provider or a key.
    RequestInvalid,
    /// The credential is valid, but the account may not use this model — a plan,
    /// tier or region refusal. Measured examples: OpenCode's `FreeTierError` ("free
    /// tier can only be used from within OpenCode") and `RegionError`, Cloudflare's
    /// "Model access is disabled".
    ///
    /// Provider-scoped on purpose: the key is working, so blaming it retired a good
    /// credential for something switching keys could never fix.
    ModelNotEntitled,
    /// Authentication failed (401/403), mark key as invalid
    AuthenticationFailed,
    /// Network/connection error
    ConnectionError,
    /// Unknown error
    Unknown,
}

/// Which health tracker (if any) an error kind is allowed to penalize.
///
/// This is what keeps multi-key failover working: a key-scoped error (bad
/// credential, per-key quota) opens only that key's breaker, so the provider's
/// other keys stay in rotation. A provider-scoped error opens the
/// provider+model breaker without blaming any individual key.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureScope {
    /// Do not record anywhere — the request itself is at fault.
    None,
    /// Only the individual key's breaker.
    Key,
    /// Only the provider+model breaker.
    Provider,
}

/// ⑨ 失败归因标签（provider_moment 思路，litellm）：把入库的 category 字符串
/// 映射为「该错误该归谁」的粗粒度判定，供报表/错误面直接展示——
/// 渠道瞬时故障（重试/冷却可解）vs 请求侧问题（换渠道也没用）vs 系统侧。
/// 零迁移：scope 是 category 的纯函数，读取端映射即可覆盖历史数据。
pub fn scope_label(category: &str) -> &'static str {
    match category {
        // 渠道侧瞬时：重试/冷却/换 key 可解——重试预算该花在这里
        // （含 model_errors 表的短名体系：rate_limit/timeout/upstream——两套
        // category 并存，见 record_model_error 与 GatewayError::category）
        "rate_limited" | "upstream_error" | "provider_unreachable"
        | "empty_response" | "malformed_stream" | "timeout" | "connection"
        | "server_error" | "waf_blocked" | "circuit_open" | "all_providers_failed"
        | "no_keys" | "rate_limit" | "upstream" => "provider_transient",
        // 请求/配置侧：换渠道也无解，归因给调用方或操作者
        "model_not_found" | "model_not_allowed" | "paid_model"
        | "provider_not_found" | "config_error" | "catalog_not_ready"
        | "invalid_request" | "context_length" | "not_found" | "other" => "request_side",
        // 401/403 凭证类：操作者要在 UI 裁决（换 key/下线渠道）
        "auth_failed" | "forbidden" | "auth" => "credential",
        // 未知分类：不猜，如实标注
        _ => "unclassified",
    }
}

impl ErrorKind {
    /// Returns the default cooldown duration for this error kind.
    pub fn default_cooldown(&self) -> Duration {
        match self {
            ErrorKind::RateLimitTransient => Duration::from_secs(60),    // 1 minute
            ErrorKind::UpstreamSharedRateLimit => Duration::from_secs(20), // 20 seconds
            ErrorKind::QuotaExhausted => Duration::from_secs(3600),      // 1 hour
            ErrorKind::ServerError => Duration::from_secs(30),           // 30 seconds
            ErrorKind::Timeout => Duration::from_secs(30),               // 30 seconds
            ErrorKind::ContentPolicy => Duration::from_secs(0),          // immediate fallback
            ErrorKind::ContextWindowExceeded => Duration::from_secs(0),  // immediate fallback
            ErrorKind::RequestInvalid => Duration::from_secs(0),         // immediate fallback
            ErrorKind::AuthenticationFailed => Duration::from_secs(86400), // 24 hours (mark key dead)
            // A plan/tier/region refusal: stop hammering this provider for now, but
            // retry later, because entitlement can change (an upgrade, a different
            // route out) in a way a bad credential never does.
            ErrorKind::ModelNotEntitled => Duration::from_secs(600), // 10 minutes
            ErrorKind::ConnectionError => Duration::from_secs(10),       // 10 seconds
            ErrorKind::Unknown => Duration::from_secs(60),               // 1 minute
        }
    }

    /// Whether an upstream `Retry-After` header is meaningful for this kind.
    ///
    /// Only throttling-shaped failures carry a real "come back at" time. A
    /// credential failure or a plan refusal does not, so honoring the header
    /// there would let one bad upstream response shorten a 24h key death.
    pub fn honors_retry_after(&self) -> bool {
        matches!(
            self,
            ErrorKind::RateLimitTransient
                | ErrorKind::UpstreamSharedRateLimit
                | ErrorKind::QuotaExhausted
                | ErrorKind::ServerError
        )
    }

    /// Cooldown for this kind, honoring an upstream `Retry-After` when present.
    ///
    /// The built-in duration is a **floor**, never a ceiling: a 429 that says
    /// "retry in 300s" must not be retried at 60s, or every throttled request
    /// turns into a burst of retries that burn the same quota. Capped at one
    /// day so a bogus header cannot park a key forever.
    pub fn cooldown_with_retry_after(&self, retry_after: Option<u64>, honor: bool) -> Duration {
        let base = self.default_cooldown();
        if !honor || !self.honors_retry_after() {
            return base;
        }
        match retry_after {
            Some(secs) if secs > 0 => Duration::from_secs(base.as_secs().max(secs.min(86_400))),
            _ => base,
        }
    }

    /// Which tracker is allowed to record a failure for this kind.
    pub fn failure_scope(&self) -> FailureScope {
        match self {
            ErrorKind::RequestInvalid
            | ErrorKind::ContentPolicy
            | ErrorKind::ContextWindowExceeded => FailureScope::None,
            // Key-scoped: these facts are about ONE credential, so only that
            // key's breaker may trip and the rest of the pool keeps rotating.
            //
            // RateLimitTransient belongs here when the pool's keys are separate
            // accounts with separate quotas, which is the case for every
            // provider in this deployment: a 429 then means *this account* is
            // throttled, and the correct answer is to rotate to a sibling key
            // that still has headroom. Scoping it to the provider instead made
            // the router skip that provider+model for the whole cooldown and
            // fail over to a different provider, stranding five healthy
            // sibling accounts on the strength of one key's throttle.
            //
            // A limit that genuinely belongs to a *shared* upstream pool is a
            // different fact — no key can fix it — and is classified separately
            // as UpstreamSharedRateLimit below.
            ErrorKind::RateLimitTransient
            | ErrorKind::AuthenticationFailed
            | ErrorKind::QuotaExhausted => FailureScope::Key,
            // Provider-scoped: switching keys cannot help with a shared-pool
            // limit or a sick endpoint, so only the provider+model breaker
            // records these.
            ErrorKind::UpstreamSharedRateLimit
            | ErrorKind::ServerError
            | ErrorKind::ModelNotEntitled
            | ErrorKind::Unknown => FailureScope::Provider,
            // P0-5（2026-11-25，对齐 RateLimitTransient 先例）：
            // Timeout/ConnectionError 改为 key 级作用域——单把 key 超时只 bench 那
            // 把 key（key 级熔断 + key 池 transient 60s 档），provider 级全挂兜底由 key
            // 池聚合冷却（provider_aggregate_cooldown，默认 120s）覆盖，杜绝 nvidia
            // provider 级熔断 600s bench 4 把 key 连坐的事故。
            ErrorKind::Timeout | ErrorKind::ConnectionError => FailureScope::Key,
        }
    }

    /// Whether recording this failure on an individual key's breaker is correct.
    pub fn penalizes_key(&self) -> bool {
        self.failure_scope() == FailureScope::Key
    }

    /// Whether recording this failure on the provider+model breaker is correct.
    pub fn penalizes_provider(&self) -> bool {
        self.failure_scope() == FailureScope::Provider
    }

    /// Whether this error should trigger an immediate fallback (no retry on same provider).
    pub fn should_fallback_immediately(&self) -> bool {
        matches!(
            self,
            ErrorKind::ContentPolicy
                | ErrorKind::ContextWindowExceeded
                | ErrorKind::AuthenticationFailed
                | ErrorKind::RequestInvalid
                | ErrorKind::UpstreamSharedRateLimit
        )
    }

    /// Whether this error is retryable on the same provider (with backoff).
    pub fn is_retryable_on_same_provider(&self) -> bool {
        matches!(
            self,
            ErrorKind::RateLimitTransient
                | ErrorKind::ServerError
                | ErrorKind::Timeout
                | ErrorKind::ConnectionError
                | ErrorKind::Unknown
        )
    }
}

/// Detect an out-of-credits body (any status). Kept in one place so the
/// 429 classifier and the `GatewayError` classifier cannot drift apart — a
/// 429 that says `insufficient balance` is a terminal quota fact, not a
/// transient rate limit, and must bench the key immediately.
pub fn is_quota_exhausted_body(body_lower: &str) -> bool {
    body_lower.contains("insufficient balance")
        || body_lower.contains("balance is insufficient")
        || body_lower.contains("insufficient funds")
        || body_lower.contains("insufficient credits")
        || body_lower.contains("quota exceeded")
        || body_lower.contains("quota exhausted")
        || body_lower.contains("quota has been exceeded")
        || body_lower.contains("monthly limit")
        || body_lower.contains("billing")
        || body_lower.contains("credit balance")
        || body_lower.contains("credits exhausted")
        || body_lower.contains("daily free allocation")
        || body_lower.contains("free-models-per-day")
        || body_lower.contains("free models per day")
        || body_lower.contains("out of credits")
        || body_lower.contains("no credits left")
}

/// Detect an upstream *shared pool* rate limit: the quota belongs to the
/// provider's shared free pool, not to our key. OpenRouter reports this as
/// `"limit_source":"upstream_provider_shared_pool"`.
pub fn is_upstream_shared_rate_limit(body_lower: &str) -> bool {
    body_lower.contains("upstream_provider_shared_pool")
        || body_lower.contains("shared_pool")
        || body_lower.contains("shared pool")
        || body_lower.contains("model_concurrency_rate_limit_exceeded")
        || body_lower.contains("rate-limited upstream")
}

/// Detect a request-shape error: the caller sent something the upstream could
/// not translate into a request (bad tool schema, bad parameter type, ...).
/// These are never the provider's or the key's fault.
pub fn is_request_shape_error(body_lower: &str) -> bool {
    body_lower.contains("failed to translate request")
        || body_lower.contains("unsupported schema keyword")
        || body_lower.contains("invalid_request_error")
        || body_lower.contains("invalid schema")
        || body_lower.contains("schema validation")
        || body_lower.contains("unsupported parameter")
        || body_lower.contains("unknown parameter")
        || body_lower.contains("malformed request")
        || body_lower.contains("request body is invalid")
}

/// Detect a *provider-side* availability problem reported with a 4xx status:
/// the model exists but this provider cannot serve it right now. This is not
/// the caller's fault and not the key's fault.
pub fn is_model_unavailable(body_lower: &str) -> bool {
    body_lower.contains("model is unavailable")
        || body_lower.contains("model unavailable")
        || body_lower.contains("model is not available")
        || body_lower.contains("no available channel")
        || body_lower.contains("model is not supported")
        || body_lower.contains("model is not currently available")
}

/// Whether a 403 is the provider refusing this *model* to this account rather than
/// rejecting the credential.
///
/// A credential error is fixed by replacing the key; an entitlement error is not.
/// Treating the latter as authentication failure retired working keys over a plan or
/// region refusal, and the provider bodies are specific enough to separate them.
pub fn is_model_entitlement_denied(body_lower: &str) -> bool {
    body_lower.contains("freetiererror")
        || body_lower.contains("regionerror")
        || body_lower.contains("free tier can only be used")
        || body_lower.contains("not available in your country")
        || body_lower.contains("model access is disabled")
        || body_lower.contains("model_access_disabled")
        || body_lower.contains("not entitled")
        || body_lower.contains("do not have access to this model")
        || body_lower.contains("model is not enabled for")
        // Cloudflare's plan gate: `403` + `code 5035` with
        // "Model is not available on the Workers Free plan". This is a
        // model/plan fact, not a bad credential — classifying it as
        // `AuthenticationFailed` killed the key for 24h over one model.
        || body_lower.contains("workers free plan")
        || body_lower.contains("require_workers_paid")
        || body_lower.contains("not available on the free plan")
        || body_lower.contains("not available on the paid plan")
}

/// Classify an HTTP response into an ErrorKind.
pub fn classify_error(status: u16, _headers: &reqwest::header::HeaderMap, body: &str) -> ErrorKind {
    match status {
        429 => {
            let body_lower = body.to_lowercase();
            if is_upstream_shared_rate_limit(&body_lower) {
                // The provider's shared pool is throttled — not our key's quota.
                ErrorKind::UpstreamSharedRateLimit
            } else if is_quota_exhausted_body(&body_lower) {
                ErrorKind::QuotaExhausted
            } else {
                ErrorKind::RateLimitTransient
            }
        }
        400 | 404 | 405 | 406 | 415 | 422 => {
            let body_lower = body.to_lowercase();
            if body_lower.contains("content policy")
                || body_lower.contains("refusal")
                || body_lower.contains("safety")
                || body_lower.contains("violation")
            {
                ErrorKind::ContentPolicy
            } else if body_lower.contains("context length")
                || body_lower.contains("max tokens")
                || body_lower.contains("token limit")
                || body_lower.contains("context window")
                || body_lower.contains("too long")
            {
                ErrorKind::ContextWindowExceeded
            } else if is_model_unavailable(&body_lower) {
                // The provider cannot serve this model right now: a
                // provider-scoped problem, so open the provider+model breaker
                // without blaming the caller or the key.
                ErrorKind::ServerError
            } else {
                // Any other 4xx in this range is a request-shape problem:
                // syntactically valid HTTP, semantically unusable request.
                // `is_request_shape_error` documents the recognised signatures.
                let _shape_hint = is_request_shape_error(&body_lower);
                ErrorKind::RequestInvalid
            }
        }
        401 => {
            if is_model_entitlement_denied(&body.to_lowercase()) {
                ErrorKind::ModelNotEntitled
            } else {
                ErrorKind::AuthenticationFailed
            }
        }
        403 => {
            // Router calls can supply GatewayError's Display form. Use the same
            // upstream evidence and boundaries as KeyHub's raw-message checks.
            use crate::error::ForbiddenKind;
            let body = body.strip_prefix("HTTP error 403: ").unwrap_or(body);
            match crate::error::classify_forbidden(body) {
                ForbiddenKind::Credential => ErrorKind::AuthenticationFailed,
                ForbiddenKind::Quota => ErrorKind::QuotaExhausted,
                ForbiddenKind::Model | ForbiddenKind::Region => ErrorKind::ModelNotEntitled,
                // Non-penalizing 4xx: a proxy or vague upstream refusal does not
                // establish a broken key, model, or caller. Wire 403 is unchanged.
                ForbiddenKind::Waf | ForbiddenKind::Unattributed => ErrorKind::RequestInvalid,
            }
        }
        500..=599 => {
            // C3（2026-11-20）：reqwest 发送层失败经 GatewayError::Reqwest 的
            // http_status() 兜底成 500，落在这里无条件归 ServerError——`_` 分支
            // 的连接关键词永远轮不到，账本 236 条连接级失败按阈值 5/恢复 30s
            // 的短档计，间歇退化模型整天关不住。先认连接签名再回退。
            let body_lower = body.to_lowercase();
            if body_lower.contains("error sending request")
                || body_lower.contains("dns")
                || body_lower.contains("connection refused")
                || body_lower.contains("connection reset")
                || body_lower.contains("connection error")
                || body_lower.contains("network is unreachable")
                || body_lower.contains("tls")
            {
                ErrorKind::ConnectionError
            } else if body_lower.contains("timeout")
                || body_lower.contains("timed out")
                || body_lower.contains("deadline exceeded")
            {
                // C3：GatewayError::Timeout 的 http_status()=504 也落这里。
                // 没有这条，ErrorKind::Timeout 在熔断路径上是死类型——
                // 30s 流超时全被当 ServerError（阈值 5/30s）计。
                ErrorKind::Timeout
            } else {
                ErrorKind::ServerError
            }
        }
        _ => {
            // Check for timeout-like errors in body
            let body_lower = body.to_lowercase();
            if body_lower.contains("timeout")
                || body_lower.contains("timed out")
                || body_lower.contains("deadline exceeded")
            {
                ErrorKind::Timeout
            } else if body_lower.contains("connection")
                || body_lower.contains("connect")
                || body_lower.contains("dns")
                || body_lower.contains("network")
            {
                ErrorKind::ConnectionError
            } else {
                ErrorKind::Unknown
            }
        }
    }
}

/// Parse a Go-style duration as used by Groq's reset headers.
///
/// Accepts `7.66s`, `2m59.56s`, `1h2m3s`, `500ms`.
fn parse_go_duration_seconds(value: &str) -> Option<u64> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }

    let mut total = 0.0f64;
    let mut number = String::new();
    let mut saw_unit = false;
    let mut chars = value.chars().peekable();

    while let Some(ch) = chars.next() {
        if ch.is_ascii_digit() || ch == '.' {
            number.push(ch);
            continue;
        }
        let unit = if ch == 'm' && chars.peek() == Some(&'s') {
            chars.next();
            "ms"
        } else {
            match ch {
                'h' => "h",
                'm' => "m",
                's' => "s",
                _ => return None,
            }
        };
        let amount: f64 = number.parse().ok()?;
        number.clear();
        total += match unit {
            "h" => amount * 3600.0,
            "m" => amount * 60.0,
            "s" => amount,
            "ms" => amount / 1000.0,
            _ => return None,
        };
        saw_unit = true;
    }

    // A trailing bare number is not a duration.
    if saw_unit && number.is_empty() {
        Some(total.round() as u64)
    } else {
        None
    }
}

/// Extract retry-after seconds from response headers.
///
/// Handles `Retry-After` (seconds or HTTP-date), `X-RateLimit-Reset` (unix
/// timestamp), provider reset headers expressed as a *duration* (Groq), and
/// `X-RateLimit-Reset-Request` (milliseconds).
///
/// The duration case matters: Groq reports `x-ratelimit-reset-requests:
/// 2m59.56s` (its RPD reset) and `x-ratelimit-reset-tokens: 7.66s`. Those are
/// not epochs, so a parser that only understands `x-ratelimit-reset` as a
/// timestamp matches nothing on Groq and silently discards its most useful
/// signal.
pub fn extract_retry_after(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    // Try Retry-After header (seconds)
    if let Some(val) = headers.get("retry-after") {
        if let Ok(s) = val.to_str() {
            if let Ok(secs) = s.parse::<u64>() {
                return Some(secs.min(3600)); // Cap at 1 hour
            }
            // Try HTTP-date format
            if let Ok(date) = httpdate::parse_http_date(s) {
                let now = std::time::SystemTime::now();
                if date > now {
                    if let Ok(duration) = date.duration_since(now) {
                        return Some(duration.as_secs().min(3600));
                    }
                }
            }
        }
    }

    // Try X-RateLimit-Reset (unix timestamp)
    if let Some(val) = headers.get("x-ratelimit-reset") {
        if let Ok(s) = val.to_str() {
            if let Ok(reset_ts) = s.parse::<u64>() {
                let now = chrono::Utc::now().timestamp() as u64;
                if reset_ts > now {
                    return Some((reset_ts - now).min(3600));
                }
            }
        }
    }

    // Try provider reset headers expressed as a duration (Groq).
    for header in ["x-ratelimit-reset-requests", "x-ratelimit-reset-tokens"] {
        if let Some(val) = headers.get(header) {
            if let Ok(s) = val.to_str() {
                if let Some(secs) = parse_go_duration_seconds(s) {
                    return Some(secs.min(3600));
                }
            }
        }
    }

    // Try X-RateLimit-Reset-Request (milliseconds, some providers)
    if let Some(val) = headers.get("x-ratelimit-reset-request") {
        if let Ok(s) = val.to_str() {
            if let Ok(reset_ms) = s.parse::<u64>() {
                let now_ms = chrono::Utc::now().timestamp_millis() as u64;
                if reset_ms > now_ms {
                    return Some(((reset_ms - now_ms) / 1000).min(3600));
                }
            }
        }
    }

    None
}

/// Combined classification result for routing decisions.
#[derive(Debug, Clone)]
pub struct ClassifiedError {
    pub kind: ErrorKind,
    pub retry_after: Option<u64>,
    pub should_fallback: bool,
    pub cooldown_seconds: u64,
}

impl ClassifiedError {
    pub fn new(status: u16, headers: &reqwest::header::HeaderMap, body: &str) -> Self {
        let kind = classify_error(status, headers, body);
        let retry_after = extract_retry_after(headers);
        let should_fallback = kind.should_fallback_immediately();
        let cooldown_seconds = retry_after.unwrap_or_else(|| kind.default_cooldown().as_secs());

        Self {
            kind,
            retry_after,
            should_fallback,
            cooldown_seconds,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn c3_reqwest_connect_failure_is_connection_error_not_server_error() {
        // C3（2026-11-20）回归：reqwest 连接层失败被 GatewayError::Reqwest 的
        // http_status() 兜底成 500 → 落进 500..=599 无条件归 ServerError，
        // 连接类关键词分支永远到不了——账本 236 条连接级失败因此全天散布、
        // 熔断按 ServerError 阈值 5/恢复 30s 计，退化模型关不住。
        let h = reqwest::header::HeaderMap::new();
        assert_eq!(
            classify_error(
                500,
                &h,
                "Reqwest error: error sending request for url \n(https://integrate.api.nvidia.com/v1/chat/completions)"
            ),
            ErrorKind::ConnectionError,
            "reqwest 发送层失败必须归连接类"
        );
        assert_eq!(
            classify_error(500, &h, "error sending request: dns failure"),
            ErrorKind::ConnectionError
        );
        assert_eq!(
            classify_error(500, &h, "connection refused by host"),
            ErrorKind::ConnectionError
        );
        // 反证：真·上游 5xx 不误伤（不带连接签名）
        assert_eq!(classify_error(502, &h, "bad gateway"), ErrorKind::ServerError);
        // C3 另一半：流超时经 http_status()=504 也必须归 Timeout 类
        assert_eq!(
            classify_error(504, &h, "Timeout: first stream chunk not received within 30s"),
            ErrorKind::Timeout,
            "ErrorKind::Timeout 不能是熔断路径上的死类型"
        );
        assert_eq!(
            classify_error(500, &h, r#"{"error":{"message":"upstream overloaded"}}"#),
            ErrorKind::ServerError,
            "普通 5xx 必须仍归 ServerError"
        );
    }


    #[test]
    fn retry_after_extends_the_floor_but_never_shortens_it() {
        // A 429 saying "retry in 300s" must not be retried at 60s: the retry
        // would land on the same exhausted quota and burn another request.
        let kind = ErrorKind::RateLimitTransient;
        assert_eq!(
            kind.cooldown_with_retry_after(Some(300), true).as_secs(),
            300
        );
        // A header that is shorter than the floor must not shorten it.
        assert_eq!(kind.cooldown_with_retry_after(Some(5), true).as_secs(), 60);
        // No header → the floor.
        assert_eq!(kind.cooldown_with_retry_after(None, true).as_secs(), 60);
        // Opted out → the header is ignored entirely.
        assert_eq!(
            kind.cooldown_with_retry_after(Some(300), false).as_secs(),
            60
        );
    }

    #[test]
    fn retry_after_is_capped_so_a_bogus_header_cannot_park_a_key() {
        let kind = ErrorKind::RateLimitTransient;
        assert_eq!(
            kind.cooldown_with_retry_after(Some(999_999), true).as_secs(),
            86_400
        );
    }

    #[test]
    fn retry_after_does_not_affect_credential_failures() {
        // A 401/403 body can contain a "retry after" string; honoring it would
        // let one bad response shorten a 24h key death.
        assert!(!ErrorKind::AuthenticationFailed.honors_retry_after());
        assert_eq!(
            ErrorKind::AuthenticationFailed
                .cooldown_with_retry_after(Some(30), true)
                .as_secs(),
            86_400
        );
        assert!(!ErrorKind::ModelNotEntitled.honors_retry_after());
        assert!(!ErrorKind::RequestInvalid.honors_retry_after());
    }

    #[test]
    fn quota_exhausted_honors_retry_after_instead_of_a_fixed_hour() {
        // OpenRouter's free-tier reset is a real wall-clock time; a flat 3600s
        // overshoots or undershoots depending on when the request landed.
        assert_eq!(
            ErrorKind::QuotaExhausted
                .cooldown_with_retry_after(Some(120), true)
                .as_secs(),
            3600
        );
        assert_eq!(
            ErrorKind::QuotaExhausted
                .cooldown_with_retry_after(Some(7200), true)
                .as_secs(),
            7200
        );
    }

    #[test]
    fn entitlement_refusals_never_bench_the_key() {
        // Bodies measured in production from OpenCode and Cloudflare.
        for body in [
            r#"{"type":"error","error":{"type":"FreeTierError","message":"OpenCode's free tier can only be used from within OpenCode."}}"#,
            r#"{"type":"error","error":{"type":"RegionError","message":"This model is not available in your country"}}"#,
            r#"{"error":{"type":"server_error","message":"Upstream request failed: Model access is disabled"}}"#,
            // Cloudflare Workers AI, measured: a free-plan account asking for a
            // `require_workers_paid` model. `403` + `code 5035`.
            r#"{"success":false,"errors":[{"code":5035,"message":"Model is not available on the Workers Free plan"}],"result":null}"#,
        ] {
            let kind = classify_error(403, &reqwest::header::HeaderMap::new(), body);
            assert_eq!(kind, ErrorKind::ModelNotEntitled, "body was: {body}");
            assert!(
                !kind.penalizes_key(),
                "a plan/tier/region refusal says nothing about the credential, so it must not bench the key"
            );
            assert!(kind.penalizes_provider());
        }

        // A genuine credential failure must still blame the key, or a dead key would
        // stay in rotation forever.
        let expired = classify_error(
            401,
            &reqwest::header::HeaderMap::new(),
            r#"{"error":{"type":"authentication_error","code":"api_key_expired","message":"This API key has expired."}}"#,
        );
        assert_eq!(expired, ErrorKind::AuthenticationFailed);
        assert!(expired.penalizes_key());
    }
    use reqwest::header::HeaderMap;

    #[test]
    fn test_classify_rate_limit_transient() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", "30".parse().unwrap());
        let err = classify_error(429, &headers, "Rate limit exceeded");
        assert_eq!(err, ErrorKind::RateLimitTransient);
        // Every key in this deployment is a separate account with its own
        // quota, so a throttle is a fact about one credential: bench that key
        // and rotate to a sibling that still has headroom.
        assert!(
            err.penalizes_key(),
            "a per-key throttle must take that key out of rotation"
        );
        assert!(
            !err.penalizes_provider(),
            "a per-key throttle must not abandon the provider and its healthy siblings"
        );
    }

    #[test]
    fn test_classify_quota_exhausted() {
        let headers = HeaderMap::new();
        let err = classify_error(429, &headers, "Monthly quota exhausted");
        assert_eq!(err, ErrorKind::QuotaExhausted);
    }

    #[test]
    fn test_insufficient_balance_is_quota_exhausted_not_rate_limited() {
        // modelscope returns 429 with `{"error":{"message":"insufficient balance"}}`.
        // Classifying it as a transient rate limit benched the key for 30s and
        // the next request walked straight back into the same dead balance.
        let headers = HeaderMap::new();
        let err = classify_error(
            429,
            &headers,
            r#"{"error":{"message":"insufficient balance","request_id":"x"}}"#,
        );
        assert_eq!(err, ErrorKind::QuotaExhausted);
        assert!(err.penalizes_key());
        assert_eq!(err.default_cooldown().as_secs(), 3600);
    }

    #[test]
    fn test_classify_content_policy() {
        let headers = HeaderMap::new();
        let err = classify_error(400, &headers, "Content policy violation: refusal");
        assert_eq!(err, ErrorKind::ContentPolicy);
    }

    #[test]
    fn test_classify_context_window() {
        let headers = HeaderMap::new();
        let err = classify_error(400, &headers, "Context length exceeds maximum");
        assert_eq!(err, ErrorKind::ContextWindowExceeded);
    }

    #[test]
    fn test_classify_shared_pool_rate_limit_is_not_key_scoped() {
        let headers = HeaderMap::new();
        let body = r#"{"error":{"code":429,"metadata":{"limit_source":"upstream_provider_shared_pool"}}}"#;
        let err = classify_error(429, &headers, body);
        assert_eq!(err, ErrorKind::UpstreamSharedRateLimit);
        assert!(!err.penalizes_key(), "shared-pool limits must not blame a key");
        assert!(err.penalizes_provider());
    }

    #[test]
    fn test_classify_tool_schema_error_is_request_invalid() {
        let headers = HeaderMap::new();
        let body = r#"failed to translate request: folding the request grammar: tool "design_component" parameter schema: parameter "artifactPath": unsupported schema keyword "minLength""#;
        let err = classify_error(400, &headers, body);
        assert_eq!(err, ErrorKind::RequestInvalid);
        assert_eq!(err.failure_scope(), FailureScope::None);
        assert!(!err.penalizes_key());
        assert!(!err.penalizes_provider());
    }

    #[test]
    fn test_classify_model_unavailable_400_is_provider_scoped() {
        let headers = HeaderMap::new();
        let err = classify_error(400, &headers, "Upstream request failed: Model is unavailable.");
        assert_eq!(err, ErrorKind::ServerError);
        assert!(err.penalizes_provider());
        assert!(
            !err.penalizes_key(),
            "a provider availability gap is not the key's fault"
        );
    }

    #[test]
    fn test_classify_auth_failed_is_key_scoped() {
        let headers = HeaderMap::new();
        let err = classify_error(401, &headers, "Invalid API key");
        assert_eq!(err, ErrorKind::AuthenticationFailed);
        assert!(err.penalizes_key());
        assert!(
            !err.penalizes_provider(),
            "one bad credential must not open the shared provider breaker"
        );
    }

    #[test]
    fn test_classify_server_error_is_provider_scoped() {
        let headers = HeaderMap::new();
        let err = classify_error(503, &headers, "upstream exploded");
        assert_eq!(err, ErrorKind::ServerError);
        assert!(err.penalizes_provider());
        assert!(
            !err.penalizes_key(),
            "a 5xx is not the key's fault — other keys must stay in rotation"
        );
    }

    #[test]
    fn p05_timeout_and_connection_error_are_key_scoped() {
        // P0-5（2026-11-25）：Timeout/ConnectionError 对齐 RateLimitTransient 改
        // Key 级作用域。level 门控在此——chat.rs 见 penalizes_provider()==false 就
        // 不再对 provider 级熔断（nvidia::<model>）调 record_failure，改由 key 级
        // 兜底（key_circuit_breaker + key 池 60s 档 + provider 聚合 120s），杜绝
        // nvidia 4 把 key 被 600s 全渠道 bench 连坐健康 sibling 的事故。
        for kind in [ErrorKind::Timeout, ErrorKind::ConnectionError] {
            assert_eq!(
                kind.failure_scope(),
                FailureScope::Key,
                "P0-5：{:?} 应为 Key 级作用域",
                kind
            );
            assert!(kind.penalizes_key(), "P0-5：{:?} penalizes_key", kind);
            assert!(
                !kind.penalizes_provider(),
                "P0-5：{:?} 不应再开 provider 级熔断（否则会全渠道 bench）",
                kind
            );
        }
    }

    #[test]
    fn test_extract_retry_after_seconds() {
        let mut headers = HeaderMap::new();
        headers.insert("retry-after", "45".parse().unwrap());
        let ra = extract_retry_after(&headers);
        assert_eq!(ra, Some(45));
    }

    #[test]
    fn test_parse_go_duration_seconds() {
        assert_eq!(parse_go_duration_seconds("7.66s"), Some(8));
        assert_eq!(parse_go_duration_seconds("2m59.56s"), Some(180));
        assert_eq!(parse_go_duration_seconds("1h2m3s"), Some(3723));
        assert_eq!(parse_go_duration_seconds("500ms"), Some(1));
        assert_eq!(
            parse_go_duration_seconds("30"),
            None,
            "a bare number is a duration-less value, not a duration"
        );
        assert_eq!(parse_go_duration_seconds(""), None);
        assert_eq!(parse_go_duration_seconds("bogus"), None);
    }

    #[test]
    fn test_extract_retry_after_groq_duration_headers() {
        // Groq reports its RPD reset as a duration, not as an epoch. Ignoring
        // these headers throws away the provider's own reset hint.
        let mut headers = HeaderMap::new();
        headers.insert("x-ratelimit-reset-requests", "2m59.56s".parse().unwrap());
        headers.insert("x-ratelimit-reset-tokens", "7.66s".parse().unwrap());
        assert_eq!(extract_retry_after(&headers), Some(180));

        let mut tokens_only = HeaderMap::new();
        tokens_only.insert("x-ratelimit-reset-tokens", "7.66s".parse().unwrap());
        assert_eq!(extract_retry_after(&tokens_only), Some(8));
    }

    #[test]
    fn test_extract_retry_after_ratelimit_reset() {
        let mut headers = HeaderMap::new();
        let future_ts = (chrono::Utc::now().timestamp() + 120) as u64;
        headers.insert("x-ratelimit-reset", future_ts.to_string().parse().unwrap());
        let ra = extract_retry_after(&headers);
        assert_eq!(ra, Some(120));
    }
}
#[cfg(test)]
mod concurrency_scope_regression {
    use super::*;
    #[test]
    fn explicit_model_capacity_is_not_a_key_quota() {
        let kind = classify_error(429, &reqwest::header::HeaderMap::new(),
            "model_concurrency_rate_limit_exceeded: Model is at capacity");
        assert_eq!(kind, ErrorKind::UpstreamSharedRateLimit);
        assert!(!kind.penalizes_key());
    }
    #[test]
    fn arbitrary_limit_source_does_not_prove_shared_capacity() {
        let kind = classify_error(429, &reqwest::header::HeaderMap::new(),
            r#"{"limit_source":"key"}"#);
        assert_eq!(kind, ErrorKind::RateLimitTransient);
    }
}
