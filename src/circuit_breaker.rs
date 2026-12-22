/// Circuit breaker implementation with half-open state and per-error-kind configuration.
/// Based on rate-limit-shield, Kong, and Bifrost patterns.

use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::Arc;

use crate::error_classifier::{ErrorKind, FailureScope};

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CircuitState {
    Closed,   // Normal operation
    Open,     // Failing fast
    HalfOpen, // Probing for recovery
}

impl std::fmt::Display for CircuitState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CircuitState::Closed => write!(f, "closed"),
            CircuitState::Open => write!(f, "open"),
            CircuitState::HalfOpen => write!(f, "half_open"),
        }
    }
}

/// Configuration for circuit breaker behavior per error kind.
#[derive(Debug, Clone)]
pub struct CircuitBreakerConfig {
    /// Number of failures before opening (per error kind can override)
    pub failure_threshold: u32,
    /// Number of successes in half-open before closing
    pub success_threshold: u32,
    /// Time to stay open before transitioning to half-open
    pub timeout_seconds: u64,
    /// Maximum probes allowed in half-open state
    pub half_open_max_requests: u32,
    /// ⑧ 半开探测窗口（秒）：探测请求可能因超时/客户端断开拿不到成功/失败判定，
    /// 半开计数只增不减会把熔断卡死在 half_open 拒绝态。超过该窗口仍无判定时
    /// 清零计数、重新放行探测。缺省 120s（与全局请求 deadline 同量级）。
    pub half_open_probe_window_secs: u64,
    /// Per-error-kind overrides for failure threshold
    pub per_kind_threshold: std::collections::HashMap<ErrorKind, u32>,
    /// Per-error-kind overrides for cooldown
    pub per_kind_cooldown: std::collections::HashMap<ErrorKind, u64>,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        let mut per_kind_threshold = std::collections::HashMap::new();
        per_kind_threshold.insert(ErrorKind::QuotaExhausted, 1);       // Immediate open
        per_kind_threshold.insert(ErrorKind::AuthenticationFailed, 1); // Immediate open
        // A throttled route is worth stepping away from quickly, but a single
        // blip should not disqualify it.
        per_kind_threshold.insert(ErrorKind::RateLimitTransient, 2);
        per_kind_threshold.insert(ErrorKind::UpstreamSharedRateLimit, 1);
        per_kind_threshold.insert(ErrorKind::ServerError, 5);
        // C3（2026-11-20，用户裁定）：模型级「退化感知」——连续 3 次超时就出池。
        // 旧阈值 5 在间歇退化（约 29% 成功、任何成功即清零计数）下永远攒不满，
        // 且半开探测每轮让真实请求再烧一次 30s 超时。阈值 3 = 连续语义不变。
        per_kind_threshold.insert(ErrorKind::Timeout, 3);
        per_kind_threshold.insert(ErrorKind::ConnectionError, 3);

        let mut per_kind_cooldown = std::collections::HashMap::new();
        per_kind_cooldown.insert(ErrorKind::QuotaExhausted, 3600);      // 1 hour
        per_kind_cooldown.insert(ErrorKind::AuthenticationFailed, 86400); // 24 hours
        per_kind_cooldown.insert(ErrorKind::RateLimitTransient, 20);    // 20 seconds
        per_kind_cooldown.insert(ErrorKind::UpstreamSharedRateLimit, 20); // 20 seconds
        per_kind_cooldown.insert(ErrorKind::ServerError, 30);
        // P0-5（2026-11-25）：Timeout/ConnectionError 已改 key 级作用域（对齐
        // RateLimitTransient 先例）——单把 key 超时只 bench 那把 key，健康 sibling
        // 继续轮转；provider 真全挂由 key 池聚合冷却（provider_aggregate_cooldown，
        // 默认 120s）兜底。故冷却档从 C3 的 600s 降到 60s：
        //   · key 级 60s：间歇退化恢复快 10×，且只锁 1 把 key 不连坐整渠道；
        //   · C3 担心的"探测烧 30s 超时"现由 120s 聚合窗覆盖（12 次跨 key 失败才
        //     触发，远比 60s 单 key 档保守），两者职责分离。
        per_kind_cooldown.insert(ErrorKind::Timeout, 60);
        per_kind_cooldown.insert(ErrorKind::ConnectionError, 60);

        Self {
            failure_threshold: 5,
            success_threshold: 2,
            timeout_seconds: 60,
            half_open_max_requests: 3,
            half_open_probe_window_secs: 120,
            per_kind_threshold,
            per_kind_cooldown,
        }
    }
}

/// An authentication-only breaker has evidence for one exact credential.
#[derive(Debug, PartialEq, Eq)]
struct AuthBreakerOwner {
    provider: String,
    key_id: String,
}

/// Circuit breaker for a single provider/key/model combination.
pub struct CircuitBreaker {
    state: Arc<parking_lot::RwLock<CircuitState>>,
    failure_count: AtomicU32,
    success_count: AtomicU32,
    last_failure_time: AtomicU64, // Unix timestamp
    /// Unix timestamp at which an open circuit may probe again. Derived from
    /// the *per-error-kind* cooldown so a 30s server error and a 24h credential
    /// failure do not share one hard-coded window. 0 = derive from
    /// `last_failure_time + config.timeout_seconds`.
    open_until: AtomicU64,
    /// Present only if the active gate is solely credential-auth evidence.
    /// Read/write under the state lock; never infer the owner from a name.
    auth_open_owner: parking_lot::Mutex<Option<AuthBreakerOwner>>,
    half_open_requests: AtomicU32,
    probe_epoch: AtomicU64,
    /// ⑧ 最近一次放行半开探测的时刻（Unix 秒）：活锁自救的窗口基准
    last_probe_at: AtomicU64,
    config: CircuitBreakerConfig,
    name: String, // For logging
}

/// Scoped permit for an actual dispatch. Candidate enumeration never acquires one.
pub(crate) struct ProbePermit {
    breaker: Arc<CircuitBreaker>,
    epoch: Option<u64>,
    admitted_epoch: u64,
}
impl ProbePermit {
    /// Old responses must not close a newer circuit or clear its failures.
    pub(crate) fn success(&self) {
        self.breaker.success_in_epoch(Some(self.admitted_epoch));
    }
}

impl Drop for ProbePermit {
    fn drop(&mut self) {
        if let Some(epoch) = self.epoch {
            let state = self.breaker.state.write();
            if *state == CircuitState::HalfOpen && self.breaker.probe_epoch.load(Ordering::Relaxed) == epoch {
                let _ = self.breaker.half_open_requests.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| Some(n.saturating_sub(1)));
            }
        }
    }
}

impl CircuitBreaker {
    /// Read-only eligibility, including an expired open circuit.
    pub(crate) fn peek(&self) -> (bool, CircuitState) {
        let state = *self.state.read();
        let allowed = match state {
            CircuitState::Closed => true,
            CircuitState::Open => chrono::Utc::now().timestamp() as u64 >= self.open_deadline(),
            CircuitState::HalfOpen => self.half_open_requests.load(Ordering::Relaxed) < self.config.half_open_max_requests.max(1),
        };
        (allowed, state)
    }

    /// Acquire a bounded probe slot only for an actual attempt. Drop releases
    /// cancelled, rejected and completed probes without a timeout-based eviction.
    pub(crate) fn acquire(self: &Arc<Self>) -> Option<ProbePermit> {
        let mut state = self.state.write();
        if *state == CircuitState::Open {
            let now = chrono::Utc::now().timestamp() as u64;
            if now < self.open_deadline() { return None; }
            *state = CircuitState::HalfOpen;
            self.probe_epoch.fetch_add(1, Ordering::Relaxed);
            self.half_open_requests.store(0, Ordering::Relaxed);
            self.success_count.store(0, Ordering::Relaxed);
            tracing::info!(circuit = %self.name, stage = "probe_admission", "Circuit breaker transitioned to half-open");
        }
        let epoch = if *state == CircuitState::HalfOpen {
            if self.half_open_requests.load(Ordering::Relaxed) >= self.config.half_open_max_requests.max(1) {
                return None;
            }
            self.half_open_requests.fetch_add(1, Ordering::Relaxed);
            Some(self.probe_epoch.load(Ordering::Relaxed))
        } else { None };
        Some(ProbePermit { breaker: self.clone(), epoch, admitted_epoch: self.probe_epoch.load(Ordering::Relaxed) })
    }

    pub fn new(name: impl Into<String>, config: CircuitBreakerConfig) -> Self {
        Self {
            state: Arc::new(parking_lot::RwLock::new(CircuitState::Closed)),
            failure_count: AtomicU32::new(0),
            success_count: AtomicU32::new(0),
            last_failure_time: AtomicU64::new(0),
            open_until: AtomicU64::new(0),
            auth_open_owner: parking_lot::Mutex::new(None),
            half_open_requests: AtomicU32::new(0),
            probe_epoch: AtomicU64::new(0),
            last_probe_at: AtomicU64::new(0),
            config,
            name: name.into(),
        }
    }

    /// Get current state (cheap read).
    pub fn state(&self) -> CircuitState {
        *self.state.read()
    }

    /// Seconds remaining before an open circuit becomes probeable.
    /// Returns 0 for closed/half-open circuits or when the deadline has passed.
    pub fn cooldown_remaining_secs(&self) -> u64 {
        if *self.state.read() != CircuitState::Open {
            return 0;
        }
        let now = chrono::Utc::now().timestamp() as u64;
        self.open_deadline().saturating_sub(now)
    }

    /// The timestamp at which this breaker may leave the open state.
    fn open_deadline(&self) -> u64 {
        let open_until = self.open_until.load(Ordering::Relaxed);
        if open_until > 0 {
            open_until
        } else {
            self.last_failure_time
                .load(Ordering::Relaxed)
                .saturating_add(self.config.timeout_seconds)
        }
    }

    /// Check if request should be allowed (fast path).
    /// Returns (allowed, state).
    pub fn check(&self) -> (bool, CircuitState) {
        let state = *self.state.read();

        match state {
            CircuitState::Closed => (true, state),
            CircuitState::Open => {
                // Check if the per-kind cooldown has elapsed to transition to
                // half-open.
                let now = chrono::Utc::now().timestamp() as u64;
                let deadline = self.open_deadline();

                if now >= deadline {
                    // Transition to half-open
                    let mut state_write = self.state.write();
                    if *state_write == CircuitState::Open {
                        *state_write = CircuitState::HalfOpen;
                        self.probe_epoch.fetch_add(1, Ordering::Relaxed);
                        self.half_open_requests.store(0, Ordering::Relaxed);
                        self.success_count.store(0, Ordering::Relaxed);
                        tracing::info!(circuit = %self.name, "Circuit breaker transitioned to half-open");
                        (true, CircuitState::HalfOpen)
                    } else {
                        (true, *state_write)
                    }
                } else {
                    (false, CircuitState::Open)
                }
            }
            CircuitState::HalfOpen => {
                // ⑧ Allow limited probes——带活锁自救：探测请求可能因上游超时或
                // 客户端断开而拿不到任何判定（success/failure 都不会被记录），
                // 计数只增不减会把熔断永久卡死在 half_open 拒绝态。超过探测
                // 窗口仍无判定时清零计数、重新放行一批探测。
                let now = chrono::Utc::now().timestamp() as u64;
                let current = self.half_open_requests.load(Ordering::Relaxed);
                if current < self.config.half_open_max_requests {
                    self.last_probe_at.store(now, Ordering::Relaxed);
                    self.half_open_requests.fetch_add(1, Ordering::Relaxed);
                    (true, CircuitState::HalfOpen)
                } else if now.saturating_sub(self.last_probe_at.load(Ordering::Relaxed))
                    > self.config.half_open_probe_window_secs
                {
                    tracing::warn!(
                        circuit = %self.name,
                        window_secs = self.config.half_open_probe_window_secs,
                        "Half-open probes stuck without verdict; evicting for recovery"
                    );
                    self.half_open_requests.store(0, Ordering::Relaxed);
                    self.last_probe_at.store(now, Ordering::Relaxed);
                    self.half_open_requests.fetch_add(1, Ordering::Relaxed);
                    (true, CircuitState::HalfOpen)
                } else {
                    (false, CircuitState::HalfOpen)
                }
            }
        }
    }

    /// Record a successful request.
    pub fn record_success(&self) {
        self.success_in_epoch(None);
    }

    fn success_in_epoch(&self, expected: Option<u64>) {
        let mut state = self.state.write();
        if expected.is_some_and(|epoch| epoch != self.probe_epoch.load(Ordering::Relaxed)) { return; }
        match *state {
            CircuitState::Closed => self.failure_count.store(0, Ordering::Relaxed),
            CircuitState::HalfOpen => {
                let successes = self.success_count.fetch_add(1, Ordering::Relaxed) + 1;
                if successes >= self.config.success_threshold {
                    *state = CircuitState::Closed;
                    *self.auth_open_owner.lock() = None;
                    self.failure_count.store(0, Ordering::Relaxed);
                    self.half_open_requests.store(0, Ordering::Relaxed);
                    self.probe_epoch.fetch_add(1, Ordering::Relaxed);
                    tracing::info!(circuit = %self.name, "Circuit breaker closed after recovery");
                }
            }
            CircuitState::Open => {}
        }
    }

    /// Record a failure with error kind for intelligent threshold/cooldown.
    ///
    /// Kinds whose `failure_scope` is `None` (request-shape and content-policy
    /// errors) are dropped entirely: the caller's own request is at fault, so
    /// no breaker may be opened by them.
    pub fn record_failure(&self, kind: ErrorKind) {
        self.record_failure_with_retry_after(kind, None);
    }

    /// Use the same explicit upstream recovery time as KeyHub for key-local
    /// throttling. Do not let a text-derived retry hint shorten this breaker,
    /// or override the local terminal auth/quota policies.
    pub(crate) fn record_key_failure(&self, kind: ErrorKind, error: &crate::error::GatewayError, honor_retry_after: bool,
        provider: &str, api_key: &str,
    ) {
        let delay = match error {
            crate::error::GatewayError::HttpError {
                status: 429, retry_after_seconds: Some(delay), ..
            } if kind == ErrorKind::RateLimitTransient && honor_retry_after
                && *delay > 0 && error.is_key_attributable_failure() => Some(*delay),
            _ => None,
        };
        let auth_owner = if kind == ErrorKind::AuthenticationFailed && error.is_auth_failure() {
            Some(AuthBreakerOwner {
                provider: provider.to_owned(),
                key_id: crate::keyhub::key_fingerprint(api_key),
            })
        } else { None };
        self.record_failure_inner(kind, delay, auth_owner);
    }

    pub(crate) fn record_failure_with_retry_after(&self, kind: ErrorKind, retry_after: Option<u64>) {
        self.record_failure_inner(kind, retry_after, None);
    }

    fn record_failure_inner(&self, kind: ErrorKind, retry_after: Option<u64>, auth_owner: Option<AuthBreakerOwner>) {
        // A confirmed shared-capacity delay is the provider's requested wait,
        // not an estimate of key quota. Do not cap it at the local 300s ceiling.
        let explicit_shared_delay = if kind == ErrorKind::UpstreamSharedRateLimit {
            retry_after.filter(|seconds| *seconds > 0)
        } else { None };
        let explicit_key_delay = if kind == ErrorKind::RateLimitTransient {
            retry_after.filter(|seconds| *seconds > 0)
        } else { None };
        let explicit_delay = explicit_shared_delay.or(explicit_key_delay);
        if kind.failure_scope() == FailureScope::None {
            tracing::debug!(
                circuit = %self.name,
                error_kind = ?kind,
                "Ignoring non-penalizing error kind; circuit untouched"
            );
            return;
        }

        let failure_threshold = self.config.per_kind_threshold
            .get(&kind)
            .copied()
            .unwrap_or(self.config.failure_threshold);

        let cooldown = self.config.per_kind_cooldown
            .get(&kind)
            .copied()
            .unwrap_or(self.config.timeout_seconds);
        // P0-5：transient 族（网络/服务端/限流瞬时错）冷却封顶 300s——半开探测
        // 反复失败时不叠满长档；terminal 族（QuotaExhausted 1h / Auth 24h）不封顶。
        // 注：当前 transient 档已 20~60s（远低于 300），此封顶是「config 覆盖把
        // 某 transient 档调超 300s」时的安全网。完整指数退避（60→120→240 封顶 300）
        // 需 per-circuit reopen 计数+持久化，超出最小 diff，列为后续可选项。
        let cooldown = if matches!(
            kind,
            ErrorKind::Timeout
                | ErrorKind::ConnectionError
                | ErrorKind::ServerError
                | ErrorKind::RateLimitTransient
                | ErrorKind::UpstreamSharedRateLimit
                | ErrorKind::Unknown
        ) {
            cooldown.min(300)
        } else {
            cooldown
        };

        let cooldown = explicit_delay.unwrap_or(cooldown);
        let mut state = self.state.write();
        self.probe_epoch.fetch_add(1, Ordering::Relaxed);
        let failures = self.failure_count.fetch_add(1, Ordering::Relaxed) + 1;
        let now = chrono::Utc::now().timestamp() as u64;
        self.last_failure_time.store(now, Ordering::Relaxed);
        let next = now.saturating_add(cooldown);
        match *state {
            CircuitState::Closed if failures >= failure_threshold || explicit_shared_delay.is_some() => {
                *state = CircuitState::Open;
                *self.auth_open_owner.lock() = auth_owner;
                self.open_until.store(next, Ordering::Relaxed);
                tracing::warn!(circuit = %self.name, error_kind = ?kind, failures,
                    cooldown_seconds = cooldown, cooldown_source = if explicit_delay.is_some() { "upstream_retry_after" } else { "local_policy" },
                    "Circuit breaker opened");
            }
            CircuitState::HalfOpen => {
                *state = CircuitState::Open;
                *self.auth_open_owner.lock() = auth_owner;
                self.open_until.store(next, Ordering::Relaxed);
                tracing::warn!(circuit = %self.name, error_kind = ?kind, cooldown_seconds = cooldown,
                    "Circuit breaker reopened from half-open");
            }
            // A short explicit throttling window must not discard a later
            // terminal credential/quota failure already in flight.
            CircuitState::Open if explicit_delay.is_some()
                || matches!(kind, ErrorKind::QuotaExhausted | ErrorKind::AuthenticationFailed) => {
                self.open_until.fetch_max(next, Ordering::Relaxed);
                // An existing non-auth gate (or a different owner) must not
                // become eligible for an authentication-only manual restore.
                let mut owner = self.auth_open_owner.lock();
                if owner.as_ref() != auth_owner.as_ref() {
                    *owner = None;
                }
            }
            _ => {}
        }
    }

    /// Get current failure count.
    pub fn failure_count(&self) -> u32 {
        self.failure_count.load(Ordering::Relaxed)
    }

    /// Manually reset the circuit breaker (admin action).
    pub fn reset(&self) {
        let mut state = self.state.write();
        self.reset_locked(&mut state);
        tracing::info!(circuit = %self.name, "Circuit breaker manually reset");
    }

    fn reset_locked(&self, state: &mut CircuitState) {
        *state = CircuitState::Closed;
        *self.auth_open_owner.lock() = None;
        self.probe_epoch.fetch_add(1, Ordering::Relaxed);
        self.failure_count.store(0, Ordering::Relaxed);
        self.success_count.store(0, Ordering::Relaxed);
        self.half_open_requests.store(0, Ordering::Relaxed);
        self.open_until.store(0, Ordering::Relaxed);
    }

    fn auth_restore_generation(&self, owner: &AuthBreakerOwner) -> Option<u64> {
        let state = self.state.read();
        if *state == CircuitState::Open && self.auth_open_owner.lock().as_ref() == Some(owner) {
            Some(self.probe_epoch.load(Ordering::Relaxed))
        } else { None }
    }

    fn restore_auth_if_current(&self, owner: &AuthBreakerOwner, generation: u64) -> bool {
        let mut state = self.state.write();
        if *state != CircuitState::Open || self.probe_epoch.load(Ordering::Relaxed) != generation {
            return false;
        }
        let same_owner = self.auth_open_owner.lock().as_ref() == Some(owner);
        if !same_owner { return false; }
        self.reset_locked(&mut state);
        tracing::info!(circuit = %self.name, "Explicit Key restore cleared matching authentication-only circuit");
        true
    }

    /// Restore persisted state (hot restart recovery).
    ///
    /// Only *closed* breakers are restored. Open/half-open circuits are
    /// deliberately discarded on startup: the upstream condition that tripped
    /// them is normally gone by the time the process restarts, and persisting
    /// the open state turns one transient upstream hiccup into a permanent
    /// outage for that model. Use the admin `force-open` endpoint to keep a
    /// circuit down on purpose.
    pub fn restore_state(&self, state: CircuitState, failure_count: u32) {
        if state != CircuitState::Closed {
            tracing::warn!(
                circuit = %self.name,
                persisted_state = ?state,
                persisted_failures = failure_count,
                "Discarding persisted open/half-open circuit state on startup"
            );
            return;
        }
        if failure_count == 0 {
            return;
        }
        self.failure_count.store(failure_count, Ordering::Relaxed);
        tracing::debug!(
            circuit = %self.name,
            failure_count,
            "Circuit breaker failure count restored"
        );
    }

    /// Force open the circuit breaker (admin action).
    pub fn force_open(&self) {
        let mut state = self.state.write();
        *state = CircuitState::Open;
        *self.auth_open_owner.lock() = None;
        self.probe_epoch.fetch_add(1, Ordering::Relaxed);
        let now = chrono::Utc::now().timestamp() as u64;
        self.last_failure_time.store(now, Ordering::Relaxed);
        self.open_until
            .store(now.saturating_add(self.config.timeout_seconds), Ordering::Relaxed);
        tracing::warn!(circuit = %self.name, "Circuit breaker force opened");
    }
}

/// Capture before restoring KeyHub. A late failure/force-open changes the
/// generation, so completion cannot erase an independently newer gate.
pub(crate) struct KeyAuthRestore {
    owner: AuthBreakerOwner,
    breakers: Vec<(Arc<CircuitBreaker>, u64)>,
}
impl KeyAuthRestore {
    pub(crate) fn complete(self) -> usize {
        let Self { owner, breakers } = self;
        breakers.into_iter().filter(|(cb, generation)|
            cb.restore_auth_if_current(&owner, *generation)).count()
    }
}

/// Registry for managing multiple circuit breakers.
/// ⑥ per-provider 覆盖表：渠道名 → 已解析的运行时覆盖配置。
/// get_or_create 时按熔断键前缀（"{provider}::{model}::{fp}"）匹配渠道，
/// 命中即用覆盖字段合成该渠道的熔断配置；未命中=全局缺省（行为不变）。
pub struct ProviderBreakerOverrides(
    pub std::collections::HashMap<String, crate::config::CircuitBreakerConfig>,
);

pub struct CircuitBreakerRegistry {
    breakers: dashmap::DashMap<String, Arc<CircuitBreaker>>,
    default_config: CircuitBreakerConfig,
    /// ⑥ 渠道级熔断覆盖（RwLock 以便 reload；读多写少）
    provider_overrides: std::sync::RwLock<
        std::collections::HashMap<String, CircuitBreakerConfig>,
    >,
}

impl CircuitBreakerRegistry {
    pub fn new(default_config: CircuitBreakerConfig) -> Self {
        Self {
            breakers: dashmap::DashMap::new(),
            default_config,
            provider_overrides: std::sync::RwLock::new(std::collections::HashMap::new()),
        }
    }

    /// ⑥ 装载 per-provider 覆盖（main 启动时从 config 转换而来）
    pub fn set_provider_overrides(
        &self,
        overrides: std::collections::HashMap<String, crate::config::CircuitBreakerConfig>,
    ) {
        let mut resolved = std::collections::HashMap::new();
        for (provider, cfg) in overrides {
            let mut rt = self.default_config.clone();
            rt.failure_threshold = cfg.failure_threshold;
            rt.success_threshold = cfg.success_threshold;
            rt.timeout_seconds = cfg.timeout_seconds;
            rt.half_open_max_requests = cfg.half_open_max_requests;
            rt.half_open_probe_window_secs = cfg.half_open_probe_window_secs;
            for (kind, v) in cfg.per_kind_threshold {
                if let Ok(k) = serde_json::from_value::<crate::error_classifier::ErrorKind>(
                    serde_json::Value::String(kind),
                ) {
                    rt.per_kind_threshold.insert(k, v);
                }
            }
            for (kind, v) in cfg.per_kind_cooldown {
                if let Ok(k) = serde_json::from_value::<crate::error_classifier::ErrorKind>(
                    serde_json::Value::String(kind),
                ) {
                    rt.per_kind_cooldown.insert(k, v);
                }
            }
            resolved.insert(provider, rt);
        }
        if let Ok(mut m) = self.provider_overrides.write() {
            *m = resolved;
        }
    }

    /// Get or create a circuit breaker for the given key.
    pub fn get_or_create(&self, key: &str) -> Arc<CircuitBreaker> {
        // ⑥ 熔断键 "{provider}::{model}::{fp}"：按渠道前缀选配置
        let provider = key.split("::").next().unwrap_or("");
        let cfg = self
            .provider_overrides
            .read()
            .ok()
            .and_then(|m| m.get(provider).cloned())
            .unwrap_or_else(|| self.default_config.clone());
        self.breakers
            .entry(key.to_string())
            .or_insert_with(|| Arc::new(CircuitBreaker::new(key, cfg)))
            .clone()
    }

    /// Get a circuit breaker if it exists.
    pub fn get(&self, key: &str) -> Option<Arc<CircuitBreaker>> {
        self.breakers.get(key).map(|v| v.clone())
    }

    /// Remove a circuit breaker (e.g., when key is removed).
    pub fn remove(&self, key: &str) {
        self.breakers.remove(key);
    }

    /// Only an explicit operator Key restore obtains this snapshot. No
    /// provider/model or quota breaker is selected, even with a similar name.
    pub(crate) fn begin_key_auth_restore(&self, provider: &str, key_id: &str) -> KeyAuthRestore {
        let owner = AuthBreakerOwner { provider: provider.to_owned(), key_id: key_id.to_owned() };
        let breakers = self.breakers.iter().filter_map(|entry| {
            let cb = entry.value();
            cb.auth_restore_generation(&owner).map(|generation| (cb.clone(), generation))
        }).collect();
        KeyAuthRestore { owner, breakers }
    }

    /// Get all circuit breakers for admin UI.
    pub fn all(&self) -> Vec<(String, CircuitState, u32)> {
        self.breakers
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().state(), entry.value().failure_count()))
            .collect()
    }

    /// Snapshot for persistence: only breakers worth restoring (open/half-open
    /// or carrying failures). Fresh closed breakers are omitted to keep
    /// state.json small.
    pub fn persistence_snapshot(&self) -> Vec<CircuitBreakerSnapshot> {
        self.breakers
            .iter()
            .filter(|entry| {
                let cb = entry.value();
                cb.state() != CircuitState::Closed || cb.failure_count() > 0
            })
            .map(|entry| CircuitBreakerSnapshot {
                key: entry.key().clone(),
                state: entry.value().state(),
                failure_count: entry.value().failure_count(),
            })
            .collect()
    }

    /// Restore persisted breaker states. Breakers are created on demand, so
    /// this only applies to entries that already exist or pre-registers them
    /// for future use.
    pub fn restore_from(&self, snapshots: &[CircuitBreakerSnapshot]) {
        let mut discarded = 0usize;
        let mut discarded_legacy = 0usize;
        for snap in snapshots {
            // Legacy adaptive identifiers included the raw credential after
            // a single colon. Never restore or log those identifiers.
            if !snap.key.contains("::") && snap.key.contains(':') {
                discarded_legacy += 1;
                continue;
            }
            if snap.state != CircuitState::Closed {
                discarded += 1;
            }
            let cb = self.get_or_create(&snap.key);
            cb.restore_state(snap.state, snap.failure_count);
        }
        tracing::info!(
            examined = snapshots.len(),
            discarded_open = discarded,
            discarded_legacy,
            "Circuit breaker restore pass complete (open/half-open states are never restored)"
        );
    }
}

/// Serializable circuit breaker state for state.json persistence.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CircuitBreakerSnapshot {
    pub key: String,
    pub state: CircuitState,
    pub failure_count: u32,
}

impl CircuitBreakerRegistry {
    /// Reset all circuit breakers.
    pub fn reset_all(&self) {
        for entry in self.breakers.iter() {
            entry.reset();
        }
    }
}

impl Default for CircuitBreakerRegistry {
    fn default() -> Self {
        Self::new(CircuitBreakerConfig::default())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn p05_timeout_cooldown_60s_not_600s() {
        // P0-5（2026-11-25，取代 C3「超时开模型级熔断 + 600s 长档」）：
        // record_failure 本身不按 level 过滤（只 drop None）——level 门控在 chat.rs 的
        // penalizes_provider()/penalizes_key() 分支（P0-5 把 Timeout 改 Key 级后，
        // chat.rs 不再对 provider 级熔断调 record_failure(Timeout)，改由 key 级兜底）。
        // 本测试只验证冷却值：超时冷却档已从 C3 的 600s 降到 60s（transient 族 300s 封顶）。
        let cb = CircuitBreaker::new("nvidia::z-ai/glm-5.3-flash", CircuitBreakerConfig::default());

        cb.record_failure(ErrorKind::Timeout);
        cb.record_failure(ErrorKind::Timeout);
        assert_eq!(cb.state(), CircuitState::Closed, "2 次未到阈值 3");
        cb.record_failure(ErrorKind::Timeout);
        assert_eq!(cb.state(), CircuitState::Open, "连续 3 次超时开断（阈值 3 不变）");
        assert!(
            cb.cooldown_remaining_secs() <= 65,
            "P0-5：超时冷却应为 60s 档（非 C3 的 600s），实测 {}s",
            cb.cooldown_remaining_secs()
        );

        // 反证 1：中途成功即清零（连续语义不被历史失败污染）
        let cb2 = CircuitBreaker::new("probe::model", CircuitBreakerConfig::default());
        cb2.record_failure(ErrorKind::Timeout);
        cb2.record_failure(ErrorKind::Timeout);
        cb2.record_success();
        cb2.record_failure(ErrorKind::Timeout);
        cb2.record_failure(ErrorKind::Timeout);
        assert_eq!(cb2.state(), CircuitState::Closed, "成功后计数清零：2+2 不构成连续 3");

        // 反证 2：普通上游 5xx 仍走 ServerError 短档（30s），不误拉长
        let cb3 = CircuitBreaker::new("any::model", CircuitBreakerConfig::default());
        for _ in 0..5 {
            cb3.record_failure(ErrorKind::ServerError);
        }
        assert_eq!(cb3.state(), CircuitState::Open);
        assert!(
            cb3.cooldown_remaining_secs() <= 35,
            "ServerError 恢复窗应保持 30s 短档，实测 {}s",
            cb3.cooldown_remaining_secs()
        );
    }

    #[test]
    fn p05_connection_error_cooldown_60s_not_600s() {
        // P0-5（2026-11-25，取代 c3_connection_error_breaker_uses_long_recovery）：
        // 连接错冷却档同超时一起从 600s 降到 60s（transient 族 300s 封顶）。
        let cb = CircuitBreaker::new("nvidia::m", CircuitBreakerConfig::default());

        cb.record_failure(ErrorKind::ConnectionError);
        cb.record_failure(ErrorKind::ConnectionError);
        cb.record_failure(ErrorKind::ConnectionError);
        assert_eq!(cb.state(), CircuitState::Open, "连接级 3 连败开断（阈值 3 不变）");
        assert!(
            cb.cooldown_remaining_secs() <= 65,
            "P0-5：连接错冷却应为 60s 档（非 C3 的 600s），实测 {}s",
            cb.cooldown_remaining_secs()
        );
    }

    #[test]
    fn test_circuit_breaker_basic_flow() {
        let cb = CircuitBreaker::new("test", CircuitBreakerConfig {
            failure_threshold: 3,
            success_threshold: 2,
            timeout_seconds: 1,
            half_open_max_requests: 2,
            half_open_probe_window_secs: 0, // 测试：窗口 0 = 活锁自救立即可用
            // Empty per-kind overrides so failure_threshold applies uniformly.
            per_kind_threshold: std::collections::HashMap::new(),
            per_kind_cooldown: std::collections::HashMap::new(),
        });

        // Initially closed
        assert_eq!(cb.state(), CircuitState::Closed);
        assert!(cb.check().0);

        // Record failures
        cb.record_failure(ErrorKind::ServerError);
        cb.record_failure(ErrorKind::ServerError);
        assert_eq!(cb.state(), CircuitState::Closed);

        cb.record_failure(ErrorKind::ServerError);
        assert_eq!(cb.state(), CircuitState::Open);
        assert!(!cb.check().0);

        // Wait for timeout
        std::thread::sleep(Duration::from_secs(2));

        // Should transition to half-open
        let (allowed, state) = cb.check();
        assert!(allowed);
        assert_eq!(state, CircuitState::HalfOpen);

        // Success in half-open
        cb.record_success();
        cb.record_success(); // Should close after 2 successes
        assert_eq!(cb.state(), CircuitState::Closed);
    }

    #[test]
    fn test_quota_exhausted_immediate_open() {
        let cb = CircuitBreaker::new("test", CircuitBreakerConfig::default());

        // Quota exhausted should open immediately (threshold = 1)
        cb.record_failure(ErrorKind::QuotaExhausted);
        assert_eq!(cb.state(), CircuitState::Open);
    }

    #[test]
    fn test_auth_failed_immediate_open() {
        let cb = CircuitBreaker::new("test", CircuitBreakerConfig::default());

        cb.record_failure(ErrorKind::AuthenticationFailed);
        assert_eq!(cb.state(), CircuitState::Open);
    }

    #[test]
    fn test_request_invalid_never_opens_or_counts() {
        let cb = CircuitBreaker::new("test", CircuitBreakerConfig::default());

        // A malformed client request must never trip any breaker.
        for _ in 0..100 {
            cb.record_failure(ErrorKind::RequestInvalid);
        }

        assert_eq!(cb.state(), CircuitState::Closed);
        assert_eq!(cb.failure_count(), 0);
        assert!(cb.check().0);
    }

    #[test]
    fn test_per_kind_cooldown_governs_open_window() {
        let cb = CircuitBreaker::new("test", CircuitBreakerConfig::default());

        // QuotaExhausted opens at once and carries a 1 hour cooldown, so the
        // open window must reflect that rather than the 60s default.
        cb.record_failure(ErrorKind::QuotaExhausted);
        assert_eq!(cb.state(), CircuitState::Open);
        assert!(
            cb.cooldown_remaining_secs() > 3000,
            "per-kind cooldown must drive the open window, got {}s",
            cb.cooldown_remaining_secs()
        );
        assert!(!cb.check().0);
    }

    #[test]
    fn test_restore_discards_persisted_open_state() {
        let cb = CircuitBreaker::new("test", CircuitBreakerConfig::default());

        cb.restore_state(CircuitState::Open, 21);

        assert_eq!(
            cb.state(),
            CircuitState::Closed,
            "a persisted open circuit must not survive a restart"
        );
        assert_eq!(cb.failure_count(), 0);
        assert!(cb.check().0);
    }

    #[test]
    fn test_restore_keeps_closed_failure_count() {
        let cb = CircuitBreaker::new("test", CircuitBreakerConfig::default());

        cb.restore_state(CircuitState::Closed, 2);

        assert_eq!(cb.state(), CircuitState::Closed);
        assert_eq!(cb.failure_count(), 2);
    }

    #[test]
    fn test_scope_routing_contract() {
        // Key-scoped kinds must not open the shared provider breaker, and
        // provider-scoped kinds must not burn through the key pool.
        assert!(ErrorKind::AuthenticationFailed.penalizes_key());
        assert!(!ErrorKind::AuthenticationFailed.penalizes_provider());

        assert!(ErrorKind::UpstreamSharedRateLimit.penalizes_provider());
        assert!(!ErrorKind::UpstreamSharedRateLimit.penalizes_key());

        assert_eq!(
            ErrorKind::RequestInvalid.failure_scope(),
            FailureScope::None
        );
    }
}
#[cfg(test)]
mod scoped_probe_tests {
    use super::*;
    #[test]
    fn peek_is_read_only_and_cancelled_probe_releases_slot() {
        let cb = Arc::new(CircuitBreaker::new("probe", CircuitBreakerConfig {
            timeout_seconds: 0, half_open_max_requests: 1, ..Default::default()
        }));
        cb.force_open();
        for _ in 0..20 { assert!(cb.peek().0); }
        assert_eq!(cb.state(), CircuitState::Open);
        let permit = cb.acquire().unwrap();
        assert!(cb.acquire().is_none());
        drop(permit);
        assert!(cb.acquire().is_some());
    }
}

#[cfg(test)]
mod outcome_epoch_tests {
    use super::*;
    #[test]
    fn stale_success_cannot_clear_new_failure() {
        let cb = Arc::new(CircuitBreaker::new("epoch", CircuitBreakerConfig::default()));
        let older = cb.acquire().unwrap();
        cb.record_failure(ErrorKind::ServerError);
        let count = cb.failure_count();
        older.success();
        assert_eq!(cb.failure_count(), count);
    }
    #[test]
    fn explicit_key_retry_delay_matches_keyhub_without_shortening_other_gates() {
        use crate::error::GatewayError;
        let short = GatewayError::http_error(429, "key request rate limit reached", Some(5));
        let long = GatewayError::http_error(429, "key request rate limit reached", Some(60));
        let key = Arc::new(CircuitBreaker::new("mock::model::key-a", CircuitBreakerConfig::default()));
        key.record_key_failure(ErrorKind::RateLimitTransient, &short, true, "mock", "fake-key");
        assert_eq!(key.state(), CircuitState::Closed); // unchanged failure threshold
        key.record_key_failure(ErrorKind::RateLimitTransient, &short, true, "mock", "fake-key");
        assert_eq!(key.state(), CircuitState::Open);
        assert!((4..=5).contains(&key.cooldown_remaining_secs()));
        assert!(key.acquire().is_none());
        // A later shorter Retry-After must not shorten an already open gate.
        key.record_key_failure(ErrorKind::RateLimitTransient, &long, true, "mock", "fake-key");
        let long_deadline = key.open_deadline();
        key.record_key_failure(ErrorKind::RateLimitTransient, &short, true, "mock", "fake-key");
        assert_eq!(key.open_deadline(), long_deadline);
        assert!(key.cooldown_remaining_secs() >= 59);
        key.open_until.store(chrono::Utc::now().timestamp() as u64, Ordering::Relaxed);
        assert!(key.acquire().is_some());

        // Body-derived, zero or disabled Retry-After retain the existing
        // per-kind local cooldown. A body text that says "retry in 1s" is
        // not the structured response header used to shorten the breaker.
        for (error, honor) in [
            (GatewayError::http_error(429, "retry in 1 second", None), true),
            (GatewayError::http_error(429, "rate limited", Some(0)), true),
            (GatewayError::http_error(429, "rate limited", Some(1)), false),
        ] {
            let cb = CircuitBreaker::new("key-local-fallback", CircuitBreakerConfig::default());
            cb.record_key_failure(ErrorKind::RateLimitTransient, &error, honor, "mock", "fake-key");
            cb.record_key_failure(ErrorKind::RateLimitTransient, &error, honor, "mock", "fake-key");
            assert!((19..=20).contains(&cb.cooldown_remaining_secs()));
        }
        for (kind, status, body, min) in [
            (ErrorKind::QuotaExhausted, 429, "insufficient balance", 3599),
            (ErrorKind::AuthenticationFailed, 401, "invalid key", 86399),
        ] {
            let cb = CircuitBreaker::new("key-terminal", CircuitBreakerConfig::default());
            let terminal = GatewayError::http_error(status, body, Some(1));
            cb.record_key_failure(kind, &terminal, true, "mock", "fake-key");
            assert!(cb.cooldown_remaining_secs() >= min);
            // A late terminal response while a short throttle is already
            // open must still establish its stronger deadline. A subsequent
            // short upstream delay cannot reduce that deadline.
            let late = CircuitBreaker::new("key-late-terminal", CircuitBreakerConfig::default());
            late.record_key_failure(ErrorKind::RateLimitTransient, &short, true, "mock", "fake-key");
            late.record_key_failure(ErrorKind::RateLimitTransient, &short, true, "mock", "fake-key");
            late.record_key_failure(kind, &terminal, true, "mock", "fake-key");
            assert!(late.cooldown_remaining_secs() >= min);
            let terminal_deadline = late.open_deadline();
            late.record_key_failure(ErrorKind::RateLimitTransient, &short, true, "mock", "fake-key");
            assert_eq!(late.open_deadline(), terminal_deadline);
        }
    }
    #[test]
    fn explicit_restore_only_clears_same_auth_owner_and_generation() {
        use crate::error::GatewayError;
        let auth = GatewayError::http_error(401, "invalid api key", None);
        let quota = GatewayError::http_error(429, "insufficient balance", Some(1));
        let shared = GatewayError::http_error(429, "upstream_provider_shared_pool", Some(90));
        let owner = AuthBreakerOwner {
            provider: "mock".into(), key_id: crate::keyhub::key_fingerprint("fake-a"),
        };
        let wrong_owner = AuthBreakerOwner {
            provider: "mock::other".into(), key_id: owner.key_id.clone(),
        };
        let cb = CircuitBreaker::new("opaque", CircuitBreakerConfig::default());
        cb.record_key_failure(ErrorKind::AuthenticationFailed, &auth, true, "mock", "fake-a");
        let generation = cb.auth_restore_generation(&owner).unwrap();
        assert!(cb.cooldown_remaining_secs() >= 86399);
        assert!(!cb.restore_auth_if_current(&wrong_owner, generation));
        assert!(!cb.restore_auth_if_current(&owner, generation.wrapping_add(1)));
        assert!(cb.restore_auth_if_current(&owner, generation));
        assert_eq!(cb.state(), CircuitState::Closed);
        assert!(cb.auth_restore_generation(&owner).is_none());

        cb.record_key_failure(ErrorKind::AuthenticationFailed, &auth, true, "mock", "fake-a");
        let old = cb.auth_restore_generation(&owner).unwrap();
        cb.record_key_failure(ErrorKind::AuthenticationFailed, &auth, true, "mock", "fake-a");
        assert!(!cb.restore_auth_if_current(&owner, old)); // later auth
        let old = cb.auth_restore_generation(&owner).unwrap();
        cb.record_key_failure(ErrorKind::QuotaExhausted, &quota, true, "mock", "fake-a");
        assert!(!cb.restore_auth_if_current(&owner, old)); // later quota
        assert!(cb.auth_restore_generation(&owner).is_none());

        cb.reset();
        cb.record_key_failure(ErrorKind::QuotaExhausted, &quota, true, "mock", "fake-a");
        cb.record_key_failure(ErrorKind::AuthenticationFailed, &auth, true, "mock", "fake-a");
        assert!(cb.auth_restore_generation(&owner).is_none()); // earlier quota

        cb.reset();
        cb.record_key_failure(ErrorKind::AuthenticationFailed, &auth, true, "mock", "fake-a");
        let old = cb.auth_restore_generation(&owner).unwrap();
        cb.force_open();
        assert!(!cb.restore_auth_if_current(&owner, old));
        assert!(cb.auth_restore_generation(&owner).is_none());

        cb.reset();
        cb.record_failure_with_retry_after(ErrorKind::UpstreamSharedRateLimit, shared.retry_after_seconds());
        assert!(cb.auth_restore_generation(&owner).is_none());
        assert!(cb.cooldown_remaining_secs() >= 89);
    }

    #[test]
    fn registry_restore_uses_recorded_exact_credential_and_preserves_other_breakers() {
        use crate::error::GatewayError;
        let reg = CircuitBreakerRegistry::default();
        let auth = GatewayError::http_error(401, "invalid api key", None);
        let quota = GatewayError::http_error(429, "insufficient balance", None);
        let id = crate::keyhub::key_fingerprint("fake-a");
        let open_auth = |name: &str, provider: &str, key: &str| {
            let cb = reg.get_or_create(name);
            cb.record_key_failure(ErrorKind::AuthenticationFailed, &auth, true, provider, key);
            cb
        };
        let a = open_auth("mock::aliased::model::key", "mock", "fake-a");
        let a2 = open_auth("mock::other-model::key", "mock", "fake-a");
        let sibling = open_auth("mock::sibling::key", "mock", "fake-b");
        let other_provider = open_auth("mock::other::model::key", "mock::other", "fake-a");
        let later = open_auth("mock::later::key", "mock", "fake-a");
        let forced_later = open_auth("mock::force::key", "mock", "fake-a");
        let quota_cb = reg.get_or_create("mock::quota::key");
        quota_cb.record_key_failure(ErrorKind::QuotaExhausted, &quota, true, "mock", "fake-a");
        let provider_cb = reg.get_or_create("mock::model");
        provider_cb.record_failure_with_retry_after(ErrorKind::UpstreamSharedRateLimit, Some(90));
        let ticket = reg.begin_key_auth_restore("mock", &id);
        later.record_key_failure(ErrorKind::AuthenticationFailed, &auth, true, "mock", "fake-a");
        forced_later.force_open();
        let after_capture = open_auth("mock::new::key", "mock", "fake-a");
        assert_eq!(ticket.complete(), 2);
        for cb in [&a, &a2] {
            assert_eq!(cb.state(), CircuitState::Closed);
            assert!(cb.peek().0);
        }
        for cb in [&sibling, &other_provider, &later, &forced_later, &quota_cb, &provider_cb, &after_capture] {
            assert_eq!(cb.state(), CircuitState::Open);
        }
    }

    #[test]
    fn shared_capacity_uses_explicit_retry_delay() {
        let cb = CircuitBreaker::new("capacity", CircuitBreakerConfig::default());
        cb.record_failure_with_retry_after(ErrorKind::UpstreamSharedRateLimit, Some(5));
        assert_eq!(cb.state(), CircuitState::Open);
        assert!(cb.cooldown_remaining_secs() <= 5);
        cb.record_failure_with_retry_after(ErrorKind::UpstreamSharedRateLimit, Some(600));
        assert!(cb.cooldown_remaining_secs() >= 599);
    }
}
