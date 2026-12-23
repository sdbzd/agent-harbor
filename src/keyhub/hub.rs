//! KeyHub：全渠道 key 管理入口（2026-11-23 拆分）
/// - Key recovery after cooldown expiry

use std::sync::atomic::Ordering;

use dashmap::DashMap;

use crate::config::{KeyConfig, KeyTier, RoutingConfig, RoutingStrategy};
use crate::models::{KeyState, KeyStatus};
use crate::error::{GatewayError, GatewayResult};
use super::pool::KeyPool;
use super::selection::*;
use super::types::*;

/// Recheck and clear the paired aggregate state while the same key-pool
/// write lock used by success and failure reporting is held.
fn provider_cooling_locked(
    pool: &KeyPool,
    _keys: &parking_lot::RwLockWriteGuard<'_, Vec<KeyState>>,
    now: u64,
) -> bool {
    let deadline = pool.provider_cooldown_until.load(Ordering::Relaxed);
    if deadline > now {
        return true;
    }
    if deadline != 0 {
        pool.clear_provider_aggregate();
    }
    false
}

/// KeyHub: manages key pools for all providers.
pub struct KeyHub {
    pools: DashMap<String, KeyPool>,
    // Durable API switches, separate from YAML and provider health. The map
    // also retains intent while a configured provider is temporarily offline.
    operator_switches: parking_lot::RwLock<std::collections::HashMap<String, Vec<String>>>,
    routing: parking_lot::RwLock<RoutingConfig>,
    journal: Option<std::sync::Arc<super::QuotaJournal>>,
}

impl KeyHub {
    /// Create a new KeyHub.
    pub fn new(routing: RoutingConfig) -> Self {
        Self {
            pools: DashMap::new(),
            operator_switches: Default::default(),
            routing: parking_lot::RwLock::new(routing),
            journal: None,
        }
    }

    pub fn with_quota_journal(routing: RoutingConfig, journal: super::QuotaJournal) -> Self {
        let mut hub = Self::new(routing);
        hub.journal = Some(std::sync::Arc::new(journal));
        hub
    }

    /// Maintenance only; healthy credentials perform no additional SQL.
    pub fn retry_pending_quota_restores(&self) -> usize {
        self.pools.iter().map(|pool| pool.retry_pending_quota_restore()).sum()
    }

    /// Reconcile only known idle uncapped settlements before a clean exit.
    /// The time bound is shared; a final SQLite attempt uses its existing bounded timeout.
    pub fn retry_idle_dirty_settlements(&self) -> usize {
        let deadline = std::time::Instant::now() + std::time::Duration::from_millis(750);
        self.pools.iter().take_while(|_| std::time::Instant::now() < deadline)
            .map(|pool| pool.retry_idle_dirty_settlements(deadline)).sum()
    }

    pub(crate) fn update_routing(&self, routing: &RoutingConfig) {
        *self.routing.write() = routing.clone();
        for mut pool in self.pools.iter_mut() {
            pool.max_key_concurrency = routing.max_key_concurrency;
            pool.routing = routing.clone();
        }
    }

    /// Register a provider's keys.
    pub fn register_provider(&self, provider_name: &str, keys: Vec<KeyConfig>) {
        let key_count = keys.len();
        let mut pool = KeyPool::new(provider_name, keys, self.routing.read().clone());
        pool.attach_quota_journal(self.journal.clone());
        let switches = self.operator_switches.read();
        apply_operator_switches(&pool, switches.get(provider_name));
        self.pools.insert(provider_name.to_string(), pool);
        tracing::info!(provider = %provider_name, keys_count = key_count, "Registered provider keys");
    }

    /// R49 消费端：给指定渠道注入规则库句柄与平台域名锚（base_url 取
    /// config.yaml 的 base_url——锚定平台域名，渠道改名不丢规则）。
    pub fn set_provider_rules(
        &self,
        provider_name: &str,
        store: std::sync::Arc<crate::provider_rules::ProviderRuleStore>,
        base_url: String,
    ) {
        if let Some(mut pool) = self.pools.get_mut(provider_name) {
            pool.rules = Some(store);
            pool.base_url = Some(base_url);
        }
    }

    /// F1（11-14 复盘）：KeyHub 级入口——按渠道名定位池后调用
    /// [`KeyPool::report_quality_failure`]（内容废入熔断：HTTP 200 但正文不可用，
    /// 连续 quality_threshold 次废即短冷却该 key）。
    pub fn report_quality_failure(&self, provider_name: &str, key: &str, category: &str) {
        if let Some(pool) = self.pools.get(provider_name) {
            pool.report_quality_failure(key, category);
        }
    }

    /// Called immediately before an explicit, real Key validation dispatch.
    pub(crate) fn begin_aggregate_recovery_validation(
        &self, provider: &str, key: &str,
    ) -> Option<super::AggregateRecoveryProbe> {
        self.pools.get(provider)?.begin_aggregate_recovery_validation(key)
    }

    /// Only local KeyPool aggregate state is eligible for early recovery.
    /// The separate provider/model circuit breaker and quota gates are unchanged.
    pub(crate) fn finish_aggregate_recovery_validation(
        &self, provider: &str, key: &str, probe: super::AggregateRecoveryProbe,
    ) -> bool {
        self.pools.get(provider).is_some_and(|pool|
            pool.finish_aggregate_recovery_validation(key, probe))
    }

    /// Remove a provider and all its keys (hot reload: provider deleted).
    pub fn remove_provider(&self, provider_name: &str) {
        if self.pools.remove(provider_name).is_some() {
            tracing::info!(provider = %provider_name, "Removed provider keys");
        }
    }

    /// Remove a specific key from a provider's pool.
    pub fn remove_key(&self, provider_name: &str, key: &str) -> bool {
        self.pools
            .get(provider_name)
            .map(|pool| pool.remove_key(key))
            .unwrap_or(false)
    }

    /// Update a provider's keys while preserving state for existing keys.
    /// Used by hot reload when keys change but provider remains.
    pub fn update_provider_keys(&self, provider_name: &str, keys: Vec<KeyConfig>) {
        let switches = self.operator_switches.read();
        if let Some(pool) = self.pools.get(provider_name) {
            pool.update_keys(keys.clone());
            apply_operator_switches(&pool, switches.get(provider_name));
            tracing::info!(provider = %provider_name, keys_count = keys.len(), "Updated provider keys (preserved state)");
        } else {
            // Register takes its own switch read lock; never nest it.
            drop(switches);
            self.register_provider(provider_name, keys);
        }
    }

    /// Adopt the provider's own count of today's usage for one key.
    ///
    /// The gateway counts only the requests it sent itself, so its local day
    /// counter drifts from what the provider actually charged. Adopting the
    /// provider's own figure (with the provider's own cap) lets a spent key drop
    /// out of rotation *before* it earns a 429, and keeps the boundary aligned
    /// because OpenRouter settles on the same UTC day.
    ///
    /// Only ever called with numbers the provider itself reported — never with a
    /// figure inferred from a defaults table or from a single observed 429.
    pub fn adopt_provider_daily_usage(
        &self,
        provider_name: &str,
        key: &str,
        used: Option<u32>,
        limit: Option<u32>,
    ) -> bool {
        let Some(used) = used else {
            return false;
        };
        let Some(pool) = self.pools.get(provider_name) else {
            return false;
        };
        let mut keys = pool.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;
        let Some(state) = keys.iter_mut().find(|state| state.key == key) else {
            return false;
        };
        // This API reports a UTC day. Do not mix it with another reset boundary.
        if state.daily_reset_offset_secs != 0 { return false; }
        state.reset_rate_windows(now);
        // An asynchronous snapshot may predate local dispatches. Never reduce
        // the current window's local count or erase its token counters.
        state.rpd_count = state.rpd_count.max(used);
        if let Some(limit) = limit {
            state.quota_constraints.rpd.observe(limit, "official_api");
            state.refresh_quota_constraints();
        }
        true
    }

    /// Acquire an available key for a provider.
    pub fn acquire_key(&self, provider_name: &str) -> GatewayResult<String> {
        self.pools
            .get(provider_name)
            .ok_or_else(|| GatewayError::ProviderNotFound(provider_name.to_string()))?
            .acquire_key()
    }

    /// Reserve with relaxed gating (cross-model fallback) — see KeyPool::reserve_key_relaxed.
    pub fn reserve_key_relaxed(&self, provider_name: &str, key: &str) -> bool {
        self.pools
            .get(provider_name)
            .map(|pool| pool.reserve_key_relaxed(key))
            .unwrap_or(false)
    }

    /// 依据是否处于跨模型 fallback 的备选尝试，选择放宽或严格预留闸。
    pub fn reserve_key_relaxed_flagged(
        &self,
        provider_name: &str,
        key: &str,
        relaxed: bool,
    ) -> bool {
        if relaxed {
            self.reserve_key_relaxed(provider_name, key)
        } else {
            self.reserve_key(provider_name, key)
        }
    }

    /// Report success for a provider's key.
    pub fn report_success(
        &self,
        provider_name: &str,
        key: &str,
        prompt_tokens: Option<u32>,
        completion_tokens: Option<u32>,
    ) {
        if let Some(pool) = self.pools.get(provider_name) {
            pool.report_success(key, prompt_tokens, completion_tokens);
        }
    }

    /// Reserve one request before sending it upstream.
    pub fn reserve_key_guard(&self, provider_name: &str, key: &str) -> Option<InFlightGuard> {
        self.pools.get(provider_name)?.reserve_key_guard(key)
    }

    pub fn reserve_key_with_tokens(&self, provider_name: &str, key: &str, estimate: u64) -> Option<InFlightGuard> {
        self.pools.get(provider_name)?.reserve_key_with_tokens(key, estimate)
    }

    pub(crate) fn reserve_exact_free_key(&self, provider: &str, key: &str, estimate: u64, canonical: &str) -> Option<InFlightGuard> {
        self.pools.get(provider)?.reserve_key_matching(key, estimate, Some(canonical))
    }

    /// Opt-in authoritative provenance for a future isolated waiting
    /// experiment. Existing router callers keep the Option hot path; this
    /// method does not queue, emit diagnostics, or change release policy.
    #[allow(dead_code)]
    pub(crate) fn reserve_with_provenance(
        &self, provider: &str, key: &str, estimate: u64, exact_free_model: Option<&str>,
    ) -> Result<InFlightGuard, AdmissionDenial> {
        self.pools.get(provider).ok_or(AdmissionDenial::ProviderMissing)?
            .reserve_key_with_provenance(key, estimate, exact_free_model)
    }

    pub fn pending_tokens_for_key_id(&self, provider_name: &str, key_id: &str) -> u64 {
        self.pools.get(provider_name).map_or(0, |pool| pool.pending_tokens_for_key_id(key_id))
    }

    pub fn reserve_key(&self, provider_name: &str, key: &str) -> bool {
        self.pools
            .get(provider_name)
            .map(|pool| pool.reserve_key(key))
            .unwrap_or(false)
    }

    /// Report success for a provider key whose request was already reserved.
    pub fn report_reserved_success(
        &self,
        provider_name: &str,
        key: &str,
        prompt_tokens: Option<u32>,
        completion_tokens: Option<u32>,
    ) {
        if let Some(pool) = self.pools.get(provider_name) {
            pool.report_reserved_success(key, prompt_tokens, completion_tokens);
        }
    }

    /// Add late-learned token usage (stream end) to a provider key's TPM/TPD
    /// windows without re-booking the request or touching key state (A1).
    pub fn add_stream_token_usage(
        &self,
        provider_name: &str,
        key: &str,
        prompt_tokens: Option<u32>,
        completion_tokens: Option<u32>,
    ) {
        if let Some(pool) = self.pools.get(provider_name) {
            pool.add_token_usage(key, prompt_tokens, completion_tokens);
        }
    }

    /// Update rate limits from upstream response headers for a specific key.
    pub fn update_observed_limit(
        &self,
        provider_name: &str,
        key: &str,
        limits: &crate::providers::traits::RateLimitInfo,
    ) {
        if let Some(pool) = self.pools.get(provider_name) {
            pool.update_observed_limits(key, limits);
        }
    }

    /// Report failure for a provider's key.
    pub fn report_failure(&self, provider_name: &str, key: &str, http_status: u16) {
        self.report_failure_with_retry_after(provider_name, key, http_status, None);
    }

    /// Report a transient provider/key failure that should not disable auth.
    pub fn report_transient_failure(&self, provider_name: &str, key: &str, http_status: u16) {
        if let Some(pool) = self.pools.get(provider_name) {
            pool.report_transient_failure(key, http_status);
        }
    }

    /// Count a failed attempt against a key without benching it (provider-side failure).
    pub fn record_attempt_failure(&self, provider_name: &str, key: &str, http_status: u16) {
        if let Some(pool) = self.pools.get(provider_name) {
            pool.record_attempt_failure(key, http_status);
        }
    }

    /// Force a transient key cooldown when the response body fails after a stream was accepted.
    pub fn force_transient_cooldown(
        &self,
        provider_name: &str,
        key: &str,
        http_status: u16,
        reason: &str,
    ) {
        if let Some(pool) = self.pools.get(provider_name) {
            pool.force_transient_cooldown(key, http_status, reason);
        }
    }

    /// Put a key into a key-wide recovery cooldown for a real requested model failure.
    pub fn report_real_model_failure(
        &self,
        provider_name: &str,
        key: &str,
        http_status: u16,
        model: &str,
        reason: &str,
        retry_after_seconds: Option<u64>,
    ) {
        if let Some(pool) = self.pools.get(provider_name) {
            pool.report_real_model_failure(key, http_status, model, reason, retry_after_seconds);
        }
    }

    /// Report failure with optional upstream retry guidance.
    pub fn report_failure_with_retry_after(
        &self,
        provider_name: &str,
        key: &str,
        http_status: u16,
        retry_after_seconds: Option<u64>,
    ) {
        if let Some(pool) = self.pools.get(provider_name) {
            pool.report_failure_with_retry_after(key, http_status, retry_after_seconds);
        }
    }

    /// Lock a key whose account has no credits left (out of balance).
        pub fn report_quota_exhausted(&self, provider_name: &str, key: &str, http_status: u16, retry_after_seconds: Option<u64>) -> u64 {
            if let Some(pool) = self.pools.get(provider_name) {
                return pool.report_quota_exhausted(key, http_status, retry_after_seconds);
            }
            3600 // fallback if pool not found
        }

        /// Report a structured upstream error, preserving auth vs WAF/Cloudflare semantics.
        pub fn report_gateway_error(&self, provider_name: &str, key: &str, error: &GatewayError) {
            if !error.is_key_attributable_failure() {
                tracing::debug!(
                    provider = %provider_name,
                    key_id = %key_fingerprint(key),
                    http_status = error.http_status(),
                    error_category = error.category(),
                    "Skipping key state penalty for non-key-attributable upstream error"
                );
                return;
            }
            let status = error.http_status();
            // Out of credits is a terminal state for this key, not a rate limit:
            // bench it for the whole window so the next request switches to a
            // different key instead of re-discovering the same dead balance.
            if error.category() == "quota_exhausted" {
                self.report_quota_exhausted(provider_name, key, status, error.retry_after_seconds());
                return;
            }
            if status == 429 || error.is_auth_failure() {
                self.report_failure_with_retry_after(
                    provider_name,
                    key,
                    status,
                    error.retry_after_seconds(),
                );
            } else {
                self.report_transient_failure(provider_name, key, status);
            }
        }

    /// Restore persisted key metadata for a registered provider.
    pub fn restore_provider_states(&self, provider_name: &str, states: &[KeyState]) {
        if let Some(pool) = self.pools.get(provider_name) {
            pool.restore_states(states);
        }
    }

    /// Manually restore a key by provider and key fingerprint.
    /// ㉔ KeyHub 转发:按渠道定位 pool 后递增该 key 的 in-flight。
    pub fn bump_in_flight_by_key(
        &self,
        provider_name: &str,
        key: &str,
    ) -> Option<InFlightGuard> {
        self.pools.get(provider_name)?.bump_in_flight_by_key(key)
    }

    pub fn restore_key(&self, provider_name: &str, key_id: &str) -> GatewayResult<KeyState> {
        self.pools
            .get(provider_name)
            .ok_or_else(|| GatewayError::ProviderNotFound(provider_name.to_string()))?
            .restore_key_by_id(key_id)
    }

    /// Return raw key material for a provider for internal rule sync.
    /// ⑧ 懒探测主动版：枚举全部渠道中处于 Probing 态（冷却已到期、等真实请求
    /// 验活的 key）的真键。被动等待=该 key 冷却结束后首个用户请求承担验证成本；
    /// 主动探测=后台低频 1-token 请求提前验活，成功即 report_success 回 Available。
    pub fn probing_real_keys_by_provider(&self) -> Vec<(String, Vec<String>)> {
        self.pools
            .iter()
            .map(|entry| {
                let keys = entry
                    .value()
                    .keys
                    .read()
                    .iter()
                    .filter(|k| k.effective_status() == crate::models::KeyStatus::Probing && k.tier == crate::config::KeyTier::Free)
                    .map(|k| k.key.clone())
                    .collect();
                (entry.key().clone(), keys)
            })
            .collect()
    }

    pub fn provider_keys(&self, provider_name: &str) -> Vec<String> {
        self.pools
            .get(provider_name)
            .map(|pool| pool.keys.read().iter().map(|key| key.key.clone()).collect())
            .unwrap_or_default()
    }

    /// Return raw key material and per-key account metadata for internal rule sync.
    pub fn provider_key_accounts(&self, provider_name: &str) -> Vec<(String, Option<String>)> {
        self.pools
            .get(provider_name)
            .map(|pool| {
                pool.keys
                    .read()
                    .iter()
                    .map(|key| (key.key.clone(), key.account_id.clone()))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Return raw key material by stable fingerprint for explicit admin validation.
    pub fn key_by_id(&self, provider_name: &str, key_id: &str) -> GatewayResult<String> {
        self.pools
            .get(provider_name)
            .ok_or_else(|| GatewayError::ProviderNotFound(provider_name.to_string()))?
            .keys
            .read()
            .iter()
            .find(|key| key_fingerprint(&key.key) == key_id)
            .map(|key| key.key.clone())
            .ok_or_else(|| GatewayError::InvalidRequest(format!("Key id not found: {key_id}")))
    }

    /// Return full KeyState by stable fingerprint for admin key details.
    pub fn key_state_by_id(&self, provider_name: &str, key_id: &str) -> GatewayResult<crate::models::KeyState> {
        self.pools
            .get(provider_name)
            .ok_or_else(|| GatewayError::ProviderNotFound(provider_name.to_string()))?
            .keys
            .read()
            .iter()
            .find(|key| key_fingerprint(&key.key) == key_id)
            .cloned()
            .ok_or_else(|| GatewayError::InvalidRequest(format!("Key id not found: {key_id}")))
    }

    /// Return the discovered model inventory for one raw key.
    pub fn models_for_key(&self, provider_name: &str, key: &str) -> Vec<String> {
        self.pools
            .get(provider_name)
            .and_then(|pool| {
                pool.keys
                    .read()
                    .iter()
                    .find(|state| state.key == key)
                    .map(|state| state.models.clone())
            })
            .unwrap_or_default()
    }

    /// Return the discovered model inventory for one key fingerprint.
    pub fn models_for_key_id(&self, provider_name: &str, key_id: &str) -> Vec<String> {
        self.pools
            .get(provider_name)
            .and_then(|pool| {
                pool.keys
                    .read()
                    .iter()
                    .find(|state| key_fingerprint(&state.key) == key_id)
                    .map(|state| state.models.clone())
            })
            .unwrap_or_default()
    }

    /// Return models that are not currently known for any key under this
    /// provider. Call this before `update_models()` to identify newly discovered
    /// provider inventory that should default to disabled until explicitly
    /// enabled by the user.
    pub fn newly_discovered_provider_models(
        &self,
        provider_name: &str,
        models: &[String],
    ) -> Vec<String> {
        let Some(pool) = self.pools.get(provider_name) else {
            return Vec::new();
        };
        let keys = pool.keys.read();
        let known: std::collections::HashSet<&str> = keys
            .iter()
            .flat_map(|state| state.models.iter().map(String::as_str))
            .collect();
        let mut seen = std::collections::HashSet::new();
        let mut newly_discovered = models
            .iter()
            .filter(|model| !model.trim().is_empty())
            .filter(|model| !known.contains(model.as_str()))
            .filter(|model| seen.insert((*model).clone()))
            .cloned()
            .collect::<Vec<_>>();
        newly_discovered.sort();
        newly_discovered
    }

    /// Apply discovered request limits for a key without touching config files.
    pub fn apply_request_limits(
        &self,
        provider_name: &str,
        key: &str,
        rpm_limit: Option<u32>,
        rpd_limit: Option<u32>,
        source: &str,
    ) -> bool {
        self._apply_sync(provider_name, key, rpm_limit, rpd_limit, None, None, source)
    }

    /// Apply RPM, RPD, TPM, and TPD limits from an authoritative source (config or official API).
    /// Returns true if any limit was updated.
    #[allow(clippy::too_many_arguments)]
    pub fn apply_all_limits(
        &self,
        provider_name: &str,
        key: &str,
        rpm_limit: Option<u32>,
        rpd_limit: Option<u32>,
        tpm_limit: Option<u32>,
        tpd_limit: Option<u32>,
        source: &str,
    ) -> bool {
        self._apply_sync(
            provider_name,
            key,
            rpm_limit,
            rpd_limit,
            tpm_limit,
            tpd_limit,
            source,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn _apply_sync(
        &self,
        provider_name: &str,
        key: &str,
        rpm_limit: Option<u32>,
        rpd_limit: Option<u32>,
        tpm_limit: Option<u32>,
        tpd_limit: Option<u32>,
        source: &str,
    ) -> bool {
        let Some(pool) = self.pools.get(provider_name) else {
            return false;
        };
        // 一个「每分钟/每天请求数」窗口只对按固定边界重置的 provider 有意义。
        // 对持续补充的 provider（token bucket）不存在这样的边界，装一个请求窗口
        // 等于拿一个 provider 根本没有的限额去冻结 key。
        //
        // 但 provider 自己 API 报的限额是权威的，不受 regime 影响：只有从默认表
        // 或 429 推导出来的限额才需要过 `local_window_meaningful` 这道门槛。
        // 未列入表的 provider 默认 `local_window_meaningful = false`（fail-closed），
        // 所以这里必须显式放行 `official_api`，否则官方限额会被静默丢掉。
        let policy = crate::limit_policy::policy_for(provider_name);
        let authoritative = source == "official_api";
        let window_meaningful = policy.local_window_meaningful || authoritative;

        let mut keys = pool.keys.write();
        let Some(state) = keys.iter_mut().find(|state| state.key == key) else {
            return false;
        };
        // Explicit provider evidence and operator config constrain independently.
        // Defaults are only a fallback for a known compatible window.
        if let Some(limit) = rpm_limit
            && (window_meaningful || source == "response_headers")
        {
            if matches!(source, "official_api" | "response_headers") {
                state.quota_constraints.rpm.observe(limit, source);
            } else if source == "provider_default" && state.rpm_limit.is_none() {
                set_request_limit(&mut state.rpm_limit, &mut state.rpm_limit_source, limit, source);
            }
        }
        if let Some(limit) = rpd_limit
            && (window_meaningful || source == "response_headers")
        {
            if matches!(source, "official_api" | "response_headers") {
                state.quota_constraints.rpd.observe(limit, source);
            } else if source == "provider_default" && state.rpd_limit.is_none() {
                set_request_limit(&mut state.rpd_limit, &mut state.rpd_limit_source, limit, source);
            }
        }
        if let Some(limit) = tpm_limit
            && (window_meaningful || source == "response_headers")
        {
            if matches!(source, "official_api" | "response_headers") {
                state.quota_constraints.tpm.observe(limit, source);
            } else if source == "provider_default" && state.tpm_limit.is_none() {
                set_request_limit(&mut state.tpm_limit, &mut state.tpm_limit_source, limit, source);
            }
        }
        if let Some(limit) = tpd_limit
            && (window_meaningful || source == "response_headers")
        {
            if matches!(source, "official_api" | "response_headers") {
                state.quota_constraints.tpd.observe(limit, source);
            } else if source == "provider_default" && state.tpd_limit.is_none() {
                set_request_limit(&mut state.tpd_limit, &mut state.tpd_limit_source, limit, source);
            }
        }
        state.refresh_quota_constraints();
        true
    }

    /// Get a snapshot of all key pools.
    pub fn snapshot(&self) -> Vec<(String, Vec<KeyState>)> {
        self.snapshot_inner(false)
    }

    pub(crate) fn health_snapshot(&self) -> Vec<(String, Vec<KeyState>)> {
        self.snapshot_inner(true)
    }

    fn snapshot_inner(&self, preserve_health: bool) -> Vec<(String, Vec<KeyState>)> {
        self.pools
            .iter()
            .map(|entry| {
                let (name, pool) = (entry.key().clone(), entry.value().masked_snapshot(preserve_health));
                (name, pool)
            })
            .collect()
    }

    /// Snapshot the same local per-key concurrency cap used by reservation
    /// along with live leases. Zero means no configured cap, not proof of
    /// upstream spare capacity. The atomic KeyHub reservation is authoritative.
    pub(crate) fn dispatch_load_by_provider(
        &self, provider: &str,
    ) -> (u32, std::collections::HashMap<String, u32>) {
        let Some(pool) = self.pools.get(provider) else { return Default::default(); };
        let keys = pool.keys.read();
        let leases = keys.iter().map(|k| (key_fingerprint(&k.key), k.in_flight.load(Ordering::Relaxed))).collect();
        (pool.max_key_concurrency, leases)
    }

    /// Get raw-key route candidates for internal model selection.
    pub fn routing_candidate_infos(
        &self,
        allow_paid: bool,
    ) -> Vec<(String, Vec<RouteKeyCandidate>)> {
        self.routing_candidate_infos_inner(allow_paid, false)
    }

    /// Preview uses the current eligibility snapshot, never the legacy
    /// strategy's historical Key order. Diagnostic reads remain read-only.
    pub(crate) fn routing_candidate_infos_without_ranking(
        &self, allow_paid: bool, diagnostic: bool,
    ) -> Vec<(String, Vec<RouteKeyCandidate>)> {
        self.routing_candidate_infos_inner(allow_paid, diagnostic)
    }

    fn routing_candidate_infos_inner(&self, allow_paid: bool, preview: bool) -> Vec<(String, Vec<RouteKeyCandidate>)> {
        self.pools
            .iter()
            .map(|entry| {
                let provider_name = entry.key().clone();
                let pool = entry.value();
                let now = chrono::Utc::now().timestamp() as u64;
                if pool.provider_cooldown_until.load(Ordering::Relaxed) > now {
                    return (provider_name, Vec::new());
                }

                // Diagnostic requests must not mutate live recovery state.
                let mut preview_keys;
                let mut live_keys;
                let keys: &mut [crate::models::KeyState] = if preview {
                    let snapshot = pool.keys.read();
                    if pool.provider_cooldown_until.load(Ordering::Relaxed) > now {
                        return (provider_name, Vec::new());
                    }
                    preview_keys = snapshot.clone();
                    drop(snapshot);
                    for key in &mut preview_keys {
                        if (key.status == KeyStatus::Probing && key.cooldown_until.is_none())
                            || (matches!(key.status, KeyStatus::Cooldown | KeyStatus::RateLimited)
                                && key.cooldown_until.is_some_and(|until| now >= until)) {
                            key.status = KeyStatus::Available;
                        }
                    }
                    &mut preview_keys
                } else {
                    live_keys = pool.keys.write();
                    if provider_cooling_locked(pool, &live_keys, now) {
                        return (provider_name, Vec::new());
                    }
                    pool.recover_expired(&mut live_keys);
                    &mut live_keys
                };
                for key in keys.iter_mut() { key.reset_rate_windows(now); }
                let candidates = keys
                    .iter()
                    .filter(|key| is_request_selectable(key, now))
                    .filter(|key| allow_paid || key.tier == KeyTier::Free)
                    .map(|key| RouteKeyCandidate {
                        key: key.key.clone(),
                        tier: key.tier,
                        models: key.models.clone(),
                        success_count: key.success_count,
                        total_fail_count: key.total_fail_count,
                        last_error_status: key.last_error_status,
                        quota_headroom: key_quota_headroom(key, now),
                        quota_capacity: key_request_capacity(key),
                        quota: quota_snapshot(key, &provider_name, now,
                            pool.pending_tokens_for_key_id(&key_fingerprint(&key.key))),
                        usage_sort_key: key_usage_sort_key_for_selection(key, now),
                    })
                    .collect();
                (provider_name, candidates)
            })
            .collect()
    }

    /// Key candidates ordered by the configured routing strategy.
    ///
    /// `routing_candidate_infos` returns config order, which pins every request
    /// to the first key. The adaptive router needs the same least-used /
    /// round-robin ordering that `free_candidates` applies to the `/v1` path,
    /// otherwise sibling keys are never used.
    pub fn routing_candidate_infos_ordered(
        &self,
        allow_paid: bool,
    ) -> Vec<(String, Vec<RouteKeyCandidate>)> {
        self.routing_candidate_infos_with_order(allow_paid, false)
    }

    pub(crate) fn routing_candidate_infos_preview(&self, allow_paid: bool) -> Vec<(String, Vec<RouteKeyCandidate>)> {
        self.routing_candidate_infos_with_order(allow_paid, true)
    }

    fn routing_candidate_infos_with_order(&self, allow_paid: bool, preview: bool) -> Vec<(String, Vec<RouteKeyCandidate>)> {
        let mut infos = self.routing_candidate_infos_inner(allow_paid, preview);
        for (provider_name, keys) in infos.iter_mut() {
            match self.routing.read().strategy {
                RoutingStrategy::LeastRate | RoutingStrategy::LoadBalance => {
                    keys.sort_by_key(|key| key.usage_sort_key);
                }
                RoutingStrategy::LeastFailed => {
                    keys.sort_by_key(|key| {
                        (
                            key.usage_sort_key,
                            key.total_fail_count.min(u32::MAX as u64) as u32,
                        )
                    });
                }
                RoutingStrategy::Priority | RoutingStrategy::Fallback => {}
                // F4b（11-14 复盘 P3 补漏）：Scored 的池内排序不能只落在
                // acquire_key——adaptive 候选生成走本函数，/v1 候选走
                // free_candidates，两处的 Scored 空分支让候选顺序退回 config
                // 顺序（实测 24h：config 第一把 key 独占 92% 流量，其余三把
                // 饥饿）。与 F4 的 min_by 同一把 usage_sort_key，语义对齐。
                RoutingStrategy::Scored => {
                    keys.sort_by_key(|key| key.usage_sort_key);
                }
                RoutingStrategy::RoundRobin | RoutingStrategy::Conditional => {
                    // 按池取偏移：共享计数器会让一次调用推进「池数」步，
                    // 池数能被池大小整除时所有池都钉在同一把 key 上。
                    if !preview && let Some(pool) = self.pools.get(provider_name.as_str()) {
                        let shift = pool.next_rotation_shift(keys.len());
                        keys.rotate_left(shift);
                    }
                }
                RoutingStrategy::Random => {
                    if !preview && keys.len() > 1 {
                        let shift = rand::random::<usize>() % keys.len();
                        keys.rotate_left(shift);
                    }
                }
            }
        }
        infos
    }

    /// Check if a provider has any available keys.
    pub fn has_available_keys(&self, provider_name: &str) -> bool {
        self.available_count(provider_name) > 0
    }

    /// Get the exact number of currently available keys for a provider.
    pub fn available_count(&self, provider_name: &str) -> usize {
        self.pools
            .get(provider_name)
            .map(|pool| pool.available_count())
            .unwrap_or(0)
    }

    /// 该 provider 配置的 key 总数（现算，不读 watcher 快照）。
    ///
    /// `/health` 的 `available_keys` 原本是 watcher 每 10 分钟写一次的快照，
    /// 而 `total_keys` 是注册时的配置值。两者一起看会得到「1/1 healthy」这种
    /// 假象，实际 key 已经 rate_limited。所以这里提供现算的入口。
    pub fn total_count(&self, provider_name: &str) -> usize {
        self.pools
            .get(provider_name)
            .map(|pool| pool.total_count())
            .unwrap_or(0)
    }

    /// Summarize key status for diagnostics without exposing key material.
    /// G1：某 provider 池的最早恢复秒数（min over key+provider 冷却）。
    /// 无有效冷却时刻（如全部 Disabled）→ None。只读语义：与
    /// `provider_key_status_summary` 同样先 recover 过期再取 min。
    pub fn earliest_recovery_secs(&self, provider_name: &str) -> Option<u64> {
        let pool = self.pools.get(provider_name)?;
        let now = chrono::Utc::now().timestamp() as u64;
        let mut keys = pool.keys.write();
        pool.recover_expired(&mut keys);
        let pcb = pool.provider_cooldown_until.load(Ordering::Relaxed);
        // A key cannot recover before BOTH cooldowns have elapsed.
        // Paid/disabled credentials must never determine free capacity.
        keys.iter()
            .filter(|k| k.tier == KeyTier::Free && k.effective_status() != KeyStatus::Disabled)
            .filter_map(|k| {
                let until = k.cooldown_until.unwrap_or(0).max(pcb);
                (until > now).then(|| until - now)
            })
            .min()
    }

    /// Earliest local re-admission time for this exact credential, not an
    /// upstream guarantee. A provider cooldown and key cooldown must BOTH end.
    pub(crate) fn key_recovery_secs(&self, provider: &str, api_key: &str) -> Option<u64> {
        let pool = self.pools.get(provider)?;
        let now = chrono::Utc::now().timestamp() as u64;
        let keys = pool.keys.read();
        let key = keys.iter().find(|k| k.key == api_key)?;
        if key.effective_status() == KeyStatus::Disabled { return None; }
        let until = key.cooldown_until.unwrap_or(0)
            .max(pool.provider_cooldown_until.load(Ordering::Relaxed));
        (until > now).then(|| until - now)
    }

    pub fn provider_key_status_summary(&self, provider_name: &str) -> String {
        self.pools
            .get(provider_name)
            .map(|pool| {
                let now = chrono::Utc::now().timestamp() as u64;
                let mut keys = pool.keys.write();
                pool.recover_expired(&mut keys);
                for key in keys.iter_mut() {
                    key.reset_rate_windows(now);
                }

                let provider_cooldown_until =
                    pool.provider_cooldown_until.load(Ordering::Relaxed);
                let provider_cooldown_remaining = provider_cooldown_until.saturating_sub(now);
                let mut available = 0usize;
                let mut free_available = 0usize;
                let mut free_probing = 0usize;
                let mut free_cooldown = 0usize;
                let mut free_rate_limited = 0usize;
                let mut free_disabled = 0usize;
                let mut paid_or_unknown = 0usize;

                for key in keys.iter() {
                    if key.effective_status() == KeyStatus::Available && !key.is_rate_limited(now) {
                        available += 1;
                    }
                    if key.tier != KeyTier::Free {
                        paid_or_unknown += 1;
                        continue;
                    }
                    match key.effective_status() {
                        KeyStatus::Available if !key.is_rate_limited(now) => free_available += 1,
                        KeyStatus::Available => free_rate_limited += 1,
                        KeyStatus::Probing => free_probing += 1,
                        KeyStatus::Cooldown => free_cooldown += 1,
                        KeyStatus::RateLimited => free_rate_limited += 1,
                        KeyStatus::Disabled => free_disabled += 1,
                    }
                }

                format!(
                    "available={}, free_available={}, free_probing={}, free_cooldown={}, free_rate_limited={}, free_disabled={}, paid_or_unknown={}, provider_cooldown_remaining_s={}",
                    available,
                    free_available,
                    free_probing,
                    free_cooldown,
                    free_rate_limited,
                    free_disabled,
                    paid_or_unknown,
                    provider_cooldown_remaining
                )
            })
            .unwrap_or_else(|| "provider_not_registered".to_string())
    }

    pub fn discovery_keys(&self, provider_name: &str) -> Vec<(String, KeyTier)> {
        self.pools
            .get(provider_name)
            .map(|pool| {
                let now = chrono::Utc::now().timestamp() as u64;
                let mut keys = pool.keys.write();
                pool.recover_expired(&mut keys);
                for key in keys.iter_mut() {
                    key.reset_rate_windows(now);
                }
                keys.iter()
                    .filter(|key| key.effective_status() == KeyStatus::Available && !key.is_rate_limited(now))
                    .map(|key| (key.key.clone(), key.tier))
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn model_probe_keys(&self, provider_name: &str) -> Vec<(String, KeyTier)> {
        self.pools
            .get(provider_name)
            .map(|pool| {
                let now = chrono::Utc::now().timestamp() as u64;
                let mut keys = pool.keys.write();
                pool.recover_expired(&mut keys);
                for key in keys.iter_mut() {
                    key.reset_rate_windows(now);
                }
                keys.iter()
                    .filter(|key| {
                        !key.admission_disabled() && (
                            (key.status == KeyStatus::Available && !key.is_rate_limited(now))
                            || key.status == KeyStatus::Disabled
                            || key.status == KeyStatus::Probing
                        )
                    })
                    .map(|key| (key.key.clone(), key.tier))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Recheck admission after collecting probe candidates; an operator stop
    /// is not a credential-recovery probe.
    pub(crate) fn model_probe_status(&self, provider_name: &str, key: &str) -> Option<KeyStatus> {
        let pool = self.pools.get(provider_name)?;
        let keys = pool.keys.read();
        keys.iter().find(|state| state.key == key && !state.admission_disabled())
            .map(|state| state.status)
    }

    pub fn key_status(&self, provider_name: &str, key: &str) -> Option<KeyStatus> {
            self.pools.get(provider_name).and_then(|pool| {
                pool.keys
                    .read()
                    .iter()
                    .find(|state| state.key == key)
                    .map(KeyState::effective_status)
            })
        }

        /// Get the account_id associated with a key (for Cloudflare Workers AI).
        pub fn key_account_id(&self, provider_name: &str, key: &str) -> Option<String> {
            self.pools.get(provider_name).and_then(|pool| {
                pool.keys
                    .read()
                    .iter()
                    .find(|state| state.key == key)
                    .and_then(|state| state.account_id.clone())
            })
        }

        pub fn update_models(&self, provider_name: &str, key: &str, mut models: Vec<String>) {
        models.sort();
        models.dedup();
        if let Some(pool) = self.pools.get(provider_name) {
            let mut keys = pool.keys.write();
            if let Some(state) = keys.iter_mut().find(|state| state.key == key) {
                let now = chrono::Utc::now().timestamp();
                state.models = models;
                state.models_updated_at = Some(now);
                state.models_last_error.clear();
                // ⚠️ 绝对不要在这里根据「模型发现成功」把 Disabled 恢复成 Available。
                //
                // 旧实现（should_recover_disabled）在拿到非空模型列表时就把 status
                // 改回 Available，且不清 availability_reason，导致 UI 出现两个假状态：
                //   ① 401 auth_failed 的 key 显示成「正常 / 鉴权失败」自相矛盾；
                //   ② /admin/models/available 把该 key 计入 available_keys，
                //      该模型被虚报成「可用」，实际请求必然 401。
                //
                // 为什么这不是小事：上游 /models 目录接口不校验 key 也能返回 200，
                // 所以「模型发现成功」≠「鉴权成功」。Disabled 的恢复只能由真实请求
                // 成功（report_success / report_reserved_success）或显式 restore 触发，
                // 与 update_keys 里「401 的 auth_failed 保持不动」的语义一致。
                // 不要为了「看起来好看」把这段加回来。
            }
        }
    }

    pub fn record_model_error(&self, provider_name: &str, key: &str, error: &str) {
        if let Some(pool) = self.pools.get(provider_name) {
            let mut keys = pool.keys.write();
            if let Some(state) = keys.iter_mut().find(|state| state.key == key) {
                state.models_last_error = error.to_string();
            }
        }
    }

    /// Snapshot preflight only: the actual reservation remains authoritative.
    /// Unknown limits are not interpreted as exhausted.
    pub(crate) fn retain_capacity(&self, provider:&str, candidates:&mut Vec<String>, tokens:u64) {
        let Some(pool)=self.pools.get(provider) else { candidates.clear(); return; };
        let now=chrono::Utc::now().timestamp() as u64;
        let keys=pool.keys.read();
        candidates.retain(|candidate| keys.iter().find(|k| &k.key==candidate)
            .is_some_and(|k| quota_snapshot(k,provider,now,
                pool.pending_tokens_for_key_id(&key_fingerprint(&k.key))).request_slots(tokens)!=Some(0)));
    }

    pub fn free_candidates(
        &self,
        provider_name: &str,
        model: &str,
        agent_name: Option<&str>,
    ) -> Vec<String> {
        let mut candidates = self.free_candidate_infos(provider_name, model);
        match self.routing.read().strategy {
            RoutingStrategy::LeastRate => {
                candidates.sort_by_key(|candidate| candidate.usage_sort_key);
            }
            RoutingStrategy::LeastFailed => {
                candidates.sort_by_key(|candidate| {
                    (
                        candidate.fail_count,
                        candidate.usage_sort_key,
                        candidate.total_fail_count.min(u32::MAX as u64) as u32,
                    )
                });
            }
            RoutingStrategy::Priority => {}
            // F4b（11-14 复盘 P3 补漏）：同 routing_candidate_infos_ordered——
            // Scored 只定渠道起点，池内 key 顺序按 usage_sort_key（容量惩罚/
            // 日耗/分钟耗/fail_count/total_fail），消灭「config 第一把独占流量」。
            RoutingStrategy::Scored => {
                candidates.sort_by_key(|candidate| candidate.usage_sort_key);
            }
            RoutingStrategy::RoundRobin => {
                // 按池取偏移：同一个 provider 的多个 key 各自轮转，
                // 不与其它 provider 的计数器互相推进。
                if let Some(pool) = self.pools.get(provider_name) {
                    let shift = pool.next_rotation_shift(candidates.len());
                    candidates.rotate_left(shift);
                }
            }
            RoutingStrategy::Random => {
                if candidates.len() > 1 {
                    let shift = rand::random::<usize>() % candidates.len();
                    candidates.rotate_left(shift);
                }
            }
            RoutingStrategy::LoadBalance => {
                candidates.sort_by_key(|candidate| candidate.usage_sort_key);
            }
            RoutingStrategy::Fallback => {
                // No sorting for fallback - use priority order
            }
            RoutingStrategy::Conditional => {
                // 按池取偏移：同一个 provider 的多个 key 各自轮转，
                // 不与其它 provider 的计数器互相推进。
                if let Some(pool) = self.pools.get(provider_name) {
                    let shift = pool.next_rotation_shift(candidates.len());
                    candidates.rotate_left(shift);
                }
            }
        }
        let mut result: Vec<String> = candidates
            .into_iter()
            .map(|candidate| candidate.key)
            .collect();

        // Agent-aware key distribution: rotate the candidate list so
        // different agents start at different keys. This prevents
        // Agent A from exhausting a single key and affecting others.
        if result.len() > 1
            && let Some(agent) = agent_name.filter(|a| !a.is_empty())
        {
            let hash: u32 = agent.bytes().fold(0u32, |a, b| a.wrapping_add(b as u32));
            let shift = (hash as usize) % result.len();
            result.rotate_left(shift);
        }

        result
    }

    /// 跨模型 fallback 的放宽候选：返回该 provider 所有仍处限流冷却的免费 key。
    /// 冷却证据针对主模型（如模型饱和 429），不应阻塞备选模型；仍排除
    /// Disabled 等死 key。正常路径用 free_candidates（严格遵守限流）。
    pub fn rate_limited_keys_for_model(&self, provider_name: &str) -> Vec<String> {
        self.pools
            .get(provider_name)
            .map(|pool| {
                let keys = pool.keys.read();
                keys.iter()
                    .filter(|k| k.tier == KeyTier::Free && k.effective_status() == KeyStatus::RateLimited)
                    .map(|k| k.key.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Normalize a model id for equivalence matching: lowercase, drop any
    /// `:suffix` (pricing/serving variant such as `:free`) and all
    /// non-alphanumeric characters.
    ///
    /// This is purely a comparison helper — it knows nothing about specific
    /// models, only about how providers spell them differently.
    fn normalize_model_id(model: &str) -> String {
        let base = match model.rfind(':') {
            Some(position) => &model[..position],
            None => model,
        };
        base.chars()
            .filter(char::is_ascii_alphanumeric)
            .map(|c| c.to_ascii_lowercase())
            .collect()
    }

    /// The final path segment of a model id (`vendor/model` -> `model`).
    fn model_id_leaf(model: &str) -> &str {
        model.rsplit('/').next().unwrap_or(model)
    }

    /// Resolve the exact name under which `requested` is published by
    /// `provider_name`, using that provider's most recently discovered
    /// inventory (kept fresh by the model watcher).
    ///
    /// No model name is hardcoded: every candidate spelling is derived from
    /// `requested` and matched against the refreshed inventory, so a request
    /// for `vendor/model:free` can be served by a provider that publishes
    /// `model`. Returns `None` when the provider does not currently publish an
    /// equivalent model, which lets the router *skip* that provider instead of
    /// asking it for a name it does not know.
    pub fn resolve_model_for_provider(
        &self,
        provider_name: &str,
        requested: &str,
    ) -> Option<String> {
        let pool = self.pools.get(provider_name)?;
        let keys = pool.keys.read();
        let mut published: Vec<String> = Vec::new();
        for key in keys.iter() {
            for name in key.models.iter() {
                if !published.contains(name) {
                    published.push(name.clone());
                }
            }
        }
        let matched = Self::match_published_model(provider_name, requested, &published);
        if matched.is_some() {
            return matched;
        }

        // The catalogue must not veto a model the operator released. Two cases:
        //
        // * the provider published nothing at all — the inventory was never fetched,
        //   or the provider is unreachable — so there is no evidence to veto with;
        // * the operator released this model for this provider, which is an explicit
        //   instruction to try it, and providers do register models they omit from
        //   their catalogue (OpenCode serves chat models its own public list does not
        //   carry).
        //
        // Without this, a released model could not be served by a provider whose
        // inventory merely failed to list it, and the request died as `no_keys`
        // with nothing on the provider to blame.
        let released_here = {
            let allowlist = crate::model_allowlist::allowlist();
            allowlist.is_enabled() && allowlist.permits_on(requested, provider_name)
        };
        if published.is_empty() || released_here {
            return Some(requested.to_string());
        }
        None
    }

    /// Pick the name a provider publishes that best matches `requested`.
    ///
    /// Pure and inventory-driven: nothing about specific models is hardcoded —
    /// every candidate spelling is derived from `requested` and compared
    /// against the provider's refreshed inventory.
    pub(super) fn match_published_model(
        provider_name: &str,
        requested: &str,
        published: &[String],
    ) -> Option<String> {
        // Exact spellings derived from the request, most specific first.
        let leaf = Self::model_id_leaf(requested);
        let mut exact_candidates = vec![requested.to_string()];
        if leaf != requested {
            exact_candidates.push(leaf.to_string());
        }
        exact_candidates.push(format!("{provider_name}/{requested}"));

        for candidate in &exact_candidates {
            if published.iter().any(|name| name == candidate) {
                return Some(candidate.clone());
            }
        }

        // OpenRouter pricing variants have distinct model IDs.
        if provider_name.eq_ignore_ascii_case("openrouter") {
            return None;
        }

        // Normalized equivalence, so `vendor/model:free` can match a provider
        // publishing `model`. Prefer the shortest published name: that is the
        // bare id most providers accept.
        let wanted_full = Self::normalize_model_id(requested);
        let wanted_leaf = Self::normalize_model_id(leaf);

        let mut best: Option<&String> = None;
        for name in published {
            let name_full = Self::normalize_model_id(name);
            let name_leaf = Self::normalize_model_id(Self::model_id_leaf(name));
            let matches = (!wanted_full.is_empty() && name_full == wanted_full)
                || (!wanted_leaf.is_empty() && name_leaf == wanted_leaf);
            if !matches {
                continue;
            }
            match best {
                Some(current) if current.len() <= name.len() => {}
                _ => best = Some(name),
            }
        }

        best.cloned()
    }

    /// Which providers have at least one available free key that lists `model`
    /// in its discovered model inventory. Used by the router to pick the
    /// fallback provider that can actually serve a model.
    pub fn providers_serving_model(&self, model: &str) -> Vec<String> {
        let mut result = Vec::new();
        for entry in self.pools.iter() {
            let provider = entry.key().clone();
            let pool = entry.value();
            let keys = pool.keys.read();
            // ⑰修订（审查轮2）：目录判定不看 key 瞬时状态——冷却/Probing 是
            // 运行时态，chat 层选 key 时会处理；这里只回答「该渠道目录里
            // 有没有这个免费模型」。原 Available 条件会在主 key 429 冷却时
            // 把同渠道备选模型连坐挡掉（serving=[] → 备选 404）。
            let serves = keys.iter().any(|key| {
                key.tier == KeyTier::Free
                    && key.effective_status() != crate::models::KeyStatus::Disabled
                    && key.models.iter().any(|m| m == model)
            });
            if serves {
                result.push(provider);
            }
        }
        result
    }

    /// Whether any key of `provider` lists `model` in its discovered
    /// inventory, ignoring key availability/cooldown state.
    /// Used for request-path diagnostics only.
    /// 渠道是否注册了至少一把密钥(0 key 渠道是厂商前缀路由的死胡同:
    /// 拆给它必然失败,且裸名会让真正发布厂商全名的渠道匹配不上——见 resolve_raw)。
    pub fn provider_has_registered_keys(&self, provider_name: &str) -> bool {
        self.pools
            .get(provider_name)
            .map(|pool| !pool.keys.read().is_empty())
            .unwrap_or(false)
    }

    pub fn provider_lists_model(&self, provider_name: &str, model: &str) -> bool {
        self.pools
            .get(provider_name)
            .map(|pool| {
                let keys = pool.keys.read();
                keys.iter().any(|key| key.models.iter().any(|m| m == model))
            })
            .unwrap_or(false)
    }

    /// Providers that list `model` in any key's discovered inventory,
    /// ignoring key availability/cooldown state. Used for request-path
    /// diagnostics only (distinguishing model_not_found from no_keys).
    pub fn providers_listing_model(&self, model: &str) -> Vec<String> {
        self.pools
            .iter()
            .filter(|entry| {
                let keys = entry.value().keys.read();
                keys.iter().any(|key| key.models.iter().any(|m| m == model))
            })
            .map(|entry| entry.key().clone())
            .collect()
    }

    /// Providers that list this model on a **free** key.
    ///
    /// The free tier is all this gateway serves, so a model that appears only on
    /// paid/unclassified keys is not short of capacity — it cannot be served at all,
    /// and the caller should be told it is a paid model rather than being sent looking
    /// for a key shortage.
    pub fn free_providers_listing_model(&self, model: &str) -> Vec<String> {
        self.pools
            .iter()
            .filter(|entry| {
                let keys = entry.value().keys.read();
                keys.iter().any(|key| {
                    key.tier == KeyTier::Free && key.models.iter().any(|m| m == model)
                })
            })
            .map(|entry| entry.key().clone())
            .collect()
    }

    /// Whether `provider` failed its last model lookup on **every** free key.
    ///
    /// Returns the recorded discovery error, so an empty candidate list can be reported as
    /// "provider unreachable" rather than "no keys". A key that holds an inventory proves
    /// the provider is reachable, and a key that was never probed (no error recorded) is
    /// not evidence of failure — silence must not be read as a fault.
    pub fn provider_lookup_failure(&self, provider_name: &str) -> Option<String> {
        let pool = self.pools.get(provider_name)?;
        let keys = pool.keys.read();
        let free: Vec<_> = keys
            .iter()
            .filter(|key| key.tier == KeyTier::Free)
            .collect();
        if free.is_empty() {
            return None;
        }
        let mut last_error = None;
        for key in free {
            if !key.models.is_empty() {
                return None;
            }
            let error = key.models_last_error.trim();
            if error.is_empty() {
                return None;
            }
            last_error = Some(error.to_string());
        }
        last_error
    }

    /// ⑰修订（fail-closed）：任一渠道的 Free key「从未成功拉到目录且留下
    /// lookup 错误」→ 渠道不可达。resolve 在「目录无渠道含该模型」时先查
    /// 这个，保住 ProviderUnreachable 语义（否则 4b 删除后 404 会吞掉诊断）。
    pub fn any_provider_lookup_failure(&self) -> Option<String> {
        for entry in self.pools.iter() {
            if let Some(error) = self.provider_lookup_failure(entry.key()) {
                return Some(format!("{} (last model lookup failed: {error})", entry.key()));
            }
        }
        None
    }

    /// Restore before registering any pools on cold start.
    pub fn load_operator_switches(&self, switches: std::collections::HashMap<String, Vec<String>>) {
        *self.operator_switches.write() = switches;
    }

    pub(crate) fn saved_operator_switches(&self) -> std::collections::HashMap<String, Vec<String>> {
        self.operator_switches.read().clone()
    }

    /// Set admission under the same pool lock used to reserve a key. Existing
    /// leases settle normally, including provider health and quota evidence.
    pub fn set_key_disabled(&self, provider: &str, fingerprint: &str, disabled: bool) -> Option<KeyState> {
        let mut switches = self.operator_switches.write();
        let pool = self.pools.get(provider)?;
        let mut keys = pool.keys.write();
        let key = keys.iter_mut().find(|key| key.key_id == fingerprint)?;
        if disabled && !key.disabled_by_config {
            let ids = switches.entry(provider.to_string()).or_default();
            if !ids.iter().any(|id| id == fingerprint) {
                ids.push(fingerprint.to_string());
            }
            key.operator_disabled = true;
        } else if !key.disabled_by_config {
            if let Some(ids) = switches.get_mut(provider) {
                ids.retain(|id| id != fingerprint);
                if ids.is_empty() { switches.remove(provider); }
            }
            key.operator_disabled = false;
        }
        Some(key.clone())
    }

    /// Whether any key anywhere has discovered inventory loaded.
    /// Guards diagnostics from claiming model_not_found before discovery ran.
    pub fn any_inventory_loaded(&self) -> bool {
        self.pools.iter().any(|entry| {
            let keys = entry.value().keys.read();
            keys.iter().any(|key| !key.models.is_empty())
        })
    }

    /// Candidate info for one provider/model, in config order. Ordering is the
    /// caller's job — `free_candidates` is the strategy-aware entry point.
    pub fn free_candidate_infos(&self, provider_name: &str, model: &str) -> Vec<FreeKeyCandidate> {
        self.pools
            .get(provider_name)
            .map(|pool| {
                // Provider-level cooldown check
                let now = chrono::Utc::now().timestamp() as u64;
                if pool.provider_cooldown_until.load(Ordering::Relaxed) > now {
                    tracing::debug!(
                        provider = %provider_name,
                        "Provider in cooldown, skipping candidate selection"
                    );
                    return vec![];
                }

                let mut keys = pool.keys.write();
                if provider_cooling_locked(&pool, &keys, now) {
                    return vec![];
                }
                pool.recover_expired(&mut keys);
                // Reset rate windows for all keys
                for k in keys.iter_mut() {
                    k.reset_rate_windows(now);
                }
                // The inventory may not veto a model the operator released, and a key
                // that has discovered nothing yet is not evidence against the model
                // either. Requiring the inventory to list the model made a released
                // model unresolvable until a refresh happened to include it, which is
                // how a request could die as `no_keys` with healthy keys sitting right
                // there.
                let released_here = {
                    let allowlist = crate::model_allowlist::allowlist();
                    allowlist.is_enabled() && allowlist.permits_on(model, provider_name)
                };
                let serves_model = |key: &KeyState| {
                    key.models.iter().any(|candidate| candidate == model)
                        || key.models.is_empty() || released_here
                };
                let candidates: Vec<_> = keys.iter()
                    .filter(|key| key.tier == KeyTier::Free
                        && is_request_selectable(key, now) && serves_model(key))
                    .map(|key| FreeKeyCandidate {
                        key: key.key.clone(),
                        usage_sort_key: key_usage_sort_key_for_selection(key, now),
                        fail_count: key.fail_count,
                        total_fail_count: key.total_fail_count,
                    })
                    .collect();
                // A readout from the same candidate snapshot, not a retry
                // hint. Disabled/cooling or un-restored keys are not counted.
                if candidates.is_empty() && tracing::enabled!(tracing::Level::DEBUG) {
                    let exhausted = keys.iter().filter(|key| {
                        key.tier == KeyTier::Free && !key.quota_restore_pending
                            && serves_model(key)
                            && key.effective_status() == KeyStatus::Available
                            && key.is_rate_limited(now)
                    }).count();
                    drop(keys);
                    if exhausted > 0 {
                        tracing::debug!(provider = %provider_name, stage = "local_candidate_rejected",
                            reason = "local_quota_window_exhausted", exhausted,
                            "Matching free keys excluded by local request or token quota");
                    }
                }
                candidates
            })
            .unwrap_or_default()
    }

    pub fn free_provider_candidate_infos(&self, provider_name: &str) -> Vec<FreeKeyCandidate> {
        self.pools
            .get(provider_name)
            .map(|pool| {
                // Provider-level cooldown check
                let now = chrono::Utc::now().timestamp() as u64;
                if pool.provider_cooldown_until.load(Ordering::Relaxed) > now {
                    tracing::debug!(
                        provider = %provider_name,
                        "Provider in cooldown, skipping provider-level candidate selection"
                    );
                    return vec![];
                }

                let mut keys = pool.keys.write();
                if provider_cooling_locked(&pool, &keys, now) {
                    return vec![];
                }
                pool.recover_expired(&mut keys);
                for key in keys.iter_mut() {
                    key.reset_rate_windows(now);
                }
                keys.iter()
                    .filter(|key| key.tier == KeyTier::Free && is_request_selectable(key, now))
                    .map(|key| FreeKeyCandidate {
                        key: key.key.clone(),
                        usage_sort_key: key_usage_sort_key_for_selection(key, now),
                        fail_count: key.fail_count,
                        total_fail_count: key.total_fail_count,
                    })
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Get any available free key from a provider, ignoring model inventory.
    /// Used for emergency cross-provider fallback when model-specific
    /// candidates are exhausted or unreachable.
    pub fn any_free_key(&self, provider_name: &str) -> Option<String> {
        self.pools.get(provider_name).and_then(|pool| {
            // Provider-level cooldown check
            let now = chrono::Utc::now().timestamp() as u64;
            if pool.provider_cooldown_until.load(Ordering::Relaxed) > now {
                tracing::debug!(
                    provider = %provider_name,
                    "Provider in cooldown, any_free_key returns None"
                );
                return None;
            }

            let mut keys = pool.keys.write();
            if provider_cooling_locked(&pool, &keys, now) {
                return None;
            }
            pool.recover_expired(&mut keys);
            for k in keys.iter_mut() {
                k.reset_rate_windows(now);
            }
            keys.iter()
                .find(|k| {
                    k.tier == KeyTier::Free
                        && k.effective_status() == KeyStatus::Available
                        && !k.is_rate_limited(now)
                })
                .map(|k| k.key.clone())
        })
    }

    /// Get an available paid key that can serve the requested model.
    /// Used only for last-resort paid escalation after free keys are exhausted.
    pub fn paid_candidate_for_model(&self, provider_name: &str, model: &str) -> Option<String> {
        self.pools.get(provider_name).and_then(|pool| {
            // Provider-level cooldown check
            let now = chrono::Utc::now().timestamp() as u64;
            if pool.provider_cooldown_until.load(Ordering::Relaxed) > now {
                tracing::debug!(
                    provider = %provider_name,
                    "Provider in cooldown, paid_candidate_for_model returns None"
                );
                return None;
            }

            let mut keys = pool.keys.write();
            if provider_cooling_locked(&pool, &keys, now) {
                return None;
            }
            pool.recover_expired(&mut keys);
            for k in keys.iter_mut() {
                k.reset_rate_windows(now);
            }
            keys.iter()
                .find(|k| {
                    // Same rule as the free path: an unreleased model must not be
                    // reached through paid escalation, but an empty or unlisted
                    // inventory must not block one the operator released.
                    let released_here = {
                        let allowlist = crate::model_allowlist::allowlist();
                        allowlist.is_enabled() && allowlist.permits_on(model, provider_name)
                    };
                    k.tier == KeyTier::Paid
                        && k.effective_status() == KeyStatus::Available
                        && !k.is_rate_limited(now)
                        && (k.models.iter().any(|candidate| candidate == model)
                            || k.models.is_empty()
                            || released_here)
                })
                .map(|k| k.key.clone())
        })
    }

    /// Lightweight summary of free key model counts per provider.
    /// Uses read-only snapshot — no write locks, no side effects.
    /// Returns e.g. "nvidia=42, github=15"
    pub fn free_model_summary(&self) -> String {
        let mut counts: Vec<(String, usize)> = self
            .pools
            .iter()
            .map(|pool| {
                let provider = pool.key().clone();
                let model_count: usize = pool
                    .value()
                    .snapshot()
                    .iter()
                    .filter(|k| k.tier == KeyTier::Free && k.effective_status() == KeyStatus::Available)
                    .map(|k| k.models.len())
                    .sum();
                (provider, model_count)
            })
            .filter(|(_, c)| *c > 0)
            .collect();
        counts.sort_by_key(|b| std::cmp::Reverse(b.1));
        counts
            .into_iter()
            .map(|(p, c)| format!("{p}={c}"))
            .collect::<Vec<_>>()
            .join(", ")
    }

    pub fn available_free_models(&self) -> Vec<(String, String)> {
        let mut models = Vec::new();
        let now = chrono::Utc::now().timestamp() as u64;
        for pool in self.pools.iter() {
            let provider = pool.key().clone();
            let mut keys = pool.value().keys.write();
            pool.value().recover_expired(&mut keys);
            for k in keys.iter_mut() {
                k.reset_rate_windows(now);
            }
            for key in keys.iter().filter(|key| {
                key.tier == KeyTier::Free
                    && key.effective_status() == KeyStatus::Available
                    && !key.is_rate_limited(now)
            }) {
                models.extend(
                    key.models
                        .iter()
                        .cloned()
                        .map(|model| (provider.clone(), model)),
                );
            }
        }
        models.sort();
        models.dedup();
        models
    }

    /// Knowledge-only diagnostic for an exact catalog model on a locally
    /// auth-disabled free credential. This must never supply route candidates
    /// or change effective/public model listings. Ignore operator/config holds,
    /// untyped disabled reasons, paid keys, and wildcard-only inventory.
    pub(crate) fn auth_disabled_free_model_providers(&self, model: &str) -> Vec<String> {
        if model.is_empty() || model == "*" { return Vec::new(); }
        let mut providers = Vec::new();
        for entry in self.pools.iter() {
            let keys = entry.value().keys.read();
            if keys.iter().any(|key| key.tier == KeyTier::Free
                && !key.admission_disabled() && key.status == KeyStatus::Disabled
                && key.availability_reason.as_deref() == Some("auth_failed")
                && key.models.iter().any(|known| known == model)) {
                providers.push(entry.key().clone());
            }
        }
        providers.sort();
        providers
    }

    /// Return models observed on configured free-tier keys, regardless of
    /// temporary rate-limit/cooldown state.
    ///
    /// This is intentionally different from `available_free_models()`: the
    /// latter is appropriate for routing, while public model catalogs for
    /// Hermes/OpenClaw must not make an already-approved free model disappear
    /// just because every free key is temporarily cooling down. The caller is
    /// still responsible for applying the manually maintained disabled-model
    /// allowlist.
    pub fn known_free_models(&self) -> Vec<(String, String)> {
        let mut models = Vec::new();
        for (provider, keys) in self.snapshot() {
            for key in keys
                .into_iter()
                .filter(|key| key.tier == KeyTier::Free && key.effective_status() != KeyStatus::Disabled)
            {
                models.extend(
                    key.models
                        .into_iter()
                        .map(|model| (provider.clone(), model)),
                );
            }
        }
        models.sort();
        models.dedup();
        models
    }
}


fn apply_operator_switches(pool: &KeyPool, ids: Option<&Vec<String>>) {
    for key in pool.keys.write().iter_mut() {
        key.operator_disabled = ids.is_some_and(|ids| ids.contains(&key.key_id));
    }
}

#[cfg(test)]
mod operator_switch_tests {
    use super::*;

    #[test]
    fn auth_disabled_catalog_knowledge_never_releases_keys_or_changes_public_inventory() {
        let hub = KeyHub::new(RoutingConfig::default());
        let free: KeyConfig = serde_yaml::from_str("value: fixture-auth\ntier: free").unwrap();
        assert_eq!(free.tier(), KeyTier::Free);
        hub.register_provider("auth", vec![free]);
        hub.update_models("auth", "fixture-auth", vec!["model-a".into(), "*".into()]);
        assert!(hub.known_free_models().contains(&("auth".into(), "model-a".into())));
        hub.report_failure("auth", "fixture-auth", 401);
        let id = key_fingerprint("fixture-auth");
        assert_eq!(hub.key_status("auth", "fixture-auth"), Some(KeyStatus::Disabled));
        assert_eq!(hub.auth_disabled_free_model_providers("model-a"), vec!["auth".to_string()]);
        assert!(hub.auth_disabled_free_model_providers("model-unknown").is_empty());
        assert!(hub.auth_disabled_free_model_providers("*").is_empty());
        assert!(!hub.known_free_models().contains(&("auth".into(), "model-a".into())));
        assert!(hub.free_candidate_infos("auth", "model-a").is_empty());
        assert!(hub.reserve_key_guard("auth", "fixture-auth").is_none());

        hub.set_key_disabled("auth", &id, true).unwrap();
        assert!(hub.auth_disabled_free_model_providers("model-a").is_empty());
        hub.set_key_disabled("auth", &id, false).unwrap();
        assert_eq!(hub.auth_disabled_free_model_providers("model-a"), vec!["auth".to_string()]);
        // A manual restore changes real health independently of diagnostics.
        hub.restore_key("auth", &id).unwrap();
        assert!(hub.auth_disabled_free_model_providers("model-a").is_empty());
        assert!(hub.known_free_models().contains(&("auth".into(), "model-a".into())));
    }

    #[test]
    fn auth_disabled_diagnostic_excludes_paid_yaml_holds_and_non_auth_health() {
        let hub = KeyHub::new(RoutingConfig::default());
        let paid: KeyConfig = serde_yaml::from_str("value: fixture-paid\ntier: paid").unwrap();
        let config_disabled: KeyConfig = serde_yaml::from_str("value: fixture-config\ntier: free\ndisabled: true").unwrap();
        let quota: KeyConfig = serde_yaml::from_str("value: fixture-quota\ntier: free").unwrap();
        let unknown = KeyConfig::from("fixture-unknown");
        assert_eq!(unknown.tier(), KeyTier::Unknown);
        hub.register_provider("paid", vec![paid]);
        hub.register_provider("config", vec![config_disabled]);
        hub.register_provider("quota", vec![quota]);
        hub.register_provider("unknown", vec![unknown]);
        hub.update_models("paid", "fixture-paid", vec!["model-a".into()]);
        hub.update_models("config", "fixture-config", vec!["model-a".into()]);
        hub.update_models("quota", "fixture-quota", vec!["model-a".into()]);
        hub.update_models("unknown", "fixture-unknown", vec!["model-a".into()]);
        hub.report_failure("paid", "fixture-paid", 401);
        hub.report_failure("config", "fixture-config", 401);
        hub.report_failure("unknown", "fixture-unknown", 401);
        hub.report_quota_exhausted("quota", "fixture-quota", 429, Some(90));
        // Check the negative fixtures really exercise distinct exclusion gates.
        let states = hub.health_snapshot();
        for (provider, tier, status, reason, held) in [
            ("paid", KeyTier::Paid, KeyStatus::Disabled, "auth_failed", false),
            ("config", KeyTier::Free, KeyStatus::Disabled, "auth_failed", true),
            ("unknown", KeyTier::Unknown, KeyStatus::Disabled, "auth_failed", false),
            ("quota", KeyTier::Free, KeyStatus::RateLimited, "quota_exhausted", false),
        ] {
            let key = &states.iter().find(|(name, _)| name == provider).unwrap().1[0];
            assert_eq!(key.tier, tier);
            assert_eq!(key.status, status);
            assert_eq!(key.availability_reason.as_deref(), Some(reason));
            assert_eq!(key.admission_disabled(), held);
        }
        assert!(hub.auth_disabled_free_model_providers("model-a").is_empty());

        // A generic disabled state without typed auth ownership is not evidence.
        let untyped: KeyConfig = serde_yaml::from_str("value: fixture-untyped\ntier: free").unwrap();
        hub.register_provider("untyped", vec![untyped]);
        hub.update_models("untyped", "fixture-untyped", vec!["model-a".into()]);
        let pool = hub.pools.get("untyped").unwrap();
        {
            let mut keys = pool.keys.write();
            keys[0].status = KeyStatus::Disabled;
            keys[0].availability_reason = None;
        }
        drop(pool);
        assert!(hub.auth_disabled_free_model_providers("model-a").is_empty());
    }

    #[test]
    fn late_unauthorized_response_is_preserved_beneath_disable_switch() {
        let hub = KeyHub::new(RoutingConfig::default());
        hub.register_provider("local", vec![KeyConfig::from("one"), KeyConfig::from("two")]);
        let id = key_fingerprint("one");
        let old = hub.reserve_key_guard("local", "one").unwrap();
        hub.set_key_disabled("local", &id, true).unwrap();
        assert!(hub.reserve_key_guard("local", "one").is_none());
        assert!(hub.reserve_key_guard("local", "two").is_some());
        assert!(!hub.model_probe_keys("local").iter().any(|(key, _)| key == "one"));
        assert_eq!(hub.model_probe_status("local", "one"), None);
        assert_eq!(hub.set_key_disabled("local", &id, true).unwrap().in_flight.load(Ordering::Relaxed), 1);
        hub.report_failure("local", "one", 401);
        drop(old);
        let persisted_status = &hub.health_snapshot()[0].1[0];
        assert_eq!(persisted_status.availability_reason.as_deref(), Some("auth_failed"));
        hub.set_key_disabled("local", &id, false).unwrap();
        assert!(hub.reserve_key_guard("local", "one").is_none());
        assert!(hub.saved_operator_switches().is_empty());
        assert_eq!(hub.key_status("local", "one"), Some(KeyStatus::Disabled));
    }

    #[test]
    fn yaml_hold_is_independent_from_operator_switches_and_reload() {
        let hub = KeyHub::new(RoutingConfig::default());
        let id = key_fingerprint("one");
        let configured: KeyConfig = serde_yaml::from_str("value: one\ndisabled: true").unwrap();
        hub.register_provider("local", vec![configured]);
        assert!(hub.set_key_disabled("local", &id, true).unwrap().admission_disabled());
        assert!(hub.set_key_disabled("local", &id, false).unwrap().disabled_by_config);
        assert!(hub.saved_operator_switches().is_empty());
        assert!(hub.reserve_key_guard("local", "one").is_none());
        hub.update_provider_keys("local", vec![KeyConfig::from("one")]);
        assert!(hub.reserve_key_guard("local", "one").is_some());
        hub.set_key_disabled("local", &id, true).unwrap();
        hub.remove_provider("local");
        hub.register_provider("local", vec![KeyConfig::from("one")]);
        assert!(hub.reserve_key_guard("local", "one").is_none());
    }
}

#[cfg(test)]
mod quota_sync_tests {
    use super::*;
    #[test]
    fn stale_daily_snapshot_does_not_erase_local_requests_or_tokens() {
        let hub = KeyHub::new(RoutingConfig::default());
        hub.register_provider("test", vec![KeyConfig::from("dummy")]);
        let guard = hub.reserve_key_guard("test", "dummy").unwrap();
        hub.report_reserved_success("test", "dummy", Some(10), Some(3));
        drop(guard);
        assert!(hub.adopt_provider_daily_usage("test", "dummy", Some(0), Some(50)));
        let snapshot = hub.snapshot();
        assert_eq!(snapshot[0].1[0].rpd_count, 1);
        assert_eq!(snapshot[0].1[0].tpd_prompt_count, 10);
        assert_eq!(snapshot[0].1[0].tpd_completion_count, 3);
        assert!(hub.adopt_provider_daily_usage("test", "dummy", Some(20), Some(50)));
        assert_eq!(hub.snapshot()[0].1[0].rpd_count, 20);
    }
}

#[cfg(test)]
mod dual_constraint_sync_tests {
    use super::*;
    #[test]
    fn official_limits_can_tighten_or_relax_without_removing_operator_cap() {
        let hub = KeyHub::new(RoutingConfig::default());
        let config: KeyConfig = serde_yaml::from_str("value: dummy\nrpd_limit: 100\ntpm_limit: 100\n").unwrap();
        hub.register_provider("p", vec![config]);
        hub.apply_all_limits("p","dummy",None,Some(20),Some(30),None,"official_api");
        let state = &hub.snapshot()[0].1[0];
        assert_eq!(state.rpd_limit, Some(20));
        assert_eq!(state.tpm_limit, Some(30));
        assert_eq!(state.quota_constraints.rpd.configured, Some(100));
        assert!(hub.reserve_key_with_tokens("p","dummy",31).is_none());
        hub.apply_all_limits("p","dummy",None,Some(200),Some(300),None,"official_api");
        let state = &hub.snapshot()[0].1[0];
        assert_eq!(state.rpd_limit, Some(100));
        assert_eq!(state.tpm_limit, Some(100));
        assert_eq!(state.quota_constraints.tpm.official, Some(300));
    }
}

#[cfg(test)]
mod aggregate_expiry_tests {
    use super::*;

    #[test]
    fn routing_expiry_rechecks_a_renewed_paired_state_under_key_lock() {
        let pool = KeyPool::new("test", vec![KeyConfig::from("dummy")], RoutingConfig::default());
        pool.provider_cooldown_until.store(9, Ordering::Relaxed);
        assert_eq!(pool.provider_cooldown_until.load(Ordering::Relaxed), 9);
        // Force the writer to win between the first observation and the
        // candidate acquiring the existing lock.
        {
            let _writer = pool.keys.write();
            pool.provider_cooldown_until.store(60, Ordering::Relaxed);
            pool.provider_fail_count.store(4, Ordering::Relaxed);
        }
        let keys = pool.keys.write();
        assert!(provider_cooling_locked(&pool, &keys, 10));
        assert_eq!(pool.provider_cooldown_until.load(Ordering::Relaxed), 60);
        assert_eq!(pool.provider_fail_count.load(Ordering::Relaxed), 4);
        assert!(!provider_cooling_locked(&pool, &keys, 60));
        assert_eq!(pool.provider_cooldown_until.load(Ordering::Relaxed), 0);
        assert_eq!(pool.provider_fail_count.load(Ordering::Relaxed), 0);
        pool.provider_fail_count.store(1, Ordering::Relaxed);
        assert!(!provider_cooling_locked(&pool, &keys, 61));
        assert_eq!(pool.provider_fail_count.load(Ordering::Relaxed), 1);
    }

    #[test]
    fn all_live_candidate_paths_expire_but_diagnostics_leave_state_unchanged() {
        let hub = KeyHub::new(RoutingConfig::default());
        hub.register_provider("local", vec![KeyConfig::from("dummy")]);
        let reset = |deadline, count| {
            let pool = hub.pools.get("local").unwrap();
            let _keys = pool.keys.write();
            pool.provider_cooldown_until.store(deadline, Ordering::Relaxed);
            pool.provider_fail_count.store(count, Ordering::Relaxed);
        };
        let state = || {
            let pool = hub.pools.get("local").unwrap();
            (pool.provider_cooldown_until.load(Ordering::Relaxed),
             pool.provider_fail_count.load(Ordering::Relaxed))
        };
        reset(1, 4);
        let _ = hub.routing_candidate_infos_inner(true, true);
        assert_eq!(state(), (1, 4));
        let paths: [fn(&KeyHub) -> bool; 5] = [
            |h| h.routing_candidate_infos_inner(true, false).iter().all(|(_, ks)| ks.is_empty()),
            |h| h.free_candidate_infos("local", "example").is_empty(),
            |h| h.free_provider_candidate_infos("local").is_empty(),
            |h| h.any_free_key("local").is_none(),
            |h| h.paid_candidate_for_model("local", "example").is_none(),
        ];
        let future = chrono::Utc::now().timestamp() as u64 + 600;
        for path in paths {
            reset(future, 4);
            assert!(path(&hub));
            assert_eq!(state(), (future, 4));
            reset(1, 4);
            let _ = path(&hub);
            assert_eq!(state(), (0, 0));
        }
    }
}
