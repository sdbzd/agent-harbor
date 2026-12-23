//! KeyPool：单渠道 key 池（轮换/冷却/恢复）（2026-11-23 拆分）
/// - Key recovery after cooldown expiry
use std::sync::atomic::{AtomicU64, Ordering};

use parking_lot::RwLock;

use crate::models::{KeyState, KeyStatus};
use crate::config::{KeyConfig, RoutingConfig, RoutingStrategy};
use crate::error::{GatewayError, GatewayResult};
use super::selection::*;
use super::types::*;

pub struct KeyPool {
    pub(super) provider_name: String,
    pub(super) keys: std::sync::Arc<RwLock<Vec<KeyState>>>,
    journal: Option<std::sync::Arc<super::QuotaJournal>>,
    // Only failed uncapped settlements; the Weak identity prevents an old
    // close from repairing a replacement Key with the same fingerprint.
    dirty_settlements: std::sync::Arc<DirtySettlements>,
    // Weak references keep only active reservations alive. Access while
    // holding keys.write() for admission, including across window rollover.
    pending_tokens: parking_lot::Mutex<std::collections::HashMap<String, std::sync::Weak<AtomicU64>>>,
    pub(super) routing: RoutingConfig,
    /// R49 消费端（2026-11-18）：渠道规则库句柄 + 平台域名锚。
    /// 缺省 None（既有测试零波及）；main.rs 启动时对每个渠道注入。
    /// 429 冷却时长优先级：上游 Retry-After > 规则库 cooldown_seconds
    /// （渠道显式值=权威，恒定覆盖升级链）> 本地 [600,1200,3600,3600]。
    pub(super) rules: Option<std::sync::Arc<crate::provider_rules::ProviderRuleStore>>,
    pub(super) base_url: Option<String>,
    /// ㉔ per-key 并发上限（0=不限；来自 routing.max_key_concurrency）
    pub(super) max_key_concurrency: u32,
    /// Aggregate consecutive failure count across all keys.
    /// Reset on any key success. Used for provider-level cooldown.
    pub(super) provider_fail_count: AtomicU64,
    /// Epoch seconds when provider-level cooldown expires. 0 = not in cooldown.
    pub(super) provider_cooldown_until: AtomicU64,
    /// A generation exists only for an aggregate built from multiple independent
    /// Key-local transient failures. Access under the existing keys lock.
    transient_aggregate_generation: parking_lot::Mutex<Option<std::sync::Arc<()>>>,
    /// 轮转计数器，供 round-robin 选 key 使用。
    ///
    /// 属于本池，不跨池共享。多池共用一个计数器时，一次请求会推进「池数」步，
    /// 偏移只能落在 `len / gcd(池数, len)` 个固定位置上——池数能被池大小整除时，
    /// 每个池永远停在同一把 key，其余 key 一次都不会被选中。详见
    /// [`KeyPool::next_rotation_shift`]。
    round_robin: AtomicU64,
    quota_retry_cursor: AtomicU64,
}

/// Opaque evidence sampled before a real, explicitly requested Key validation.
pub(crate) struct AggregateRecoveryProbe {
    generation: std::sync::Arc<()>,
    key_identity: std::sync::Arc<std::sync::atomic::AtomicU32>,
    provider_fail_count: u64,
    key_failures: u64,
}

type DirtySettlements = parking_lot::Mutex<std::collections::HashMap<
    String, std::sync::Weak<std::sync::atomic::AtomicU32>
>>;

impl KeyPool {
    /// Create a new key pool from raw key strings.
    pub fn new(provider_name: &str, keys: Vec<KeyConfig>, routing: RoutingConfig) -> Self {
        let key_states: Vec<KeyState> = keys
            .into_iter()
            .map(|key| {
                let mut state = KeyState::with_tier(key.value().to_string(), key.tier());
                // ① 透传日配额重置偏移（如 modelscope UTC+8 → 28800；缺省 UTC）
                state.daily_reset_offset_secs = key.daily_reset_utc_offset_secs();
                state.account_id = key
                    .account_id()
                    .map(str::trim)
                    .filter(|account_id| !account_id.is_empty())
                    .map(str::to_string);
                state.configure_quota_constraints(&key);
                state.disabled_by_config = key.disabled();
                state
            })
            .collect();
        Self {
            provider_name: provider_name.to_string(),
            rules: None,
            base_url: None,
            keys: std::sync::Arc::new(RwLock::new(key_states)),
            journal: None,
            dirty_settlements: Default::default(),
            pending_tokens: parking_lot::Mutex::new(std::collections::HashMap::new()),
            max_key_concurrency: routing.max_key_concurrency,
            routing,
            provider_fail_count: AtomicU64::new(0),
            round_robin: AtomicU64::new(0),
            quota_retry_cursor: AtomicU64::new(0),
            provider_cooldown_until: AtomicU64::new(0),
            transient_aggregate_generation: Default::default(),
        }
    }

    pub(super) fn attach_quota_journal(&mut self, journal: Option<std::sync::Arc<super::QuotaJournal>>) {
        self.journal = journal;
        self.restore_quota_checkpoints(&mut self.keys.write());
    }

    fn restore_quota_checkpoints(&self, keys: &mut [KeyState]) {
        let Some(journal) = &self.journal else { return; };
        let now = chrono::Utc::now().timestamp() as u64;
        for k in keys {
            if k.in_flight.load(Ordering::Acquire) != 0 ||
                self.pending_tokens_for_key_id(&key_fingerprint(&k.key)) != 0
            {
                k.quota_restore_pending = true;
                continue;
            }
            match journal.restore(&self.provider_name, k, now) {
                Ok(()) => k.quota_restore_pending = false,
                Err(error) => {
                    k.quota_restore_pending = true;
                    tracing::error!(provider = %self.provider_name, key_id = %key_fingerprint(&k.key),
                        stage = "quota_checkpoint_error", error = %error, "Quota recovery deferred for this credential");
                }
            }
        }
    }

    /// Retry only quarantined credentials, outside inference. Never restore
    /// a live lease. Limit work to one checkpoint per pool per maintenance tick.
    pub(super) fn retry_pending_quota_restore(&self) -> usize {
        if self.journal.is_none() { return 0; }
        // No writer acquisition or disk access for healthy pools.
        if !self.keys.read().iter().any(|k| k.quota_restore_pending && !k.admission_disabled()) {
            return 0;
        }
        let Some(mut keys) = self.keys.try_write() else { return 0; };
        let len = keys.len();
        if len == 0 { return 0; }
        let start = self.quota_retry_cursor.fetch_add(1, Ordering::Relaxed) as usize % len;
        for offset in 0..len {
            let k = &mut keys[(start + offset) % len];
            if !k.quota_restore_pending || k.admission_disabled() ||
                k.in_flight.load(Ordering::Acquire) != 0 ||
                self.pending_tokens_for_key_id(&key_fingerprint(&k.key)) != 0 {
                continue;
            }
            self.restore_quota_checkpoints(std::slice::from_mut(k));
            self.quota_retry_cursor.store(((start + offset + 1) % len) as u64, Ordering::Relaxed);
            return usize::from(!k.quota_restore_pending);
        }
        0
    }

    fn known_cap(k: &KeyState) -> bool {
        k.rpm_limit.is_some() || k.rpd_limit.is_some() || k.tpm_limit.is_some() || k.tpd_limit.is_some()
    }

    fn checkpoint(&self, k: &KeyState, pending: u64, admitting: bool) -> bool {
        if k.quota_restore_pending { return false; }
        if let Some(journal) = &self.journal {
            if let Err(error) = journal.save(&self.provider_name, k, pending, admitting) {
                tracing::error!(provider = %self.provider_name, key_id = %key_fingerprint(&k.key),
                    stage = "quota_checkpoint_error", admitting, error = %error, "Quota checkpoint write failed");
                return !admitting || !Self::known_cap(k);
            }
        }
        true
    }

    /// 取本池轮转的下一个起点偏移（0..len）。
    ///
    /// 计数器属于单个 provider 的池，而不是整个 hub。跨池共享时，一次请求
    /// 推进的步长等于池数，偏移 `counter % len` 只能落在
    /// `len / gcd(池数, len)` 个固定位置上：池数能被池大小整除时，每个池
    /// 永远停在同一把 key，其余 key 一次都不会被选中。池级计数器从根上
    /// 消除这种跨池耦合，也顺带避免了 `/v1` 与 adaptive 两条路径互相推进。
    ///
    /// `len <= 1` 时返回 0 且不推进计数器，调用方无需自己判空。
    pub(crate) fn next_rotation_shift(&self, len: usize) -> usize {
        if len <= 1 {
            return 0;
        }
        let counter = self.round_robin.fetch_add(1, Ordering::Relaxed);
        (counter as usize) % len
    }

    /// Get an available key using the configured routing strategy.
    /// Skips keys that have exceeded rate limits.
    /// Returns the key string, or error if no keys are available.
    /// ㉔ 递增指定 key 的 in-flight 并发计数并返回 RAII guard(自动递减)。
    /// ㉔ 按明文 key 递增 in-flight(调用方从 reserve 拿到的是原文 key)。
    pub fn bump_in_flight_by_key(&self, key: &str) -> Option<InFlightGuard> {
        let keys = self.keys.read();
        let k = keys.iter().find(|k| k.key == key)?;
        k.in_flight.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let counter = k.in_flight.clone();
        Some(InFlightGuard::new(move |_| {
            counter.fetch_sub(1, Ordering::Relaxed);
        }))
    }

    pub fn bump_in_flight(&self, key_id: &str) -> Option<InFlightGuard> {
        let keys = self.keys.read();
        let k = keys.iter().find(|k| k.key_id == key_id)?;
        k.in_flight.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let counter = k.in_flight.clone();
        Some(InFlightGuard::new(move |_| {
            counter.fetch_sub(1, Ordering::Relaxed);
        }))
    }

    pub fn acquire_key(&self) -> GatewayResult<String> {
        let mut keys = self.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;

        self.recover_expired(&mut keys);

        // Reset rate windows for all keys first
        for k in keys.iter_mut() {
            k.reset_rate_windows(now);
        }

        let mut available_indices: Vec<usize> = keys
            .iter()
            .enumerate()
            .filter(|(_, k)| is_request_selectable(k, now))
            .map(|(i, _)| i)
            .collect();

        // ㉔ per-key 并发闸:in_flight 已达上限的 key 不参与本请求(与冷却同机制)。
        // max_key_concurrency 缺省 0=不限。
        let max_cc = self.max_key_concurrency;
        if max_cc > 0 {
            available_indices.retain(|&i| {
                keys[i].in_flight.load(std::sync::atomic::Ordering::Relaxed) < max_cc
            });
        }
        if available_indices.is_empty() {
            // G1（2026-11-20）：终局带上「最早恢复秒数」——本函数已握着全部
            // 事实（recover_expired 已跑过，剩余 cooldown_until 都是真在冷却）。
            // 并发闸(in_flight 满)造成的空池没有有效到期时间 → None，不发明数字。
            let mut candidates: Vec<u64> = keys
                .iter()
                .filter_map(|k| k.cooldown_until)
                .filter(|until| *until > now)
                .collect();
            let pcb = self.provider_cooldown_until.load(Ordering::Relaxed);
            if pcb > now {
                candidates.push(pcb);
            }
            let retry_after_seconds = candidates
                .iter()
                .map(|until| (until - now).clamp(1, 3600))
                .min();
            return Err(GatewayError::NoAvailableKeys {
                provider: self.provider_name.clone(),
                retry_after_seconds,
            });
        }

        let idx = match self.routing.strategy {
            RoutingStrategy::RoundRobin => {
                let counter = self.round_robin.fetch_add(1, Ordering::Relaxed);
                available_indices[counter as usize % available_indices.len()]
            }
            RoutingStrategy::Random => {
                let rand_idx = rand::random::<usize>() % available_indices.len();
                available_indices[rand_idx]
            }
            RoutingStrategy::LeastFailed => {
                // Pick the key with the fewest failures
                available_indices
                    .iter()
                    .min_by_key(|&&i| keys[i].fail_count)
                    .copied()
                    .unwrap_or(available_indices[0])
            }
                        RoutingStrategy::LeastRate => {
                            // Pick the key with the lowest rate-limit usage percentage.
                            // For each rate axis (RPM/RPD/TPM/TPD) that has a limit set,
                            // compute usage = count / limit and take the max across axes.
                            // Prefer the key with the smallest max-usage (most headroom).
                            available_indices
                                .iter()
                                .min_by_key(|&&i| key_usage_sort_key_for_selection(&keys[i], now))
                                .copied()
                                .unwrap_or(available_indices[0])
                        }
                        RoutingStrategy::Priority => {
                            // Pick the first available key
                            available_indices[0]
                        }
                        RoutingStrategy::Scored => {
                            // 评分策略（⑬）只决定 provider 起点。
                            // F4（11-14 复盘）：池内 key 选择改为消费 usage_sort_key
                            // （容量惩罚/日耗/分钟耗/fail_count/total_fail 五元组）。
                            // 原实现=available_indices[0]（源码自认空分支），F1 落地后
                            // 内容废会计入 fail_count，least-usage 排序天然把"废输出的
                            // key"排后——11-14「渠道内 key 集合=单元素」的池内根因。
                            available_indices
                                .iter()
                                .min_by_key(|&&i| key_usage_sort_key_for_selection(&keys[i], now))
                                .copied()
                                .unwrap_or(available_indices[0])
                        }
                        // New strategy variants: default to sensible behavior
                        RoutingStrategy::LoadBalance => {
                            // Weighted round-robin would be ideal, but for key selection
                            // use least-rate as proxy for load balancing
                            available_indices
                                .iter()
                                .min_by_key(|&&i| key_usage_sort_key_for_selection(&keys[i], now))
                                .copied()
                                .unwrap_or(available_indices[0])
                        }
                        RoutingStrategy::Fallback => {
                            // For fallback, use priority (first key)
                            available_indices[0]
                        }
                        RoutingStrategy::Conditional => {
                            // For conditional, use round-robin as default
                            let counter = self.round_robin.fetch_add(1, Ordering::Relaxed);
                            available_indices[counter as usize % available_indices.len()]
                        }
                    };

        Ok(keys[idx].key.clone())
    }

    /// Restore persisted operational metadata onto configured keys.
    ///
    /// Restoring is **not** a recovery event: it carries no new evidence about the
    /// credential, so a `Disabled` key stays disabled here. (A key *is* re-enabled when
    /// its own credentials later succeed at model discovery — see `update_models`, where
    /// a successful authenticated listing is real proof the key works again.)
    pub fn restore_states(&self, persisted: &[KeyState]) {
        let mut keys = self.keys.write();
        for configured in keys.iter_mut() {
            let configured_id = key_fingerprint(&configured.key);
            let Some(saved) = persisted.iter().find(|saved| {
                let saved_id = if saved.key_id.is_empty() && !saved.key.is_empty() {
                    key_fingerprint(&saved.key)
                } else {
                    saved.key_id.clone()
                };
                saved_id == configured_id
            }) else {
                continue;
            };

            configured.status = saved.status;
            configured.models = saved.models.clone();
            configured.models_updated_at = saved.models_updated_at;
            configured.models_last_error = saved.models_last_error.clone();
            configured.fail_count = saved.fail_count;
            configured.cooldown_until = saved.cooldown_until;
            configured.cooldown_source = saved.cooldown_source.clone();
            configured.last_success_at = saved.last_success_at;
            configured.last_error_at = saved.last_error_at;
            configured.last_error_status = saved.last_error_status;
            configured.status_updated_at = saved.status_updated_at;
            configured.last_recovered_at = saved.last_recovered_at;
            configured.availability_reason = saved.availability_reason.clone();
            configured.availability_model = saved.availability_model.clone();
            configured.next_probe_at = saved.next_probe_at;
            configured.success_count = saved.success_count;
            configured.total_fail_count = saved.total_fail_count;
            // Retain only explicit, separately recorded upstream evidence.
            // Legacy single-source values may have come from ambiguous headers
            // or inferred unit conversions, so require fresh sync for those.
            configured.quota_constraints.rpm.official = saved.quota_constraints.rpm.official;
            configured.quota_constraints.rpm.response_header = saved.quota_constraints.rpm.response_header;
            configured.quota_constraints.rpd.official = saved.quota_constraints.rpd.official;
            configured.quota_constraints.rpd.response_header = saved.quota_constraints.rpd.response_header;
            configured.quota_constraints.tpm.official = saved.quota_constraints.tpm.official;
            configured.quota_constraints.tpm.response_header = saved.quota_constraints.tpm.response_header;
            configured.quota_constraints.tpd.official = saved.quota_constraints.tpd.official;
            configured.quota_constraints.tpd.response_header = saved.quota_constraints.tpd.response_header;
            configured.refresh_quota_constraints();
            configured.rpm_count = saved.rpm_count;
            configured.rpd_count = saved.rpd_count;
            configured.tpm_prompt_count = saved.tpm_prompt_count;
            configured.tpm_completion_count = saved.tpm_completion_count;
            configured.tpd_prompt_count = saved.tpd_prompt_count;
            configured.tpd_completion_count = saved.tpd_completion_count;
            configured.recovered_tpm_hold = saved.recovered_tpm_hold;
            configured.recovered_tpd_hold = saved.recovered_tpd_hold;
            configured.rpm_window_start = saved.rpm_window_start;
            configured.rpd_window_start = saved.rpd_window_start;
            configured.key_id = configured_id;
            // A restored `Disabled` key stays disabled — deliberately.
            //
            // Disabling outlives a restart by design: the pool's own case
            // `test_disabled_key_does_not_recover` says so, and a 401 means the
            // credential itself is bad. This used to flip any disabled key that merely
            // had a discovered model list back to `Available` — which is nearly every key
            // that ever ran discovery — so a restart silently discarded the state and the
            // auth-failure evidence (`availability_reason = "auth_failed"`) with it.
            // Re-enabling is an explicit operator action (`restore_key`, exposed as the
            // admin "Restore" button), taken once the credential is known good.
            //
            // 自愈：修复历史 bug 留下的「自相矛盾」状态。
            // 旧 update_models 在模型发现成功时把 Disabled 的 key 改回 Available，
            // 却不清 availability_reason，于是 state.json 里会出现
            //   status = available  +  availability_reason = auth_failed  +  last_error_status = 401
            // 这种组合：UI 显示「健康」，/admin/models/available 的 available_keys
            // 也把它算进去，模型被虚报可用，实际请求必然 401。
            // 鉴权失败是凭据事实（不是临时故障），所以这里按 Disabled 修正。
            // 只认「reason 明确是 auth_failed 且 last_error 是 401/403」这一种组合，
            // 不碰 operator_disabled / 429 / 5xx 等其它原因。
            // Older snapshots used the health status to store the switch.
            // Operator intent is now restored from disabled_keys, not a stale
            // snapshot of a YAML switch that may have since changed.
            if configured.availability_reason.as_deref() == Some("operator_disabled") {
                configured.status = KeyStatus::Available;
                configured.availability_reason = None;
            }
            let old_status = configured.status;
            if configured.availability_reason.as_deref() == Some("auth_failed")
                && matches!(configured.last_error_status, Some(401) | Some(403))
                && configured.status != KeyStatus::Disabled
            {
                configured.status = KeyStatus::Disabled;
                configured.cooldown_until = None;
                configured.cooldown_source = None;
                configured.next_probe_at = None;
                configured.status_updated_at = Some(chrono::Utc::now().timestamp() as u64);
                tracing::warn!(
                    provider = %self.provider_name,
                    key = %configured.masked_key(),
                    old_status = ?old_status,
                    http_status = configured.last_error_status,
                    "Repaired inconsistent key state: auth_failed but not Disabled"
                );
            }
        }
        self.restore_quota_checkpoints(&mut keys);
        self.recover_expired(&mut keys);
    }

    pub(super) fn recover_expired(&self, keys: &mut [KeyState]) {
        let now = chrono::Utc::now().timestamp() as u64;
        for key in keys.iter_mut() {
            // R48 迁移：旧版「到期转 Probing」写盘的历史残留（cooldown_until
            // 已被清空，走不到下面的 is_some_and 外层判断）——单独迁回
            // Available，防僵尸 key。注意：主动 cooldown_probe（缺省关）开启时
            // 会把 Probing key 重新置于冷却，那时它不是 legacy 残留，跳过。
            if key.status == KeyStatus::Probing && key.cooldown_until.is_none() {
                key.status = KeyStatus::Available;
                key.next_probe_at = None;
                key.availability_reason = None;
                key.availability_model = None;
                key.status_updated_at = Some(now);
                key.last_recovered_at = Some(now);
                tracing::info!(
                    provider = %self.provider_name,
                    key = %key.masked_key(),
                    fail_count = key.fail_count,
                    stage = "key_recovery",
                    "Legacy Probing key promoted to Available (R48)"
                );
                continue;
            }
            if key.cooldown_until.is_some_and(|until| now >= until) {
                match key.status {
                    KeyStatus::Cooldown => {
                        // Non-429 cooldown: reset fail_count for a fresh start
                        key.status = KeyStatus::Available;
                        key.fail_count = 0;
                        key.cooldown_until = None;
                        key.cooldown_source = None;
                        key.next_probe_at = None;
                        key.availability_reason = None;
                        key.availability_model = None;
                        key.status_updated_at = Some(now);
                        key.last_recovered_at = Some(now);
                        tracing::info!(
                            provider = %self.provider_name,
                            key = %key.masked_key(),
                            stage = "key_recovery",
                            "Key recovered from cooldown"
                        );
                    }
                    KeyStatus::RateLimited => {
                        // 429 rate limit: preserve fail_count so escalation
                        // (600s → 1200s → 1h) persists across recovery cycles.
                        // R48（用户裁定 2026-11-16）：到期**直接回 Available**——
                        // 旧的「到期转 Probing、等真实请求验活」把验证成本转嫁
                        // 给用户流量：is_request_selectable 曾把 Probing 与
                        // Available 同等对待，用户请求打在 Probing key 上→上游
                        // 仍 429→重新升级冷却→到期又 Probing→又被打，形成
                        // 「重复探测」循环（11-14 实测：08:53 Probing→08:54
                        // 429→08:55 又 Probing）。「没到自动恢复时间不碰它」
                        // 由两件事实现：①冷却时长优先取上游 Retry-After（有
                        // 恢复时间照单执行，见 429 报告分支）；②无 Retry-After
                        // 时长档升级链（600s→1200s→1h）。恢复后 fail_count
                        // 保留——再 429 直接跳更高档，无需中间 Probing 态。
                        key.status = KeyStatus::Available;
                        key.cooldown_until = None;
                        key.cooldown_source = None;
                        key.next_probe_at = None;
                        key.availability_reason = None;
                        key.availability_model = None;
                        key.status_updated_at = Some(now);
                        key.last_recovered_at = Some(now);
                        tracing::info!(
                            provider = %self.provider_name,
                            key = %key.masked_key(),
                            fail_count = key.fail_count,
                            stage = "key_recovery",
                            "Key recovered from rate-limit cooldown (escalation preserved)"
                        );
                    }
                    _ => {}
                }
            }
        }
    }

    /// Caller must hold the same key-pool write lock used by failure reporting.
    pub(super) fn clear_provider_aggregate(&self) {
        let had_cooldown = self.provider_cooldown_until.load(Ordering::Relaxed) != 0;
        self.provider_fail_count.store(0, Ordering::Relaxed);
        self.provider_cooldown_until.store(0, Ordering::Relaxed);
        // Ordinary successful inference (no aggregate) keeps the existing
        // atomic-only path and never acquires the generation mutex.
        if had_cooldown {
            *self.transient_aggregate_generation.lock() = None;
        }
    }

    /// Capture only currently eligible credentials before a fresh real validation.
    /// Merely adding a Key or observing a due timer does not end the aggregate.
    pub(super) fn begin_aggregate_recovery_validation(&self, key: &str) -> Option<AggregateRecoveryProbe> {
        let mut keys = self.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;
        if self.provider_cooldown_until.load(Ordering::Relaxed) <= now {
            return None;
        }
        let generation = self.transient_aggregate_generation.lock().clone()?;
        self.recover_expired(&mut keys);
        let k = keys.iter().find(|k| k.key == key)?;
        if k.tier != crate::config::KeyTier::Free || !is_request_selectable(k, now) {
            return None;
        }
        Some(AggregateRecoveryProbe {
            generation,
            key_identity: k.in_flight.clone(),
            provider_fail_count: self.provider_fail_count.load(Ordering::Relaxed),
            key_failures: k.total_fail_count,
        })
    }

    /// Consume pre-dispatch evidence only after a real, matching, successful
    /// validation. Recheck under the admission lock; an old response cannot
    /// release a newer aggregate, a replaced credential or a newly limited Key.
    pub(super) fn finish_aggregate_recovery_validation(&self, key: &str, probe: AggregateRecoveryProbe) -> bool {
        let keys = self.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;
        if self.provider_cooldown_until.load(Ordering::Relaxed) <= now
            || self.provider_fail_count.load(Ordering::Relaxed) != probe.provider_fail_count
        {
            return false;
        }
        let same_generation = self.transient_aggregate_generation.lock().as_ref()
            .is_some_and(|current| std::sync::Arc::ptr_eq(current, &probe.generation));
        if !same_generation || !keys.iter().any(|k| k.key == key
            && std::sync::Arc::ptr_eq(&k.in_flight, &probe.key_identity)
            && k.total_fail_count == probe.key_failures
            && k.tier == crate::config::KeyTier::Free
            && is_request_selectable(k, now))
        {
            return false;
        }
        self.clear_provider_aggregate();
        tracing::info!(provider = %self.provider_name, key_id = %key_fingerprint(key),
            stage = "aggregate_recovery", "Fresh Key validation released local transient aggregate cooldown");
        true
    }

    /// Report a successful request for a key.
    /// `prompt_tokens` and `completion_tokens` are optional for rate tracking.
    pub fn report_success(
        &self,
        key: &str,
        prompt_tokens: Option<u32>,
        completion_tokens: Option<u32>,
    ) {
        let mut keys = self.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;
        if let Some(k) = keys.iter_mut().find(|k| k.key == key) {
            k.success_count += 1;
            // A late success may account for usage but must not override a
            // newer disable, authentication failure, or quota/cooldown decision.
            k.last_success_at = Some(now);
            if k.status == KeyStatus::Available {
                k.fail_count = 0;
            }

            // Reset rate windows and increment counters
            k.reset_rate_windows(now);
            k.rpm_count = k.rpm_count.saturating_add(1);
            k.rpd_count = k.rpd_count.saturating_add(1);

            if let Some(p) = prompt_tokens {
                k.tpm_prompt_count = k.tpm_prompt_count.saturating_add(p);
                k.tpd_prompt_count = k.tpd_prompt_count.saturating_add(p);
            }
            if let Some(c) = completion_tokens {
                k.tpm_completion_count = k.tpm_completion_count.saturating_add(c);
                k.tpd_completion_count = k.tpd_completion_count.saturating_add(c);
            }
            self.checkpoint(k, self.pending_tokens_for_key_id(&key_fingerprint(key)), false);
        }

        // An ordinary or late success cannot cancel an active aggregate.
        if self.provider_cooldown_until.load(Ordering::Relaxed) <= now {
            self.clear_provider_aggregate();
        }
    }

    /// Reserve one request against RPM/RPD before sending it upstream.
    ///
    /// This prevents concurrent callers from all selecting the same key while
    /// seeing stale counters. Token counters are still recorded after success.
    pub fn reserve_key(&self, key: &str) -> bool {
        let mut keys = self.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;
        if self.provider_cooldown_until.load(Ordering::Relaxed) > now { return false; }
        self.recover_expired(&mut keys);
        let Some(k) = keys.iter_mut().find(|k| k.key == key) else {
            return false;
        };
        k.reset_rate_windows(now);
        if !is_request_selectable(k, now) {
            return false;
        }
        let pending = self.pending_tokens_for_key_id(&key_fingerprint(key));
        if !self.checkpoint(k, pending, true) { return false; }
        if k.status == KeyStatus::Probing {
            k.status = KeyStatus::Cooldown;
            k.cooldown_until = Some(now.saturating_add(self.routing.transient_key_cooldown_seconds));
            k.cooldown_source = Some("local_policy".into());
            k.status_updated_at = Some(now);
            tracing::info!(
                provider = %self.provider_name,
                key = %k.masked_key(),
                cooldown_s = self.routing.transient_key_cooldown_seconds,
                "Key reserved for recovery probe"
            );
        }
        k.rpm_count = k.rpm_count.saturating_add(1);
        k.rpd_count = k.rpd_count.saturating_add(1);
        true
    }

    /// Atomically reserve a request and an in-flight slot under one lock.
    /// Dropping the guard releases only concurrency, not possibly billed quota.
    pub fn reserve_key_guard(&self, key: &str) -> Option<InFlightGuard> {
        self.reserve_key_with_tokens(key, 0)
    }

    /// Admit estimated tokens against known caps together with request count
    /// and concurrency. Unknown caps remain unknown, not manufactured limits.
    pub fn reserve_key_with_tokens(&self, key: &str, estimate: u64) -> Option<InFlightGuard> {
        self.reserve_key_matching(key, estimate, None)
    }

    pub(super) fn reserve_key_matching(
        &self, key: &str, estimate: u64, exact_free_model: Option<&str>,
    ) -> Option<InFlightGuard> {
        // Keep the existing Option API and avoid inspecting the token map
        // for occupied keys on the existing inference hot path.
        match self.reserve_key_matching_inner(key, estimate, exact_free_model, false) {
            Ok(lease) => Some(lease),
            Err(denial) => {
                // Log the guard that actually rejected this attempt, without
                // re-running admission or inspecting any other gate.
                tracing::debug!(provider = %self.provider_name, stage = "local_admission_rejected",
                    reason = ?denial, "Local key reservation rejected");
                None
            }
        }
    }

    pub(super) fn reserve_key_with_provenance(
        &self, key: &str, estimate: u64, exact_free_model: Option<&str>,
    ) -> Result<InFlightGuard, AdmissionDenial> {
        self.reserve_key_matching_inner(key, estimate, exact_free_model, true)
    }

    fn reserve_key_matching_inner(
        &self, key: &str, estimate: u64, exact_free_model: Option<&str>, inspect_occupied: bool,
    ) -> Result<InFlightGuard, AdmissionDenial> {
        use AdmissionDenial::*;
        let mut keys = self.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;
        if self.provider_cooldown_until.load(Ordering::Relaxed) > now { return Err(ProviderCooldown); }
        self.recover_expired(&mut keys);
        let k = keys.iter_mut().find(|k| k.key == key).ok_or(KeyMissing)?;
        if exact_free_model.is_some_and(|model| k.tier != crate::config::KeyTier::Free || !k.models.iter().any(|m| m == model)) {
            return Err(ExactFreeScopeMismatch);
        }
        k.reset_rate_windows(now);
        if !is_request_selectable(k, now) {
            return Err(if k.quota_restore_pending { LedgerRestorePending } else {
                match k.effective_status() {
                    KeyStatus::Disabled => KeyDisabled,
                    KeyStatus::Cooldown | KeyStatus::RateLimited => KeyCooldown,
                    KeyStatus::Probing => KeyUnavailable,
                    KeyStatus::Available => LocalQuotaExhausted,
                }
            });
        }
        let occupied = self.max_key_concurrency > 0 && k.in_flight.load(Ordering::Relaxed) >= self.max_key_concurrency;
        if occupied && !inspect_occupied { return Err(OccupiedUnchecked); }
        let mut reservations = self.pending_tokens.lock();
        reservations.retain(|_, weak| weak.strong_count() > 0);
        let key_id = key_fingerprint(key);
        let pending = reservations.get(&key_id).and_then(std::sync::Weak::upgrade)
            .unwrap_or_else(|| std::sync::Arc::new(AtomicU64::new(0)));
        let outstanding = pending.load(Ordering::Acquire);
        let projected = outstanding.saturating_add(estimate);
        let minute = u64::from(k.tpm_prompt_count).saturating_add(u64::from(k.tpm_completion_count)).saturating_add(u64::from(k.recovered_tpm_hold)).saturating_add(projected);
        let day = u64::from(k.tpd_prompt_count).saturating_add(u64::from(k.tpd_completion_count)).saturating_add(u64::from(k.recovered_tpd_hold)).saturating_add(projected);
        // A caller without a token estimate is not permission to dispatch
        // into a fully reserved window. Keep its estimate unknown (zero)
        // but reject admission when no headroom remains.
        let exceeds = |used: u64, limit: u32| {
            used > u64::from(limit) || (estimate == 0 && used == u64::from(limit))
        };
        if k.tpm_limit.is_some_and(|limit| exceeds(minute, limit))
            || k.tpd_limit.is_some_and(|limit| exceeds(day, limit)) {
            tracing::info!(provider = %self.provider_name, key_id, stage = "token_reservation_rejected",
                estimated_tokens = estimate, outstanding_tokens = outstanding, tpm_limit = ?k.tpm_limit,
                tpd_limit = ?k.tpd_limit, "Estimated request would exceed configured/observed token cap");
            return Err(ProjectedTokenQuota);
        }
        if outstanding.checked_add(estimate).is_none() { return Err(TokenReservationOverflow); }
        if occupied {
            // Never probe SQLite or treat speculative headroom as durable
            // availability. Token and ledger gates still run on any retry.
            return Err(if Self::known_cap(k) { OccupiedDurabilityUnverified } else { OccupiedOnly });
        }
        if !self.checkpoint(k, projected, true) { return Err(LedgerCheckpointFailed); }
        pending.fetch_add(estimate, Ordering::AcqRel);
        reservations.insert(key_id, std::sync::Arc::downgrade(&pending));
        k.rpm_count = k.rpm_count.saturating_add(1);
        k.rpd_count = k.rpd_count.saturating_add(1);
        k.in_flight.fetch_add(1, Ordering::Relaxed);
        let journal = self.journal.clone();
        let dirty_settlements = self.dirty_settlements.clone();
        let pool_keys = self.keys.clone();
        let provider = self.provider_name.clone();
        let id = key_fingerprint(key);
        let counter = k.in_flight.clone();
        let minute = k.rpm_window_start;
        let day = k.rpd_window_start;
        Ok(InFlightGuard::new(move |uncertain| {
            // Swap a pending reservation for an uncertain hold under the same
            // lock used for new admissions. There is no gap with free headroom.
            let mut keys = pool_keys.write();
            pending.fetch_sub(estimate, Ordering::AcqRel);
            counter.fetch_sub(1, Ordering::Relaxed);
            let Some(key) = keys.iter_mut().find(|key| key.key_id == id
                && std::sync::Arc::ptr_eq(&key.in_flight, &counter)) else { return; };
            key.reset_rate_windows(chrono::Utc::now().timestamp() as u64);
            if uncertain && estimate > 0 {
                let held = estimate.min(u64::from(u32::MAX)) as u32;
                if key.rpm_window_start == minute {
                    key.recovered_tpm_hold = key.recovered_tpm_hold.saturating_add(held);
                }
                if key.rpd_window_start == day {
                    key.recovered_tpd_hold = key.recovered_tpd_hold.saturating_add(held);
                }
                tracing::info!(provider, key_id = %id, estimated_tokens = estimate,
                    stage = "uncertain_quota_hold", "Dispatch ended before token settlement");
            }
            if let Some(journal) = journal {
                match journal.save(&provider, key, pending.load(Ordering::Acquire), false) {
                    Ok(()) => { dirty_settlements.lock().remove(&id); }
                    Err(error) => {
                        if !Self::known_cap(key) && !key.quota_restore_pending {
                            let mut dirty = dirty_settlements.lock();
                            dirty.retain(|_, generation| generation.strong_count() != 0);
                            dirty.insert(id.clone(), std::sync::Arc::downgrade(&counter));
                        }
                        tracing::error!(provider, key_id = %id, stage = "quota_checkpoint_error", error = %error,
                            "Settlement checkpoint failed; previous durable checkpoint retained");
                    }
                }
            }
        }))
    }

    /// Best-effort clean-shutdown replay of an absolute local snapshot, not
    /// an upstream retry. Use only an idle, unchanged Key whose settlement
    /// in this process failed; never infer the identity of legacy stale rows.
    pub(super) fn retry_idle_dirty_settlements(&self, deadline: std::time::Instant) -> usize {
        let Some(journal) = self.journal.as_ref() else { return 0; };
        if self.dirty_settlements.lock().is_empty() { return 0; }
        let Some(keys) = self.keys.try_write() else { return 0; };
        let mut repaired = 0;
        for key in keys.iter() {
            if std::time::Instant::now() >= deadline { break; }
            let candidate = self.dirty_settlements.lock().get(&key.key_id)
                .and_then(std::sync::Weak::upgrade);
            if !candidate.is_some_and(|counter| std::sync::Arc::ptr_eq(&counter, &key.in_flight))
                || key.in_flight.load(Ordering::Acquire) != 0
                || key.quota_restore_pending || Self::known_cap(key)
                || self.pending_tokens_for_key_id(&key.key_id) != 0
            {
                continue;
            }
            // Lock order remains keys -> journal; an old window is retained
            // as-is and the existing restore window check handles expiry.
            match journal.save(&self.provider_name, key, 0, false) {
                Ok(()) => {
                    self.dirty_settlements.lock().remove(&key.key_id);
                    repaired += 1;
                }
                Err(error) => tracing::warn!(provider = %self.provider_name, key_id = %key.key_id,
                    stage = "quota_shutdown_repair_failed", error = %error,
                    "Clean shutdown could not reconcile an uncapped quota checkpoint"),
            }
        }
        repaired
    }

    pub fn pending_tokens_for_key_id(&self, key_id: &str) -> u64 {
        self.pending_tokens.lock().get(key_id).and_then(std::sync::Weak::upgrade)
            .map_or(0, |p| p.load(Ordering::Acquire))
    }

    /// Compatibility alias: model fallback must respect the same key limits.
    pub fn reserve_key_relaxed(&self, key: &str) -> bool {
        self.reserve_key(key)
    }

    /// Remove a specific key from the pool.
    pub fn remove_key(&self, key: &str) -> bool {
        let mut keys = self.keys.write();
        let len_before = keys.len();
        keys.retain(|k| k.key != key);
        keys.len() < len_before
    }

    /// Update keys from config while preserving state for existing keys.
    /// - Keys that exist in both old and new: preserve all operational state
    /// - Keys that are new: create with default state
    /// - Keys that were removed: dropped
    pub fn update_keys(&self, new_keys: Vec<KeyConfig>) {
        let mut keys = self.keys.write();
        
        // Build a map of new keys by their fingerprint
        let mut new_key_map = std::collections::HashMap::new();
        for key_config in new_keys {
            let fp = key_fingerprint(&key_config.value());
            new_key_map.insert(fp, key_config);
        }
        
        // Separate existing keys into: keep (in new config) and remove (not in new config)
        let mut new_key_states = Vec::new();
        let mut kept_fingerprints = std::collections::HashSet::new();
        
        for existing_key in keys.drain(..) {
            let fp = key_fingerprint(&existing_key.key);
            if let Some(new_key_config) = new_key_map.get(&fp) {
                // Key exists in new config - preserve state, update config-driven fields
                kept_fingerprints.insert(fp);
                let mut updated_key = existing_key;
                // Update config-driven fields that might have changed
                updated_key.tier = new_key_config.tier();
                updated_key.account_id = new_key_config.account_id()
                    .map(str::trim)
                    .filter(|account_id| !account_id.is_empty())
                    .map(str::to_string);
                updated_key.configure_quota_constraints(new_key_config);
                // Changing the reset offset should not immediately erase quota history.
                // New offsets apply at restart; existing in-flight/window state is retained here.
                updated_key.disabled_by_config = new_key_config.disabled();
                if updated_key.quota_restore_pending && !updated_key.admission_disabled() {
                    self.restore_quota_checkpoints(std::slice::from_mut(&mut updated_key));
                }
                new_key_states.push(updated_key);
            }
            // If key not in new config, it's dropped (not added to new_key_states)
        }
        
        // Add new keys that weren't in the old config
        for (fp, key_config) in new_key_map {
            if !kept_fingerprints.contains(&fp) {
                // This is a new key - create with default state
                let mut state = KeyState::with_tier(key_config.value().to_string(), key_config.tier());
                // ① 透传日配额重置偏移（reload 路径，同上）
                state.daily_reset_offset_secs = key_config.daily_reset_utc_offset_secs();
                state.account_id = key_config.account_id()
                    .map(str::trim)
                    .filter(|account_id| !account_id.is_empty())
                    .map(str::to_string);
                state.configure_quota_constraints(&key_config);
                state.disabled_by_config = key_config.disabled();
                self.restore_quota_checkpoints(std::slice::from_mut(&mut state));
                new_key_states.push(state);
            }
        }
        
        *keys = new_key_states;
    }

    /// Report success for a request that was already reserved.
    pub fn report_reserved_success(
        &self,
        key: &str,
        prompt_tokens: Option<u32>,
        completion_tokens: Option<u32>,
    ) {
        let mut keys = self.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;
        if let Some(k) = keys.iter_mut().find(|k| k.key == key) {
            k.success_count += 1;
            // A late success may account for usage but must not override a
            // newer disable, authentication failure, or quota/cooldown decision.
            k.last_success_at = Some(now);
            if k.status == KeyStatus::Available {
                k.fail_count = 0;
            }
            k.reset_rate_windows(now);

            if let Some(p) = prompt_tokens {
                k.tpm_prompt_count = k.tpm_prompt_count.saturating_add(p);
                k.tpd_prompt_count = k.tpd_prompt_count.saturating_add(p);
            }
            if let Some(c) = completion_tokens {
                k.tpm_completion_count = k.tpm_completion_count.saturating_add(c);
                k.tpd_completion_count = k.tpd_completion_count.saturating_add(c);
            }
            self.checkpoint(k, self.pending_tokens_for_key_id(&key_fingerprint(key)), false);
        }

        if self.provider_cooldown_until.load(Ordering::Relaxed) <= now {
            self.clear_provider_aggregate();
        }
    }

    /// Add token consumption to the TPM/TPD windows without touching the key
    /// state machine or request counters (A1, 2026-11-16).
    ///
    /// A streamed response books its request-count success at first chunk and
    /// learns its token usage only when the body ends; the token windows need
    /// that late number even though the outcome was recorded earlier. Both
    /// reported and estimated values flow through here — they are real
    /// consumption either way; the *ledger* keeps the reported/estimated split.
    pub fn add_token_usage(
        &self,
        key: &str,
        prompt_tokens: Option<u32>,
        completion_tokens: Option<u32>,
    ) {
        let mut keys = self.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;
        if let Some(k) = keys.iter_mut().find(|k| k.key == key) {
            k.reset_rate_windows(now);
            if let Some(p) = prompt_tokens {
                k.tpm_prompt_count = k.tpm_prompt_count.saturating_add(p);
                k.tpd_prompt_count = k.tpd_prompt_count.saturating_add(p);
            }
            if let Some(c) = completion_tokens {
                k.tpm_completion_count = k.tpm_completion_count.saturating_add(c);
                k.tpd_completion_count = k.tpd_completion_count.saturating_add(c);
            }
            self.checkpoint(k, self.pending_tokens_for_key_id(&key_fingerprint(key)), false);
        }
    }

    /// An already-disabled key must never be returned to rotation by a late
    /// request failure. Keep stronger cooldown decisions until they expire.
    fn preserve_key_state(k: &mut KeyState, now: u64, status: u16) -> bool {
        if k.status == KeyStatus::Disabled
            || (matches!(k.status, KeyStatus::Cooldown | KeyStatus::RateLimited)
                && k.cooldown_until.is_some_and(|until| until > now))
        {
            k.total_fail_count = k.total_fail_count.saturating_add(1);
            // Do not overwrite the error/reason associated with the stronger state.
            tracing::debug!(key_id = %key_fingerprint(&k.key), http_status = status,
                stage = "late_outcome", "Preserved stronger key state");
            return true;
        }
        false
    }

    /// Report a failure for a key, handling automatic status transitions.
    pub fn report_failure(&self, key: &str, http_status: u16) {
        self.report_failure_with_retry_after(key, http_status, None);
    }

    /// Report a transient upstream failure without auth/rate-limit special handling.
    pub fn report_transient_failure(&self, key: &str, http_status: u16) {
        let mut keys = self.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;
        if let Some(k) = keys.iter_mut().find(|k| k.key == key) {
            if Self::preserve_key_state(k, now, http_status) { return; }
            self.record_general_failure(k, http_status, now);
        } else {
            return;
        }
        self.record_provider_failure(&keys, now);
    }

    /// F1（11-14 复盘）：登记一次「内容废」——HTTP 200 但正文不可用
    /// （empty_content / repetition_loop / reasoning_only）。
    ///
    /// 背景：这类失败原本只记在 adaptive quality 层的账本里，从不进 keyhub
    /// breaker，导致「废 217 次 fail_count=0」的状态失真（11-14 事故根因之一，
    /// 见 docs/02-事故/2026-11-14服务中断复盘.md P4）。
    ///
    /// 语义：与 [`report_transient_failure`] 相同的冷却机制，但阈值独立
    /// （routing.quality_threshold，默认 2，比 HTTP 失败的 3 严一档——废输出
    /// 的「成功」具有欺骗性，烧 attempt 预算的代价不对称）。达到阈值后 key
    /// 进入 Cooldown，free_candidates 自动跳过，下一候选自然换 key/换渠道。
    ///
    /// ⚠️ 计数器语义：内容废按**连续**计（与 record_general_failure 的
    /// consecutive 语义一致——成功会清零 fail_count，见 report_success 路径）。
    pub fn report_quality_failure(&self, key: &str, category: &str) {
        let mut keys = self.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;
        let threshold = self.routing.quality_threshold.max(1);
        if let Some(k) = keys.iter_mut().find(|k| k.key == key) {
            if Self::preserve_key_state(k, now, 200) { return; }
            k.last_error_at = Some(now);
            k.last_error_status = Some(200);
            k.fail_count = k.fail_count.saturating_add(1);
            k.total_fail_count = k.total_fail_count.saturating_add(1);
            if k.fail_count >= threshold {
                k.status = KeyStatus::Cooldown;
                k.cooldown_until = Some(now.saturating_add(self.routing.transient_key_cooldown_seconds));
                k.cooldown_source = Some("local_policy".into());
                k.next_probe_at = k.cooldown_until;
                k.availability_reason = Some(format!("quality_waste:{category}"));
                k.availability_model = None;
                k.status_updated_at = Some(now);
                tracing::warn!(
                    provider = %self.provider_name,
                    key = %k.masked_key(),
                    fail_count = k.fail_count,
                    threshold = threshold,
                    category = %category,
                    cooldown_s = self.routing.transient_key_cooldown_seconds,
                    "Key entering cooldown due to consecutive content-waste (HTTP 200 unusable)"
                );
            }
        } else {
            return;
        }
        self.record_provider_failure(&keys, now);
    }

    /// Count a failed attempt against a key **without** benching it.
    ///
    /// A failure the provider owns — 5xx, timeout, connection error — is not the
    /// key's fault, so it must not put the key into cooldown. It is still a request
    /// that failed on that key, though: the counters feed the dashboard and the
    /// least-failed ordering, and dropping them made a key that fails every single
    /// request look untouched.
    pub fn record_attempt_failure(&self, key: &str, http_status: u16) {
        let mut keys = self.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;
        if let Some(k) = keys.iter_mut().find(|k| k.key == key) {
            k.last_error_at = Some(now);
            k.last_error_status = Some(http_status);
            k.fail_count = k.fail_count.saturating_add(1);
            k.total_fail_count = k.total_fail_count.saturating_add(1);
        }
    }

    /// Force a transient key cooldown after a request has already reached the
    /// upstream response body. At that point the gateway cannot safely switch
    /// streams in-band, so the key must be removed for the client's next retry.
    pub fn force_transient_cooldown(&self, key: &str, http_status: u16, reason: &str) {
        let mut keys = self.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;
        if let Some(k) = keys.iter_mut().find(|k| k.key == key) {
            if Self::preserve_key_state(k, now, http_status) { return; }
            k.last_error_at = Some(now);
            k.last_error_status = Some(http_status);
            k.fail_count = k.fail_count.saturating_add(1);
            k.total_fail_count = k.total_fail_count.saturating_add(1);
            k.status = KeyStatus::Cooldown;
            k.cooldown_until = Some(now.saturating_add(self.routing.transient_key_cooldown_seconds));
            k.cooldown_source = Some("local_policy".into());
            k.next_probe_at = k.cooldown_until;
            k.availability_reason = Some(reason.to_string());
            k.availability_model = None;
            k.status_updated_at = Some(now);
            tracing::warn!(
                provider = %self.provider_name,
                key = %k.masked_key(),
                status = http_status,
                cooldown_s = self.routing.transient_key_cooldown_seconds,
                reason = %reason,
                "Key entering cooldown due to stream body failure"
            );
        } else {
            return;
        }
        self.record_provider_failure(&keys, now);
    }

    /// Place a key into recovery cooldown after a failure from a real requested model.
    ///
    /// Two behaviours depending on the failure reason:
    /// - `"real_model_rate_limited"` (model-level RPM/RPD limit): records the failure
    ///   and sets model-level evidence but does NOT change the key status, so other
    ///   models on the same key remain usable. The per-model cooldown is handled by
    ///   the deployment_state table in metadata.
    /// - `"real_model_unavailable"` (key-wide quota/credit exhaustion): marks the
    ///   entire key as RateLimited so all models pause.
    pub fn report_real_model_failure(
        &self,
        key: &str,
        http_status: u16,
        model: &str,
        reason: &str,
        retry_after_seconds: Option<u64>,
    ) {
        let mut keys = self.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;
        if let Some(k) = keys.iter_mut().find(|k| k.key == key) {
            if Self::preserve_key_state(k, now, http_status) { return; }
            let cooldown_s = retry_after_seconds
                .filter(|seconds| *seconds > 0)
                .unwrap_or(REAL_MODEL_RECOVERY_COOLDOWN_S);
            k.last_error_at = Some(now);
            k.last_error_status = Some(http_status);
            k.fail_count = k.fail_count.saturating_add(1);
            k.total_fail_count = k.total_fail_count.saturating_add(1);
            k.availability_reason = Some(reason.to_string());
            k.availability_model = Some(model.to_string());
            k.status_updated_at = Some(now);

            if reason == "real_model_unavailable" {
                // Key-wide exhaustion (daily quota, credits, billing)
                // → mark the entire key as RateLimited
                k.status = KeyStatus::RateLimited;
                k.cooldown_until = Some(now.saturating_add(cooldown_s));
                k.cooldown_source = Some(if retry_after_seconds.is_some_and(|s| s > 0) { "upstream_retry_after" } else { "local_policy" }.into());
                k.next_probe_at = k.cooldown_until;
                tracing::warn!(
                    provider = %self.provider_name,
                    key = %k.masked_key(),
                    model,
                    status = http_status,
                    reason,
                    cooldown_s,
                    "Key entering real-model recovery cooldown (key-wide)"
                );
            } else {
                // Model-specific rate limit (e.g. "model X: 20 RPM exceeded")
                // → keep the key Available for other models.
                // Per-model cooldown is enforced by deployment_state in metadata.
                k.cooldown_until = None;
                k.cooldown_source = None;
                k.next_probe_at = None;
                tracing::debug!(
                    provider = %self.provider_name,
                    key = %k.masked_key(),
                    model,
                    status = http_status,
                    reason,
                    "Model-level rate limit recorded, key stays available for other models"
                );
            }
        }
    }

    /// Report a failure with optional upstream retry guidance.
    pub fn report_failure_with_retry_after(
        &self,
        key: &str,
        http_status: u16,
        retry_after_seconds: Option<u64>,
    ) {
        let mut keys = self.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;
        if let Some(k) = keys.iter_mut().find(|k| k.key == key) {
            if k.status == KeyStatus::Disabled {
                Self::preserve_key_state(k, now, http_status);
                return;
            }
            if !matches!(http_status, 401 | 403 | 429) && Self::preserve_key_state(k, now, http_status) { return; }
            k.last_error_at = Some(now);
            k.last_error_status = Some(http_status);
            match http_status {
                401 | 403 => {
                    // Auth failure → permanently disabled
                    k.status = KeyStatus::Disabled;
                    k.status_updated_at = Some(now);
                    k.next_probe_at = None;
                    k.availability_reason = Some("auth_failed".to_string());
                    k.availability_model = None;
                    k.total_fail_count += 1;
                    tracing::warn!(
                        provider = %self.provider_name,
                        key = %k.masked_key(),
                        status = http_status,
                        "Key disabled due to auth failure"
                    );
                }
                429 => {
                    // Rate limited → escalating cooldown
                    // Track consecutive 429 hits per key to pick the right tier.
                    // Stored as a simple counter in the key state's fail_count field
                    // (we reset fail_count on success but preserve it for 429 tracking).
                    k.reset_rate_windows(now);
                    // Retry-After is a retry constraint, not an RPM/RPD declaration.
                    // Keep local counters and use bounded cooldown only.
                    let tier = (k.fail_count as usize).min(COOLDOWN_ESCALATION_S.len() - 1);
                    // R49 消费端：渠道规则库的 cooldown_seconds 是该渠道的
                    // 权威起步值（如 amd 实测 15s 恢复、agnes 600s），一旦配置
                    // 恒定覆盖整条本地升级链；上游 Retry-After 仍最高优先。
                    let rules_cooldown_s = self
                        .rules
                        .as_ref()
                        .and_then(|rules| {
                            rules
                                .lookup_u64(
                                    &self.provider_name,
                                    self.base_url.as_deref().unwrap_or(""),
                                    "cooldown_seconds",
                                )
                                .0
                        });
                    let recovery_mode = self.rules.as_ref().and_then(|rules| {
                        rules
                            .lookup(
                                &self.provider_name,
                                self.base_url.as_deref().unwrap_or(""),
                                "recovery_mode",
                            )
                            .map(|row| row.rule_value)
                    });
                    let cooldown_source = if retry_after_seconds.is_some() {
                        "upstream_retry_after"
                    } else if rules_cooldown_s.is_some() {
                        "provider_rules"
                    } else {
                        "local_escalation"
                    };
                    let cooldown_s = retry_after_seconds
                        .or(rules_cooldown_s)
                        .unwrap_or(COOLDOWN_ESCALATION_S[tier]);
                    if let Some(mode) = recovery_mode.as_deref() {
                        tracing::debug!(
                            provider = %self.provider_name,
                            recovery_mode = mode,
                            cooldown_seconds = cooldown_s,
                            "recovery mode applied from provider rules"
                        );
                    }
                    let proposed = now.saturating_add(cooldown_s);
                    if k.cooldown_until.is_some_and(|until| until > proposed) {
                        k.total_fail_count = k.total_fail_count.saturating_add(1);
                        return;
                    }
                    k.status = KeyStatus::RateLimited;
                    k.cooldown_until = Some(proposed);
                    k.cooldown_source = Some(cooldown_source.into());
                    k.next_probe_at = k.cooldown_until;
                    k.availability_reason = Some("rate_limited".to_string());
                    k.availability_model = None;
                    k.status_updated_at = Some(now);
                    k.fail_count += 1;
                    k.total_fail_count += 1;
                    tracing::warn!(
                        provider = %self.provider_name,
                        key = %k.masked_key(),
                        tier = tier,
                        retry_after_s = retry_after_seconds,
                        cooldown_source,
                        "Key rate limited, escalating cooldown for {}s",
                        cooldown_s
                    );
                }
                _ => {
                    self.record_general_failure(k, http_status, now);
                }
            }

            if matches!(http_status, 401 | 403 | 429) {
                return;
            }

            // Provider-level failure tracking.
            // If aggregate failures across all keys exceed threshold,
            // enter provider cooldown.
            self.record_provider_failure(&keys, now);
        }
    }

    /// Lock a key whose account has run out of credits. A 429
        /// `insufficient balance` means the key cannot serve *any* model until the
        /// provider's window resets, so it must leave rotation immediately instead
        /// of burning a 30s escalation cooldown and being retried on the next
        /// request.
        pub fn report_quota_exhausted(&self, key: &str, http_status: u16, retry_after_seconds: Option<u64>) -> u64 {
            let mut keys = self.keys.write();
            let now = chrono::Utc::now().timestamp() as u64;
            if let Some(k) = keys.iter_mut().find(|k| k.key == key) {
                if k.status == KeyStatus::Disabled {
                    Self::preserve_key_state(k, now, http_status);
                    return 3600;
                }

                // Determine cooldown: upstream Retry-After > provider reset boundary > 1h fallback
                let cooldown_s = if let Some(ra) = retry_after_seconds {
                    ra.max(1) // Never retry before the upstream's stated delay
                } else if let Some(rb) = crate::limit_policy::policy_for(&self.provider_name).reset_boundary_utc {
                    rb.seconds_until_next(now).clamp(60, 86400) // Provider's actual reset boundary, min 1min max 24h
                } else {
                    3600 // 1h fallback for undisclosed providers (not 24h)
                };

                let proposed = now.saturating_add(cooldown_s);
                if let Some(until) = k.cooldown_until.filter(|until| *until > proposed) {
                    k.total_fail_count = k.total_fail_count.saturating_add(1);
                    return until.saturating_sub(now);
                }
                k.last_error_at = Some(now);
                k.last_error_status = Some(http_status);
                k.status = KeyStatus::RateLimited;
                k.cooldown_until = Some(proposed);
                k.cooldown_source = Some(if retry_after_seconds.is_some() {
                    "upstream_retry_after"
                } else if crate::limit_policy::policy_for(&self.provider_name).reset_boundary_utc.is_some() {
                    "provider_reset_rule"
                } else { "local_policy" }.into());
                k.next_probe_at = k.cooldown_until;
                k.availability_reason = Some("quota_exhausted".to_string());
                k.availability_model = None;
                k.status_updated_at = Some(now);
                k.fail_count += 1;
                k.total_fail_count += 1;
                tracing::warn!(
                    provider = %self.provider_name,
                    key = %k.masked_key(),
                    status = http_status,
                    cooldown_s,
                    retry_after = ?retry_after_seconds,
                    "Key locked: quota exhausted (no credits left)"
                );
                return cooldown_s;
            }
            3600 // fallback if key not found
        }

        fn record_general_failure(&self, key: &mut KeyState, http_status: u16, now: u64) {
        key.last_error_at = Some(now);
        key.last_error_status = Some(http_status);
        key.fail_count += 1;
        key.total_fail_count += 1;

        if key.fail_count >= self.routing.fail_threshold {
            key.status = KeyStatus::Cooldown;
            key.cooldown_until = Some(now.saturating_add(self.routing.transient_key_cooldown_seconds));
            key.cooldown_source = Some("local_policy".into());
            key.next_probe_at = key.cooldown_until;
            key.availability_reason = Some("transient_failures".to_string());
            key.availability_model = None;
            key.status_updated_at = Some(now);
            tracing::warn!(
                provider = %self.provider_name,
                key = %key.masked_key(),
                fail_count = key.fail_count,
                "Key entering cooldown due to consecutive transient failures"
            );
        }
    }

    fn record_provider_failure(&self, keys: &[KeyState], now: u64) {
        let prev_fails = self.provider_fail_count.fetch_add(1, Ordering::Relaxed);
        let threshold = keys.len() as u64 * self.routing.fail_threshold as u64;
        if prev_fails + 1 < threshold {
            return;
        }
        // A raw count can all belong to one key, including repeated failures
        // across that key's recovery windows. Do not stop a sibling without
        // current independent transient-cooldown evidence. Keep the existing
        // policy when there is only one active credential and no sibling to harm.
        let mut active = keys.iter().filter(|key| key.effective_status() != KeyStatus::Disabled);
        let Some(first) = active.next() else { return; };
        let independently_transient = if let Some(second) = active.next() {
            let cooling = |key: &KeyState| {
                key.status == KeyStatus::Cooldown && key.cooldown_until.is_some_and(|until| until > now)
            };
            if !cooling(first) || !cooling(second) || !active.all(cooling) {
                return;
            }
            keys.iter().filter(|key| key.effective_status() != KeyStatus::Disabled)
                .all(|key| key.availability_reason.as_deref() == Some("transient_failures"))
        } else {
            false
        };
        // The only early-recovery evidence is a fresh successful validation of
        // a selectable Key against THIS multi-Key transient generation. Preserve
        // full configured cooldown for sole-Key or quality/mixed aggregates.
        *self.transient_aggregate_generation.lock() =
            independently_transient.then(|| std::sync::Arc::new(()));
        let cooldown_until = now + self.routing.provider_aggregate_cooldown_seconds;
        self.provider_cooldown_until
            .store(cooldown_until, Ordering::Relaxed);
        tracing::warn!(
            provider = %self.provider_name,
            fail_count = prev_fails + 1,
            threshold = threshold,
            cooldown_s = self.routing.provider_aggregate_cooldown_seconds,
            "Provider entering cooldown after all active keys cooled"
        );
    }

    /// Get the number of available keys.
    pub fn available_count(&self) -> usize {
        let mut keys = self.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;
        self.recover_expired(&mut keys);
        for key in keys.iter_mut() {
            key.reset_rate_windows(now);
        }
        keys.iter()
            .filter(|k| is_request_selectable(k, now))
            .count()
    }

    /// Get the total number of keys.
    pub fn total_count(&self) -> usize {
        self.keys.read().len()
    }

    /// Get a snapshot of all key states (keys are masked).
        pub fn snapshot(&self) -> Vec<KeyState> {
            self.masked_snapshot(false)
        }

        pub(super) fn masked_snapshot(&self, preserve_health: bool) -> Vec<KeyState> {
            let keys = self.keys.read();
            keys.iter()
                .map(|k| KeyState {
                    in_flight: std::sync::Arc::clone(&k.in_flight),
                    key: k.masked_key(),
                    key_id: key_fingerprint(&k.key),
                    tier: k.tier,
                    daily_reset_offset_secs: k.daily_reset_offset_secs,
                    account_id: None,
                    models: k.models.clone(),
                    models_updated_at: k.models_updated_at,
                    models_last_error: k.models_last_error.clone(),
                    status: if preserve_health { k.status } else { k.effective_status() },
                    operator_disabled: k.operator_disabled,
                    disabled_by_config: k.disabled_by_config,
                    fail_count: k.fail_count,
                    cooldown_until: k.cooldown_until,
                    cooldown_source: k.cooldown_source.clone(),
                    last_success_at: k.last_success_at,
                    last_error_at: k.last_error_at,
                    last_error_status: k.last_error_status,
                    status_updated_at: k.status_updated_at,
                    last_recovered_at: k.last_recovered_at,
                    availability_reason: if !preserve_health && k.admission_disabled() {
                        Some("operator_disabled".into())
                    } else { k.availability_reason.clone() },
                    availability_model: k.availability_model.clone(),
                    next_probe_at: k.next_probe_at,
                    success_count: k.success_count,
                    total_fail_count: k.total_fail_count,
                quota_constraints: k.quota_constraints.clone(),
                rpm_limit: k.rpm_limit,
                rpd_limit: k.rpd_limit,
                rpm_limit_source: k.rpm_limit_source.clone(),
                rpd_limit_source: k.rpd_limit_source.clone(),
                tpm_limit: k.tpm_limit,
                    tpm_limit_source: k.tpm_limit_source.clone(),
                tpd_limit: k.tpd_limit,
                    tpd_limit_source: k.tpd_limit_source.clone(),
                rpm_count: k.rpm_count,
                rpd_count: k.rpd_count,
                tpm_prompt_count: k.tpm_prompt_count,
                tpm_completion_count: k.tpm_completion_count,
                tpd_prompt_count: k.tpd_prompt_count,
                tpd_completion_count: k.tpd_completion_count,
                recovered_tpm_hold: k.recovered_tpm_hold,
            quota_restore_pending: k.quota_restore_pending,
                recovered_tpd_hold: k.recovered_tpd_hold,
                rpm_window_start: k.rpm_window_start,
                rpd_window_start: k.rpd_window_start,
            })
            .collect()
    }

    /// Manually restore a key by its stable fingerprint.
    ///
    /// This is intended for auth failures (401/403), where automatic recovery is
    /// deliberately disabled. Historical error timestamps are preserved for audit.
    pub fn restore_key_by_id(&self, key_id: &str) -> GatewayResult<KeyState> {
        let mut keys = self.keys.write();
        let now = chrono::Utc::now().timestamp() as u64;
        let Some(key) = keys
            .iter_mut()
            .find(|key| key_fingerprint(&key.key) == key_id)
        else {
            return Err(GatewayError::InvalidRequest(format!(
                "Key id not found: {key_id}"
            )));
        };

        key.status = KeyStatus::Available;
        key.fail_count = 0;
        key.cooldown_until = None;
        key.cooldown_source = None;
        key.next_probe_at = None;
        key.availability_reason = None;
        key.availability_model = None;
        key.status_updated_at = Some(now);
        key.last_recovered_at = Some(now);

        tracing::info!(
            provider = %self.provider_name,
            key = %key.masked_key(),
            key_id = %key_id,
            stage = "manual_key_restore",
            "Key manually restored"
        );

        Ok(KeyState {
            in_flight: std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0)),
            key: key.masked_key(),
            key_id: key_id.to_string(),
            tier: key.tier,
            daily_reset_offset_secs: key.daily_reset_offset_secs,
            account_id: None,
            models: key.models.clone(),
            models_updated_at: key.models_updated_at,
            models_last_error: key.models_last_error.clone(),
            status: key.effective_status(),
            operator_disabled: key.operator_disabled,
            disabled_by_config: key.disabled_by_config,
            fail_count: key.fail_count,
            cooldown_until: key.cooldown_until,
                    cooldown_source: key.cooldown_source.clone(),
            last_success_at: key.last_success_at,
            last_error_at: key.last_error_at,
            last_error_status: key.last_error_status,
            status_updated_at: key.status_updated_at,
            last_recovered_at: key.last_recovered_at,
            availability_reason: key.availability_reason.clone(),
            availability_model: key.availability_model.clone(),
            next_probe_at: key.next_probe_at,
            success_count: key.success_count,
            total_fail_count: key.total_fail_count,
            quota_constraints: key.quota_constraints.clone(),
            rpm_limit: key.rpm_limit,
            rpd_limit: key.rpd_limit,
            rpm_limit_source: key.rpm_limit_source.clone(),
            rpd_limit_source: key.rpd_limit_source.clone(),
            tpm_limit: key.tpm_limit,
                    tpm_limit_source: key.tpm_limit_source.clone(),
            tpd_limit: key.tpd_limit,
                    tpd_limit_source: key.tpd_limit_source.clone(),
            rpm_count: key.rpm_count,
            rpd_count: key.rpd_count,
            tpm_prompt_count: key.tpm_prompt_count,
            tpm_completion_count: key.tpm_completion_count,
            tpd_prompt_count: key.tpd_prompt_count,
            tpd_completion_count: key.tpd_completion_count,
            recovered_tpm_hold: key.recovered_tpm_hold,
            quota_restore_pending: key.quota_restore_pending,
            recovered_tpd_hold: key.recovered_tpd_hold,
            rpm_window_start: key.rpm_window_start,
            rpd_window_start: key.rpd_window_start,
        })
    }

    /// Update learned rate limits from upstream response headers.
    /// Called after a successful request when the provider returned
    /// X-RateLimit-* headers. Tightens observed limits but never relaxes them.
    pub fn update_observed_limits(
        &self,
        key: &str,
        limits: &crate::providers::traits::RateLimitInfo,
    ) {
        let mut keys = self.keys.write();
        let Some(k) = keys.iter_mut().find(|k| k.key == key) else {
            return;
        };
        let now = chrono::Utc::now().timestamp() as u64;
        k.reset_rate_windows(now);
        // The shared parser admits explicit units/windows only. No remaining
        // counter or retry delay is converted into a hard cap.
        if let Some(limit) = limits.rpm_limit {
            k.quota_constraints.rpm.observe(limit, "response_headers");
        }
        if let Some(limit) = limits.rpd_limit {
            k.quota_constraints.rpd.observe(limit, "response_headers");
        }
        if let Some(limit) = limits.tpm_limit {
            k.quota_constraints.tpm.observe(limit, "response_headers");
        }
        if let Some(limit) = limits.tpd_limit {
            k.quota_constraints.tpd.observe(limit, "response_headers");
        }
        k.refresh_quota_constraints();

        tracing::debug!(
            provider = %self.provider_name,
            key = %k.masked_key(),
            rpm_limit = ?k.rpm_limit,
            rpm_limit_source = ?k.rpm_limit_source,
            rpd_limit = ?k.rpd_limit,
            tpm_limit = ?k.tpm_limit,
            "Updated observed rate limits from response headers"
        );
    }
}


#[cfg(test)]
mod quota_evidence_tests {
    use super::*;

    #[test]
    fn retry_delay_never_creates_request_caps() {
        let pool = KeyPool::new("openrouter", vec![KeyConfig::from("test-only")], RoutingConfig::default());
        for delay in [None, Some(15), Some(7200)] {
            pool.report_failure_with_retry_after("test-only", 429, delay);
            let state = &pool.snapshot()[0];
            assert_eq!(state.rpm_limit, None);
            assert_eq!(state.rpd_limit, None);
            assert_eq!(state.status, KeyStatus::RateLimited);
            if let Some(seconds) = delay {
                assert!(state.cooldown_until.unwrap() >= state.last_error_at.unwrap().saturating_add(seconds));
            }
        }
    }

    #[test]
    fn persisted_guesses_are_not_restored_as_hard_limits() {
        let pool = KeyPool::new("openrouter", vec![KeyConfig::from("test-only")], RoutingConfig::default());
        let mut saved = pool.snapshot();
        saved[0].rpm_limit = Some(2);
        saved[0].rpm_limit_source = Some("runtime_429".into());
        saved[0].rpd_limit = Some(3);
        saved[0].rpd_limit_source = Some("runtime_429".into());
        saved[0].rpd_count = 2;
        pool.restore_states(&saved);
        let state = &pool.snapshot()[0];
        assert_eq!(state.rpm_limit, None);
        assert_eq!(state.rpd_limit, None);
        assert_eq!(state.rpd_count, 2);
    }
}

#[cfg(test)]
mod token_reservation_tests {
    use super::*;
    #[test]
    fn known_cap_checks_combined_pending_and_settled_usage() {
        let mut pool = KeyPool::new("test", vec![KeyConfig::from("test-key")], RoutingConfig::default());
        pool.max_key_concurrency = 10;
        pool.keys.write()[0].tpm_limit = Some(100);
        let first = pool.reserve_key_with_tokens("test-key", 60).unwrap();
        let id = key_fingerprint("test-key");
        assert_eq!(pool.pending_tokens_for_key_id(&id), 60);
        assert!(pool.reserve_key_with_tokens("test-key", 41).is_none());
        assert_eq!(pool.snapshot()[0].rpm_count, 1);
        pool.report_reserved_success("test-key", Some(15), Some(5));
        drop(first);
        assert_eq!(pool.pending_tokens_for_key_id(&id), 0);
        assert!(pool.reserve_key_with_tokens("test-key", 81).is_none());
        let next = pool.reserve_key_with_tokens("test-key", 80).unwrap();
        drop(next);
        assert_eq!(pool.pending_tokens_for_key_id(&id), 0);
    }
    #[test]
    fn full_pending_window_blocks_unestimated_dispatch() {
        let mut pool = KeyPool::new("test", vec![KeyConfig::from("test-key")], RoutingConfig::default());
        pool.max_key_concurrency = 10;
        pool.keys.write()[0].tpd_limit = Some(100);
        let pending = pool.reserve_key_with_tokens("test-key", 100).unwrap();
        assert!(pool.reserve_key_guard("test-key").is_none());
        assert_eq!(pool.snapshot()[0].rpd_count, 1);
        drop(pending);
        assert!(pool.reserve_key_guard("test-key").is_some());
    }

    #[test]
    fn simultaneous_requests_cannot_oversubscribe_known_daily_cap() {
        use std::sync::{Arc, Barrier};
        let mut pool = KeyPool::new("test", vec![KeyConfig::from("test-key")], RoutingConfig::default());
        pool.max_key_concurrency = 16;
        pool.keys.write()[0].tpd_limit = Some(100);
        let start = Arc::new(Barrier::new(9));
        let admitted = Arc::new(Barrier::new(9));
        let release = Arc::new(Barrier::new(9));
        std::thread::scope(|scope| {
            let pool_ref = &pool;
            for _ in 0..8 {
                let (start, admitted, release) = (start.clone(), admitted.clone(), release.clone());
                scope.spawn(move || {
                    start.wait();
                    let guard = pool_ref.reserve_key_with_tokens("test-key", 30);
                    admitted.wait();
                    release.wait();
                    drop(guard);
                });
            }
            start.wait();
            admitted.wait();
            let pending = pool.pending_tokens_for_key_id(&key_fingerprint("test-key"));
            let count = pool.snapshot()[0].in_flight.load(Ordering::Relaxed);
            release.wait();
            assert_eq!(pending, 90);
            assert_eq!(count, 3);
        });
        assert_eq!(pool.pending_tokens_for_key_id(&key_fingerprint("test-key")), 0);
        assert_eq!(pool.snapshot()[0].in_flight.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn unknown_caps_do_not_manufacture_token_limits() {
        let pool = KeyPool::new("test", vec![KeyConfig::from("test-key")], RoutingConfig::default());
        assert!(pool.reserve_key_with_tokens("test-key", 1_000_000).is_some());
    }
}

#[cfg(test)]
mod state_precedence_tests {
    use super::*;
    #[test]
    fn current_operator_disable_wins_over_saved_available() {
        let config: KeyConfig = serde_yaml::from_str("value: dummy\ndisabled: true\n").unwrap();
        let pool = KeyPool::new("test", vec![config], RoutingConfig::default());
        let mut saved = pool.snapshot();
        saved[0].status = KeyStatus::Available;
        saved[0].availability_reason = None;
        saved[0].rpm_limit = Some(20);
        saved[0].rpm_limit_source = Some("config".into());
        pool.restore_states(&saved);
        let restored = pool.snapshot();
        assert_eq!(restored[0].status, KeyStatus::Disabled);
        assert_eq!(restored[0].availability_reason.as_deref(), Some("operator_disabled"));
        assert_eq!(restored[0].rpm_limit, None);
        assert!(pool.reserve_key_guard("dummy").is_none());
    }

    #[test]
    fn response_headers_constrain_without_overwriting_configured_token_caps() {
        let config: KeyConfig = serde_yaml::from_str("value: dummy\ntpm_limit: 100\ntpd_limit: 1000\n").unwrap();
        let pool = KeyPool::new("test", vec![config], RoutingConfig::default());
        pool.update_observed_limits("dummy", &crate::providers::traits::RateLimitInfo {
            tpm_limit: Some(20), tpd_limit: Some(200), ..Default::default()
        });
        let snapshot = pool.snapshot();
        assert_eq!(snapshot[0].tpm_limit, Some(20));
        assert_eq!(snapshot[0].tpd_limit, Some(200));
        assert_eq!(snapshot[0].tpm_limit_source.as_deref(), Some("response_headers"));
        assert_eq!(snapshot[0].quota_constraints.tpm.configured, Some(100));
        assert_eq!(snapshot[0].quota_constraints.tpd.configured, Some(1000));
        assert!(pool.reserve_key_with_tokens("dummy", 21).is_none());
        assert!(pool.reserve_key_with_tokens("dummy", 20).is_some());
    }
}

#[cfg(test)]
mod provider_aggregate_scope_tests {
    use super::*;

    fn pool() -> KeyPool {
        let pool = KeyPool::new("loopback", ["fake-a", "fake-b"].into_iter().map(|key| {
            serde_yaml::from_str(&format!("value: {key}\ntier: free\n")).unwrap()
        }).collect(), RoutingConfig {
            fail_threshold: 3,
            transient_key_cooldown_seconds: 3_600,
            provider_aggregate_cooldown_seconds: 3_600,
            ..RoutingConfig::default()
        });
        for key in pool.keys.write().iter_mut() { key.models.push("eligible".into()); }
        pool
    }

    #[test]
    fn two_cooldown_cycles_on_a_do_not_close_healthy_b() {
        let pool = pool();
        for round in 0..2 {
            for _ in 0..3 {
                pool.report_transient_failure("fake-a", 504);
            }
            assert_eq!(pool.snapshot()[0].status, KeyStatus::Cooldown);
            if round == 0 {
                // Expire A's local cooldown without sleeping. The same real
                // reservation path used by the router performs its recovery.
                pool.keys.write()[0].cooldown_until = Some(0);
                drop(pool.reserve_key_guard("fake-a").expect("A's cooldown ended"));
                assert_eq!(pool.snapshot()[0].status, KeyStatus::Available);
            }
        }
        let keys = pool.snapshot();
        assert_eq!(keys[1].status, KeyStatus::Available);
        assert_eq!(keys[1].total_fail_count, 0);
        assert_eq!(pool.provider_fail_count.load(Ordering::Relaxed), 6);
        assert_eq!(pool.provider_cooldown_until.load(Ordering::Relaxed), 0);
        assert_eq!(pool.reserve_key_with_provenance("fake-a", 0, Some("eligible")).err(),
            Some(AdmissionDenial::KeyCooldown));
        let lease = pool.reserve_key_with_provenance("fake-b", 0, Some("eligible"))
            .expect("the innocent released free key is admitted");
        pool.report_reserved_success("fake-b", Some(1), Some(1));
        drop(lease);
        assert_eq!(pool.snapshot()[1].success_count, 1);
    }

    #[test]
    fn independently_cooling_a_and_b_still_allow_aggregate_protection() {
        let pool = pool();
        for key in ["fake-a", "fake-b"] {
            for _ in 0..3 {
                pool.report_transient_failure(key, 504);
            }
        }
        assert!(pool.snapshot().iter().all(|k| k.status == KeyStatus::Cooldown));
        assert!(pool.provider_cooldown_until.load(Ordering::Relaxed)
            > chrono::Utc::now().timestamp() as u64);
        assert_eq!(pool.reserve_key_with_provenance("fake-b", 0, Some("eligible")).err(),
            Some(AdmissionDenial::ProviderCooldown));
    }

    fn add_fresh_c(pool: &KeyPool) {
        pool.update_keys(["fake-a", "fake-b", "fake-c"].into_iter().map(|key|
            serde_yaml::from_str(&format!("value: {key}\ntier: free\n")).unwrap()
        ).collect());
        for key in pool.keys.write().iter_mut() {
            if key.key == "fake-c" { key.models.push("eligible".into()); }
        }
    }

    fn cool_all_transient(pool: &KeyPool) -> u64 {
        for key in ["fake-a", "fake-b"] {
            for _ in 0..3 { pool.report_transient_failure(key, 504); }
        }
        let deadline = pool.provider_cooldown_until.load(Ordering::Relaxed);
        assert!(deadline > chrono::Utc::now().timestamp() as u64);
        deadline
    }

    #[test]
    fn fresh_validated_key_releases_only_its_old_local_aggregate() {
        let pool = pool();
        let deadline = cool_all_transient(&pool);
        add_fresh_c(&pool);
        assert_eq!(pool.reserve_key_with_provenance("fake-c", 0, Some("eligible")).err(),
            Some(AdmissionDenial::ProviderCooldown));
        // No early release on a reload or an ordinary success bookkeeping call.
        let proof = pool.begin_aggregate_recovery_validation("fake-c").unwrap();
        pool.report_success("fake-c", None, None);
        assert_eq!(pool.provider_cooldown_until.load(Ordering::Relaxed), deadline);
        assert!(pool.finish_aggregate_recovery_validation("fake-c", proof));
        assert_eq!(pool.provider_cooldown_until.load(Ordering::Relaxed), 0);
        assert_eq!(pool.provider_fail_count.load(Ordering::Relaxed), 0);
        for key in ["fake-a", "fake-b"] {
            assert_eq!(pool.reserve_key_with_provenance(key, 0, Some("eligible")).err(),
                Some(AdmissionDenial::KeyCooldown));
        }
        assert!(pool.reserve_key_with_provenance("fake-c", 0, Some("eligible")).is_ok());
    }

    #[test]
    fn expired_local_timer_needs_fresh_validation_before_early_release() {
        let pool = pool();
        let deadline = cool_all_transient(&pool);
        pool.keys.write()[0].cooldown_until = Some(0);
        assert_eq!(pool.reserve_key_with_provenance("fake-a", 0, Some("eligible")).err(),
            Some(AdmissionDenial::ProviderCooldown));
        assert_eq!(pool.provider_cooldown_until.load(Ordering::Relaxed), deadline);
        let proof = pool.begin_aggregate_recovery_validation("fake-a").unwrap();
        pool.report_success("fake-a", None, None);
        assert!(pool.finish_aggregate_recovery_validation("fake-a", proof));
        assert!(pool.reserve_key_with_provenance("fake-a", 0, Some("eligible")).is_ok());
        assert_eq!(pool.reserve_key_with_provenance("fake-b", 0, Some("eligible")).err(),
            Some(AdmissionDenial::KeyCooldown));
    }

    #[test]
    fn validation_older_than_later_key_limit_or_new_aggregate_cannot_release() {
        let pool = pool();
        let deadline = cool_all_transient(&pool);
        add_fresh_c(&pool);
        let proof = pool.begin_aggregate_recovery_validation("fake-c").unwrap();
        pool.report_failure_with_retry_after("fake-c", 429, Some(600));
        let limit_until = pool.keys.read().iter().find(|k| k.key == "fake-c").unwrap().cooldown_until;
        pool.report_success("fake-c", None, None);
        assert!(!pool.finish_aggregate_recovery_validation("fake-c", proof));
        assert_eq!(pool.provider_cooldown_until.load(Ordering::Relaxed), deadline);
        let keys = pool.keys.read();
        let c = keys.iter().find(|k| k.key == "fake-c").unwrap();
        assert_eq!(c.status, KeyStatus::RateLimited);
        assert_eq!(c.cooldown_until, limit_until);
        drop(keys);
        // A fresh pool proves a newer multi-Key aggregate may be created in
        // the very same epoch second, so using deadline alone is insufficient.
        let renewed = self::pool();
        cool_all_transient(&renewed);
        add_fresh_c(&renewed);
        let stale = renewed.begin_aggregate_recovery_validation("fake-c").unwrap();
        for _ in 0..3 { renewed.report_transient_failure("fake-c", 504); }
        let current = renewed.transient_aggregate_generation.lock().clone().unwrap();
        assert!(!std::sync::Arc::ptr_eq(&current, &stale.generation));
        renewed.report_success("fake-c", None, None);
        assert!(!renewed.finish_aggregate_recovery_validation("fake-c", stale));
        assert!(renewed.provider_cooldown_until.load(Ordering::Relaxed) > chrono::Utc::now().timestamp() as u64);
    }

    #[test]
    fn replaced_key_cannot_consume_previous_validation_evidence() {
        let pool = pool();
        let deadline = cool_all_transient(&pool);
        add_fresh_c(&pool);
        let proof = pool.begin_aggregate_recovery_validation("fake-c").unwrap();
        assert!(pool.remove_key("fake-c"));
        add_fresh_c(&pool);
        pool.report_success("fake-c", None, None);
        assert!(!pool.finish_aggregate_recovery_validation("fake-c", proof));
        assert_eq!(pool.provider_cooldown_until.load(Ordering::Relaxed), deadline);
    }

    #[test]
    fn quality_and_single_key_aggregates_have_no_early_validation_generation() {
        let mut quality = pool();
        quality.routing.fail_threshold = 1;
        quality.routing.quality_threshold = 1;
        for key in ["fake-a", "fake-b"] { quality.report_quality_failure(key, "synthetic"); }
        assert!(quality.provider_cooldown_until.load(Ordering::Relaxed) > chrono::Utc::now().timestamp() as u64);
        add_fresh_c(&quality);
        assert!(quality.begin_aggregate_recovery_validation("fake-c").is_none());

        let single = pool();
        single.remove_key("fake-b");
        for _ in 0..3 { single.report_transient_failure("fake-a", 504); }
        assert!(single.provider_cooldown_until.load(Ordering::Relaxed) > chrono::Utc::now().timestamp() as u64);
        add_fresh_c(&single);
        assert!(single.begin_aggregate_recovery_validation("fake-c").is_none());
    }

    #[test]
    fn independent_shared_capacity_breaker_remains_open_after_local_recovery() {
        use crate::circuit_breaker::{CircuitBreaker, CircuitState};
        use crate::error_classifier::ErrorKind;
        let shared = CircuitBreaker::new("loopback::eligible", Default::default());
        shared.record_failure_with_retry_after(ErrorKind::UpstreamSharedRateLimit, Some(90));
        assert_eq!(shared.peek(), (false, CircuitState::Open));
        let pool = pool();
        cool_all_transient(&pool);
        add_fresh_c(&pool);
        let proof = pool.begin_aggregate_recovery_validation("fake-c").unwrap();
        pool.report_success("fake-c", None, None);
        assert!(pool.finish_aggregate_recovery_validation("fake-c", proof));
        // The router still consults its provider+model breaker separately.
        assert_eq!(shared.peek(), (false, CircuitState::Open));
        assert!(shared.cooldown_remaining_secs() > 0);
    }

    #[test]
    fn sole_active_key_keeps_existing_aggregate_policy() {
        let mut pool = pool();
        pool.keys.write().retain(|key| key.key == "fake-a");
        pool.routing.quality_threshold = 5;
        for _ in 0..3 {
            pool.report_quality_failure("fake-a", "synthetic");
        }
        // On a single key the configured aggregate threshold can be reached
        // before the separate quality threshold. Preserve that behavior.
        assert_eq!(pool.snapshot()[0].status, KeyStatus::Available);
        assert_eq!(pool.reserve_key_with_provenance("fake-a", 0, Some("eligible")).err(),
            Some(AdmissionDenial::ProviderCooldown));
    }

    #[test]
    fn late_error_from_a_removed_key_is_not_provider_evidence() {
        let pool = pool();
        pool.keys.write().retain(|key| key.key != "fake-a");
        for _ in 0..3 {
            pool.report_transient_failure("fake-a", 504);
            pool.report_quality_failure("fake-a", "synthetic");
            pool.force_transient_cooldown("fake-a", 504, "synthetic");
        }
        assert_eq!(pool.provider_fail_count.load(Ordering::Relaxed), 0);
        assert_eq!(pool.provider_cooldown_until.load(Ordering::Relaxed), 0);
        assert!(pool.reserve_key_guard("fake-b").is_some());
    }
}

#[cfg(test)]
mod late_outcome_tests {
    use super::*;

    #[test]
    fn late_errors_do_not_reactivate_disabled_key() {
        let pool = KeyPool::new("test", vec![KeyConfig::from("dummy")], RoutingConfig::default());
        pool.report_failure("dummy", 401);
        pool.report_failure_with_retry_after("dummy", 429, Some(10));
        pool.force_transient_cooldown("dummy", 504, "late_stream_error");
        pool.report_quota_exhausted("dummy", 429, Some(60));
        pool.report_quality_failure("dummy", "late_quality");
        let key = &pool.snapshot()[0];
        assert_eq!(key.status, KeyStatus::Disabled);
        assert_eq!(key.availability_reason.as_deref(), Some("auth_failed"));
        assert!(pool.reserve_key_guard("dummy").is_none());
    }

    #[test]
    fn shorter_late_limit_cannot_reduce_existing_cooldown() {
        let pool = KeyPool::new("test", vec![KeyConfig::from("dummy")], RoutingConfig::default());
        pool.report_failure_with_retry_after("dummy", 429, Some(600));
        let before = pool.snapshot()[0].cooldown_until;
        pool.report_failure_with_retry_after("dummy", 429, Some(5));
        pool.force_transient_cooldown("dummy", 504, "late");
        assert_eq!(pool.snapshot()[0].cooldown_until, before);
    }

    #[test]
    fn late_success_preserves_active_provider_cooldown_and_admission_rechecks_it() {
        let pool = KeyPool::new("test", vec![KeyConfig::from("dummy")], RoutingConfig::default());
        let lease = pool.reserve_key_guard("dummy").unwrap();
        let until = chrono::Utc::now().timestamp() as u64 + 600;
        pool.provider_cooldown_until.store(until, Ordering::Relaxed);
        pool.report_reserved_success("dummy", Some(3), Some(2));
        drop(lease);
        assert_eq!(pool.provider_cooldown_until.load(Ordering::Relaxed), until);
        assert!(pool.reserve_key_with_tokens("dummy", 1).is_none());
    }
}

#[cfg(test)]
mod admission_provenance_tests {
    use super::*;
    use AdmissionDenial::*;

    fn pool() -> KeyPool {
        let mut p = KeyPool::new("loopback", vec![
            serde_yaml::from_str("value: fake-a\ntier: free\n").unwrap(),
            serde_yaml::from_str("value: fake-b\ntier: free\n").unwrap(),
        ], RoutingConfig { max_key_concurrency: 1, ..Default::default() });
        for k in p.keys.write().iter_mut() { k.models.push("eligible".into()); }
        // The existing fast-path wrapper and the typed path read the same cap.
        p.max_key_concurrency = 1;
        p
    }

    #[test]
    fn occupied_does_not_hide_quota_or_disable_ready_alternate() {
        let p = pool();
        let held = p.reserve_key_with_provenance("fake-a", 60, Some("eligible")).unwrap();
        let reserve = |tokens| p.reserve_key_with_provenance("fake-a", tokens, Some("eligible"));
        assert_eq!(reserve(20).err(), Some(OccupiedOnly));
        let spare = p.reserve_key_with_provenance("fake-b", 20, Some("eligible")).unwrap();
        assert!(p.reserve_key_with_tokens("fake-a", 1).is_none());
        assert_eq!(p.reserve_key_with_provenance("fake-a", 1, Some("unknown")).err(), Some(ExactFreeScopeMismatch));
        assert_eq!(p.reserve_key_with_provenance("not-present", 1, None).err(), Some(KeyMissing));
        p.keys.write()[0].tpm_limit = Some(100);
        assert_eq!(reserve(41).err(), Some(ProjectedTokenQuota));
        assert_eq!(reserve(40).err(), Some(OccupiedDurabilityUnverified));
        assert_eq!(p.snapshot()[0].rpd_count, 1);
        assert_eq!(p.pending_tokens_for_key_id(&key_fingerprint("fake-a")), 60);
        drop(held);
        assert!(reserve(40).is_ok());
        drop(spare);
    }

    #[test]
    fn permanently_or_temporarily_ineligible_keys_never_report_occupied_only() {
        let p = pool();
        let held = p.reserve_key_with_tokens("fake-a", 1).unwrap();
        let reserve = || p.reserve_key_with_provenance("fake-a", 1, None);
        let now = chrono::Utc::now().timestamp() as u64;
        p.keys.write()[0].operator_disabled = true;
        assert_eq!(reserve().err(), Some(KeyDisabled));
        p.keys.write()[0].operator_disabled = false;
        p.keys.write()[0].status = KeyStatus::RateLimited;
        p.keys.write()[0].cooldown_until = Some(now + 30);
        assert_eq!(reserve().err(), Some(KeyCooldown));
        p.provider_cooldown_until.store(now + 30, Ordering::Relaxed);
        assert_eq!(reserve().err(), Some(ProviderCooldown));
        p.provider_cooldown_until.store(0, Ordering::Relaxed);
        p.keys.write()[0].status = KeyStatus::Available;
        p.keys.write()[0].cooldown_until = None;
        p.keys.write()[0].quota_restore_pending = true;
        assert_eq!(reserve().err(), Some(LedgerRestorePending));
        p.keys.write()[0].quota_restore_pending = false;
        p.keys.write()[0].rpd_limit = Some(0);
        assert_eq!(reserve().err(), Some(LocalQuotaExhausted));
        assert_eq!(p.snapshot()[0].rpd_count, 1);
        drop(held);
    }

    #[test]
    fn failed_sqlite_checkpoint_is_not_capacity() {
        let d = tempfile::tempdir().unwrap();
        let file = d.path().join("test.db");
        let mut p = pool();
        p.keys.write()[0].rpd_limit = Some(10);
        p.attach_quota_journal(Some(std::sync::Arc::new(super::super::QuotaJournal::open(&file).unwrap())));
        let lock = rusqlite::Connection::open(&file).unwrap();
        lock.execute_batch("BEGIN IMMEDIATE").unwrap();
        let denied = p.reserve_key_with_provenance("fake-a", 1, None).err();
        assert_eq!(denied, Some(LedgerCheckpointFailed));
        assert_eq!(format!("{denied:?}"), "Some(LedgerCheckpointFailed)");
        assert_eq!(p.snapshot()[0].rpd_count, 0);
        assert_eq!(p.snapshot()[0].in_flight.load(Ordering::Relaxed), 0);
        lock.execute_batch("ROLLBACK").unwrap();
        assert!(p.reserve_key_with_provenance("fake-a", 1, None).is_ok());
    }
}

#[cfg(test)]
mod durable_admission_tests {
    use super::*;
    #[test]
    fn dropped_lease_settles_checkpoint_without_phantom_hold() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        let mut pool = KeyPool::new("p", vec![KeyConfig::from("dummy")], RoutingConfig::default());
        pool.attach_quota_journal(Some(std::sync::Arc::new(super::super::QuotaJournal::open(&path).unwrap())));
        let guard = pool.reserve_key_with_tokens("dummy", 50).unwrap();
        pool.report_reserved_success("dummy", Some(10), Some(3));
        drop(guard);
        let mut restarted = KeyPool::new("p", vec![KeyConfig::from("dummy")], RoutingConfig::default());
        restarted.attach_quota_journal(Some(std::sync::Arc::new(super::super::QuotaJournal::open(&path).unwrap())));
        let state = &restarted.snapshot()[0];
        assert_eq!(state.rpd_count, 1);
        assert_eq!(state.tpd_prompt_count, 10);
        assert_eq!(state.tpd_completion_count, 3);
        assert_eq!(state.recovered_tpd_hold, 0);
    }
}

#[cfg(test)]
mod dual_limit_tests {
    use super::*;
    fn config(limit: u32) -> KeyConfig {
        serde_yaml::from_str(&format!("value: dummy\ntpm_limit: {limit}\n")).unwrap()
    }

    #[test]
    fn reload_and_restart_keep_upstream_constraint_separate() {
        let pool = KeyPool::new("p", vec![config(100)], RoutingConfig::default());
        pool.update_observed_limits("dummy", &crate::providers::traits::RateLimitInfo {
            tpm_limit: Some(30), ..Default::default()
        });
        pool.update_keys(vec![config(10)]);
        assert_eq!(pool.snapshot()[0].tpm_limit, Some(10));
        pool.update_keys(vec![config(200)]);
        assert_eq!(pool.snapshot()[0].tpm_limit, Some(30));
        let saved = pool.snapshot();
        let restarted = KeyPool::new("p", vec![KeyConfig::from("dummy")], RoutingConfig::default());
        restarted.restore_states(&saved);
        assert_eq!(restarted.snapshot()[0].tpm_limit, Some(30));
        assert_eq!(restarted.snapshot()[0].quota_constraints.tpm.configured, None);
        assert!(restarted.reserve_key_with_tokens("dummy",31).is_none());
    }
}

#[cfg(test)]
#[path = "termination_repair_tests.rs"]
mod termination_repair_tests;
