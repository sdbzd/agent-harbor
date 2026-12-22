//! keyhub 基础类型：冷却常量、脱敏/指纹、候选结构、并发闸（2026-11-23 拆分）
use crate::config::KeyTier;
/// - Key recovery after cooldown expiry




/// Escalating cooldown durations for 429 rate-limit hits **without** an
/// upstream-provided recovery time.
/// R48（用户裁定 2026-11-16，两轮收紧）：429 是上游明确发出的「本 key 当前
/// 不可用」信号，不存在 30s 内恢复的合理场景——旧链 [30,120,600,1200] 的
/// 短档只会制造「到期→重试→再 429」的无效探测循环（11-14 实测 er-n/f_MQ
/// 两把 key 单日 11+ 次 429，全部落在短档重试上）。长档起步：首犯 600s，
/// 再犯 1200s，三犯起 1h 封顶。fail_count 保留 → 持续限流的 key 自动走到
/// 1h 档，减少无效尝试。
///
/// ⚠️ 优先级（用户裁定「429 响应里有恢复时间就直接按恢复时间」）：
/// **上游给的恢复时间是权威值，压倒本表** —— report_failure_with_retry_after
/// 的 429 分支里 `retry_after_seconds.unwrap_or(COOLDOWN_ESCALATION_S[tier])`，
/// 即：Retry-After 头/响应体里有时间 → 照单执行；没有 → 才用本表。
/// 本表只在「上游没说多久恢复」时兜底，不再承担「猜恢复时间」的职责。
pub(super) const COOLDOWN_ESCALATION_S: &[u64] = &[600, 1200, 3600, 3600];
/// A quota-exhausted key (out of credits / insufficient balance) cannot serve
/// anything until the account's window resets. A short 30s escalation would
/// only send the next request straight back to the same dead key, so the key
/// is benched for a full day instead.
pub const QUOTA_EXHAUSTED_COOLDOWN_S: u64 = 86400;
/// Default key-wide recovery window for strong real-model availability failures.
/// Cap at 1h — 24h wastes an entire daily quota window.
pub const REAL_MODEL_RECOVERY_COOLDOWN_S: u64 = 3600;

/// Mask an API key for logging purposes.
pub fn mask_key(key: &str) -> String {
    if key.len() <= 8 {
        return "****".into();
    }
    // Char-safe: byte slicing panics on multi-byte characters
    // (e.g. the '…' ellipsis inside redacted placeholders).
    let chars: Vec<char> = key.chars().collect();
    if chars.len() <= 8 {
        return "****".into();
    }
    format!(
        "{}...{}",
        chars[..4].iter().collect::<String>(),
        chars[chars.len() - 4..].iter().collect::<String>()
    )
}

/// Why an authoritative local reservation did not occur. This carries no
/// credentials and does not imply upstream health or a retry deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AdmissionDenial {
    ProviderMissing,
    ProviderCooldown,
    KeyMissing,
    ExactFreeScopeMismatch,
    KeyDisabled,
    KeyCooldown,
    KeyUnavailable,
    LocalQuotaExhausted,
    ProjectedTokenQuota,
    TokenReservationOverflow,
    LedgerRestorePending,
    LedgerCheckpointFailed,
    /// Additional quota and durability checks were not run by the legacy
    /// hot path. This is intentionally not evidence for waiting.
    OccupiedUnchecked,
    /// An otherwise eligible uncapped key has no free local slot.
    OccupiedOnly,
    /// A capped key's durable checkpoint cannot be proven while occupied.
    OccupiedDurabilityUnverified,
}

/// Candidate metadata used by the router to compare keys across providers
/// without exposing raw key state or credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FreeKeyCandidate {
    pub key: String,
    pub usage_sort_key: (u32, u32, u32, u32, u32, u32),
    pub fail_count: u32,
    pub total_fail_count: u64,
}

/// Internal routing candidate metadata. This intentionally carries the raw key
/// so the router can reserve and call upstream providers; never expose it via
/// admin/API responses or logs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RouteKeyCandidate {
    pub key: String,
    pub tier: KeyTier,
    pub models: Vec<String>,
    pub success_count: u64,
    pub total_fail_count: u64,
    pub last_error_status: Option<u16>,
    pub quota_headroom: Option<u32>,
    pub quota_capacity: u32,
    pub quota: QuotaSnapshot,
    /// Least-used-first ordering key. The adaptive router has no other
    /// tiebreaker between two keys of the same provider, so without it every
    /// request for a model pins the first configured key and the rest of the
    /// pool sits idle.
    pub usage_sort_key: (u32, u32, u32, u32, u32, u32),
}

/// Local quota evidence only: None is unknown, never unlimited upstream capacity.
/// Windows are independent constraints, and pending/uncertain tokens are included.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct QuotaSnapshot {
    pub remaining_rpm: Option<u64>,
    pub remaining_rpd: Option<u64>,
    pub remaining_tpm: Option<u64>,
    pub remaining_tpd: Option<u64>,
    pub daily_reset_in_secs: Option<u64>,
}

impl QuotaSnapshot {
    pub fn request_slots(self, estimated_tokens: u64) -> Option<u64> {
        let tokens = estimated_tokens.max(1);
        [self.remaining_rpm, self.remaining_rpd,
            self.remaining_tpm.map(|n| n / tokens),
            self.remaining_tpd.map(|n| n / tokens)]
            .into_iter().flatten().min()
    }
    pub(crate) fn value_points(self, estimated_tokens: u64) -> i32 {
        let slots = self.request_slots(estimated_tokens);
        let capacity = match slots {
            Some(0) => -3, Some(1) => 0, Some(2..=9) => 1,
            Some(10..=49) => 2, Some(_) => 3, None => 0,
        };
        // Only confirmed matching fixed-window evidence can justify a small
        // expiry preference. No artificial traffic or override of admission.
        let daily_slots = [self.remaining_rpd,
            self.remaining_tpd.map(|n| n / estimated_tokens.max(1))]
            .into_iter().flatten().min();
        let expiry = if self.daily_reset_in_secs.is_some_and(|s| s <= 900)
            && daily_slots.is_some_and(|n| n >= 2)
            && slots.is_some_and(|n| n >= 2) { 2 } else { 0 };
        capacity + expiry
    }
}

#[cfg(test)]
mod quota_value_tests {
    use super::*;
    #[test]
    fn windows_are_converted_to_request_slots_not_added() {
        let q = QuotaSnapshot { remaining_rpm: Some(20), remaining_rpd: Some(100),
            remaining_tpm: Some(2500), remaining_tpd: Some(8000), daily_reset_in_secs: None };
        assert_eq!(q.request_slots(1000), Some(2));
        assert_eq!(q.request_slots(3000), Some(0));
        assert_eq!(QuotaSnapshot::default().request_slots(1000), None);
    }
    #[test]
    fn expiring_capacity_is_only_a_bounded_preference() {
        let mut q = QuotaSnapshot { remaining_rpm: Some(10), remaining_rpd: Some(100),
            ..Default::default() };
        let normal = q.value_points(1000);
        q.daily_reset_in_secs = Some(60);
        assert_eq!(q.value_points(1000), normal + 2);
        q.remaining_tpm = Some(999);
        assert_eq!(q.value_points(1000), -3);
        assert_eq!(QuotaSnapshot::default().value_points(1000), 0);
    }
}

/// FNV-1a with the 64-bit offset basis and prime from the FNV specification.
///
/// Fixed constants on purpose: the value must not depend on the toolchain, the
/// platform, or the process, so credential IDs stay the same across upgrades.
fn stable_hash(bytes: &[u8]) -> u64 {
    const OFFSET_BASIS: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x00000100000001b3;
    let mut hash = OFFSET_BASIS;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

/// Create a stable, non-credential identifier for persisted key metadata.
///
/// Deliberately **not** `std::collections::hash_map::DefaultHasher`: the
/// standard library makes no stability promise for it across releases or
/// platforms, so an ID derived from it can silently change after a toolchain
/// upgrade. That would invalidate persisted circuit-breaker names and any
/// bookmarked admin link while looking like a fresh set of credentials.
/// FNV-1a is a fixed, published algorithm, so the same input always yields the
/// same identifier. It is an identifier only — never treat it as a MAC or as
/// proof of possession.
pub fn key_fingerprint(key: &str) -> String {
    format!("key-{:016x}", stable_hash(key.as_bytes()))
}

/// A key reservation and its settlement on every exit path.
pub struct InFlightGuard {
    pub(super) settle: Option<Box<dyn FnOnce(bool) + Send + Sync>>,
    uncertain: bool,
}

impl InFlightGuard {
    pub(super) fn new(settle: impl FnOnce(bool) + Send + Sync + 'static) -> Self {
        Self { settle: Some(Box::new(settle)), uncertain: false }
    }

    pub(crate) fn mark_dispatched(&mut self) {
        self.uncertain = true;
    }

    pub(crate) fn mark_accounted(&mut self) {
        self.uncertain = false;
    }

    pub(crate) fn mark_if_rejected(&mut self, error: &crate::error::GatewayError) {
        use crate::error::GatewayError;
        if matches!(error, GatewayError::InvalidRequest(_) | GatewayError::PaidModel(_)
            | GatewayError::FreeModelUnconfirmed(_) | GatewayError::ModelNotAllowed(_))
            || matches!(error, GatewayError::HttpError { status, .. }
                if (400..500).contains(status) && *status != 408)
        {
            self.mark_accounted();
        }
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if let Some(settle) = self.settle.take() {
            settle(self.uncertain);
        }
    }
}
