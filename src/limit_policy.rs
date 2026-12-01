//! Provider limit-regime policy, read from `provider-limit-defaults.yaml`.
//!
//! That file is the system's **default parameter table**: per provider it
//! records whether limits are a fixed window (so a local request counter
//! describes the accounting), a continuously refilling token bucket (so it does
//! not), or simply undisclosed.
//!
//! Only the *semantics* are consumed here — never the recorded quota numbers.
//! That is deliberate: for an undisclosed provider a published or
//! community-observed figure is not a promise, and turning one into a local
//! limit would bench healthy keys. The gateway may only learn numbers from the
//! provider itself (its own API, or its own 429s), never from this table.
//!
//! Missing file, missing entry, or unrecognised value → [`ProviderLimitPolicy::default`],
//! which is fail-closed: a provider the table does not mention has no evidence
//! that its 429 is a per-key quota, so it is never taught a request limit from one.

use std::collections::HashMap;
use std::sync::OnceLock;

/// How a provider accounts for usage over time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitRegime {
    /// Capacity resets on a fixed boundary (e.g. the UTC day). A local counter
    /// window describes the provider's accounting.
    FixedWindow,
    /// Capacity refills continuously. A "requests per day" counter does not
    /// describe this at all.
    TokenBucket,
    /// No published numbers and no usable headers.
    Undisclosed,
    /// The service is gone.
    Retired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProviderLimitPolicy {
    pub regime: LimitRegime,
    /// Whether a local request window meaningfully models this provider.
    pub local_window_meaningful: bool,
    /// Whether an observed 429 for this provider may be turned into a local
    /// limit.
    ///
    /// Only true for providers whose caps are documented, i.e. where a 429
    /// plausibly means "this key's quota is spent". For an undisclosed provider
    /// the 429 may reflect a per-model, per-account or burst cap that is not a
    /// per-key quota, so pinning a limit from it would permanently mis-bench
    /// the key.
    pub infer_limit_from_429: bool,
    /// UTC time of day when the provider's quota resets (e.g. "00:00").
    /// None if unknown or not a fixed window.
    pub reset_boundary_utc: Option<ResetBoundary>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ResetBoundary {
    pub hour: u8,
    pub minute: u8,
}

impl ResetBoundary {
    /// Parse "HH:MM" (24h UTC) string.
    pub fn parse(s: &str) -> Option<Self> {
        let parts: Vec<&str> = s.split(':').collect();
        if parts.len() != 2 {
            return None;
        }
        let hour = parts[0].parse::<u8>().ok()?;
        let minute = parts[1].parse::<u8>().ok()?;
        if hour > 23 || minute > 59 {
            return None;
        }
        Some(Self { hour, minute })
    }

    /// Seconds until the next reset boundary from `now_secs` (UTC epoch).
    pub fn seconds_until_next(&self, now_secs: u64) -> u64 {
        // Convert now to UTC time of day
        let secs_in_day = now_secs % 86400;
        let boundary_secs = (self.hour as u64) * 3600 + (self.minute as u64) * 60;
        if secs_in_day < boundary_secs {
            boundary_secs - secs_in_day
        } else {
            86400 - secs_in_day + boundary_secs
        }
    }
}

impl Default for ProviderLimitPolicy {
    fn default() -> Self {
        // 未列入表的 provider 一律按「未知」处理，fail-closed。
        //
        // 2026-10-29 之前这里给的是 `infer_limit_from_429: true`，理由是「不改变
        // 引入本模块之前的行为」。后果是：modelscope 不在表里，第一次 429（没有
        // Retry-After）就被当成日限额，`rpd_limit` 被钉成 19，15 把 key 当天全部
        // 报废。表里没有这个 provider，就没有「它的 429 是 per-key 配额」的证据，
        // 拿它当本地限额等于用一个观测值封死健康 key。
        //
        // 与 `derive("", "")` 保持一致：两条「未知 provider」的路径必须是同一个结论。
        Self {
            regime: LimitRegime::Undisclosed,
            local_window_meaningful: false,
            infer_limit_from_429: false,
            reset_boundary_utc: None,
        }
    }
}

/// Derive a policy from the table's own vocabulary.
///
/// Kept pure so the mapping is directly testable without touching the file.
pub fn derive(regime: &str, status: &str, reset_boundary_utc: Option<&str>) -> ProviderLimitPolicy {
    let regime = match regime.trim().to_ascii_lowercase().as_str() {
        "fixed_window" => LimitRegime::FixedWindow,
        "token_bucket" => LimitRegime::TokenBucket,
        "retired" => LimitRegime::Retired,
        // Anything unknown is treated as undisclosed rather than guessed at.
        _ => LimitRegime::Undisclosed,
    };

    let documented = status.trim().eq_ignore_ascii_case("documented");

    ProviderLimitPolicy {
        regime,
        local_window_meaningful: regime == LimitRegime::FixedWindow,
        infer_limit_from_429: documented && regime != LimitRegime::Retired,
        reset_boundary_utc: reset_boundary_utc.and_then(ResetBoundary::parse),
    }
}

/// Parse the table into policies, keyed by lower-cased provider name so lookups
/// do not depend on how the config capitalises a provider.
pub fn load(path: &str) -> HashMap<String, ProviderLimitPolicy> {
    let mut policies = HashMap::new();

    let Ok(text) = std::fs::read_to_string(path) else {
        tracing::debug!(
            path,
            "No provider limit defaults file; using permissive defaults"
        );
        return policies;
    };

    let Ok(document) = serde_yaml::from_str::<serde_yaml::Value>(&text) else {
        tracing::warn!(path, "provider limit defaults file is not valid YAML");
        return policies;
    };

    let Some(providers) = document.get("providers").and_then(|v| v.as_mapping()) else {
        tracing::warn!(path, "provider limit defaults file has no providers mapping");
        return policies;
    };

    for (name, entry) in providers {
        let Some(name) = name.as_str() else { continue };
        let regime = entry.get("regime").and_then(|v| v.as_str()).unwrap_or("");
        let status = entry.get("status").and_then(|v| v.as_str()).unwrap_or("");
        let reset_boundary = entry.get("reset_boundary_utc").and_then(|v| v.as_str());
        if regime.is_empty() && status.is_empty() && reset_boundary.is_none() {
            continue;
        }
        policies.insert(name.trim().to_ascii_lowercase(), derive(regime, status, reset_boundary));
    }

    policies
}

const DEFAULTS_PATH: &str = "provider-limit-defaults.yaml";
static POLICIES: OnceLock<HashMap<String, ProviderLimitPolicy>> = OnceLock::new();

/// Policy for a provider, loaded once per process.
pub fn policy_for(provider: &str) -> ProviderLimitPolicy {
    POLICIES
        .get_or_init(|| load(DEFAULTS_PATH))
        .get(&provider.trim().to_ascii_lowercase())
        .copied()
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn documented_fixed_window_keeps_local_window_and_may_infer() {
        let policy = derive("fixed_window", "documented", Some("00:00"));
        assert_eq!(policy.regime, LimitRegime::FixedWindow);
        assert!(policy.local_window_meaningful);
        assert!(policy.infer_limit_from_429);
        assert!(policy.reset_boundary_utc.is_some());
    }

    #[test]
    fn undisclosed_provider_must_not_infer_a_limit_from_a_429() {
        let policy = derive("undisclosed", "undisclosed", None);
        assert_eq!(policy.regime, LimitRegime::Undisclosed);
        assert!(
            !policy.infer_limit_from_429,
            "an undisclosed provider's 429 is not a per-key quota, so it must not pin a local limit"
        );
        assert!(!policy.local_window_meaningful);
        assert!(policy.reset_boundary_utc.is_none());
    }

    #[test]
    fn token_bucket_has_no_meaningful_local_window() {
        let policy = derive("token_bucket", "documented", None);
        assert_eq!(policy.regime, LimitRegime::TokenBucket);
        assert!(
            !policy.local_window_meaningful,
            "capacity that refills continuously is not a fixed window"
        );
        assert!(
            policy.infer_limit_from_429,
            "a documented provider may still teach the gateway a limit"
        );
        assert!(policy.reset_boundary_utc.is_none()); // token bucket has no reset boundary
    }

    #[test]
    fn retired_service_can_never_be_retried_usefully() {
        let policy = derive("retired", "retired", None);
        assert_eq!(policy.regime, LimitRegime::Retired);
        assert!(!policy.infer_limit_from_429);
        assert!(policy.reset_boundary_utc.is_none());
    }

    #[test]
    fn unknown_regime_is_treated_as_undisclosed_not_as_a_window() {
        let policy = derive("", "", None);
        assert_eq!(policy.regime, LimitRegime::Undisclosed);
        assert!(!policy.infer_limit_from_429);
        assert!(policy.reset_boundary_utc.is_none());
    }

    #[test]
    fn missing_file_yields_no_policies_so_defaults_apply() {
        let policies = load("this-file-does-not-exist-9f2c.yaml");
        assert!(policies.is_empty());
        assert_eq!(
            ProviderLimitPolicy::default(),
            ProviderLimitPolicy {
                regime: LimitRegime::Undisclosed,
                local_window_meaningful: false,
                infer_limit_from_429: false,
                reset_boundary_utc: None,
            }
        );
    }

    #[test]
    fn unlisted_provider_is_fail_closed() {
        // 回归用例：modelscope 曾不在表里，一次 429 就被钉成日限额（rpd_limit=19），
        // 15 把 key 当天全部报废。表里没有的 provider 绝不能从 429 推断限额。
        // 变异方向：把 `default()` 的 `infer_limit_from_429` 改回 true，本用例变红。
        let policy = policy_for("definitely-not-a-provider-xyz");
        assert_eq!(policy.regime, LimitRegime::Undisclosed);
        assert!(
            !policy.infer_limit_from_429,
            "an unlisted provider's 429 must not be turned into a local daily limit"
        );
        assert!(
            !policy.local_window_meaningful,
            "an unlisted provider has no known window, so no request window may be installed"
        );
        assert!(policy.reset_boundary_utc.is_none());
    }

    #[test]
    fn table_is_read_and_provider_names_match_case_insensitively() {
        let path = std::env::temp_dir().join("hermes-limit-defaults-test.yaml");
        std::fs::write(
            &path,
            "providers:\n  nvidia:\n    regime: undisclosed\n    status: undisclosed\n  openrouter:\n    regime: fixed_window\n    status: documented\n    reset_boundary_utc: \"00:00\"\n",
        )
        .expect("write temp table");

        let policies = load(path.to_str().unwrap());
        assert_eq!(policies.len(), 2);

        let nvidia = policies.get("nvidia").copied().unwrap();
        assert!(!nvidia.infer_limit_from_429);

        let openrouter = policies.get("openrouter").copied().unwrap();
        assert!(openrouter.infer_limit_from_429);
        assert!(openrouter.local_window_meaningful);
        assert!(openrouter.reset_boundary_utc.is_some());

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn reset_boundary_calculates_seconds_until_next() {
        let rb = ResetBoundary::parse("00:00").unwrap();
        // At 23:00 UTC (82800 secs), next reset in 1h = 3600s
        assert_eq!(rb.seconds_until_next(82800), 3600);
        // At 01:00 UTC (3600 secs), next reset in 23h = 82800s
        assert_eq!(rb.seconds_until_next(3600), 82800);
        // At exactly 00:00 UTC (0 secs), next reset in 24h = 86400s
        assert_eq!(rb.seconds_until_next(0), 86400);

        let rb12 = ResetBoundary::parse("12:30").unwrap();
        // At 10:00 UTC (36000 secs), next reset at 12:30 = 2.5h = 9000s
        assert_eq!(rb12.seconds_until_next(36000), 9000);
        // At 14:00 UTC (50400 secs), next reset tomorrow 12:30 = 22.5h = 81000s
        assert_eq!(rb12.seconds_until_next(50400), 81000);
    }
}
