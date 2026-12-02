/// KeyHub: Manages API keys per provider with automatic rotation and status tracking.
///
/// Each provider can have multiple keys. KeyHub handles:
/// - Key rotation (round-robin, random, least-failed)
/// - Automatic status transitions (cooldown, rate-limited, disabled)



#[cfg(test)]
use crate::config::{RoutingConfig, RoutingStrategy};
#[allow(unused_imports)] // 仅 tests 消费（lib 目标视角 unused）
use crate::models::KeyStatus;
#[allow(unused_imports)] // 仅 tests 消费（lib 目标视角 unused）
use selection::{can_observed_limit_update, tighten_observed_limit};

mod hub;
mod pool;
mod selection;
mod types;
mod journal;
pub use journal::QuotaJournal;
pub(crate) use journal::QUOTA_SCHEMA;

pub use hub::KeyHub;
pub use pool::KeyPool;
pub use types::{FreeKeyCandidate, InFlightGuard, QUOTA_EXHAUSTED_COOLDOWN_S,
    REAL_MODEL_RECOVERY_COOLDOWN_S, RouteKeyCandidate, key_fingerprint, mask_key};


#[cfg(test)]
mod tests {
    use super::*;

#[cfg(test)] // 仅 tests 消费
        fn test_routing() -> RoutingConfig {
        RoutingConfig {
            strategy: RoutingStrategy::LeastFailed,
            fail_threshold: 3,
            cooldown_seconds: 60,
            auto_discover: true,
            ..Default::default()
        }
    }

    #[test]
    fn test_key_pool_basic() {
        let pool = KeyPool::new(
            "test",
            vec!["key1".into(), "key2".into(), "key3".into()],
            test_routing(),
        );
        assert_eq!(pool.total_count(), 3);
        assert_eq!(pool.available_count(), 3);
    }

    #[test]
    fn kernel_unknown_quota_is_not_reported_as_known_full_capacity() {
        let hub = KeyHub::new(test_routing());
        hub.register_provider("test", vec![
            crate::config::KeyConfig::Detailed {
                value: "unknown-key".to_string(),
                tier: crate::config::KeyTier::Free,
                account_id: None,
                rpm_limit: None,
                rpd_limit: None,
                tpm_limit: None,
                tpd_limit: None,
                daily_reset_utc_offset_secs: None,
                disabled: false,
            },
            key_with_daily_limit("known-key", 100),
        ]);
        let infos = hub.routing_candidate_infos(true);
        let unknown = infos[0].1.iter().find(|c| c.key == "unknown-key").unwrap();
        let known = infos[0].1.iter().find(|c| c.key == "known-key").unwrap();
        assert!(!unknown.quota_has_known_limit);
        assert_eq!(unknown.quota_headroom, 50);
        assert!(known.quota_has_known_limit);
        assert_eq!(known.quota_headroom, 100);
    }

    #[test]
    fn routing_candidate_infos_ordered_puts_the_used_key_last() {
        // Regression: the adaptive router used `routing_candidate_infos`, which
        // returns config order. Every request for a model therefore pinned the
        // first configured key — measured on a 4-key NVIDIA pool where key 1
        // served every request while the other three keys sat idle.
        let hub = KeyHub::new(RoutingConfig {
            strategy: RoutingStrategy::LeastRate,
            ..Default::default()
        });
        hub.register_provider(
            "nvidia",
            vec![
                key_with_daily_limit("key-a", 3),
                key_with_daily_limit("key-b", 100),
                key_with_daily_limit("key-c", 100),
            ],
        );

        let config_order = hub.routing_candidate_infos(true);
        assert_eq!(
            config_order[0].1[0].key, "key-a",
            "precondition: config order is unchanged"
        );

        // Two requests on key-a leave it selectable but more used than the
        // siblings, so the ordered view must move it behind them.
        for _ in 0..2 {
            assert!(hub.reserve_key("nvidia", "key-a"));
            hub.report_reserved_success("nvidia", "key-a", None, None);
        }

        let ordered = hub.routing_candidate_infos_ordered(true);
        let keys: Vec<&str> = ordered[0].1.iter().map(|c| c.key.as_str()).collect();
        assert_eq!(keys.len(), 3);
        assert_ne!(keys[0], "key-a", "used key must not stay first: {keys:?}");
        assert_eq!(keys[2], "key-a", "exhausted key must sort last: {keys:?}");
    }

    #[test]
    fn routing_candidate_infos_ordered_rotates_each_pool_independently() {
        // 两个池、各 2 把 key。共享计数器时，一次调用推进「池数」步，
        // 两个池的偏移都被锁死，每个池永远只有第一把 key 排在前面；
        // 池级计数器必须让两个池各自轮转。
        let hub = KeyHub::new(RoutingConfig {
            strategy: RoutingStrategy::RoundRobin,
            ..Default::default()
        });
        for pool in ["pool-a", "pool-b"] {
            hub.register_provider(
                pool,
                vec![
                    key_with_daily_limit(&format!("{pool}-0"), 100),
                    key_with_daily_limit(&format!("{pool}-1"), 100),
                ],
            );
        }

        let mut leads: std::collections::BTreeMap<String, std::collections::BTreeSet<String>> =
            Default::default();
        for _ in 0..4 {
            let infos = hub.routing_candidate_infos_ordered(true);
            for (pool, keys) in &infos {
                leads
                    .entry(pool.clone())
                    .or_default()
                    .insert(keys[0].key.clone());
            }
        }
        for pool in ["pool-a", "pool-b"] {
            let distinct = &leads[pool];
            assert_eq!(
                distinct.len(),
                2,
                "{pool} 必须轮转 2 把 key，实际只用到 {distinct:?}"
            );
        }
    }

    #[test]
    fn routing_candidate_infos_ordered_scored_sorts_pool_by_usage() {
        // F4b（11-14 复盘 P3 补漏）：Scored 只定渠道起点，池内排序此前是
        // 空分支——候选顺序退回 config 顺序，config 第一把 key 独占流量
        // （实测 24h：be333 1062 次 vs 其余 6/13/23 次）。回归锁定：
        // Scored 下 used key 必须排到兄弟 key 之后。
        let hub = KeyHub::new(RoutingConfig {
            strategy: RoutingStrategy::Scored,
            ..Default::default()
        });
        hub.register_provider(
            "nvidia",
            vec![
                key_with_daily_limit("key-a", 100),
                key_with_daily_limit("key-b", 100),
            ],
        );
        // key-a 先被使用：Scored 排序后它必须让位。
        assert!(hub.reserve_key("nvidia", "key-a"));
        hub.report_reserved_success("nvidia", "key-a", None, None);

        let ordered = hub.routing_candidate_infos_ordered(true);
        let keys: Vec<&str> = ordered[0].1.iter().map(|c| c.key.as_str()).collect();
        assert_eq!(keys[0], "key-b", "used key must yield under Scored: {keys:?}");
        assert_eq!(keys[1], "key-a");
    }

    #[test]
    fn free_candidates_scored_sorts_pool_by_usage() {
        // F4b：/v1 路径的 free_candidates 同样修 Scored 空分支。
        let hub = KeyHub::new(RoutingConfig {
            strategy: RoutingStrategy::Scored,
            ..Default::default()
        });
        hub.register_provider(
            "nvidia",
            vec![
                key_with_daily_limit("key-a", 100),
                key_with_daily_limit("key-b", 100),
            ],
        );
        for key in hub.provider_keys("nvidia") {
            hub.update_models("nvidia", &key, vec!["glm-5.3".to_string()]);
        }
        assert!(hub.reserve_key("nvidia", "key-a"));
        hub.report_reserved_success("nvidia", "key-a", None, None);

        let ordered = hub.free_candidates("nvidia", "glm-5.3", None);
        assert_eq!(
            ordered.first().map(String::as_str),
            Some("key-b"),
            "free_candidates must sort by usage under Scored: {ordered:?}"
        );
    }

    #[test]
    fn mask_key_handles_multibyte_chars_without_panicking() {
        // Regression: byte slicing panicked on multi-byte characters
        // (e.g. the '…' ellipsis inside redacted placeholders like `ghp_…`).
        let redacted = "«redacted:ghp_…»";
        let masked = mask_key(redacted);
        assert!(!masked.is_empty());
        // Sanity: masked output never equals the raw input.
        assert_ne!(masked, redacted);

        // ASCII path unchanged.
        assert_eq!(mask_key("sk-abcdefgh12345678"), "sk-a...5678");
        // Short keys fully hidden.
        assert_eq!(mask_key("short"), "****");
    }

    #[test]
    fn key_fingerprint_is_stable_and_toolchain_independent() {
        // Pinned values. If the algorithm changes, these fail loudly instead of
        // silently re-identifying every stored credential.
        assert_eq!(key_fingerprint("credential-alpha"), "key-a5033f52d4cb8131");
        assert_eq!(key_fingerprint("credential-beta"), "key-5aea6d266c2b62a5");
        assert_eq!(key_fingerprint(""), "key-cbf29ce484222325");

        // Deterministic, and distinct inputs stay distinct.
        assert_eq!(
            key_fingerprint("credential-alpha"),
            key_fingerprint("credential-alpha")
        );
        assert_ne!(
            key_fingerprint("credential-alpha"),
            key_fingerprint("credential-beta")
        );

        // The identifier must never leak the secret it identifies.
        let id = key_fingerprint("credential-alpha");
        assert!(!id.contains("credential"));
        assert!(id.starts_with("key-"));
        assert_eq!(id.len(), "key-".len() + 16);
    }

    /// Build a key that carries an explicit daily request limit.
#[cfg(test)] // 仅 tests 消费
        fn key_with_daily_limit(value: &str, rpd: u32) -> crate::config::KeyConfig {
        crate::config::KeyConfig::Detailed {
            value: value.to_string(),
            tier: crate::config::KeyTier::Free,
            account_id: None,
            rpm_limit: None,
            rpd_limit: Some(rpd),
            tpm_limit: None,
            tpd_limit: None,
            daily_reset_utc_offset_secs: None,
            disabled: false,
        }
    }

    #[test]
    fn operator_configured_limits_are_immune_to_observed_429_tightening() {
        // The operator sets rpm/rpd limits by hand in config.yaml and expects
        // them to be authoritative, so only limits the gateway learned on its
        // own may ever be revised from a 429.
        assert!(
            !can_observed_limit_update(&Some("config".to_string())),
            "a hand-written limit must never be re-tightened by an observed 429"
        );
        assert!(
            !can_observed_limit_update(&Some("official_api".to_string())),
            "a limit synced from the provider's own API is equally authoritative"
        );
        assert!(can_observed_limit_update(&Some("runtime_429".to_string())));
        assert!(can_observed_limit_update(&None));

        // Tightening is one-way: an over-eager first observation could never be
        // walked back, which is exactly why the guard above has to hold.
        let mut limit = Some(50u32);
        tighten_observed_limit(&mut limit, 2);
        assert_eq!(limit, Some(2));
        tighten_observed_limit(&mut limit, 40);
        assert_eq!(limit, Some(2), "tightening must never raise a limit back up");
    }

    #[test]
    fn exhausting_one_key_leaves_siblings_selectable() {
        let pool = KeyPool::new(
            "p",
            vec![
                key_with_daily_limit("a", 1),
                key_with_daily_limit("b", 5),
                key_with_daily_limit("c", 5),
            ],
            test_routing(),
        );
        assert_eq!(pool.available_count(), 3);

        // Consume key "a" up to its daily limit.
        assert!(pool.reserve_key("a"), "first reservation on a must succeed");
        assert!(
            !pool.reserve_key("a"),
            "a is at its rpd limit and must no longer be reservable"
        );

        // The exhausted key drops out; rotation continues on the siblings.
        assert_eq!(pool.available_count(), 2);
        assert!(pool.reserve_key("b"), "sibling b must stay usable");
        assert!(pool.reserve_key("c"), "sibling c must stay usable");
    }

    #[test]
    fn rate_limited_key_does_not_bench_its_siblings() {
        let pool = KeyPool::new("p", vec!["a".into(), "b".into(), "c".into()], test_routing());

        // One key hits an upstream 429. That is a fact about that credential,
        // not about the provider, so it must not push the whole pool into
        // cooldown — that would strand every healthy key.
        pool.report_failure_with_retry_after("a", 429, Some(30));

        assert!(
            pool.reserve_key("b"),
            "b must remain reservable after a sibling is rate limited"
        );
        assert!(
            pool.reserve_key("c"),
            "c must remain reservable after a sibling is rate limited"
        );
        assert!(
            pool.available_count() >= 2,
            "only the rate-limited key should be out of rotation"
        );
    }

    #[test]
    fn test_acquire_key() {
        let pool = KeyPool::new("test", vec!["key1".into(), "key2".into()], test_routing());
        let key = pool.acquire_key().unwrap();
        assert!(!key.is_empty());
    }

    #[test]
    fn resolve_model_matches_exact_and_vendor_prefixed_forms() {
        let published = vec!["qwen3.8-27b".to_string(), "other/vendor-model".to_string()];

        assert_eq!(
            KeyHub::match_published_model("opencode", "qwen3.8-27b", &published).as_deref(),
            Some("qwen3.8-27b")
        );
        // A vendor-prefixed, suffixed request must still land on the bare id.
        assert_eq!(
            KeyHub::match_published_model("opencode", "qwen/qwen3.8-27b:free", &published)
                .as_deref(),
            Some("qwen3.8-27b")
        );
    }

    #[test]
    fn resolve_model_prefers_exact_over_normalized() {
        let published = vec!["vendor/glm-5.3".to_string(), "glm53".to_string()];
        assert_eq!(
            KeyHub::match_published_model("nvidia", "vendor/glm-5.3", &published).as_deref(),
            Some("vendor/glm-5.3")
        );
    }

    #[test]
    fn resolve_model_prefers_shorter_published_name() {
        let published = vec![
            "vendor/qwen3.8-27b".to_string(),
            "qwen3.8-27b".to_string(),
        ];
        assert_eq!(
            KeyHub::match_published_model("x", "qwen/qwen3.8-27b:free", &published).as_deref(),
            Some("qwen3.8-27b"),
            "the bare id is the form most providers accept"
        );
    }

    #[test]
    fn resolve_model_returns_none_when_provider_cannot_serve_it() {
        let published = vec!["totally-different-model".to_string()];
        assert!(
            KeyHub::match_published_model("nvidia", "qwen/qwen3.8-27b:free", &published).is_none(),
            "a provider that does not publish the model must be skipped, not asked blindly"
        );
    }

    #[test]
    fn concurrent_reservation_releases_slot_on_drop() {
        let pool = KeyPool::new("test", vec!["key1".into()], RoutingConfig {
            max_key_concurrency: 1,
            ..test_routing()
        });
        let guard = pool.reserve_key_guard("key1").unwrap();
        assert!(pool.reserve_key_guard("key1").is_none());
        drop(guard);
        assert!(pool.reserve_key_guard("key1").is_some());
    }

    #[test]
    fn fallback_never_bypasses_daily_limit() {
        let pool = KeyPool::new("test", vec![key_with_daily_limit("key1", 1)], test_routing());
        assert!(pool.reserve_key("key1"));
        assert!(!pool.reserve_key_relaxed("key1"));
    }

    #[test]
    fn late_success_never_restores_failed_credentials_or_quota() {
        for status in [401, 429] {
            let pool = KeyPool::new("test", vec!["key1".into()], test_routing());
            assert!(pool.reserve_key("key1"));
            pool.report_failure("key1", status);
            let before = pool.snapshot()[0].status;
            pool.report_reserved_success("key1", Some(1), Some(1));
            assert_eq!(pool.snapshot()[0].status, before);
            assert!(!pool.reserve_key_relaxed("key1"));
        }
    }

    #[test]
    fn test_report_failure_429() {
        let pool = KeyPool::new("test", vec!["key1".into()], test_routing());
        let key = "key1".to_string();
        pool.report_failure(&key, 429);
        let snapshot = pool.snapshot();
        assert_eq!(snapshot[0].status, KeyStatus::RateLimited);
        assert_eq!(pool.available_count(), 0);
    }

    #[test]
        fn test_report_quota_exhausted_locks_key_for_a_day() {
            let pool = KeyPool::new("test", vec!["key1".into()], test_routing());
            pool.report_quota_exhausted("key1", 429, None);
            assert_eq!(pool.available_count(), 0);
            let snapshot = pool.snapshot();
            assert_eq!(snapshot[0].status, KeyStatus::RateLimited);
            assert_eq!(
                snapshot[0].availability_reason.as_deref(),
                Some("quota_exhausted")
            );
            let now = chrono::Utc::now().timestamp() as u64;
            let cooldown = snapshot[0].cooldown_until.expect("cooldown must be set");
            // Without provider config, falls back to 1h (3600s) not 24h
            assert!(
                cooldown >= now + 3500,
                "an out-of-credits key must bench for ~1h fallback, got {}s",
                cooldown - now
            );
        }

        #[test]
    fn test_report_failure_401_disables_key() {
        let pool = KeyPool::new("test", vec!["key1".into()], test_routing());
        pool.report_failure("key1", 401);
        assert_eq!(pool.available_count(), 0);
        let snapshot = pool.snapshot();
        assert_eq!(snapshot[0].status, KeyStatus::Disabled);
    }

    #[test]
    fn test_consecutive_failures_cooldown() {
        let pool = KeyPool::new("test", vec!["key1".into()], test_routing());
        pool.report_failure("key1", 500);
        pool.report_failure("key1", 500);
        pool.report_failure("key1", 500); // threshold reached
        let snapshot = pool.snapshot();
        assert_eq!(snapshot[0].status, KeyStatus::Cooldown);
        assert_eq!(pool.available_count(), 0);
    }

    #[test]
    fn g1_pool_exhausted_503_carries_earliest_recovery() {
        // G1（2026-11-20）：全池冷却的终局 503 必须把「最早恢复秒数」放进
        // Retry-After 头——网关明知每个 key 的 cooldown_until，F8 却只给
        // CircuitOpen/CatalogNotReady/QualityRejected 发了头。客户端因此只能
        // 盲等（Hermes 阶梯 225s << 冷却档 600s，整条阶梯注定必败，白烧额度）。
        use axum::response::IntoResponse;
        let pool = KeyPool::new(
            "nvidia",
            vec!["k1".into(), "k2".into()],
            test_routing(),
        );
        // 两把 key 分别被 429 锁 300s / 600s——最早恢复=min=300s
        pool.report_failure_with_retry_after("k1", 429, Some(300));
        pool.report_failure_with_retry_after("k2", 429, Some(600));
        let err = pool
            .acquire_key()
            .expect_err("all keys cooling -> pool must refuse");
        let resp = err.into_response();
        assert_eq!(resp.status(), 503);
        let ra = resp
            .headers()
            .get(axum::http::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.parse::<u64>().ok());
        match ra {
            Some(secs) => assert!(
                (280..=305).contains(&secs),
                "G1: Retry-After 应≈最早恢复 300s，实得 {secs}s"
            ),
            None => panic!("G1: no_keys 终局 503 必须带 Retry-After 头（当前缺陷形态）"),
        }
    }

    #[test]
    fn test_no_available_keys() {
        let pool = KeyPool::new("test", vec![], test_routing());
        let result = pool.acquire_key();
        assert!(result.is_err());
    }

    // ── R49 消费端：429 冷却时长的三级优先级 ──────────────────────
    // 上游 Retry-After（权威）> 规则库 cooldown_seconds（渠道显式值，
    // 覆盖默认）> 本地升级链 [600,1200,3600,3600]（缺省值）。

#[cfg(test)] // 仅 tests 消费
        fn rules_store_with(seed: bool) -> std::sync::Arc<crate::provider_rules::ProviderRuleStore> {
        let path = std::env::temp_dir().join(format!(
            "keyhub-rules-test-{}-{}.db",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .subsec_nanos()
        ));
        let store = std::sync::Arc::new(
            crate::provider_rules::ProviderRuleStore::open(&path).expect("rules store"),
        );
        if seed {
            // 与线上预制行同值：amd 实测 15s 恢复
            store.set("amd_api", "cooldown_seconds", "15", "builtin").expect("seed");
            store.set("amd_api", "recovery_mode", "model_pool", "builtin").expect("seed");
        }
        store
    }

#[cfg(test)] // 仅 tests 消费
        fn cooldown_secs(pool: &KeyPool, key: &str) -> u64 {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let _ = key;
        pool.snapshot()
            .first()
            .and_then(|k| k.cooldown_until)
            .map(|until| until.saturating_sub(now))
            .expect("key should be rate limited with a cooldown")
    }

    #[test]
    fn provider_rule_cooldown_overrides_default_escalation() {
        let mut pool = KeyPool::new("amd_api", vec!["k1".into()], test_routing());
        pool.rules = Some(rules_store_with(true));
        pool.base_url = Some("https://developer.amd.com.cn/radeon/api/v1".into());

        pool.report_failure_with_retry_after("k1", 429, None);

        assert_eq!(
            cooldown_secs(&pool, "k1"),
            15,
            "规则库渠道值（15s）必须覆盖本地默认升级链（600s）"
        );
    }

    #[test]
    fn default_escalation_applies_when_rules_have_no_row() {
        let mut pool = KeyPool::new("no_rule_provider", vec!["k1".into()], test_routing());
        pool.rules = Some(rules_store_with(false));
        pool.base_url = Some("https://unknown.example/v1".into());

        pool.report_failure_with_retry_after("k1", 429, None);

        assert_eq!(
            cooldown_secs(&pool, "k1"),
            600,
            "规则库无该渠道值时走默认升级链首档 600s"
        );
    }

    #[test]
    fn upstream_retry_after_still_wins_over_rules() {
        let mut pool = KeyPool::new("amd_api", vec!["k1".into()], test_routing());
        pool.rules = Some(rules_store_with(true));
        pool.base_url = Some("https://developer.amd.com.cn/radeon/api/v1".into());

        pool.report_failure_with_retry_after("k1", 429, Some(120));

        assert_eq!(
            cooldown_secs(&pool, "k1"),
            120,
            "上游 Retry-After 是权威值，压倒规则库 cooldown_seconds"
        );
    }
}
