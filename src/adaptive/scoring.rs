use super::profile::TaskProfile;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CandidateTier {
    Free,
    Paid,
    Unknown,
}

#[derive(Debug, Clone)]
pub struct AdaptiveCandidate {
    pub provider: String,
    pub model: String,
    pub api_key: Option<String>,
    pub tier: CandidateTier,
    pub supports_vision: Option<bool>,
    pub supports_tools: Option<bool>,
    pub supports_reasoning: Option<bool>,
    pub context_window: Option<i64>,
    pub recent_successes: i64,
    pub recent_errors: i64,
    pub recent_429s: i64,
    pub recent_timeouts: i64,
    pub quota_headroom: Option<u32>,
    pub quota: crate::keyhub::QuotaSnapshot,
    pub provider_priority: i32,
    pub prompt_price: Option<f64>,
    pub(crate) runtime: super::learning::RuntimeEstimate,
}

#[derive(Debug, Clone, Default)]
pub struct RouteConstraints {
    pub provider: Option<String>,
    pub provider_group: Option<Vec<String>>,
    pub groups: Option<Vec<crate::config::RoutingGroupConfig>>,
    pub allow_paid: bool,
    /// 有效候选上限（全局或组级覆盖解析后的值）。None=未设，调用方按不限处理。
    /// 这是让 candidate_limit 真正作用到兜底路径的载体，不再是只喂诊断视图的死字段。
    pub candidate_limit: Option<usize>,
}

impl RouteConstraints {
    pub(crate) fn group_allows_model(&self, provider: &str, model: &str) -> bool {
        self.groups.as_ref().is_none_or(|groups| groups.iter().any(|group|
            group.enabled && group.contains_provider(provider)
            && (group.models.is_empty() || group.matches_model(model)
                || group.matches_model(&format!("{provider}/{model}")))))
    }
}

#[derive(Debug, Clone)]
pub struct ScoreBreakdown {
    pub capability_match: i32,
    pub reliability: i32,
    pub task_fit: i32,
    pub performance: i32,
    pub quota: i32,
    pub provider_priority: i32,
    pub cost: i32,
    pub penalty: i32,
}

impl ScoreBreakdown {
    pub fn total(&self) -> i32 {
        self.capability_match + self.reliability + self.task_fit + self.performance + self.quota + self.provider_priority + self.cost
            - self.penalty
    }
}

#[derive(Debug, Clone)]
pub struct ScoredCandidate {
    pub candidate: AdaptiveCandidate,
    pub score: i32,
    pub breakdown: ScoreBreakdown,
    pub rejection_reasons: Vec<String>,
}

pub fn score_candidates(
    profile: &TaskProfile,
    candidates: Vec<AdaptiveCandidate>,
    constraints: &RouteConstraints,
) -> Vec<ScoredCandidate> {
    let mut scored: Vec<ScoredCandidate> = candidates
        .into_iter()
        .filter(|candidate| route_allows(candidate, constraints))
        .filter(|candidate| {
            candidate.tier == CandidateTier::Free
                || (constraints.allow_paid && candidate.tier == CandidateTier::Paid)
        })
        .filter(|candidate| hard_capabilities_allow(profile, candidate))
        // Reject only a proven local reservation bottleneck, not unknown limits.
        .filter(|candidate| candidate.quota.request_slots(profile.reservation_tokens) != Some(0))
        .map(|candidate| {
            let breakdown = score_breakdown(profile, &candidate);
            let score = breakdown.total();
            ScoredCandidate {
                candidate,
                score,
                breakdown,
                rejection_reasons: Vec::new(),
            }
        })
        .collect();

    scored.sort_by(|left, right| {
        right
            .score
            .cmp(&left.score)
            .then(left.candidate.provider.cmp(&right.candidate.provider))
            .then(left.candidate.model.cmp(&right.candidate.model))
    });
    scored
}

/// Preview admission order. Only hard policy or local quota can exclude a
/// candidate. The separate throughput experiment changes advisory ordering.
pub(super) fn realtime_candidates(
    profile: &TaskProfile,
    candidates: Vec<AdaptiveCandidate>,
    constraints: &RouteConstraints,
    guard: bool,
    mut live_load: impl FnMut(&AdaptiveCandidate) -> Option<(u32, u32, PreviewCircuit)>,
) -> Vec<ScoredCandidate> {
    let mut admitted: Vec<_> = candidates.into_iter()
        .filter(|c| c.tier == CandidateTier::Free
            && route_allows(c, constraints)
            && hard_capabilities_allow(profile, c))
        .filter_map(|candidate| {
            let slots = candidate.quota.request_slots(profile.reservation_tokens);
            if slots == Some(0) { return None; }
            let (leases, cap, circuit) = live_load(&candidate)?;
            Some(PreviewAdmission { candidate, slots, leases, cap, circuit })
        }).collect();
    // Stable: honor the original KeyHub tie order. With the guard, a known
    // full or circuit-blocked key cannot occupy the first slot before the deployment limit is
    // applied. Do not drop it: admission must still recheck atomically.
    admitted.sort_by_key(|entry| (guard && entry.blocked(), entry.leases,
        entry.slots == Some(1), entry.candidate.provider_priority));
    if guard { prefer_recent_goodput(&mut admitted); }
    admitted.into_iter().map(|entry| ScoredCandidate {
        candidate: entry.candidate, score: 0,
        breakdown: ScoreBreakdown { capability_match: 0, reliability: 0, task_fit: 0,
            performance: 0, quota: 0, provider_priority: 0, cost: 0, penalty: 0 },
        rejection_reasons: Vec::new(),
    }).collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PreviewCircuit {
    Closed,
    ProbeReady,
    Blocked,
}

struct PreviewAdmission {
    candidate: AdaptiveCandidate,
    slots: Option<u64>,
    leases: u32,
    cap: u32,
    circuit: PreviewCircuit,
}

impl PreviewAdmission {
    fn blocked(&self) -> bool {
        (self.cap != 0 && self.leases >= self.cap) || self.circuit == PreviewCircuit::Blocked
    }

    fn can_prefer(&self, min_leases: u32) -> bool {
        // Zero configured cap does not certify a busy Key has spare capacity.
        !self.blocked() && self.circuit == PreviewCircuit::Closed && (self.cap != 0 || self.leases == 0)
            && self.leases <= min_leases.saturating_add(1)
            && self.slots != Some(1)
            && self.candidate.recent_429s == 0
            && self.candidate.recent_timeouts == 0
    }
}

fn prefer_recent_goodput(admitted: &mut [PreviewAdmission]) {
    use std::collections::HashMap;
    // Strong difference only, with a dead band for close measurements.
    const SLOW_RATIO: f64 = 1.75;
    const FAST_RATIO: f64 = 1.10;
    let swaps = {
        let mut cohorts: HashMap<&str, Vec<usize>> = HashMap::new();
        for (idx, entry) in admitted.iter().enumerate() {
            if !entry.blocked() {
                cohorts.entry(&entry.candidate.model).or_default().push(idx);
            }
        }
        let mut swaps = Vec::new();
        for indexes in cohorts.into_values().filter(|items| items.len() >= 2) {
            let min_leases = indexes.iter().map(|&i| admitted[i].leases).min().unwrap_or(0);
            let best = indexes.iter().filter_map(|&i| {
                let e = &admitted[i];
                e.can_prefer(min_leases).then(|| e.candidate.runtime.preview_goodput()).flatten()
            }).fold(0.0_f64, f64::max);
            if best == 0.0 { continue; }
            // Compare only the same released model ID. Unknown/stale,
            // intermediate speeds and other model IDs stay in their positions.
            // Walk selected positions using a stable two-tier partition.
            let mut measured = Vec::new();
            let mut preferred = Vec::new();
            let mut slower = Vec::new();
            for i in indexes {
                let entry = &admitted[i];
                if entry.circuit != PreviewCircuit::Closed { continue; }
                let Some(rate) = entry.candidate.runtime.preview_goodput() else { continue; };
                if entry.can_prefer(min_leases) && rate * FAST_RATIO >= best {
                    measured.push(i);
                    preferred.push(i);
                } else if rate * SLOW_RATIO <= best {
                    measured.push(i);
                    slower.push(i);
                }
            }
            if preferred.is_empty() || slower.is_empty() { continue; }
            let source_for_slot: Vec<_> = preferred.into_iter().chain(slower).collect();
            let mut location: HashMap<_, _> = measured.iter().map(|&i| (i, i)).collect();
            let mut contents: HashMap<_, _> = location.clone();
            for (dst, original) in measured.into_iter().zip(source_for_slot) {
                let src = location[&original];
                if src != dst {
                    let replaced = contents[&dst];
                    swaps.push((dst, src));
                    contents.insert(dst, original);
                    contents.insert(src, replaced);
                    location.insert(original, dst);
                    location.insert(replaced, src);
                }
            }
        }
        swaps
    };
    for (dst, src) in swaps { admitted.swap(dst, src); }
}

fn route_allows(candidate: &AdaptiveCandidate, constraints: &RouteConstraints) -> bool {
    if let Some(provider) = &constraints.provider
        && &candidate.provider != provider
    {
        return false;
    }
    if let Some(group) = &constraints.provider_group
        && !group.iter().any(|provider| provider == &candidate.provider)
    {
        return false;
    }
    constraints.group_allows_model(&candidate.provider, &candidate.model)
}

fn hard_capabilities_allow(profile: &TaskProfile, candidate: &AdaptiveCandidate) -> bool {
    if profile.needs_vision && candidate.supports_vision == Some(false) {
        return false;
    }
    if profile.needs_tools && candidate.supports_tools == Some(false) {
        return false;
    }
    if let Some(context_window) = candidate.context_window
        && context_window < profile.estimated_prompt_tokens as i64
    {
        return false;
    }
    true
}

fn score_breakdown(profile: &TaskProfile, candidate: &AdaptiveCandidate) -> ScoreBreakdown {
    let mut capability_match = 20;
    capability_match += capability_score(profile.needs_vision, candidate.supports_vision);
    capability_match += capability_score(profile.needs_tools, candidate.supports_tools);
    // Reasoning is a soft preference, not a protocol requirement.
    capability_match += if profile.needs_reasoning { match candidate.supports_reasoning {
        Some(true) => 20, None => 10, Some(false) => 0,
    } } else { 0 };
    capability_match += task_model_bonus(profile, &candidate.model);
    if profile.needs_long_context
        && candidate
            .context_window
            .is_some_and(|window| window >= profile.estimated_prompt_tokens as i64)
    {
        capability_match += 10;
    }

    // Share the Beta-Bernoulli estimator; keep the existing cold-start
    // prior (5/15) rather than rewarding a single successful request.
    let baseline = crate::scoring::expected_reliability(
        candidate.recent_successes as f64, candidate.recent_errors as f64, 1.0, 2.0);
    let reliability = (15.0 * candidate.runtime.blended_reliability(baseline)).round() as i32;
    let task_fit = candidate.runtime.task_fit_points();
    let performance = candidate.runtime.performance_points();
    let quota_headroom = quota_headroom_points(candidate.quota_headroom);
    // Convert each known limit to equivalent requests of this size, then
    // use the binding constraint. Unknown is neutral; do not sum RPM/TPM.
    // Headroom and request slots measure overlapping constraints. Bound the
    // entire quota contribution rather than rewarding the same capacity twice.
    let quota = (quota_headroom - 5).clamp(-2, 2)
        + candidate.quota.value_points(profile.reservation_tokens);
    let provider_priority = 5 - candidate.provider_priority.clamp(0, 5);
    let cost = candidate
        .prompt_price
        .map(|price| if price <= 0.0 { 5 } else { 1 })
        .unwrap_or(3);
    // ⚠️ 惩罚项不要用 recent_errors 的「绝对次数」。
    // 这里的 recent_* 实际来自 deployment_state 的累计计数（success_count /
    // error_count 是终身累加，从不按窗口清零），所以「错误次数 × 2」会让用得越久的
    // 主力模型惩罚越重：实测 7 个候选的惩罚值在 180~230 之间，把总分全部压成负数，
    // 排序就退化成「谁最少被用过谁第一」——glm-5.3-flash、deepseek-v4.1 这类主力
    // 反而排不到前面。错误率已经由 reliability（0~15，本身就是比例）承担，这里只
    // 惩罚「当前仍在阻断」的信号，并各自封顶，避免无限累积。
    // A short deployment-local risk signal, not another full reliability
    // score. Capacity/reliability already account for much of this evidence.
    let penalty = (candidate.recent_429s.clamp(0, 2) as i32 * 2)
        .max(candidate.recent_timeouts.clamp(0, 1) as i32 * 2);

    ScoreBreakdown {
        capability_match,
        reliability,
        task_fit,
        performance,
        quota,
        provider_priority,
        cost,
        penalty,
    }
}

/// Prefer a model whose own name says it is built for the task at hand.
///
/// This is a *scoring* signal, not a filter: nothing is hidden or excluded, only the
/// order within what is already released changes.
///
/// Without it a coding request scored every candidate identically — the capability
/// flags are all `None` until metadata has been learned, and reliability/quota only
/// separate candidates once they have history — so the winner was decided by the
/// alphabetical provider tie-break. A generic `…-chat` model then outranked a
/// dedicated coder, purely because its provider name sorted first. The module already
/// reads names this way (`model_supports_vision`, `is_non_chat_catalog_model`).
fn task_model_bonus(profile: &TaskProfile, model: &str) -> i32 {
    if !profile.needs_coding {
        return 0;
    }
    let name = model.to_ascii_lowercase();
    // ⚠️ P2-2 修复：旧名单只有 `code`/`coder`/`coding`/`starcoder`/`codestral`，
    // 而真实候选池是 glm-5.3-flash / deepseek-v4.1-flash / kimi-k2.6 /
    // nemotron-3-ultra-550b 这类通用强模型，**没有一个命中**——「coding 加分」
    // 对实际候选完全失效。这里补上通用强模型族：它们在编码基准上都是强项，
    // 让「专用 coder」和「通用强模型」同档，而不是让一个从不命中的信号占位。
    // 注意：这是 scoring 信号，不是过滤，不隐藏任何候选。
    const CODING_HINTS: [&str; 10] = [
        "code", "coder", "coding", "starcoder", "codestral", "glm", "deepseek", "kimi", "qwen",
        "nemotron",
    ];
    if CODING_HINTS.iter().any(|needle| name.contains(needle)) {
        // A family-name heuristic is weak evidence, not a benchmark.
        4
    } else {
        0
    }
}

fn capability_score(required: bool, support: Option<bool>) -> i32 {
    if !required {
        return 0;
    }
    match support {
        Some(true) => 20,
        // ⚠️ 未知能力必须按「中性分」处理，不能按「不支持」处理。
        // 旧值 2 会让「有元数据」的渠道比「无元数据」的渠道白拿 18 分，而
        // reliability 满分只有 15——「元数据有没有」比「模型实际可不可靠」重要 9 倍。
        // 实测 openrouter/free（capability 40）永远压过 glm-5.3-flash（22）、
        // deepseek-v4.1-flash（22），即使后者的成功率更高。用户 2026-11-10 明确
        // 指出「性能最好的 glm、deepseek 没有被选中」。
        // 中性 10 只保留「已知可用」的偏好，不惩罚「未知」。
        // 真正的硬不兼容由 hard_capabilities_allow() 提前过滤（Some(false) 直接排除）。
        Some(false) => -100,
        None => 10,
    }
}

#[cfg(test)]
fn adaptive_reliability(successes: i64, failures: i64) -> i32 {
    (15.0 * crate::scoring::expected_reliability(
        successes as f64, failures as f64, 1.0, 2.0,
    )).round() as i32
}

fn quota_headroom_points(headroom: Option<u32>) -> i32 {
    // Unknown is neutral, not confirmed empty or full.
    headroom.map_or(5, |value| (value.min(100) / 10) as i32)
}

#[cfg(test)]
mod kernel_foundation_tests {
    use super::*;

    #[test]
    fn realtime_preview_uses_live_leases_and_keeps_hard_guards() {
        let hub = crate::keyhub::KeyHub::new(crate::config::RoutingConfig {
            max_key_concurrency: 2, ..Default::default()
        });
        hub.register_provider("loopback", ["a", "b"].into_iter().map(|key| {
            serde_yaml::from_str(&format!("value: fake-{key}\ntier: free")).unwrap()
        }).collect());
        let request = serde_json::from_value(serde_json::json!({
            "model":"fixture", "messages":[{"role":"user","content":"test"}],
            "tools":[{"type":"function","function":{"name":"fixture"}}]
        })).unwrap();
        let profile = super::super::profile::build_task_profile(None, &request, None);
        let candidate = |key: &str| AdaptiveCandidate {
            provider:"loopback".into(), model:"fixture".into(), api_key:Some(key.into()),
            tier:CandidateTier::Free, supports_vision:None, supports_tools:None,
            supports_reasoning:None, context_window:None, recent_successes:0,
            recent_errors:0, recent_429s:0, recent_timeouts:0, quota_headroom:None,
            quota:Default::default(), provider_priority:0, prompt_price:None,
            runtime:Default::default(),
        };
        let mut a = candidate("fake-a");
        a.recent_successes = 10000;
        let mut b = candidate("fake-b");
        b.recent_errors = 10000;
        let mut exhausted = a.clone();
        exhausted.quota.remaining_rpd = Some(0);
        let mut unsupported = b.clone();
        unsupported.supports_tools = Some(false);
        let mut paid = a.clone();
        paid.tier = CandidateTier::Paid;
        let missing = candidate("fake-removed");
        let ranked = || {
            let (cap, live) = hub.dispatch_load_by_provider("loopback");
            realtime_candidates(&profile,
                vec![a.clone(), b.clone(), exhausted.clone(), unsupported.clone(), paid.clone(), missing.clone()],
                &RouteConstraints {allow_paid: true, ..Default::default()}, false,
                |c| live.get(&crate::keyhub::key_fingerprint(c.api_key.as_deref()?)).map(|n| (*n, cap, PreviewCircuit::Closed)))
                .into_iter().map(|c| { assert_eq!(c.score, 0); c.candidate.api_key.unwrap() }).collect::<Vec<_>>()
        };
        assert_eq!(ranked(), ["fake-a", "fake-b"]);
        let active = hub.reserve_key_with_tokens("loopback", "fake-a", 1).unwrap();
        assert_eq!(ranked(), ["fake-b", "fake-a"]);
        drop(active);
        assert_eq!(ranked(), ["fake-a", "fake-b"]);
    }

    #[test]
    fn throughput_guard_preserves_eligibility_pressure_and_comparable_order() {
        use std::time::Duration;
        let request = serde_json::from_value(serde_json::json!({
            "model":"fixture", "messages":[{"role":"user","content":"test"}],
            "stream":true
        })).unwrap();
        let profile = super::super::profile::build_task_profile(None, &request, None);
        let learning = super::super::learning::RuntimeLearning::default();
        for (provider, model, elapsed_ms) in [
            ("fast", "fixture", 100), ("slow", "fixture", 500),
            ("unrelated", "other", 1), ("similar", "fixture", 110),
        ] {
            for _ in 0..5 {
                learning.observe_success(provider, model, &profile,
                    Duration::from_millis(elapsed_ms), None, Some(20), Some(20));
            }
        }
        let candidate = |provider: &str, model: &str, priority| AdaptiveCandidate {
            provider:provider.into(), model:model.into(), api_key:Some(format!("fake-{provider}")),
            tier:CandidateTier::Free, supports_vision:None, supports_tools:None,
            supports_reasoning:None, context_window:None, recent_successes:0,
            recent_errors:0, recent_429s:0, recent_timeouts:0, quota_headroom:None,
            quota:Default::default(), provider_priority:priority, prompt_price:None,
            runtime:learning.estimate(provider, model, &profile),
        };
        let fast = candidate("fast", "fixture", 3);
        let slow = candidate("slow", "fixture", 0);
        let unknown = candidate("unknown", "fixture", 1);
        let unrelated = candidate("unrelated", "other", 2);
        let constraints = RouteConstraints::default();
        let rank = |items, guard, fast_leases, fast_cap| {
            realtime_candidates(&profile, items, &constraints, guard, |c| {
                Some(if c.provider == "fast" { (fast_leases, fast_cap, PreviewCircuit::Closed) }
                    else { (0, 2, PreviewCircuit::Closed) })
            }).into_iter().map(|c| c.candidate.provider).collect::<Vec<_>>()
        };
        let mixed = || vec![fast.clone(), unrelated.clone(), unknown.clone(), slow.clone()];
        assert_eq!(rank(mixed(), false, 1, 4), ["slow", "unknown", "unrelated", "fast"]);
        // Only the measured same-model pair moves, only while the faster Key
        // has local spare capacity and is not under meaningfully higher load.
        assert_eq!(rank(mixed(), true, 1, 4), ["fast", "unknown", "unrelated", "slow"]);
        assert_eq!(rank(mixed(), true, 2, 4), ["slow", "unknown", "unrelated", "fast"]);
        assert_eq!(rank(mixed(), true, 1, 0), ["slow", "unknown", "unrelated", "fast"]);
        assert_eq!(rank(mixed(), true, 0, 0), ["fast", "unknown", "unrelated", "slow"]);
        let similar = candidate("similar", "fixture", 0);
        assert_eq!(rank(vec![similar, fast.clone()], true, 1, 4), ["similar", "fast"]);
        let mut scarce = fast.clone();
        scarce.quota.remaining_rpd = Some(1);
        assert_eq!(rank(vec![scarce, slow.clone()], true, 0, 4), ["slow", "fast"]);
        let mut throttled = fast.clone();
        throttled.recent_429s = 1;
        assert_eq!(rank(vec![throttled, slow.clone()], true, 0, 4), ["slow", "fast"]);
        for fast_state in [(1, 1, PreviewCircuit::Closed), (0, 4, PreviewCircuit::Blocked)] {
            let entries = realtime_candidates(&profile, vec![fast.clone(), slow.clone()], &constraints, true, |c| {
                Some(if c.provider == "fast" { fast_state } else { (3, 4, PreviewCircuit::Closed) })
            });
            assert_eq!(entries.len(), 2, "known blocked or full is order, not eligibility");
            let limited = super::super::selection::dedupe_by_model(entries, 1, |entry| {
                (entry.candidate.provider.clone(), entry.candidate.model.clone())
            });
            assert_eq!(limited[0].candidate.provider, "slow", "ready route wins before limit");
        }
        let probing = realtime_candidates(&profile, vec![fast, slow], &constraints, true, |c| {
            Some(if c.provider == "fast" { (0, 4, PreviewCircuit::ProbeReady) }
                else { (0, 4, PreviewCircuit::Closed) })
        });
        assert_eq!(probing.len(), 2);
        assert_eq!(probing[0].candidate.provider, "slow", "no old speed promotion for a half-open probe");
    }

    #[test]
    fn unknown_quota_is_not_full_or_empty() {
        assert_eq!(quota_headroom_points(None), 5);
        assert_eq!(quota_headroom_points(Some(100)), 10);
        assert_eq!(quota_headroom_points(Some(0)), 0);
    }

    #[test]
    fn reliability_has_a_cold_start_prior_and_sample_size() {
        assert_eq!(adaptive_reliability(0, 0), 5);
        assert!(adaptive_reliability(1, 0) < adaptive_reliability(100, 0));
        assert!(adaptive_reliability(0, 100) < adaptive_reliability(0, 1));
    }
}
