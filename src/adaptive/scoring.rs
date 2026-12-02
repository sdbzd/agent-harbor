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
    pub quota_headroom: u32,
    /// True when at least one local limit is known; false means headroom is a ranking prior, not a measurement.
    pub quota_has_known_limit: bool,
    pub quota_capacity: u32,
    pub provider_priority: i32,
    pub prompt_price: Option<f64>,
}

#[derive(Debug, Clone, Default)]
pub struct RouteConstraints {
    pub provider: Option<String>,
    pub provider_group: Option<Vec<String>>,
    pub allow_paid: bool,
    /// 有效候选上限（全局或组级覆盖解析后的值）。None=未设，调用方按不限处理。
    /// 这是让 candidate_limit 真正作用到兜底路径的载体，不再是只喂诊断视图的死字段。
    pub candidate_limit: Option<usize>,
}

#[derive(Debug, Clone)]
pub struct ScoreBreakdown {
    pub capability_match: i32,
    pub reliability: i32,
    pub quota: i32,
    pub provider_priority: i32,
    pub cost: i32,
    pub penalty: i32,
}

impl ScoreBreakdown {
    pub fn total(&self) -> i32 {
        self.capability_match + self.reliability + self.quota + self.provider_priority + self.cost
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
    true
}

fn hard_capabilities_allow(profile: &TaskProfile, candidate: &AdaptiveCandidate) -> bool {
    if profile.needs_vision && candidate.supports_vision == Some(false) {
        return false;
    }
    if profile.needs_tools && candidate.supports_tools == Some(false) {
        return false;
    }
    if profile.needs_long_context
        && let Some(context_window) = candidate.context_window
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
    capability_match += capability_score(profile.needs_reasoning, candidate.supports_reasoning);
    capability_match += task_model_bonus(profile, &candidate.model);
    if profile.needs_long_context
        && candidate
            .context_window
            .is_some_and(|window| window >= profile.estimated_prompt_tokens as i64)
    {
        capability_match += 10;
    }

    // Share the Beta-Bernoulli estimator with the ordinary scoring engine.
    // A single success is not proof of perfect reliability; no observations
    // retain the previous conservative 5/15 cold-start prior (1 success, 2 failures).
    let reliability = (crate::scoring::expected_reliability(
        candidate.recent_successes as f64,
        candidate.recent_errors as f64,
        1.0,
        2.0,
    ) * 15.0).round() as i32;
    let quota_headroom = (candidate.quota_headroom.min(100) / 10) as i32;
    // 配额容量只做「小加分」，不能压过模型能力。
    // 旧值 10/7/4/1 让「1000 次/天」的 key 比「100 次/天」多拿 6 分，
    // 而 openrouter 的 6 把 key 每把 1000 次/天，把 quota 顶到 18 分，
    // 直接盖过 glm-5.3-flash 的 10 分——渠道 key 多不等于模型好。
    // 6/4/2/1 保留容量偏好，但不再主导排序。
    let quota_capacity = match candidate.quota_capacity {
        1000.. => 6,
        500..=999 => 4,
        100..=499 => 2,
        1..=99 => 1,
        0 => 0,
    };
    let quota = quota_headroom + quota_capacity;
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
    let penalty = (candidate.recent_429s.clamp(0, 5) as i32 * 5)
        + (candidate.recent_timeouts.clamp(0, 5) as i32 * 5);

    ScoreBreakdown {
        capability_match,
        reliability,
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
        20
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
mod kernel_score_tests {
    #[test]
    fn cold_start_and_small_samples_are_smoothed() {
        let cold = crate::scoring::expected_reliability(0.0, 0.0, 1.0, 2.0);
        let single = crate::scoring::expected_reliability(1.0, 0.0, 1.0, 2.0);
        let proven = crate::scoring::expected_reliability(100.0, 0.0, 1.0, 2.0);
        assert!(cold < single && single < proven && proven < 1.0);
        assert_eq!((cold * 15.0).round() as i32, 5);
    }
}
