//! 路由评分策略模块（独立模块：易变的规则/阈值全部集中在此 + config `routing.scoring` 节）
//!
//! 来源与合成（2026-10-30 裁定，见知识库《改进路线图》「路由最终设计决策」）：
//! - 评分公式骨架抄 freellmapi（server/src/services/scoring.ts:534 + router.ts:1100-1157）
//! - 配额余量语义抄 litellm（rpd/tpd + daily_reset_time；此处先用既有 rpd 计数）
//!
//! 设计原则（用户裁定）：
//! 1. 本模块与路由主干（resolution.rs）解耦——主干只调用稳定接口
//!    [`ScoringEngine::score_for`] / [`ScoringEngine::rank_providers`]，不掺策略细节；
//! 2. 所有阈值/权重在 config 可配、热加载生效，缺省值即「稳定 50 / 速度 25 / 智能 25」；
//! 3. 热路径零 SQL：后台任务周期刷新内存快照，resolve 只读快照；
//! 4. 评分只影响「同一模型的多个候选 provider 谁先上」——回退链顺序仍是用户显式配置，
//!    不改写用户意图（手动掌控铁律）。
//!
//! 已知简化（后续批次补齐）：
//! - rpd 日窗按 UTC 天计数（keyhub 现状）；魔搭等 UTC+8 渠道的重置时刻偏移待 ① 收尾批处理；
//! - speed 暂用吞吐率单轴（TTFB 字段接入后按 freellmapi 双轴合成）；
//! - intelligence 为 config 手工分档（普查 Class A/B/C 可直接填 0..1）。

use std::collections::HashMap;

use parking_lot::RwLock;
use serde::{Deserialize, Serialize};

use crate::metadata::{ErrorSummaryRow, ModelPerformanceRow};

/// 评分策略配置（config.yaml → routing.scoring；全部有缺省）
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct ScoringConfig {
    /// 总开关：关闭时 resolve 保持既有策略行为
    pub enabled: bool,
    /// 可靠性权重（稳定）：Beta 后验均值轴
    pub weight_reliability: f64,
    /// 速度权重：吞吐率轴（tokens/s）
    pub weight_speed: f64,
    /// 智能权重：模型分档静态轴（config 手工维护）
    pub weight_intelligence: f64,
    /// 最低可靠性门槛：低于此值的候选不参与「评分置顶」，退回配置顺序（不剔除、不断服）
    pub min_reliability: f64,
    /// Beta 先验伪计数（成功/失败）：平滑小样本，避免 1/1 成功率=满分
    pub prior_success: f64,
    pub prior_failure: f64,
    /// 速度参考值：tokens/s 达到该值即得满分（线性封顶）
    pub speed_ref_tps: f64,
    /// 无延迟样本时的中性速度分（0..1）
    pub speed_neutral: f64,
    /// headroom 下限：余量系数最低压到多少（防止归零后彻底饿死）
    pub headroom_floor: f64,
    /// 错误惩罚尺度：近 24h 错误条数每达到该值，惩罚因子衰减为 1/e
    pub penalty_scale: f64,
    /// 模型日配额上限（裸模型 id → 次/日；如魔搭单模型 200）——config 手工维护
    pub model_daily_limits: HashMap<String, u64>,
    /// 模型智能分档（裸模型 id → 0..1；普查 Class A=0.9 / B=0.7 / C=0.5 起填）
    pub model_intelligence: HashMap<String, f64>,
    /// 未分档模型的中性智能分
    pub intelligence_neutral: f64,
    /// 快照刷新周期（秒）
    pub refresh_secs: u64,
    /// 性能/错误统计窗口（天）
    pub stats_days: i64,
}

impl Default for ScoringConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            // 对齐用户在 freellmapi 试点的实测权重：稳定50 / 速度25 / 智能25
            weight_reliability: 50.0,
            weight_speed: 25.0,
            weight_intelligence: 25.0,
            min_reliability: 0.0,
            prior_success: 1.0,
            prior_failure: 1.0,
            speed_ref_tps: 30.0,
            speed_neutral: 0.5,
            headroom_floor: 0.1,
            penalty_scale: 20.0,
            model_daily_limits: HashMap::new(),
            model_intelligence: HashMap::new(),
            intelligence_neutral: 0.5,
            refresh_secs: 60,
            stats_days: 7,
        }
    }
}

/// 单个 (provider, model) 候选的评分快照
#[derive(Debug, Clone, Serialize)]
pub struct ScoredCandidate {
    /// 综合分（加权均值 × headroom × penalty；仅用于候选间排序，无绝对语义）
    pub score: f64,
    /// 可靠性：Beta 后验均值 (成功+先验成功)/(请求+两先验)
    pub reliability: f64,
    /// 速度：吞吐率线性封顶归一
    pub speed: f64,
    /// 智能：config 分档（未分档取中性值）
    pub intelligence: f64,
    /// 配额余量系数：min(池级 rpd 余量, 模型日限余量)，取绑定约束（freellmapi #899 规则）
    pub headroom: f64,
    /// 错误惩罚因子：exp(-近24h错误数/penalty_scale)
    pub penalty: f64,
}

/// UI/管理端可调的评分覆盖项（全部 Option：只覆盖显式设置的字段）。
/// 持久化于 state.json（persisted.routing）——config.yaml 只是无覆盖时的缺省，
/// 与统一启用闸同一控制点语义：UI 调整即生效并落盘。
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ScoringOverrides {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enabled: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight_reliability: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight_speed: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight_intelligence: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_reliability: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub penalty_scale: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_daily_limits: Option<HashMap<String, u64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_intelligence: Option<HashMap<String, f64>>,
}

impl ScoringOverrides {
    /// 部分更新合并：请求里显式给出的字段才覆盖既有值
    pub fn merge(&mut self, other: &ScoringOverrides) {
        if other.enabled.is_some() { self.enabled = other.enabled; }
        if other.weight_reliability.is_some() { self.weight_reliability = other.weight_reliability; }
        if other.weight_speed.is_some() { self.weight_speed = other.weight_speed; }
        if other.weight_intelligence.is_some() { self.weight_intelligence = other.weight_intelligence; }
        if other.min_reliability.is_some() { self.min_reliability = other.min_reliability; }
        if other.penalty_scale.is_some() { self.penalty_scale = other.penalty_scale; }
        if other.model_daily_limits.is_some() { self.model_daily_limits = other.model_daily_limits.clone(); }
        if other.model_intelligence.is_some() { self.model_intelligence = other.model_intelligence.clone(); }
    }

    /// 把覆盖项套到 config 缺省上，得到生效配置
    pub fn apply_to(&self, base: &ScoringConfig) -> ScoringConfig {
        let mut c = base.clone();
        if let Some(v) = self.enabled { c.enabled = v; }
        if let Some(v) = self.weight_reliability { c.weight_reliability = v; }
        if let Some(v) = self.weight_speed { c.weight_speed = v; }
        if let Some(v) = self.weight_intelligence { c.weight_intelligence = v; }
        if let Some(v) = self.min_reliability { c.min_reliability = v; }
        if let Some(v) = self.penalty_scale { c.penalty_scale = v; }
        if let Some(v) = &self.model_daily_limits { c.model_daily_limits = v.clone(); }
        if let Some(v) = &self.model_intelligence { c.model_intelligence = v.clone(); }
        c
    }
}

/// 策略覆盖（UI 调整的持久化形态）：策略变体 + 评分覆盖
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RoutingOverride {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy: Option<crate::config::RoutingStrategy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scoring: Option<ScoringOverrides>,
}

/// 评分快照行（GET /admin/routing/strategy 的 entries；可视化用）
#[derive(Debug, Clone, Serialize)]
pub struct ScoredEntry {
    pub provider: String,
    pub model: String,
    pub score: f64,
    pub reliability: f64,
    pub speed: f64,
    pub intelligence: f64,
    pub headroom: f64,
    pub penalty: f64,
}

/// 评分引擎：内存快照 + 稳定读取接口（热路径零 SQL）
#[derive(Default)]
pub struct ScoringEngine {
    /// (provider, 裸模型 id) → 评分快照
    scores: RwLock<HashMap<(String, String), ScoredCandidate>>,
    /// UI 策略覆盖（PUT /admin/routing/strategy 写入；state.json 持久化；重启恢复）
    routing_override: RwLock<RoutingOverride>,
    pub(crate) adaptive_learning: crate::adaptive::learning::RuntimeLearning,
}

impl ScoringEngine {
    pub fn new() -> Self {
        Self::default()
    }

    /// 写入 UI 策略覆盖（PUT 端点调用）；重启时由 main 从 state.json 恢复
    pub fn set_override(&self, o: RoutingOverride) {
        *self.routing_override.write() = o;
    }

    /// 当前覆盖（PUT 合并时读取；也用于落盘）
    pub fn override_ref(&self) -> RoutingOverride {
        self.routing_override.read().clone()
    }

    /// 生效评分配置：config 缺省被 UI 覆盖（无覆盖=原样）
    pub fn effective_scoring(&self, base: &ScoringConfig) -> ScoringConfig {
        match &self.routing_override.read().scoring {
            Some(o) => o.apply_to(base),
            None => base.clone(),
        }
    }

    /// 生效策略：UI 覆盖优先，否则 config 缺省
    pub fn effective_strategy(
        &self,
        base: &crate::config::RoutingStrategy,
    ) -> crate::config::RoutingStrategy {
        self.routing_override
            .read()
            .strategy
            .clone()
            .unwrap_or_else(|| base.clone())
    }

    /// 评分快照（按分数降序；可视化数据面）
    pub fn entries(&self) -> Vec<ScoredEntry> {
        let scores = self.scores.read();
        let mut v: Vec<ScoredEntry> = scores
            .iter()
            .map(|((p, m), c)| ScoredEntry {
                provider: p.clone(),
                model: m.clone(),
                score: c.score,
                reliability: c.reliability,
                speed: c.speed,
                intelligence: c.intelligence,
                headroom: c.headroom,
                penalty: c.penalty,
            })
            .collect();
        v.sort_by(|a, b| b.score.partial_cmp(&a.score).unwrap_or(std::cmp::Ordering::Equal));
        v
    }

    /// 热路径读取：某 (provider, model) 的评分快照
    pub fn score_for(&self, provider: &str, model: &str) -> Option<ScoredCandidate> {
        self.scores.read().get(&(provider.to_string(), model.to_string())).cloned()
    }

    /// 候选排序接口（resolve 的 Scored 策略调用）：
    /// - 有评分且可靠性达门槛的候选按分数降序置顶；
    /// - 其余（无评分 / 低于门槛）保持原相对顺序排在后面——不断服、可回退。
    pub fn rank_providers(&self, model: &str, candidates: &[String]) -> Vec<String> {
        let mut scored: Vec<(String, f64)> = Vec::new();
        let mut unscored: Vec<String> = Vec::new();
        let scores = self.scores.read();
        for name in candidates {
            match scores.get(&(name.clone(), model.to_string())) {
                Some(c) if c.reliability >= 0.0 => scored.push((name.clone(), c.score)),
                _ => unscored.push(name.clone()),
            }
        }
        scored.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        scored.into_iter().map(|(n, _)| n).chain(unscored).collect()
    }

    /// 刷新快照（后台任务每 refresh_secs 秒调用一次）：
    /// - perf_days：stats_days 窗口性能行（成功率/延迟/token → reliability/speed）
    /// - perf_today：当日性能行（模型日限的已用计数）
    /// - errors_24h：近 1 天错误分布（→ penalty）
    /// - pool_used：(provider) → (今日已用 rpd 合计, rpd 限额合计)；无限额渠道=池余量 1.0
    #[allow(clippy::too_many_arguments)]
    pub fn refresh(
        &self,
        perf_days: &[ModelPerformanceRow],
        perf_today: &[ModelPerformanceRow],
        errors_24h: &[ErrorSummaryRow],
        pool_used: &HashMap<String, (f64, f64)>,
        cfg: &ScoringConfig,
    ) {
        let mut next: HashMap<(String, String), ScoredCandidate> = HashMap::new();

        // 当日每模型已用次数（模型日限分母）
        let mut today_by_model: HashMap<String, f64> = HashMap::new();
        for row in perf_today {
            *today_by_model.entry(row.model_id.clone()).or_default() += row.request_count as f64;
        }
        // 近 24h 每模型错误总数——按 (provider, model) 键控：错误是渠道侧观测，
        // 同一模型在不同渠道的失败互不沾染（区别于模型日限的跨渠道累计）。
        let mut errors_by_model: HashMap<(String, String), f64> = HashMap::new();
        for row in errors_24h {
            *errors_by_model
                .entry((row.provider.clone(), row.model_id.clone()))
                .or_default() += row.total as f64;
        }

        for row in perf_days {
            let requests = row.request_count as f64;
            let failures = (row.request_count - row.success_count).max(0) as f64;
            let reliability = expected_reliability(
                row.success_count as f64,
                failures,
                cfg.prior_success,
                cfg.prior_failure,
            );
            // 速度：吞吐率 = 完成token×1000 / 总延迟ms；线性封顶到参考值
            let tps = if row.total_latency_ms > 0 {
                row.completion_tokens as f64 * 1000.0 / row.total_latency_ms as f64
            } else {
                0.0
            };
            let speed = if requests > 0.0 && row.total_latency_ms > 0 && row.completion_tokens > 0 {
                (tps / cfg.speed_ref_tps).min(1.0)
            } else {
                // `completion_tokens == 0` 是「上游没报 token」，不是「模型慢」。
                // 必须走中性值，否则没上报 token 的模型会被 speed 直接打到 0 分。
                cfg.speed_neutral
            };
            let intelligence = cfg
                .model_intelligence
                .get(&row.model_id)
                .copied()
                .unwrap_or(cfg.intelligence_neutral);

            // headroom：取「池级 rpd 余量」与「模型日限余量」的较小者（绑定约束优先）
            let pool_frac = pool_used.get(&row.provider).map_or(0.0, |(used, limit)| {
                if *limit > 0.0 {
                    used / limit
                } else {
                    0.0
                }
            });
            let model_frac = cfg
                .model_daily_limits
                .get(&row.model_id)
                .map_or(0.0, |limit| {
                    today_by_model.get(&row.model_id).copied().unwrap_or(0.0) / *limit as f64
                });
            let headroom =
                (1.0 - pool_frac.max(model_frac)).clamp(cfg.headroom_floor, 1.0);

            // 错误惩罚：指数衰减（无错误=1.0）
            let errs = errors_by_model
                .get(&(row.provider.clone(), row.model_id.clone()))
                .copied()
                .unwrap_or(0.0);
            let penalty = (-errs / cfg.penalty_scale.max(1.0)).exp();

            let w_sum = (cfg.weight_reliability + cfg.weight_speed + cfg.weight_intelligence).max(1e-9);
            let base = (cfg.weight_reliability * reliability
                + cfg.weight_speed * speed
                + cfg.weight_intelligence * intelligence)
                / w_sum;
            // 低于可靠性门槛的候选：不置顶（分数归零，排在无评分候选之前与否由 rank 决定）
            let score = if reliability < cfg.min_reliability {
                0.0
            } else {
                base * headroom * penalty
            };

            next.insert(
                (row.provider.clone(), row.model_id.clone()),
                ScoredCandidate { score, reliability, speed, intelligence, headroom, penalty },
            );
        }

        *self.scores.write() = next;
    }

    /// 快照条数（观测/测试用）
    pub fn len(&self) -> usize {
        self.scores.read().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Beta-Bernoulli 后验均值（freellmapi expectedReliability 同款）：
/// alpha = 成功数 + 先验成功，beta = 失败数 + 先验失败，均值 = alpha/(alpha+beta)
pub(crate) fn expected_reliability(successes: f64, failures: f64, prior_s: f64, prior_f: f64) -> f64 {
    let alpha = successes.max(0.0) + prior_s;
    let beta = failures.max(0.0) + prior_f;
    alpha / (alpha + beta)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> ScoringConfig {
        ScoringConfig::default()
    }

    fn perf(provider: &str, model: &str, req: i64, ok: i64, latency_ms: i64, tokens: i64) -> ModelPerformanceRow {
        ModelPerformanceRow {
            provider: provider.into(),
            model_id: model.into(),
            request_count: req,
            success_count: ok,
            total_latency_ms: latency_ms,
            completion_tokens: tokens,
        }
    }

    #[test]
    fn beta_posterior_smooths_small_samples() {
        // 1成功0失败 + 先验(1,1) → (2,1) → 2/3 ≈ 0.667，而非天真 1.0
        let r = expected_reliability(1.0, 0.0, 1.0, 1.0);
        assert!((r - 2.0 / 3.0).abs() < 1e-9);
        // 无样本 → 先验均值 0.5
        assert!((expected_reliability(0.0, 0.0, 1.0, 1.0) - 0.5).abs() < 1e-9);
    }

    #[test]
    fn refresh_scores_and_headroom_binding_constraint_wins() {
        let engine = ScoringEngine::new();
        let c = cfg();
        // pool A：rpd 200 已用 190（余量 0.05→压到 floor 0.1）；pool B：无限额
        let mut pools = HashMap::new();
        pools.insert("a".to_string(), (190.0, 200.0));
        // 模型日限：m1 限 10 已用 1 → 模型余量 0.9；两池头寸取 min → A 的 0.1 生效
        let mut limits = HashMap::new();
        limits.insert("m1".to_string(), 10u64);

        let perf_rows = vec![perf("a", "m1", 100, 99, 200_000, 3_000), perf("b", "m1", 100, 99, 200_000, 3_000)];
        // 当日行：m1 今日已用 1 次（模型日限分母）
        let perf_today = vec![perf("a", "m1", 1, 1, 0, 0)];
        engine.refresh(&perf_rows, &perf_today, &[], &pools, &{
            let mut c = c.clone();
            c.model_daily_limits = limits;
            c
        });

        let a = engine.score_for("a", "m1").unwrap();
        let b = engine.score_for("b", "m1").unwrap();
        assert!((a.headroom - 0.1).abs() < 1e-9, "池余量 0.05 应压到 floor=0.1");
        assert!((b.headroom - 0.9).abs() < 1e-9, "B 无限额 → 模型日限 0.9 生效");
        // 除 headroom 外两轴相同 → B 分数严格更高
        assert!(b.score > a.score);
        // 排序：B 置顶
        let ranked = engine.rank_providers("m1", &["a".to_string(), "b".to_string()]);
        assert_eq!(ranked, vec!["b".to_string(), "a".to_string()]);
    }

    #[test]
    fn penalty_decays_with_recent_errors() {
        let engine = ScoringEngine::new();
        let c = cfg();
        let perf = vec![perf("a", "m1", 50, 40, 50_000, 1_000), perf("b", "m1", 50, 40, 50_000, 1_000)];
        let errs = vec![
            ErrorSummaryRow { provider: "a".into(), model_id: "m1".into(), category: "429".into(), total: 40 },
            ErrorSummaryRow { provider: "b".into(), model_id: "m1".into(), category: "429".into(), total: 0 },
        ];
        engine.refresh(&perf, &[], &errs, &HashMap::new(), &c);
        let a = engine.score_for("a", "m1").unwrap();
        let b = engine.score_for("b", "m1").unwrap();
        assert!(a.penalty < 1.0 && (b.penalty - 1.0).abs() < 1e-9);
        assert!(b.score > a.score);
    }

    #[test]
    fn unscored_candidates_keep_config_order_after_scored() {
        let engine = ScoringEngine::new();
        let perf = vec![perf("z", "m1", 30, 30, 30_000, 3_000)];
        engine.refresh(&perf, &[], &[], &HashMap::new(), &cfg());
        // x/y 无评分 → 保持原顺序垫底；z 有评分置顶
        let ranked = engine.rank_providers("m1", &["x".to_string(), "y".to_string(), "z".to_string()]);
        assert_eq!(ranked, vec!["z".to_string(), "x".to_string(), "y".to_string()]);
    }

    #[test]
    fn min_reliability_floor_demotes_flaky_candidates() {
        let engine = ScoringEngine::new();
        let mut c = cfg();
        c.min_reliability = 0.9; // 高门槛
        let perf = vec![perf("flaky", "m1", 10, 5, 10_000, 500), perf("solid", "m1", 10, 10, 10_000, 500)];
        engine.refresh(&perf, &[], &[], &HashMap::new(), &c);
        let ranked = engine.rank_providers("m1", &["flaky".to_string(), "solid".to_string()]);
        // flaky 低于门槛 → 退到配置顺序位置（此处垫底），solid 置顶
        assert_eq!(ranked, vec!["solid".to_string(), "flaky".to_string()]);
    }
}
