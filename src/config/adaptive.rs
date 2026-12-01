//! 自适应路由/模型路由组配置（2026-11-23 拆分）
use serde::{Deserialize, Serialize};
use super::*;

    // ─── Adaptive Routing ────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AdaptiveRoutingConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub allow_paid: bool,
    #[serde(default = "default_adaptive_candidate_limit")]
    pub candidate_limit: usize,
    #[serde(default = "default_adaptive_learning_window_days")]
    pub learning_window_days: i64,
    #[serde(default)]
    pub auto_models: HashMap<String, AutoModelConfig>,
    #[serde(default)]
    pub agent_profiles: HashMap<String, AdaptiveAgentProfile>,
    #[serde(default)]
    pub routing_groups: HashMap<String, RoutingGroupConfig>,
    /// ㉒ 模型→组/渠道偏好（匹配模型后候选重排；缺省=纯 auto）
    #[serde(default)]
    pub model_routing: std::collections::HashMap<String, ModelRoutingConfig>,
    /// 自动路由排除名单（减法闸，用户 2026-11-10 裁定）。
    ///
    /// 只保留一份放行清单（`provider_gates`），自动模式在它之上再减一层：
    /// 放行清单里、但用户明确不参与自动路由的模型。默认空 = 全部参与。
    /// 条目写 `model` 或 `provider/model` 均可。
    ///
    /// 用减法而不是加法：新增模型默认参与，不会因为忘记勾选而静默消失。
    #[serde(default)]
    pub exclude_models: Vec<String>,
    /// 全自动兜底的总时长预算（毫秒）。
    ///
    /// 旧实现只有 `candidate_limit` 一个上限：20 个候选 × 首包 30s 超时，
    /// 最坏情况要 10 分钟才放弃。用户要求「在所有 key 消耗完成前，不会有任何
    /// 模型无响应或者被阻断」——但「消耗完」不等于「无限等」。
    /// 这个预算到点后，剩余候选不再尝试，直接返回最后一个错误。
    /// 0 = 不设上限（兼容旧行为）。
    #[serde(default = "default_adaptive_max_total_ms")]
    pub max_total_ms: u64,
}

/// 全自动兜底总预算默认值：3 分钟。
///
/// 3 分钟足够覆盖「6 个模型 × 每个模型 2 把 key」的完整轮次（约 12 次尝试，
/// 每次首包 30s 内），又不会让用户对着一个卡住的请求等 10 分钟。
fn default_adaptive_max_total_ms() -> u64 {
    180_000
}

impl Default for AdaptiveRoutingConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            allow_paid: false,
            candidate_limit: default_adaptive_candidate_limit(),
            learning_window_days: default_adaptive_learning_window_days(),
            auto_models: HashMap::new(),
            model_routing: std::collections::HashMap::new(),
            agent_profiles: HashMap::new(),
            routing_groups: HashMap::new(),
            exclude_models: Vec::new(),
            max_total_ms: default_adaptive_max_total_ms(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct AutoModelConfig {
    #[serde(default)]
    pub task: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AdaptiveAgentProfile {
    /// Agent 分组启停（用户 2026-11-04）：false → 该 agent 路由 404，
    /// 且不参与自适应候选偏好（配置保留，等价批量拉闸）。缺省 true 兼容旧配置。
    #[serde(default = "default_group_enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub default_auto_model: String,
    #[serde(default)]
    pub preferred_tasks: Vec<String>,
    #[serde(default)]
    pub provider_groups: Vec<String>,
}

impl Default for AdaptiveAgentProfile {
    fn default() -> Self {
        Self {
            enabled: true,
            default_auto_model: String::new(),
            preferred_tasks: Vec::new(),
            provider_groups: Vec::new(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct RoutingGroupConfig {
    /// ⑱ 组启停（用户 2026-11-02）：停用组 → 组内渠道/模型整体不参与路由
    /// （等价批量拉闸，配置保留；缺省 true 兼容旧配置）。
    #[serde(default = "default_group_enabled")]
    pub enabled: bool,
    #[serde(default)]
    pub providers: Vec<String>,
    /// 组内模型成员（自由勾选）：精确 id、`前缀*`、`*后缀`、`provider/*`
    #[serde(default)]
    pub models: Vec<String>,
    /// ㉓ 组级覆盖「是否允许收费档进候选」（用户 2026-11-05：每个组可以有
    /// 自己的路由配置，默认可跟全局）。Some=本组生效，None=跟随全局 allow_paid。
    /// 只在请求明确归属唯一组时生效（ProviderGroup 作用域，或只引用一个组的
    /// agent）；跨多组 / 未指定组时跟随全局，不发明优先级规则。
    #[serde(default)]
    pub allow_paid: Option<bool>,
    /// ㉓ 组级覆盖「单次请求最多尝试候选数」。Some=本组生效，None=跟随全局。
    /// 生效条件同 allow_paid。注意：candidate_limit 此前只在诊断视图生效、
    /// 真实兜底路径没读它，本次一并接到请求路径 —— 配了不再谎报。
    #[serde(default)]
    pub candidate_limit: Option<usize>,
}

fn default_group_enabled() -> bool {
    true
}

impl RoutingGroupConfig {
    /// 模型是否命中本组成员（通配：前缀*/后缀*/精确；`p/*` 匹配渠道前缀形态）
    pub fn matches_model(&self, model: &str) -> bool {
        self.models.iter().any(|pat| {
            if let Some(pre) = pat.strip_suffix('*') {
                model.starts_with(pre)
            } else if let Some(suf) = pat.strip_prefix('*') {
                model.ends_with(suf)
            } else {
                model == pat
            }
        })
    }

    pub fn contains_provider(&self, provider: &str) -> bool {
        self.providers.iter().any(|p| p == provider)
    }

    /// 组级覆盖解析：Some 用本组的，None 用全局的。
    pub fn eff_allow_paid(&self, global: bool) -> bool {
        self.allow_paid.unwrap_or(global)
    }

    pub fn eff_candidate_limit(&self, global: usize) -> usize {
        self.candidate_limit.unwrap_or(global)
    }
}

/// ㉒ 模型→路由偏好（用户 2026-11-02）：候选先按偏好组/渠道重排，
/// 其余照旧走 auto 全自动兜底——手动意图优先，学习评分在偏好范围内生效。
#[derive(Debug, Clone, Deserialize, Serialize, Default)]
pub struct ModelRoutingConfig {
    /// 匹配键支持 `前缀*` / `*后缀` / 精确 / `provider/*` 形态
    #[serde(default)]
    pub preferred_groups: Vec<String>,
    #[serde(default)]
    pub preferred_providers: Vec<String>,
}

fn default_adaptive_candidate_limit() -> usize {
    20
}

fn default_adaptive_learning_window_days() -> i64 {
    7
}
