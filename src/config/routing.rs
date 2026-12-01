//! 路由/重试/熔断/质量闸/镜像配置（2026-11-23 拆分）
use serde::{Deserialize, Serialize};
use super::*;
use super::default_true;

// ─── Routing ────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RoutingStrategy {
    RoundRobin,
    Random,
    LeastFailed,
    LeastRate,
    /// 评分路由（⑬）：按 ScoringEngine 快照（可靠×速度×智能×配额余量×错误惩罚）选起点；
    /// 候选无评分/低于门槛时退回配置顺序。规则细节见 src/scoring.rs（独立策略模块）。
    Scored,
    Priority,
    /// Load balance across multiple targets with weights
    LoadBalance,
    /// Sequential fallback chain
    Fallback,
    /// Conditional routing based on request properties
    Conditional,
}

impl std::str::FromStr for RoutingStrategy {
    type Err = GatewayError;
    fn from_str(s: &str) -> GatewayResult<Self> {
        match s {
            "round_robin" => Ok(Self::RoundRobin),
            "random" => Ok(Self::Random),
            "least_failed" => Ok(Self::LeastFailed),
            "least_rate" => Ok(Self::LeastRate),
            "priority" => Ok(Self::Priority),
            "load_balance" => Ok(Self::LoadBalance),
            "fallback" => Ok(Self::Fallback),
            "conditional" => Ok(Self::Conditional),
            _ => Err(GatewayError::Config(format!(
                "Unknown routing strategy: {s}"
            ))),
        }
    }
}

/// Retry configuration for a routing strategy.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RetryConfig {
    #[serde(default = "default_retry_attempts")]
    pub attempts: u32,
    #[serde(default = "default_retry_backoff")]
    pub backoff: RetryBackoff,
    /// Status codes that trigger a retry
    #[serde(default = "default_retry_on_status_codes")]
    pub on_status_codes: Vec<u16>,
    /// Whether to honor Retry-After header from upstream
    #[serde(default = "default_true")]
    pub honor_retry_after: bool,
    /// Maximum total retry time across all attempts
    #[serde(default = "default_retry_max_total_time")]
    pub max_total_time_seconds: u64,
}

fn default_retry_attempts() -> u32 { 3 }
fn default_retry_backoff() -> RetryBackoff { RetryBackoff::ExponentialJitter }
fn default_retry_on_status_codes() -> Vec<u16> { vec![429, 500, 502, 503, 504] }
fn default_retry_max_total_time() -> u64 { 60 }

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RetryBackoff {
    Fixed,
    Exponential,
    ExponentialJitter,
}

impl Default for RetryBackoff {
    fn default() -> Self { RetryBackoff::ExponentialJitter }
}

impl RetryBackoff {
    pub fn compute_delay(&self, attempt: u32, base_ms: u64) -> Duration {
        match self {
            RetryBackoff::Fixed => Duration::from_millis(base_ms),
            RetryBackoff::Exponential => Duration::from_millis(base_ms.saturating_mul(2u64.saturating_pow(attempt.min(63)))),
            RetryBackoff::ExponentialJitter => {
                use rand::Rng;
                let exp_delay = base_ms.saturating_mul(2u64.saturating_pow(attempt.min(63)));
                let jitter = rand::thread_rng().gen_range(0..=exp_delay / 2);
                Duration::from_millis(exp_delay.saturating_add(jitter))
            }
        }
    }
}

/// Circuit breaker configuration per provider.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct CircuitBreakerConfig {
    #[serde(default = "default_cb_failure_threshold")]
    pub failure_threshold: u32,
    #[serde(default = "default_cb_success_threshold")]
    pub success_threshold: u32,
    #[serde(default = "default_cb_timeout_seconds")]
    pub timeout_seconds: u64,
    #[serde(default = "default_cb_half_open_requests")]
    pub half_open_max_requests: u32,
    /// ⑧ 半开探测窗口（秒）——活锁自救窗口，与运行时版同义
    #[serde(default = "default_cb_probe_window")]
    pub half_open_probe_window_secs: u64,
    /// ⑥ per-kind 熔断阈值覆盖（键=ErrorKind serde 名，如 "rate_limit_transient"）。
    /// 缺省空表=用代码内缺省（429 容忍 2 次、Quota/Auth 1 次即断等）。
    /// 想放宽 429：{"rate_limit_transient": 5}——分级容忍由操作者配置，不硬编码。
    #[serde(default)]
    pub per_kind_threshold: std::collections::HashMap<String, u32>,
    /// ⑥ per-kind 冷却时长覆盖（秒）。缺省空表=代码内缺省（Quota 1h/Auth 24h/429 20s 等）。
    #[serde(default)]
    pub per_kind_cooldown: std::collections::HashMap<String, u64>,
    /// ⑥ per-provider 覆盖：渠道名 → 该渠道的熔断配置（部分字段可省，省略=全局值）。
    /// 用于「某渠道就是慢/爱 429」的现实差异；缺省空表=所有渠道同一套。
    #[serde(default)]
    pub provider_overrides: std::collections::HashMap<String, CircuitBreakerConfig>,
}

fn default_cb_failure_threshold() -> u32 { 5 }
fn default_cb_success_threshold() -> u32 { 2 }
fn default_cb_timeout_seconds() -> u64 { 60 }
fn default_cb_half_open_requests() -> u32 { 3 }
fn default_cb_probe_window() -> u64 { 120 }

/// ⑮ key 管理文件缺省名（与 config.yaml 同目录；见 Config.keys_file 注释）
pub(super) fn default_keys_file() -> String {
    "keys.yaml".to_string()
}

/// ⑥ config 版熔断配置 → 运行时版：缺省值全部继承代码内 Default（稳定优先：
/// config 里没写的字段不产生行为变化），再把 config 里显式写的 per-kind/
/// per-provider 覆盖叠加。ErrorKind serde 名与枚举名一致（serde 自动派生）。
pub fn to_runtime_breaker_config(cfg: &CircuitBreakerConfig) -> crate::circuit_breaker::CircuitBreakerConfig {
    use crate::error_classifier::ErrorKind;
    let mut rt = crate::circuit_breaker::CircuitBreakerConfig::default();
    rt.failure_threshold = cfg.failure_threshold;
    rt.success_threshold = cfg.success_threshold;
    rt.timeout_seconds = cfg.timeout_seconds;
    rt.half_open_max_requests = cfg.half_open_max_requests;
    for (kind, v) in &cfg.per_kind_threshold {
        if let Ok(k) = serde_json::from_value::<ErrorKind>(serde_json::Value::String(kind.clone())) {
            rt.per_kind_threshold.insert(k, *v);
        } else {
            tracing::warn!(kind = %kind, "Unknown error kind in breaker per_kind_threshold; ignored");
        }
    }
    for (kind, v) in &cfg.per_kind_cooldown {
        if let Ok(k) = serde_json::from_value::<ErrorKind>(serde_json::Value::String(kind.clone())) {
            rt.per_kind_cooldown.insert(k, *v);
        } else {
            tracing::warn!(kind = %kind, "Unknown error kind in breaker per_kind_cooldown; ignored");
        }
    }
    rt
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            failure_threshold: default_cb_failure_threshold(),
            success_threshold: default_cb_success_threshold(),
            timeout_seconds: default_cb_timeout_seconds(),
            half_open_max_requests: default_cb_half_open_requests(),
            half_open_probe_window_secs: default_cb_probe_window(),
            per_kind_threshold: std::collections::HashMap::new(),
            per_kind_cooldown: std::collections::HashMap::new(),
            provider_overrides: std::collections::HashMap::new(),
        }
    }
}

/// Target for load balancing or fallback.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RoutingTarget {
    /// Provider name
    pub provider: String,
    /// Model name (optional, overrides request model)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Weight for load balancing (0-100)
    #[serde(default = "default_weight")]
    pub weight: u32,
    /// Priority for fallback (lower = tried first)
    #[serde(default = "default_priority")]
    pub priority: u32,
    /// Per-target retry config (optional, inherits from strategy)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<RetryConfig>,
    /// Per-target circuit breaker config (optional)
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub circuit_breaker: Option<CircuitBreakerConfig>,
    /// Conditions for conditional routing (e.g., "task:coding", "model:vision")
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub condition: Option<String>,
}

fn default_weight() -> u32 { 100 }
fn default_priority() -> u32 { 100 }

/// Completion evidence expected from an upstream SSE chat adapter.
#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum StreamEndPolicy {
    /// Standard or compatible upstream: accept DONE or clean EOF after finish reasons.
    #[default]
    FinishOrDone,
    /// Require an explicit terminal marker.
    StrictDone,
    /// Operator opt-in for known EOF-only providers. Plain text only; never tool calls.
    CleanEofText,
}

/// Enhanced routing configuration with strategies, targets, and fallback chains.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RoutingConfig {
    /// Optional provider-scoped allowlist of exact model IDs confirmed free by the operator.
    #[serde(default)]
    pub confirmed_free_models: std::collections::HashMap<String, Vec<String>>,
    #[serde(default = "default_routing_strategy")]
    pub strategy: RoutingStrategy,
    /// ㉔ per-key 并发上限（0=不限）。免费渠道按上游单账号并发限制配置
    /// （如 OpenRouter :free ≈2）。acquire 时超限 key 与冷却 key 同等跳过。
    #[serde(default)]
    pub max_key_concurrency: u32,
    /// 评分路由策略（⑬）：权重/门槛/配额/惩罚等易变规则集中于此，热加载生效。
    /// 详见 src/scoring.rs 模块头注释（设计原则与已知简化）。
    #[serde(default)]
    pub scoring: crate::scoring::ScoringConfig,
    /// ⑩ 流量镜像/静默实验：主请求完成后按 sample_rate 抽样发影子网关，
    /// 响应只记录不返回、失败不影响主路径。⚠ 镜像消耗影子渠道真实额度——
    /// 缺省全关，是否开/抽样率由操作者手动控制（单一控制点）。
    #[serde(default)]
    pub mirror: MirrorConfig,
    /// ⑭ 目录漂移防御：免费名单以天/周为单位轮换（实证见调研存档 2026-11），
    /// 低频探活启用集模型，连续目录下线证据→疑似→自动摘除。缺省全关；
    /// 探活消耗渠道真实额度（1 token/模型/周期），周期/批量由操作者控制。
    #[serde(default)]
    pub drift_guard: DriftGuardConfig,
    /// ⑤ 流中停滞超时（秒）：流式响应首包之后，连续该秒数没有任何新 chunk 即判定
    /// 上游停滞。此时客户端已收到部分输出，无法透明切换渠道——记录 Timeout 失败、
    /// 临时冷却该 key 并终止流（不静默挂死）。缺省 90s；agnes 等慢渠道主要慢在
    /// 首包（由 FIRST_CHUNK_TIMEOUT=30s 兜住），流中停滞多半是真卡死。
    #[serde(default = "default_stall_timeout_secs")]
    pub stall_timeout_secs: u64,
    /// Per-provider stream completion overrides. Absent providers use FinishOrDone.
    #[serde(default, skip_serializing_if = "std::collections::HashMap::is_empty")]
    pub stream_end_policies: std::collections::HashMap<String, StreamEndPolicy>,
    /// 输出质量闸门（`/auto` 专用）：`/auto` 的候选池混着低能力免费模型，
    /// 它们死循环 / 空正文时上游仍返回 HTTP 200。没有这道闸门，网关会把
    /// 不可用正文原样透传给客户端。详见 `src/adaptive/quality.rs` 模块头。
    /// ⚠️ 不要挪到 `/v1`：用户明确要求 `/v1` 精确匹配语义不变。
    #[serde(default)]
    pub quality_guard: QualityGuardConfig,
    /// Targets for load_balance/fallback/conditional modes
    #[serde(default)]
    pub targets: Vec<RoutingTarget>,
    /// Fallback chain (used when strategy is single/load_balance and all targets fail)
    #[serde(default)]
    pub fallback: Vec<String>, // provider names
    #[serde(default = "default_fail_threshold")]
    pub fail_threshold: u32,
    #[serde(default = "default_transient_key_cooldown")]
    pub transient_key_cooldown_seconds: u64,
    #[serde(default = "default_cooldown")]
    pub cooldown_seconds: u64,
    #[serde(default = "default_provider_aggregate_cooldown")]
    pub provider_aggregate_cooldown_seconds: u64,
    /// F1（11-14 复盘）：同 key 连续内容废冷却阈值（默认 2，比 fail_threshold 严一档）。
    #[serde(default = "default_quality_threshold")]
    pub quality_threshold: u32,
    #[serde(default = "default_auto_discover")]
    pub auto_discover: bool,
    /// Global retry configuration
    #[serde(default)]
    pub retry: Option<RetryConfig>,
    /// Global circuit breaker configuration
    #[serde(default)]
    pub circuit_breaker: Option<CircuitBreakerConfig>,
    /// Enable streaming failover (experimental)
        #[serde(default)]
        pub streaming_failover: bool,
    }

    fn default_routing_strategy() -> RoutingStrategy {
        // ㉓ 池内 key 默认 least_rate（用户裁定 2026-11-04）：按四轴用量百分比
        // 挑余量最大的 key——多 key 自动摊平、限速前移避让、配额大者多扛。
        // 对照集核实：LiteLLM usage-based-routing 同机制（其性能顾虑仅因
        // Redis 多实例集中计数；我们单进程内存计数零开销）。单 key 渠道无差别。
        RoutingStrategy::LeastRate
    }

/// ⑤ 流中停滞超时缺省值：90 秒（见 RoutingConfig.stall_timeout_secs 注释）
fn default_stall_timeout_secs() -> u64 {
    90
}

/// 输出质量闸门配置（`/auto` 专用）。
///
/// ⚠️ 这不是可选装饰：`/auto` 的候选池里混着低能力免费模型，它们死循环时
/// 上游仍返回 HTTP 200。详见 `src/adaptive/quality.rs` 模块头。
#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
pub struct QualityGuardConfig {
    /// 总闸：缺省 true。
    #[serde(default = "default_quality_guard_enabled")]
    pub enabled: bool,
    /// 流式提交前缓冲多少正文字符（给重复检测留窗口）。
    #[serde(default = "default_quality_min_chars")]
    pub min_chars: usize,
    /// 同一片段连续出现多少次判为重复。
    #[serde(default = "default_quality_repeat_threshold")]
    pub repeat_threshold: u32,
    /// 重复检测窗口（字符）。
    #[serde(default = "default_quality_window_chars")]
    pub window_chars: usize,
    /// 流式缓冲的最长等待（毫秒）。到点即提交，不再等 `min_chars`。
    ///
    /// ⚠️ 必须存在：短回复（< `min_chars`）如果只等字符数，会一直缓冲到流结束，
    /// 客户端就完全看不到流式效果。这个上限是「首字延迟」的唯一兜底。
    #[serde(default = "default_quality_max_wait_ms")]
    pub max_wait_ms: u64,
}

impl Default for QualityGuardConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            min_chars: 500,
            repeat_threshold: 3,
            window_chars: 2000,
            max_wait_ms: 800,
        }
    }
}

fn default_quality_guard_enabled() -> bool {
    true
}
fn default_quality_min_chars() -> usize {
    500
}
fn default_quality_repeat_threshold() -> u32 {
    3
}
fn default_quality_window_chars() -> usize {
    2000
}
fn default_quality_max_wait_ms() -> u64 {
    // 800ms：短回复不会整段卡住，同时给重复检测留出足够窗口。
    // ⚠️ 不要调成 0 —— 那等于关掉流式缓冲，质量闸门失效。
    800
}

/// ⑭ 目录漂移防御配置（见 RoutingConfig.drift_guard 注释；⚠ 开启即消耗探活额度）
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DriftGuardConfig {
    /// 总闸：缺省 false——不开 = 零消耗、零行为
    #[serde(default)]
    pub enabled: bool,
    /// 探活周期（秒）；缺省 3600（1h，依据：名单以天为单位漂移，1-6h 合理）
    #[serde(default = "default_drift_probe_interval")]
    pub probe_interval_secs: u64,
    /// 每周期每渠道探几个模型（轮转覆盖全目录）；缺省 1
    #[serde(default = "default_drift_probe_batch")]
    pub probe_batch_size: usize,
    /// 探活请求 token 上限；缺省 1
    #[serde(default = "default_drift_max_tokens")]
    pub max_tokens: u32,
    /// 探活超时（秒）；缺省 15
    #[serde(default = "default_drift_probe_timeout")]
    pub probe_timeout_secs: u64,
    /// 连续漂移几次 → 疑似下线；缺省 2
    #[serde(default = "default_drift_suspect")]
    pub suspect_after_failures: u32,
    /// 疑似后再漂移几轮 → 自动摘除；缺省 3（总容忍 = 2+3 = 5 轮漂移证据）
    #[serde(default = "default_drift_remove")]
    pub remove_after_suspects: u32,
    /// ⑧ 冷却懒探测主动版（子开关，缺省关）：keyhub 对 Probing 态 key
    /// （冷却已到期、等真实请求验活）后台低频 1-token 主动验活，成功提前
    /// 回 Available——用户请求不再承担「撞上冷却尾」的验证成本。
    #[serde(default)]
    pub cooldown_probe: CooldownProbeConfig,
}

/// ⑧ 冷却懒探测配置（见 DriftGuardConfig.cooldown_probe）
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CooldownProbeConfig {
    #[serde(default)]
    pub enabled: bool,
    /// 探测周期（秒）；缺省 600——Probing key 每分钟心跳里按此间隔试
    #[serde(default = "default_cp_interval")]
    pub interval_secs: u64,
    /// 探活 token 上限；缺省 1
    #[serde(default = "default_drift_max_tokens")]
    pub max_tokens: u32,
}

impl Default for CooldownProbeConfig {
    fn default() -> Self {
        Self { enabled: false, interval_secs: default_cp_interval(), max_tokens: 1 }
    }
}
fn default_cp_interval() -> u64 { 600 }

impl Default for DriftGuardConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            probe_interval_secs: default_drift_probe_interval(),
            probe_batch_size: default_drift_probe_batch(),
            max_tokens: default_drift_max_tokens(),
            probe_timeout_secs: default_drift_probe_timeout(),
            suspect_after_failures: default_drift_suspect(),
            remove_after_suspects: default_drift_remove(),
            cooldown_probe: CooldownProbeConfig::default(),
        }
    }
}
fn default_drift_probe_interval() -> u64 { 3600 }
fn default_drift_probe_batch() -> usize { 1 }
fn default_drift_max_tokens() -> u32 { 1 }
fn default_drift_probe_timeout() -> u64 { 15 }
fn default_drift_suspect() -> u32 { 2 }
fn default_drift_remove() -> u32 { 3 }

/// ⑩ 流量镜像配置（见 RoutingConfig.mirror 注释；⚠ 开启即消耗影子渠道额度）
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MirrorConfig {
    /// 总闸：缺省 false——不开 = 零消耗、零行为
    #[serde(default)]
    pub enabled: bool,
    /// 影子网关基地址（openai-compat，如 http://127.0.0.1:8080）；空 = 关闭
    #[serde(default)]
    pub target_base_url: String,
    /// 影子网关的 key（明文策略，与渠道 key 同规）
    #[serde(default)]
    pub target_api_key: String,
    /// 抽样率 0.0~1.0（按 request_id 稳定抽样，重试不抖动）；缺省 0.05
    #[serde(default = "default_mirror_sample_rate")]
    pub sample_rate: f64,
    /// 影子请求超时（秒）；缺省 10——影子慢不应拖出主路径日志噪音
    #[serde(default = "default_mirror_timeout_secs")]
    pub timeout_secs: u64,
}

impl Default for MirrorConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            target_base_url: String::new(),
            target_api_key: String::new(),
            sample_rate: default_mirror_sample_rate(),
            timeout_secs: default_mirror_timeout_secs(),
        }
    }
}

/// ⑩ 缺省抽样率：5%（免费渠道额度有限，宁少勿多）
fn default_mirror_sample_rate() -> f64 {
    0.05
}

/// ⑩ 缺省影子超时：10 秒
fn default_mirror_timeout_secs() -> u64 {
    10
}
    fn default_fail_threshold() -> u32 {
        3
    }
    fn default_cooldown() -> u64 {
        600
    }
    fn default_transient_key_cooldown() -> u64 {
        60
    }
    fn default_provider_aggregate_cooldown() -> u64 {
        120
    }
    /// F1（11-14 复盘）：同 key 连续内容废（http200 但正文不可用）多少次后
    /// 把该 key 短暂冷却。比 fail_threshold(3) 严一档——废输出的「成功」具有
    /// 欺骗性（不计入 HTTP 失败却烧 attempt 预算），代价不对称。
    fn default_quality_threshold() -> u32 {
        2
    }
    fn default_auto_discover() -> bool {
        true
    }

    impl Default for RoutingConfig {
        fn default() -> Self {
            Self {
                confirmed_free_models: std::collections::HashMap::new(),
                strategy: default_routing_strategy(),
                max_key_concurrency: 0,
                scoring: crate::scoring::ScoringConfig::default(),
                stall_timeout_secs: default_stall_timeout_secs(),
                stream_end_policies: std::collections::HashMap::new(),
                quality_guard: QualityGuardConfig::default(),
                mirror: MirrorConfig::default(),
                drift_guard: DriftGuardConfig::default(),
                targets: Vec::new(),
                fallback: Vec::new(),
                fail_threshold: default_fail_threshold(),
                cooldown_seconds: default_cooldown(),
                transient_key_cooldown_seconds: default_transient_key_cooldown(),
                provider_aggregate_cooldown_seconds: default_provider_aggregate_cooldown(),
                quality_threshold: default_quality_threshold(),
                auto_discover: default_auto_discover(),
                retry: None,
                circuit_breaker: None,
                streaming_failover: false,
            }
        }
    }
