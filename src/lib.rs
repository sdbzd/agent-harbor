/// free-agent-gateway - Unified AI entry for the Agent ecosystem.
///
/// This is the library root. The binary entry point is in `main.rs`.
pub mod config;
pub mod degradation;
pub mod error;
pub mod metadata;
pub mod circuit_breaker;
pub mod context_compression;
pub mod error_classifier;
pub mod model_allowlist;
/// 控制台日志页的数据面：进程内 `tracing` 环形缓冲（README: GET /admin/logs）
pub mod log_ring;
pub mod live_flow;
pub mod models;

pub mod adaptive;
pub mod api;
pub mod health;
pub mod hot_reload;
pub mod keyhub;
pub mod limit_policy;
pub mod providers;
pub mod provider_rules;
pub mod rate_rules;
pub mod radar;
pub mod rate_spec;
pub mod drift;
pub mod route_learning;
pub mod router;
pub mod scoring;
pub mod state;
pub mod watcher;
mod tinybrain;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Instant;

use dashmap::DashMap;
use parking_lot::RwLock;
use tokio::sync::Semaphore;
use tokio::sync::broadcast;

use health::HealthRegistry;
use keyhub::KeyHub;
use metadata::ModelMetaStore;
use route_learning::RouteLearning;
use router::Router;
use crate::circuit_breaker::CircuitBreakerRegistry;
use crate::state::PersistedState;

/// Application shared context, passed to every handler.
#[derive(Clone)]
/// ── AppState 字段地图（2026-11-23 分组注释；字段顺序/编号裁定注释 ⑩⑭⑰⑱ 保持原位）──
/// ① 配置与持久化   : config, state
/// ② 上游连接与凭据 : http_client, providers, keyhub
/// ③ 路由与放行闸   : router, disabled_models, enabled_models, provider_gates,
///                    fallback_chains, model_fallbacks, scoring, route_learning,
///                    circuit_breaker_registry
/// ④ 可观测与运行态 : health_registry, request/error_counter, mirror_sent/errors,
///                    drift_state, degradation, start_time, sse_tx, logs,
///                    model_meta, provider_rules, hot_reloader, request_semaphore,
///                    _sync_handle
pub struct AppState {
    pub config: crate::config::LiveConfig,
    /// Persisted state (key states, cooldowns, etc.)
    pub state: Arc<RwLock<PersistedState>>,
    /// Shared HTTP client
    // ═══ ② 上游连接与凭据 ═══
    pub http_client: reqwest::Client,
    /// Registered provider instances
    pub providers: Arc<DashMap<String, providers::BoxedProvider>>,
    /// Key management
    pub keyhub: Arc<KeyHub>,
    /// Request router
    // ═══ ③ 路由主链（闸字段见下）═══
    pub router: Arc<Router>,
    /// Health registry
    // ═══ ④ 可观测与运行态 ═══
    pub health_registry: Arc<HealthRegistry>,
    /// Total request counter
    pub request_counter: Arc<AtomicU64>,
    /// Total error counter
    pub error_counter: Arc<AtomicU64>,
    /// ⑩ 镜像计数：已发/影子侧失败（主路径失败不计入这里）
    pub mirror_sent: Arc<AtomicU64>,
    pub mirror_errors: Arc<AtomicU64>,
    /// ⑭ 目录漂移防御状态（探活计数/疑似/摘除标记；非配置态，重启重置可接受）
    pub drift_state: Arc<crate::drift::DriftState>,
    /// Server start time
    pub start_time: Instant,
    /// SSE broadcast channel for real-time dashboard events
    pub sse_tx: broadcast::Sender<String>,
    /// 控制台日志页的环形缓冲（最近 N 条 tracing 事件；重启后清空）
    pub logs: Arc<log_ring::LogRing>,
    /// Per-provider disabled model IDs (provider_name -> set of model_ids)
    // ═══ ③ 放行与回退闸 ═══
    pub disabled_models: Arc<RwLock<HashMap<String, HashSet<String>>>>,
    /// 统一启用闸：操作者启用的模型 id 集（唯一服务闸；空集=fail-open 未裁决）。
    pub enabled_models: Arc<RwLock<HashSet<String>>>,
    /// ⑰ 渠道级放行名单（唯一事实源；语义见 PersistedState.provider_gates 注释）
    pub provider_gates: Arc<RwLock<HashMap<String, Vec<String>>>>,
    /// ④ 命名回退链（运行时表）：链名 → 成员顺序；解析与回退共用（中文注释见 PersistedState）
    pub fallback_chains: Arc<RwLock<HashMap<String, Vec<String>>>>,
    /// 兜底模型规则(可视化配置):触发模型 → 备选链。唯一事实源(初始值来自
    /// config.yaml,state.json 持久覆盖);chat 兜底链与 adaptive 证据都读它。
    pub model_fallbacks: Arc<RwLock<HashMap<String, Vec<crate::config::ModelAlias>>>>,
    /// 全局降级状态机（健康渠道比例过低→降级；UI/health 如实报告）
    pub degradation: Arc<crate::degradation::Degradation>,
    /// 路由评分引擎（⑬）：后台刷新快照，Scored 策略据此选起点
    pub scoring: Arc<crate::scoring::ScoringEngine>,
    /// Model metadata database (auto-learning from experience)
    pub model_meta: Option<ModelMetaStore>,
    /// 渠道规则库（provider-rules.db）：同步间隔/端点/限额/恢复策略的唯一事实源，
    /// 全部迁出代码（用户裁定 2026-11-17）；admin API 可读写，改库即生效。
    pub provider_rules: Arc<crate::provider_rules::ProviderRuleStore>,
    /// Learns strong provider/model failure patterns and disables unsafe routes.
        pub route_learning: Arc<RouteLearning>,
        /// Circuit breaker registry for per-provider/key/model fault isolation
        pub circuit_breaker_registry: Arc<CircuitBreakerRegistry>,
        /// Hot reload: watches config.yaml and applies provider/key changes
        pub hot_reloader: Option<Arc<crate::hot_reload::HotReloader>>,
        /// Bounds total in-flight HTTP requests, including streaming requests.
        pub request_semaphore: Arc<Semaphore>,
    /// Symbol used to track the sync scheduler handle.
    pub _sync_handle: Arc<parking_lot::Mutex<Option<tokio::task::JoinHandle<()>>>>,
}

/// ⑰ 渠道级准入判定（fail-closed，用户裁定 2026-11-02）：
/// 渠道 enabled ∧ 该渠道名单含模型。名单缺失/空=不对外（渠道开着也一样）。
/// 全局 enabled_models 退役：仅保留持久化兼容，准入不再读。
pub fn model_permitted_on(state: &AppState, provider: &str, model: &str) -> bool {
    let channel_on = state
        .config
        .load()
        .providers
        .get(provider)
        .map(|p| p.enabled)
        .unwrap_or(false);
    if !channel_on || provider_blocked_by_disabled_group(state, provider) {
        return false;
    }
    if model_blocked_by_disabled_group(state, model) {
        return false;
    }
    // ⑰修订（用户裁定 2026-11-02）：gates 是**例外机制**——渠道未配置名单
    // （无键）=**不放行**；显式配置名单才对外（名单含模型或手写 "*" 通配）。
    // 显式空数组=操作者明确全禁。防扣费防线=对想管控的渠道配置名单。
    state
        .provider_gates
        .read()
        .get(provider)
        .map(|list| list.iter().any(|m| m == model || m == "*"))
        .unwrap_or(false)
}

/// ⑱ 组闸：模型命中任一**停用**的模型组 → 不放行
pub fn model_blocked_by_disabled_group(state: &AppState, model: &str) -> bool {
    state
        .config
        .load()
        .adaptive_routing
        .routing_groups
        .values()
        .any(|g| !g.enabled && g.matches_model(model))
}

/// ⑱ 组闸：渠道命中任一**停用**的渠道组 → 渠道不参与路由
pub fn provider_blocked_by_disabled_group(state: &AppState, provider: &str) -> bool {
    state
        .config
        .load()
        .adaptive_routing
        .routing_groups
        .values()
        .any(|g| !g.enabled && g.contains_provider(provider))
}

/// ⑰ 「模型是否被任一渠道放行」（跨渠道视角：链成员过滤/旧全局闸替代）
pub fn model_permitted_anywhere(state: &AppState, model: &str) -> bool {
    // ⑰修订：存在一个「配置了名单且含该模型」的 enabled 渠道即可
    let cfg = state.config.load();
    let gates = state.provider_gates.read();
    model_permitted_in_snapshot(&cfg, &gates, model)
}

pub(crate) fn model_permitted_in_snapshot(
    cfg: &crate::config::Config,
    gates: &std::collections::HashMap<String, Vec<String>>,
    model: &str,
) -> bool {
    let disabled = cfg.adaptive_routing.routing_groups.values().filter(|g| !g.enabled);
    if disabled.clone().any(|g| g.matches_model(model)) {
        return false;
    }
    cfg.providers.iter().any(|(name, p)| {
        if !p.enabled || disabled.clone().any(|g| g.contains_provider(name.as_str())) {
            return false;
        }
        gates
            .get(name.as_str())
            .map(|list| list.iter().any(|m| m == model || m == "*"))
            .unwrap_or(false)
    })
}
