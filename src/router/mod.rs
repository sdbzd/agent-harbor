//! Router module for free-agent-gateway.
//!
//! This module handles routing requests to the appropriate provider and model.
//!
//! Handles:
//! - Model alias resolution
//! - Agent-aware routing
//! - Provider fallback chain
//! - Routing strategies (round-robin, random, least-failed, priority)
//! - Model discovery and refresh
//! - Chat completion with automatic fallback

pub mod chat;
mod stream;
mod bookkeeping;
pub mod core;
pub mod discovery;
pub mod resolution;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize};

use dashmap::DashMap;
use parking_lot::RwLock;


use crate::circuit_breaker::CircuitBreakerRegistry;
use crate::error::GatewayError;
use crate::keyhub::KeyHub;
use crate::metadata::ModelMetaStore;
use crate::providers::BoxedProvider;
use crate::route_learning::RouteLearning;


#[allow(dead_code)] // Reserved for candidate-order instrumentation
static ROUTER_CANDIDATE_COUNTER: AtomicU64 = AtomicU64::new(0);
#[allow(dead_code)] // Reserved: cross-provider fallback guard
const ALLOW_UNVERIFIED_CROSS_PROVIDER_FALLBACK: bool = false;

/// Recheck the exact provider/model release at the point of admission. An
/// already reserved upstream attempt can finish after withdrawal, but a cached
/// candidate may not reserve another key or dispatch a fallback.
pub(crate) fn reserve_released_key(
    gates: &RwLock<HashMap<String, Vec<String>>>,
    keyhub: &KeyHub,
    provider: &str,
    model: &str,
    key: &str,
    estimate: u64,
    explicit_alias: Option<&str>,
) -> crate::error::GatewayResult<Option<crate::keyhub::InFlightGuard>> {
    let gates = gates.read();
    if !gates.get(provider).is_some_and(|models| models.iter().any(|m| m == model || m == "*" || Some(m.as_str()) == explicit_alias)) {
        return Err(GatewayError::ModelNotAllowed(model.to_string()));
    }
    Ok(keyhub.reserve_key_with_tokens(provider, key, estimate))
}

/// The normalized compatibility route requires both exact names on its own
/// provider. The existing gates-to-pool lock order makes authorization and
/// the exact free catalog check part of the same reservation.
pub(super) fn reserve_normalized_key(
    gates: &RwLock<HashMap<String, Vec<String>>>,
    keyhub: &KeyHub,
    provider: &str,
    raw: &str,
    canonical: &str,
    key: &str,
    estimate: u64,
) -> crate::error::GatewayResult<Option<crate::keyhub::InFlightGuard>> {
    let gates = gates.read();
    if !gates.get(provider).is_some_and(|models| {
        models.iter().any(|m| m == raw) && models.iter().any(|m| m == canonical)
    }) {
        return Err(GatewayError::ModelNotAllowed(canonical.to_owned()));
    }
    Ok(keyhub.reserve_exact_free_key(provider, key, estimate, canonical))
}

/// Keep a previously supported release by its exact configured alias, but
/// never carry that permission to a fallback provider or a different model.
pub(super) fn matching_release_alias<'a>(
    config: &crate::config::LiveConfig,
    requested: &'a str,
    provider: &str,
    canonical: &str,
) -> Option<&'a str> {
    let config = config.load();
    if let Some(alias) = config.models.get(requested) {
        return (alias.provider == provider && alias.model == canonical).then_some(requested);
    }
    requested.split_once('/').filter(|(p, m)| *p == provider && *m == canonical).map(|_| requested)
}

/// The main router.
pub struct Router {
    config: crate::config::LiveConfig,
    providers: Arc<DashMap<String, BoxedProvider>>,
    keyhub: Arc<KeyHub>,
    pub disabled_models: Arc<RwLock<HashMap<String, HashSet<String>>>>,
    /// 统一启用闸：操作者启用的模型 id 集。空集 = 未裁决（放行所有，fail-open）。
    pub enabled_models: Arc<RwLock<HashSet<String>>>,
    /// ⑰ 渠道级放行名单（唯一事实源；AppState.provider_gates 的路由侧引用）
    pub provider_gates: Arc<RwLock<HashMap<String, Vec<String>>>>,
    /// ④ 命名回退链（auto:<name> → 成员顺序表）：解析期展开 + 回退期取链，
    /// 成员统一过启用闸（铁律）。UI 经 /admin/routing/chains 维护，落盘 state.json。
    pub fallback_chains: Arc<RwLock<HashMap<String, Vec<String>>>>,
    /// 兜底模型规则(与 AppState.model_fallbacks 同一 Arc,UI 可编辑、热生效)
    pub model_fallbacks: Arc<RwLock<HashMap<String, Vec<crate::config::ModelAlias>>>>,
    /// 全局降级状态机：降级期间回退尝试不再放宽 key 探测（只走已验证健康的 key）。
    pub degradation: Arc<crate::degradation::Degradation>,
    /// 路由评分引擎（⑬）：内存快照，Scored 策略据此选起点；见 src/scoring.rs。
    pub scoring: Arc<crate::scoring::ScoringEngine>,
    /// Model metadata store for auto-learning from failures (optional).
    model_meta: Option<ModelMetaStore>,
    /// Runtime learning for strong provider/model routing failures.
    route_learning: Arc<RouteLearning>,
    /// Circuit breaker registry for per-provider/key/model fault isolation.
    circuit_breaker_registry: Arc<CircuitBreakerRegistry>,
    /// Rotates the provider a request starts from under `RoundRobin`.
    ///
    /// Provider selection walks the configured fallback order from the top, so
    /// without a cursor every request starts at the same provider and the "rotate"
    /// strategy never actually rotates: one provider takes all the traffic while an
    /// equally capable sibling sits idle.
    round_robin_cursor: AtomicUsize,
    pub(crate) tinybrain: Option<Arc<crate::tinybrain::Shadow>>,
}

impl Router {
    /// ⑰ 「模型是否被任一渠道放行」（链成员过滤用）
    pub fn model_permitted_anywhere(&self, model: &str) -> bool {
        // ⑰修订：未配置名单的 enabled 渠道=不放行
        let cfg = self.config.load();
        let gates = self.provider_gates.read();
        // ⑱ 组闸（Router 侧：用自身 config，不依赖 AppState）
        if self
            .config
            .load()
            .adaptive_routing
            .routing_groups
            .values()
            .any(|g| !g.enabled && g.matches_model(model))
        {
            return false;
        }
        cfg.providers.iter().any(|(name, p)| {
            let group_off = self
                .config
                .load()
                .adaptive_routing
                .routing_groups
                .values()
                .any(|g| !g.enabled && g.contains_provider(name.as_str()));
            if !p.enabled || group_off {
                return false;
            }
            gates
                .get(name.as_str())
                .map(|list| list.iter().any(|m| m == model || m == "*"))
                .unwrap_or(false)
        })
    }

    /// Create a new router.
    pub fn new(
        config: crate::config::LiveConfig,
        providers: Arc<DashMap<String, BoxedProvider>>,
        keyhub: Arc<KeyHub>,
        disabled_models: Arc<RwLock<HashMap<String, HashSet<String>>>>,
        enabled_models: Arc<RwLock<HashSet<String>>>,
        provider_gates: Arc<RwLock<HashMap<String, Vec<String>>>>,
        fallback_chains: Arc<RwLock<HashMap<String, Vec<String>>>>,
        model_fallbacks: Arc<RwLock<HashMap<String, Vec<crate::config::ModelAlias>>>>,
        degradation: Arc<crate::degradation::Degradation>,
        scoring: Arc<crate::scoring::ScoringEngine>,
        model_meta: Option<ModelMetaStore>,
        route_learning: Arc<RouteLearning>,
        circuit_breaker_registry: Arc<CircuitBreakerRegistry>,
    ) -> Self {
        Self {
            config,
            providers,
            keyhub,
            disabled_models,
            fallback_chains,
            model_fallbacks,
            enabled_models,
            provider_gates,
            degradation,
            scoring,
            model_meta,
            route_learning,
            circuit_breaker_registry,
            round_robin_cursor: AtomicUsize::new(0),
            tinybrain: None,
        }
    }

    /// Initialize the test-branch shadow worker for the gateway process.
    pub async fn with_tinybrain_shadow(mut self) -> Self {
        self.tinybrain = crate::tinybrain::Shadow::from_env().await;
        self
    }

    pub async fn shutdown_tinybrain_shadow(&self) {
        if let Some(shadow) = &self.tinybrain {
            shadow.shutdown().await;
        }
    }

    fn learn_from_failed_chat_attempt(
        &self,
        request_id: &str,
        provider: &str,
        model: &str,
        api_key: &str,
        error: &GatewayError,
    ) {
        match self.route_learning.observe_deployment_failure(
            provider,
            model,
            api_key,
            error,
            None,
        ) {
            crate::route_learning::RouteLearningAction::Recorded {
                reason,
                count,
                threshold,
            } => {
                tracing::info!(
                    request_id,
                    provider,
                    model,
                    reason,
                    count,
                    threshold,
                    "Route learning recorded failure evidence"
                );
            }
            crate::route_learning::RouteLearningAction::Disabled { reason, count } => {
                tracing::warn!(
                    request_id,
                    provider,
                    model,
                    reason,
                    count,
                    "Route learning disabled model for future routing"
                );
            }
            crate::route_learning::RouteLearningAction::Ignored => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::router::core::{
        has_openrouter_suffix, is_openrouter_aggregate_model, model_for_resolved_provider,
        strip_or_suffixes,
    };

    #[test]
    fn normalized_reservation_requires_both_exact_gates_and_current_free_key_catalog() {
        use super::*;
        use crate::config::{KeyConfig, KeyTier, RoutingConfig};

        let hub = KeyHub::new(RoutingConfig::default());
        let provider = "mock";
        let raw = "mock/unit-model:free";
        let canonical = "mock/unit-model";
        let key = "free-key";
        let paid = "paid-key";
        hub.register_provider(provider, vec![
            KeyConfig::detailed(key, KeyTier::Free),
            KeyConfig::detailed(paid, KeyTier::Paid),
        ]);
        hub.update_models(provider, key, vec![canonical.to_owned()]);
        hub.update_models(provider, paid, vec![canonical.to_owned()]);
        let gates = RwLock::new(HashMap::new());
        let reserve = |key| reserve_normalized_key(&gates, &hub, provider, raw, canonical, key, 1);
        for model_list in [vec![raw], vec![canonical], vec!["*"]] {
            gates.write().insert(provider.to_owned(), model_list.into_iter().map(str::to_owned).collect());
            assert!(matches!(reserve(key), Err(GatewayError::ModelNotAllowed(_))));
        }
        gates.write().insert(provider.to_owned(), vec![raw.to_owned(), canonical.to_owned()]);
        assert!(reserve(paid).unwrap().is_none());
        hub.update_models(provider, key, vec!["other/unit-model".to_owned()]);
        assert!(reserve(key).unwrap().is_none());
        hub.update_models(provider, key, vec![canonical.to_owned()]);
        let lease = reserve(key).unwrap();
        assert!(lease.is_some());
        gates.write().get_mut(provider).unwrap().retain(|name| name != raw);
        assert!(matches!(reserve(key), Err(GatewayError::ModelNotAllowed(_))));
        drop(lease);
    }

    #[test]
    fn test_strip_or_suffixes() {
        assert_eq!(strip_or_suffixes("model:free"), "model");
        assert_eq!(strip_or_suffixes("model:paid"), "model");
        assert_eq!(strip_or_suffixes("model:extended"), "model");
        assert_eq!(strip_or_suffixes("model:beta"), "model:beta");
    }

    #[test]
    fn test_has_openrouter_suffix() {
        assert!(has_openrouter_suffix("model:free"));
        assert!(has_openrouter_suffix("model:paid"));
        assert!(!has_openrouter_suffix("model:beta"));
        assert!(!has_openrouter_suffix("model"));
    }

    #[test]
    fn test_is_openrouter_aggregate_model() {
        assert!(is_openrouter_aggregate_model("openrouter/model"));
        assert!(is_openrouter_aggregate_model("openai/gpt-4"));
        assert!(!is_openrouter_aggregate_model("nvidia/model"));
    }

    #[test]
    fn test_model_for_resolved_provider() {
        assert_eq!(
            model_for_resolved_provider("openrouter", "model:free"),
            "model:free"
        );
        assert_eq!(
            model_for_resolved_provider("nvidia", "model:free"),
            "nvidia/model"
        );
        assert_eq!(
            model_for_resolved_provider("nvidia", "nvidia/model:free"),
            "nvidia/model"
        );
    }
}
