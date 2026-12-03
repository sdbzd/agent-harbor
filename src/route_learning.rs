/// Route Learning: Learns strong provider/model failure patterns and disables unsafe routes.
///
/// This module observes routing failures and, when a provider/model/key combination
/// repeatedly fails with the same error category, it records evidence and can
/// automatically disable the model for future routing decisions.
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use dashmap::DashMap;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};


use crate::error::GatewayError;

/// Evidence collected for a specific provider/model/key failure pattern.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RouteLearningEvidence {
    /// Number of times this failure pattern was observed.
    pub count: u32,
    /// The error category (e.g., "rate_limited", "auth_failed", "model_not_found").
    pub error_category: String,
    /// The provider name.
    pub provider: String,
    /// The model ID.
    pub model: String,
    /// The key fingerprint (stable identifier).
    pub key_id: String,
    /// Unix timestamp of the last occurrence.
    pub last_occurred_at: i64,
    /// Whether this evidence has triggered a model disable.
    pub disabled: bool,
}

/// Action taken by route learning after observing a failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteLearningAction {
    /// Evidence recorded but threshold not yet reached.
    Recorded {
        reason: String,
        count: u32,
        threshold: u32,
    },
    /// Model disabled due to repeated failures.
    Disabled { reason: String, count: u32 },
    /// No action taken (e.g., error category not tracked).
    Ignored,
}

/// Route learning state machine.
pub struct RouteLearning {
    /// Evidence per provider/model/key combination.
    /// Key format: "provider:model:key_id"
    evidence: DashMap<String, RouteLearningEvidence>,
    /// Disabled models per provider. Updated when threshold reached.
    disabled_models: Arc<RwLock<HashMap<String, HashSet<String>>>>,
    /// Minimum occurrences before considering disable.
    threshold: u32,
}

impl RouteLearning {
    /// Create a new route learning instance.
    pub fn new() -> Self {
        Self {
            evidence: DashMap::new(),
            disabled_models: Arc::new(RwLock::new(HashMap::new())),
            threshold: 3,
        }
    }

    /// Create from persisted snapshot.
    pub fn from_snapshot(
        snapshot: &HashMap<String, RouteLearningEvidence>,
    ) -> Self {
        let evidence = DashMap::new();
        for (k, v) in snapshot {
            evidence.insert(k.clone(), v.clone());
        }
        Self {
            evidence,
            disabled_models: Arc::new(RwLock::new(HashMap::new())),
            threshold: 3,
        }
    }

    /// Set the disabled models reference (shared with router).
    pub fn set_disabled_models(
        &mut self,
        disabled: Arc<RwLock<HashMap<String, HashSet<String>>>>,
    ) {
        self.disabled_models = disabled;
    }

    /// Observe a chat failure and potentially disable the model.
    ///
    /// Returns the action taken.
    pub fn observe_chat_failure(
        &self,
        provider: &str,
        model: &str,
        error: &GatewayError,
        _disabled_models: &Arc<RwLock<HashMap<String, HashSet<String>>>>,
        sse_tx: Option<&tokio::sync::broadcast::Sender<String>>,
    ) -> RouteLearningAction {
        self.observe_failure(provider, model, None, error, sse_tx)
    }

    /// Runtime callers supply the credential. Entitlement and key failures
    /// are not proof that all accounts on the provider have the same problem.
    pub fn observe_deployment_failure(
        &self,
        provider: &str,
        model: &str,
        api_key: &str,
        error: &GatewayError,
        sse_tx: Option<&tokio::sync::broadcast::Sender<String>>,
    ) -> RouteLearningAction {
        let key_id = crate::keyhub::key_fingerprint(api_key);
        self.observe_failure(provider, model, Some(&key_id), error, sse_tx)
    }

    fn observe_failure(
        &self,
        provider: &str,
        model: &str,
        key_id: Option<&str>,
        error: &GatewayError,
        sse_tx: Option<&tokio::sync::broadcast::Sender<String>>,
    ) -> RouteLearningAction {
        // Shared-pool throttling is a provider-capacity blip, not evidence that
        // this route is broken: never count it toward auto-disable.
        if crate::error::is_upstream_shared_rate_limit_message(&error.to_string()) {
            return RouteLearningAction::Ignored;
        }

        let category = error.category();

        // Categories that prove the *route itself* is unusable, and may
        // therefore disable it once the threshold is reached.
        let persistent = matches!(
            category,
            "model_not_found" | "model_forbidden" | "region_forbidden"
        );

        // Everything below is tracked as evidence only, never as grounds for
        // disabling a route. Rate limits, 5xx and stream glitches are
        // transient; auth/quota failures belong to one key, so disabling the
        // model would take a working route away from every other key.
        let evidence_only = matches!(
            category,
            "rate_limited" | "auth_failed" | "quota_exhausted" | "upstream_error"
                | "malformed_stream" | "empty_response"
        );

        if !persistent && !evidence_only {
            return RouteLearningAction::Ignored;
        }

        // Keep the legacy global representation for callers without a key.
        // Runtime evidence is keyed by a structured tuple to avoid ambiguity
        // in provider/model names containing colons. Never persist raw keys.
        let evidence_key = match key_id {
            Some(id) => format!("deployment:{}", serde_json::json!([provider, model, id, category])),
            None => format!("{}:{}:global", provider, model),
        };

                let now = chrono::Utc::now().timestamp();

                // Check if entry exists before modification
                let existed = self.evidence.get(&evidence_key).is_some();

                // Use entry API to handle both existing and new entries
                let mut action = RouteLearningAction::Ignored;

                self.evidence
                    .entry(evidence_key.clone())
                    .and_modify(|e| {
                // A transient/auth failure is not corroboration of a
                // later model entitlement error. Require same-category evidence.
                if e.error_category != category {
                    e.count = 0;
                    e.disabled = false;
                    e.error_category = category.to_string();
                }
                e.count = e.count.saturating_add(1);
                e.last_occurred_at = now;
                if persistent && key_id.is_none() && e.count >= self.threshold && !e.disabled {
                    e.disabled = true;
                    // 统一启用闸下不再自动禁用：错误证据已记录并通过 UI 提示，
                    // 是否停用由操作者手动裁决（用户铁律：控制点唯一）。
                    action = RouteLearningAction::Disabled {
                        reason: format!("{} threshold reached ({})", category, e.count),
                        count: e.count,
                    };

                    // Broadcast SSE event if channel provided
                    if let Some(tx) = sse_tx {
                        let _ = tx.send(
                            serde_json::json!({
                                "type": "model_disabled",
                                "data": {
                                    "provider": provider,
                                    "model": model,
                                    "reason": format!("Auto-disabled: {} threshold reached ({})", category, e.count),
                                },
                                "timestamp": now,
                            })
                            .to_string(),
                        );
                    }
                } else {
                    action = RouteLearningAction::Recorded {
                        reason: category.to_string(),
                        count: e.count,
                        threshold: self.threshold,
                    };
                }
            })
            .or_insert_with(|| RouteLearningEvidence {
                count: 1,
                error_category: category.to_string(),
                provider: provider.to_string(),
                model: model.to_string(),
                key_id: key_id.unwrap_or("global").to_string(),
                last_occurred_at: now,
                disabled: false,
            });

        // For newly created entries, set action to Recorded
        if !existed {
            action = RouteLearningAction::Recorded {
                reason: category.to_string(),
                count: 1,
                threshold: self.threshold,
            };
        }

        action
    }

    /// Get a snapshot of all evidence for persistence.
    pub fn snapshot(&self) -> HashMap<String, RouteLearningEvidence> {
        self.evidence
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .collect()
    }

    /// Check if a model is disabled for a provider.
    pub fn is_disabled(&self, provider: &str, model: &str) -> bool {
        // 统一启用闸下这是“建议停用”标记（证据阈值已到），不是服务闸——
        // 服务闸是 enabled_models 集合；是否停用由操作者在 UI 手动裁决。
        let evidence_key = format!("{}:{}:global", provider, model);
        self.evidence
            .get(&evidence_key)
            .map(|entry| entry.disabled)
            .unwrap_or(false)
    }

    /// Manually enable a previously disabled model.
    pub fn enable_model(&self, provider: &str, model: &str) {
        let mut disabled = self.disabled_models.write();
        if let Some(set) = disabled.get_mut(provider) {
            set.remove(model);
        }
        // Clear both legacy and credential-specific evidence.
        self.evidence.retain(|_, entry| entry.provider != provider || entry.model != model);
    }

    /// Get all disabled models.
    pub fn get_disabled_models(&self) -> HashMap<String, Vec<String>> {
        self.disabled_models
            .read()
            .iter()
            .map(|(k, v)| (k.clone(), v.iter().cloned().collect()))
            .collect()
    }
}

impl Default for RouteLearning {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::GatewayError;
    use parking_lot::RwLock;
    use std::collections::HashMap;
    use std::sync::Arc;

    fn setup() -> (RouteLearning, Arc<RwLock<HashMap<String, HashSet<String>>>>) {
        let disabled = Arc::new(RwLock::new(HashMap::new()));
        let mut learning = RouteLearning::new();
        learning.set_disabled_models(disabled.clone());
        (learning, disabled)
    }

    #[test]
    fn test_observe_failure_records_evidence() {
        let (learning, _disabled) = setup();
        let error = GatewayError::http_error(429, "rate limited", None);

        let action = learning.observe_chat_failure("openrouter", "model-a", &error, &Arc::new(RwLock::new(HashMap::new())), None);

        match action {
            RouteLearningAction::Recorded { count, .. } => assert_eq!(count, 1),
            _ => panic!("Expected Recorded action"),
        }
    }

    #[test]
    fn test_observe_failure_disables_after_threshold() {
        let disabled = Arc::new(RwLock::new(HashMap::new()));
        let mut learning = RouteLearning::new();
        learning.set_disabled_models(disabled.clone());
        // Only a *persistent* route problem may disable a model.
        let error = GatewayError::http_error(403, "model is not available", None);

        // First two failures - recorded
        for _ in 0..2 {
            learning.observe_chat_failure("openrouter", "model-a", &error, &disabled, None);
        }

        // Third failure - should disable
        let action = learning.observe_chat_failure("openrouter", "model-a", &error, &disabled, None);

        match action {
            RouteLearningAction::Disabled { count, .. } => assert_eq!(count, 3),
            _ => panic!("Expected Disabled action, got {:?}", action),
        }

        // Verify the threshold is marked on the evidence…
        assert!(learning.is_disabled("openrouter", "model-a"));
        // …but the shared disabled map must NOT be written: under the unified
        // enable gate the operator decides disabling manually in the UI.
        assert!(!disabled
            .read()
            .get("openrouter")
            .map(|models| models.contains("model-a"))
            .unwrap_or(false));
    }

    #[test]
    fn test_transient_categories_never_disable_a_model() {
        // Rate limits and 5xx are blips, and auth/quota failures belong to one
        // key: none of them may take a working route away from other keys.
        for error in [
            GatewayError::http_error(429, "rate limited", None),
            GatewayError::http_error(503, "upstream exploded", None),
            GatewayError::http_error(401, "invalid api key", None),
        ] {
            let disabled = Arc::new(RwLock::new(HashMap::new()));
            let mut learning = RouteLearning::new();
            learning.set_disabled_models(disabled.clone());

            for _ in 0..10 {
                let action =
                    learning.observe_chat_failure("openrouter", "model-a", &error, &disabled, None);
                assert_ne!(
                    std::mem::discriminant(&action),
                    std::mem::discriminant(&RouteLearningAction::Disabled {
                        reason: String::new(),
                        count: 0
                    }),
                    "transient error must never disable a model: {error}"
                );
            }

            assert!(
                !learning.is_disabled("openrouter", "model-a"),
                "model must stay enabled after transient failures: {error}"
            );
        }
    }

    #[test]
    fn test_shared_pool_rate_limit_is_not_tracked_at_all() {
        let (learning, disabled) = setup();
        let error = GatewayError::http_error(
            429,
            r#"{"error":{"code":429,"metadata":{"limit_source":"upstream_provider_shared_pool"}}}"#,
            None,
        );

        let action =
            learning.observe_chat_failure("openrouter", "model-a", &error, &disabled, None);

        assert_eq!(action, RouteLearningAction::Ignored);
        assert!(!learning.is_disabled("openrouter", "model-a"));
    }

    #[test]
    fn test_ignored_category_not_tracked() {
        let (learning, _disabled) = setup();
        let error = GatewayError::http_error(400, "bad request", None); // Not a tracked category

        let action = learning.observe_chat_failure("openrouter", "model-a", &error, &Arc::new(RwLock::new(HashMap::new())), None);

        assert_eq!(action, RouteLearningAction::Ignored);
    }

    #[test]
    fn test_snapshot_and_restore() {
        let disabled = Arc::new(RwLock::new(HashMap::new()));
        let mut learning = RouteLearning::new();
        learning.set_disabled_models(disabled.clone());
        let error = GatewayError::http_error(429, "rate limited", None);

        learning.observe_chat_failure("openrouter", "model-a", &error, &disabled, None);

        let snapshot = learning.snapshot();
        assert!(snapshot.contains_key("openrouter:model-a:global"));

        let restored = RouteLearning::from_snapshot(&snapshot);
        assert_eq!(restored.snapshot().len(), 1);
    }

    #[test]
    fn test_enable_model() {
        let disabled = Arc::new(RwLock::new(HashMap::new()));
        let mut learning = RouteLearning::new();
        learning.set_disabled_models(disabled.clone());
        let error = GatewayError::http_error(403, "model is not available", None);

        // Trigger disable
        for _ in 0..3 {
            learning.observe_chat_failure("openrouter", "model-a", &error, &disabled, None);
        }
        assert!(learning.is_disabled("openrouter", "model-a"));

        // Enable
        learning.enable_model("openrouter", "model-a");
        assert!(!learning.is_disabled("openrouter", "model-a"));
        // 自动禁用已移除：共享 disabled_models 全程不应出现该条目。
        assert!(!disabled
            .read()
            .get("openrouter")
            .map(|models| models.contains("model-a"))
            .unwrap_or(false));
    }
    #[test]
    fn transient_evidence_does_not_count_toward_persistent_threshold() {
        let (learning, disabled) = setup();
        let transient = GatewayError::http_error(429, "rate limited", None);
        let persistent = GatewayError::http_error(403, "model is not available", None);
        for _ in 0..5 {
            learning.observe_chat_failure("p", "m", &transient, &disabled, None);
        }
        assert!(matches!(learning.observe_chat_failure("p", "m", &persistent, &disabled, None),
            RouteLearningAction::Recorded { count: 1, .. }));
        assert!(!learning.is_disabled("p", "m"));
    }

    #[test]
    fn deployment_evidence_isolated_and_never_disables_other_keys() {
        let (learning, _) = setup();
        let error = GatewayError::http_error(403, "model is not available", None);
        for _ in 0..5 {
            assert!(matches!(learning.observe_deployment_failure("p", "m", "secret-a", &error, None),
                RouteLearningAction::Recorded { .. }));
        }
        assert!(matches!(learning.observe_deployment_failure("p", "m", "secret-b", &error, None),
            RouteLearningAction::Recorded { count: 1, .. }));
        let snapshot = learning.snapshot();
        assert_eq!(snapshot.len(), 2);
        assert!(!learning.is_disabled("p", "m"));
        assert!(snapshot.values().all(|e| e.key_id != "global" && !e.disabled));
        assert!(!serde_json::to_string(&snapshot).unwrap().contains("secret-"));
        learning.enable_model("p", "m");
        assert!(learning.snapshot().is_empty());
    }

}