//! Agent 与模型别名配置（2026-11-23 拆分）
use serde::{Deserialize, Serialize};

// ─── Agent ───────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct AgentConfig {
    pub default_model: String,
}

// ─── Model Alias ─────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ModelAlias {
    #[serde(default)]
    pub provider: String,
    pub model: String,
}
