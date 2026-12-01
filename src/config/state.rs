//! 状态持久化配置（2026-11-23 拆分）
use serde::{Deserialize, Serialize};

// ─── State ──────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct StateConfig {
    #[serde(default = "default_save_interval")]
    pub save_interval_seconds: u64,
    #[serde(default = "default_state_file")]
    pub state_file: String,
    #[serde(default = "default_models_cache_file")]
    pub models_cache_file: String,
}

fn default_save_interval() -> u64 {
    30
}
fn default_state_file() -> String {
    "state.json".into()
}
fn default_models_cache_file() -> String {
    "models.cache".into()
}

impl Default for StateConfig {
    fn default() -> Self { Self { save_interval_seconds: default_save_interval(), state_file: default_state_file(), models_cache_file: default_models_cache_file() } }
}
