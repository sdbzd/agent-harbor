//! 上游巡检配置（2026-11-23 拆分）
use serde::{Deserialize, Serialize};
use super::default_true;

// ─── Watcher ────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct WatcherConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub startup_check: bool,
    #[serde(default = "default_watcher_interval")]
    pub interval_seconds: u64,
    #[serde(default = "default_watcher_min_interval")]
    pub min_interval_seconds: u64,
    #[serde(default = "default_watcher_jitter_percent")]
    pub jitter_percent: f64,
    #[serde(default = "default_watcher_timeout")]
    pub check_timeout_seconds: u64,
}

fn default_watcher_interval() -> u64 {
    7200
}
fn default_watcher_min_interval() -> u64 {
    7200
}
fn default_watcher_jitter_percent() -> f64 {
    0.5
}
fn default_watcher_timeout() -> u64 {
    10
}

impl Default for WatcherConfig {
    fn default() -> Self { Self { enabled: default_true(), startup_check: false, interval_seconds: default_watcher_interval(), min_interval_seconds: default_watcher_min_interval(), jitter_percent: default_watcher_jitter_percent(), check_timeout_seconds: default_watcher_timeout() } }
}
