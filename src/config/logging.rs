//! 日志配置（2026-11-23 拆分）
use serde::{Deserialize, Serialize};
use super::default_true;

// ─── Logging ─────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LoggingConfig {
    #[serde(default = "default_true")]
    pub file_enabled: bool,
    #[serde(default = "default_log_directory")]
    pub directory: String,
    #[serde(default = "default_log_file_prefix")]
    pub file_prefix: String,
    #[serde(default = "default_log_retention_days")]
    pub retention_days: u64,
    #[serde(default = "default_log_max_total_mb")]
    pub max_total_mb: u64,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            file_enabled: true,
            directory: default_log_directory(),
            file_prefix: default_log_file_prefix(),
            retention_days: default_log_retention_days(),
            max_total_mb: default_log_max_total_mb(),
        }
    }
}

fn default_log_directory() -> String {
    "logs".into()
}

fn default_log_file_prefix() -> String {
    "gateway.log".into()
}

fn default_log_retention_days() -> u64 {
    14
}

fn default_log_max_total_mb() -> u64 {
    256
}
