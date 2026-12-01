//! 上下文压缩配置（2026-11-23 拆分）
use serde::{Deserialize, Serialize};

// ─── Context Compression ───────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ContextCompressionConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default = "default_context_compression_command")]
    pub command: String,
    #[serde(default = "default_context_compression_min_message_tokens")]
    pub min_message_tokens: u32,
    #[serde(default = "default_context_compression_timeout_seconds")]
    pub timeout_seconds: u64,
    /// Opt-in exact-content cache in RAM only (bounded to 8 MiB).
    #[serde(default)]
    pub cache_enabled: bool,
}

impl Default for ContextCompressionConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            command: default_context_compression_command(),
            min_message_tokens: default_context_compression_min_message_tokens(),
            timeout_seconds: default_context_compression_timeout_seconds(),
            cache_enabled: false,
        }
    }
}

fn default_context_compression_command() -> String {
    "rtk".into()
}

fn default_context_compression_min_message_tokens() -> u32 {
    2_000
}

fn default_context_compression_timeout_seconds() -> u64 {
    3
}
