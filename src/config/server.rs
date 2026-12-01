//! HTTP 服务参数（2026-11-23 拆分）
use serde::{Deserialize, Serialize};

// ─── Server ─────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ServerConfig {
    #[serde(default = "default_host")]
    pub host: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default = "default_log_level")]
    pub log_level: String,
    #[serde(default = "default_timeout")]
    pub request_timeout: u64,
    #[serde(default = "default_sse_keepalive")]
    pub sse_keepalive: u64,
    #[serde(default = "default_max_request_body_bytes")]
    pub max_request_body_bytes: usize,
    #[serde(default = "default_max_concurrent_requests")]
    pub max_concurrent_requests: usize,
}

fn default_host() -> String {
    "127.0.0.1".into()
}
fn default_port() -> u16 {
    9000
}
fn default_log_level() -> String {
    "info".into()
}
fn default_timeout() -> u64 {
    120
}
fn default_sse_keepalive() -> u64 {
    15
}
fn default_max_request_body_bytes() -> usize {
    4 * 1024 * 1024
}
fn default_max_concurrent_requests() -> usize {
    64
}
