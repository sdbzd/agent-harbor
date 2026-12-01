//! CORS 配置（2026-11-23 拆分）
use serde::{Deserialize, Serialize};
use super::{default_cors_origins, default_cors_methods, default_cors_headers};

// ─── CORS ───────────────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CorsConfig {
    #[serde(default = "default_cors_origins")]
    pub allowed_origins: Vec<String>,
    #[serde(default = "default_cors_methods")]
    pub allowed_methods: Vec<String>,
    #[serde(default = "default_cors_headers")]
    pub allowed_headers: Vec<String>,
}

impl Default for CorsConfig {
    fn default() -> Self { Self { allowed_origins: default_cors_origins(), allowed_methods: default_cors_methods(), allowed_headers: default_cors_headers() } }
}
