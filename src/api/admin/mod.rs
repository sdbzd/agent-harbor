/// Admin endpoints: configuration management, provider testing, SSE events.
///
/// The module used to be one 3.7k-line file. It is split by domain so a change
/// to key handling and a change to usage reporting land in different files:
///
/// - [`providers`] — proxy, refresh, probe/test, per-provider model toggles
/// - [`keys`] — key add/update/delete/restore/validate and the config.yaml
///   round-trip helpers
/// - [`state`] — masked config, dashboard status, save, key listing, SSE
/// - [`metadata`] — usage, attempts, deployments, capability reporting
/// - [`ops`] — circuit breakers, hot reload, routing groups, available models
pub mod keys;
pub mod metadata;
pub mod ops;
pub mod providers;
pub mod routing;
pub mod state;
pub mod logs;
pub mod usage;
pub mod waste_stats;

pub use keys::*;
pub use metadata::*;
pub use ops::*;
pub use providers::*;
pub use routing::*;
pub use state::*;
pub use logs::*;
pub use waste_stats::key_waste_stats_7d;

/// Admin endpoints: configuration management, provider testing, SSE events.
use axum::response::Json;
use serde::{Deserialize, Serialize};
use serde_json::json;

#[derive(Debug, Deserialize)]
pub struct ProxyUpdateRequest {
    pub proxy_url: Option<String>,
}

#[derive(Debug, Serialize)]
struct ProxyUpdateResponse {
    success: bool,
    provider: String,
    proxy_url: Option<String>,
    restart_required: bool,
    message: String,
}

/// Internal struct for building the available models response.
#[derive(Debug, Default, Serialize)]
struct AvailableModelInfo {
    provider: String,
    model: String,
    #[serde(skip)]
    provider_status: String,
    #[serde(skip)]
    health_check_model: String,
    enabled: bool,
    supported_keys: usize,
    available_keys: usize,
    keys: Vec<(String, Option<u16>, Option<u64>)>,
    errors: std::collections::HashMap<u16, usize>,
    context_window: Option<u32>,
    supports_vision: Option<bool>,
    supports_tools: Option<bool>,
    supports_reasoning: Option<bool>,
    overall_status: String,
}

impl AvailableModelInfo {
    fn compute_overall_status(&self) -> String {
        if !self.enabled {
            return "disabled".to_string();
        }
        if self.supported_keys == 0 {
            return "unavailable".to_string();
        }
        if self.available_keys == 0 {
            // 所有 key 都不可用（限流 / 冷却 / 停用 / 鉴权失败）→ 模型一律不可用。
            // 旧实现这里还判断 has_errors / provider_status，但两个分支返回同一个
            // 值，属于死代码；删掉以免误导后来者以为「有错误」与「无错误」有区别。
            return "unavailable".to_string();
        }
        if self.available_keys < self.supported_keys {
            "partial".to_string()
        } else {
            "available".to_string()
        }
    }

    fn into_json(self) -> serde_json::Value {
        let mut key_details = Vec::new();
        for (key_id, err_status, err_at) in self.keys {
            let mut obj = json!({
                "key_id": key_id,
            });
            if let Some(s) = err_status {
                obj["last_error_status"] = json!(s);
            }
            if let Some(t) = err_at {
                obj["last_error_at"] = json!(t);
            }
            key_details.push(obj);
        }

        json!({
            "provider": self.provider,
            "model": self.model,
            "enabled": self.enabled,
            "supported_keys": self.supported_keys,
            "available_keys": self.available_keys,
            "provider_status": self.provider_status,
            "health_check_model": self.health_check_model,
            "keys": key_details,
            "error_counts": self.errors,
            "context_window": self.context_window,
            "supports_vision": self.supports_vision,
            "supports_tools": self.supports_tools,
            "supports_reasoning": self.supports_reasoning,
            "overall_status": self.overall_status,
        })
    }
}

fn internal_error_response(error: String) -> (axum::http::StatusCode, Json<serde_json::Value>) {
    (
        axum::http::StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "success": false, "error": error })),
    )
}
