use std::collections::{HashMap, HashSet};
use std::env;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::error::{GatewayError, GatewayResult};
pub mod server;
pub mod logging;
pub mod compression;
pub mod routing;
pub mod adaptive;
pub mod agents;
pub mod provider;
pub mod watcher;
pub mod state;
pub mod cors;
pub mod auth;
pub mod loading;
pub mod live;

pub use server::*;
pub use logging::*;
pub use compression::*;
pub use routing::*;
pub use adaptive::*;
pub use agents::*;
pub use provider::*;
pub use watcher::*;
pub use state::*;
pub use cors::*;
pub use auth::*;
pub use loading::*;
pub use live::*;

use routing::default_keys_file;

// ─── Top-level config ───────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Config {
    pub server: ServerConfig,
    /// 连接文件指针（默认 "keys.yaml"，用户裁定 2026-11-02 修订）。
    /// **keys 文件 = 连接信息**：渠道名 + api_key/api_keys + base_url——
    /// 录入新渠道只需这几行；tier/限速/日重置偏移等是**动态配置**
    /// （state.json/keyhub 动态 API/UI），写进 keys 文件会被拒绝（提示走动态侧）。
    /// keys.yaml 的 base_url 覆盖 config.yaml 同名渠道的（连接以录入为准）。
    /// 未在 config.yaml 定义的渠道→忽略+告警（连接文件不创建渠道行为定义）。
    #[serde(default = "default_keys_file")]
    pub keys_file: String,
    #[serde(default)]
    pub routing: RoutingConfig,
    #[serde(default)]
    pub fallback: Vec<String>,
    #[serde(default)]
    pub agents: HashMap<String, AgentConfig>,
    #[serde(default)]
    pub models: HashMap<String, ModelAlias>,
    #[serde(default)]
    pub model_fallbacks: HashMap<String, Vec<ModelAlias>>,
    pub providers: HashMap<String, ProviderConfig>,
    #[serde(default)]
    pub watcher: WatcherConfig,
    #[serde(default)]
    pub state: StateConfig,
    #[serde(default)]
    pub cors: CorsConfig,
    #[serde(default)]
    pub adaptive_routing: AdaptiveRoutingConfig,
    /// 全局降级状态机配置（借鉴 freellmapi degradation；缺省启用，阈值见 DegradationConfig::default）
    #[serde(default)]
    pub degradation: crate::degradation::DegradationConfig,
    #[serde(default)]
    pub context_compression: ContextCompressionConfig,
    #[serde(default)]
    pub logging: LoggingConfig,
    #[serde(default)]
    pub auth: AuthConfig,
}

#[cfg(test)]
mod keys_file_tests {
    use super::*;

    /// ⑮ 端到端：config.yaml 指针 + keys.yaml 合并——渠道在 config 定义、key 在
    /// keys.yaml 定义；未定义渠道被忽略；文件缺失=跳过（向后兼容）
    #[test]
    fn merge_keys_file_e2e() {
        let dir = std::env::temp_dir().join("fgw_keys_file_test");
        let _ = std::fs::create_dir_all(&dir);
        let cfg_path = dir.join("config.yaml");
        let kf_path = dir.join("keys.yaml");
        std::fs::write(&cfg_path, r#"
server:
  host: "127.0.0.1"
  port: 19099
keys_file: "keys.yaml"
providers:
  modelscope:
    type: openai_compatible
    base_url: "https://api.example.com/v1"
    keys: []
"#).unwrap();
        std::fs::write(&kf_path, r#"
providers:
  modelscope:
    base_url: "https://override.example.com/v1"
    api_keys:
      - sk-real-key
      - sk-real-key-2
  ghost_provider:
    api_key: sk-orphan
"#).unwrap();
        let cfg = Config::load(cfg_path.to_str().unwrap()).expect("load with keys file");
        let ms = cfg.providers.get("modelscope").unwrap();
        assert_eq!(ms.keys.len(), 2);
        assert_eq!(ms.keys[0].value(), "sk-real-key");
        // 连接信息以 keys 文件为准：base_url 被覆盖
        assert_eq!(ms.base_url, "https://override.example.com/v1");
        // ghost_provider 未在 config.yaml providers 节定义 → 被忽略（不创建渠道）
        assert!(!cfg.providers.contains_key("ghost_provider"));
        // 文件缺失 = 跳过合并；此时 modelscope 无 key → validate 拒绝（证明
        // 第一段的 key 确实来自 keys.yaml 而非 config 自身）
        let _ = std::fs::remove_file(&kf_path);
        assert!(Config::load(cfg_path.to_str().unwrap()).is_err());
        let _ = std::fs::remove_file(&cfg_path);
    }

    /// ⑮修订：keys 文件混入动态配置字段（tier/限速）→ 拒绝加载并指路
    #[test]
    fn rejects_dynamic_fields_in_connection_file() {
        let dir = std::env::temp_dir().join("fgw_keys_file_dyn_test");
        let _ = std::fs::create_dir_all(&dir);
        let cfg_path = dir.join("config.yaml");
        let kf_path = dir.join("keys.yaml");
        std::fs::write(&cfg_path, r#"
server:
  host: "127.0.0.1"
  port: 19099
keys_file: "keys.yaml"
providers:
  modelscope:
    type: openai_compatible
    base_url: "https://api.example.com/v1"
    keys: []
"#).unwrap();
        std::fs::write(&kf_path, r#"
providers:
  modelscope:
    api_key: sk-xxx
    keys:
      - value: sk-yyy
        tier: free
"#).unwrap();
        let err = Config::load(cfg_path.to_str().unwrap()).unwrap_err();
        assert!(err.to_string().contains("dynamic-config field"), "{err}");
        let _ = std::fs::remove_file(&cfg_path);
        let _ = std::fs::remove_file(&kf_path);
    }
}
