//! Provider 渠道配置（2026-11-23 拆分）
use serde::{Deserialize, Serialize};

// ─── Provider Config ─────────────────────────────────────────────────

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProviderType {
    GithubModels,
    Nvidia,
    Gemini,
    #[serde(rename = "huggingface", alias = "hugging_face")]
    HuggingFace,
    OpenaiCompatible,
    Ollama,
    Cloudflare,
    Anthropic,
}

impl std::fmt::Display for ProviderType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::GithubModels => write!(f, "github_models"),
            Self::Nvidia => write!(f, "nvidia"),
            Self::Gemini => write!(f, "gemini"),
            Self::HuggingFace => write!(f, "huggingface"),
            Self::OpenaiCompatible => write!(f, "openai_compatible"),
            Self::Ollama => write!(f, "ollama"),
            Self::Cloudflare => write!(f, "cloudflare"),
            Self::Anthropic => write!(f, "anthropic"),
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum KeyTier {
    Free,
    Paid,
    #[default]
    Unknown,
}

impl std::fmt::Display for KeyTier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Free => write!(f, "free"),
            Self::Paid => write!(f, "paid"),
            Self::Unknown => write!(f, "unknown"),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum KeyConfig {
    Legacy(String),
    Detailed {
        value: String,
        #[serde(default)]
        tier: KeyTier,
        /// Provider-specific account/project identifier for keys that cannot
        /// share one provider-level base URL, such as Cloudflare Workers AI.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        account_id: Option<String>,
        /// Max requests per minute (None = unlimited). ⑪ 也可写 "30/min"、"5k/min"
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::rate_spec::deserialize_per_min")]
        rpm_limit: Option<u32>,
        /// Max requests per day (None = unlimited). ⑪ 也可写 "10/day"、"2k/day"
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::rate_spec::deserialize_per_day")]
        rpd_limit: Option<u32>,
        /// Max prompt tokens per minute (None = unlimited). ⑪ 也可写 "50k/min"
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::rate_spec::deserialize_per_min")]
        tpm_limit: Option<u32>,
        /// Max tokens per day (None = unlimited). ⑪ 也可写 "2m/day"
        #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::rate_spec::deserialize_per_day")]
        tpd_limit: Option<u32>,
        /// ① 日配额重置时刻的 UTC 偏移（秒），缺省 0=UTC。上游按本地日切配额的
        /// 渠道要如实配置：如 modelscope 按 UTC+8 切日 → 28800。每 key 可配——
        /// 同渠道不同账号口径不同也能表达；不配=旧行为（UTC 切天）。
        #[serde(default, skip_serializing_if = "Option::is_none")]
        daily_reset_utc_offset_secs: Option<i64>,
        /// ⑯ 控制台停用标记。由 `ProviderConfig::disabled_keys` 按 key 指纹
        /// 烘焙进来，不落盘、不写回 keys.yaml（`skip_serializing_if` 保证
        /// 序列化时消失）。停用是控制语义，不是连接信息。
        #[serde(default, skip_serializing_if = "is_false")]
        disabled: bool,
    },
}

impl KeyConfig {
    pub fn value(&self) -> &str {
        match self {
            Self::Legacy(value) | Self::Detailed { value, .. } => value,
        }
    }

    pub fn tier(&self) -> KeyTier {
        match self {
            Self::Legacy(_) => KeyTier::Unknown,
            Self::Detailed { tier, .. } => *tier,
        }
    }

    /// ① 日配额重置的 UTC 偏移（秒）；Legacy 形态无此配置 → UTC（0）
    pub fn daily_reset_utc_offset_secs(&self) -> i64 {
        match self {
            Self::Legacy(_) => 0,
            Self::Detailed { daily_reset_utc_offset_secs, .. } => {
                daily_reset_utc_offset_secs.unwrap_or(0)
            }
        }
    }

    pub fn rpm_limit(&self) -> Option<u32> {
        match self {
            Self::Legacy(_) => None,
            Self::Detailed { rpm_limit, .. } => *rpm_limit,
        }
    }

    pub fn rpd_limit(&self) -> Option<u32> {
        match self {
            Self::Legacy(_) => None,
            Self::Detailed { rpd_limit, .. } => *rpd_limit,
        }
    }

    pub fn tpm_limit(&self) -> Option<u32> {
        match self {
            Self::Legacy(_) => None,
            Self::Detailed { tpm_limit, .. } => *tpm_limit,
        }
    }

    pub fn tpd_limit(&self) -> Option<u32> {
        match self {
            Self::Legacy(_) => None,
            Self::Detailed { tpd_limit, .. } => *tpd_limit,
        }
    }

    pub fn account_id(&self) -> Option<&str> {
        match self {
            Self::Legacy(_) => None,
            Self::Detailed { account_id, .. } => account_id.as_deref(),
        }
    }

    /// ⑯ 控制台停用标记。Legacy 形态没有这个字段（恒为启用）。
    pub fn disabled(&self) -> bool {
        match self {
            Self::Legacy(_) => false,
            Self::Detailed { disabled, .. } => *disabled,
        }
    }

    /// Create a Detailed key config with all rate limits unset.
    pub fn detailed(value: impl Into<String>, tier: KeyTier) -> Self {
        Self::Detailed {
            value: value.into(),
            tier,
            account_id: None,
            rpm_limit: None,
            rpd_limit: None,
            tpm_limit: None,
            tpd_limit: None,
            daily_reset_utc_offset_secs: None,
            disabled: false,
        }
    }
}

/// serde 辅助：`false` 不写进 YAML（`disabled` 是瞬态烘焙结果，不落盘）。
fn is_false(v: &bool) -> bool {
    !*v
}

impl From<String> for KeyConfig {
    fn from(value: String) -> Self {
        Self::Legacy(value)
    }
}

impl From<&str> for KeyConfig {
    fn from(value: &str) -> Self {
        Self::Legacy(value.to_string())
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ProviderConfig {
    #[serde(rename = "type")]
    pub provider_type: ProviderType,
    #[serde(default = "default_true")]
    pub enabled: bool,
    pub base_url: String,
    /// ⑮ 渠道级 key 默认 tier（控制配置，留 config.yaml；连接文件只放 key+url）。
    /// key 条目未写 tier 时继承此值——把「全渠道统一 tier」从逐把 key 配置里解放出来。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_tier: Option<KeyTier>,
    /// ⑮ 渠道级 key 默认 rpm_limit（同上；逐把覆盖仍可用 Detailed 内联形态）
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_rpm_limit: Option<u32>,
    #[serde(default)]
    pub proxy_url: Option<String>,
    /// ⑮ keys 可缺省：key 主体迁到连接文件（keys_file）后由合并逻辑填充
    #[serde(default)]
    pub keys: Vec<KeyConfig>,
    /// ⑯ 控制台停用的 key 指纹（`key-<16hex>`，由 `keyhub::key_fingerprint` 生成）。
    ///
    /// 存指纹而不是明文：config.yaml 里不该出现密钥。控制台直接写这个列表，
    /// 加载时由 `apply_disabled_keys` 烘焙成 `KeyConfig::disabled`，keyhub
    /// 注册时置 `KeyStatus::Disabled`，`reserve_key` 自然跳过。
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub disabled_keys: Vec<String>,
    #[serde(default)]
    pub health_check_model: String,
    #[serde(default = "default_provider_timeout")]
    pub timeout_seconds: u64,
    #[serde(default)]
    pub priority: u32,
    /// Header carrying the credential, when the provider does not accept
    /// `Authorization: Bearer`.
    ///
    /// Configurable rather than hardcoded per provider name: which header a
    /// provider wants is a fact about that provider, and encoding it as a rule in
    /// the adapter means a provider can only be supported by editing code.
    /// OpenCode's endpoint, for example, takes the key in `x-api-key` and answers
    /// `401` for a bearer token. Unset means the OpenAI convention.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_header: Option<String>,
    /// 是否在发往上游前剥离 messages 里的 `reasoning_content` / `reasoning` 字段。
    ///
    /// 部分严格 OpenAI 兼容渠道（如 nvidia）既不认该字段，遇到
    /// `reasoning_content` 会直接 400 `Unsupported parameter(s)`；若客户端在
    /// 同一条消息里重复携带该字段，还会报 `duplicate field`。默认关闭（保持
    /// 原样透传），需要时按渠道显式打开。
    #[serde(default)]
    pub strip_reasoning_content: bool,
    /// 按渠道剥离的请求体字段（白名单）。
    ///
    /// 有些渠道对未知参数零容忍：nvidia 收到 `prompt_cache_key` 直接 400
    /// `Unsupported parameter(s): prompt_cache_key`（实测 glm-5.3-flash 45 次）。
    /// 这类字段不在 OpenAI 规范里，由客户端经 `extra` 透传进来，网关只按渠道
    /// 声明剥离，不自行拼装、不改动未声明的渠道。默认空 = 原样透传。
    #[serde(default)]
    pub strip_extra_fields: Vec<String>,
    /// 流式请求是否注入 `stream_options.include_usage = true`（A1，2026-11-16）。
    ///
    /// OpenAI 兼容渠道的流式响应默认不回 usage 块，token 记账因此长期缺失
    /// （2026-11-16 审计：账本只记到真实用量的约 3%）。注入后上游在流末回
    /// usage，记账/TPM 闸门/token 摊平才能工作。缺省 None = 注入开启；
    /// 传 `false` 关闭（个别不认该参数的渠道可在 config 里关）。
    /// 客户端自带 `stream_options` 时以客户端为准（尊重透传）。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_stream_usage: Option<bool>,
}

pub(super) fn default_true() -> bool {
    true
}
fn default_provider_timeout() -> u64 {
    30
}
