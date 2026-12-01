//! 配置装载辅助：env 展开/keys 文件校验（2026-11-23 拆分）
use super::*;

// ─── Load helpers ────────────────────────────────────────────────────

/// Expand `${VAR_NAME}` patterns in a string using environment variables.
pub fn expand_env_vars(s: &str) -> String {
    // Scan the original input only. Values containing `${...}` are literal,
    // not recursively expanded (and cannot cause an infinite loop).
    let mut result = String::with_capacity(s.len());
    let mut remaining = s;
    while let Some(start) = remaining.find("${") {
        result.push_str(&remaining[..start]);
        let tail = &remaining[start + 2..];
        let Some(end) = tail.find('}') else {
            result.push_str(&remaining[start..]);
            return result;
        };
        result.push_str(&env::var(&tail[..end]).unwrap_or_default());
        remaining = &tail[end + 1..];
    }
    result.push_str(remaining);
    result
}

/// Expand only YAML scalar strings, after parsing. Credentials are data, not
/// YAML syntax: a quote or newline in an environment value cannot inject keys.
fn parse_expanded_yaml(content: &str) -> GatewayResult<serde_yaml::Value> {
    fn expand(value: &mut serde_yaml::Value) {
        match value {
            serde_yaml::Value::String(s) => *s = expand_env_vars(s),
            serde_yaml::Value::Sequence(values) => values.iter_mut().for_each(expand),
            serde_yaml::Value::Mapping(values) => values.iter_mut().for_each(|(_, v)| expand(v)),
            _ => {}
        }
    }
    let mut value: serde_yaml::Value = serde_yaml::from_str(content)
        .map_err(|e| GatewayError::Config(format!("YAML parse error at {:?}", e.location())))?;
    expand(&mut value);
    Ok(value)
}

impl Config {
    /// Validate cross-field configuration invariants after YAML parsing.
    pub fn validate(&self) -> GatewayResult<()> {
        if (!is_loopback_host(&self.server.host) || !self.auth.allow_loopback_anonymous)
            && self.auth.management().is_none() {
            return Err(GatewayError::Config("management token required for this listener/auth policy".into()));
        }
        if self.auth.management_token.as_ref().is_some_and(|v| v.trim().is_empty())
            || self.auth.inference_token.as_ref().is_some_and(|v| v.trim().is_empty()) {
            return Err(GatewayError::Config("configured auth token is empty (check environment variables)".into()));
        }
        if self.state.save_interval_seconds == 0 || self.state.state_file.trim().is_empty()
            || self.state.models_cache_file.trim().is_empty() {
            return Err(GatewayError::Config("state paths and save interval must be nonempty/nonzero".into()));
        }
        if self.watcher.enabled && (self.watcher.interval_seconds == 0 || self.watcher.check_timeout_seconds == 0) {
            return Err(GatewayError::Config("enabled watcher requires positive intervals and timeout".into()));
        }
        if self.server.port == 0 {
            return Err(GatewayError::Config(
                "server.port must be greater than 0".into(),
            ));
        }
        if self.server.request_timeout == 0 {
            return Err(GatewayError::Config(
                "server.request_timeout must be greater than 0".into(),
            ));
        }
        if self.server.sse_keepalive == 0 {
            return Err(GatewayError::Config(
                "server.sse_keepalive must be greater than 0".into(),
            ));
        }
        if self.server.max_request_body_bytes == 0 {
            return Err(GatewayError::Config(
                "server.max_request_body_bytes must be greater than 0".into(),
            ));
        }
        if self.server.max_concurrent_requests == 0 {
            return Err(GatewayError::Config(
                "server.max_concurrent_requests must be greater than 0".into(),
            ));
        }
        if self.providers.is_empty() {
            return Err(GatewayError::Config(
                "at least one provider must be configured".into(),
            ));
        }

        for (provider, models) in &self.routing.confirmed_free_models {
            if !self.providers.contains_key(provider) {
                return Err(GatewayError::Config(format!(
                    "confirmed_free_models references unknown provider '{provider}'"
                )));
            }
            if models.iter().any(|model| model.is_empty() || model.trim() != model || model == "*") {
                return Err(GatewayError::Config(format!(
                    "confirmed_free_models for '{provider}' requires exact nonempty model IDs"
                )));
            }
        }

        for provider in &self.fallback {
            if !self.providers.contains_key(provider) {
                return Err(GatewayError::Config(format!(
                    "fallback provider '{provider}' is not configured"
                )));
            }
        }

        for (alias_name, alias) in &self.models {
            if alias.model.trim().is_empty() {
                return Err(GatewayError::Config(format!(
                    "model alias '{alias_name}' must specify a model"
                )));
            }
            if !alias.provider.trim().is_empty() && !self.providers.contains_key(&alias.provider) {
                return Err(GatewayError::Config(format!(
                    "model alias '{alias_name}' references unknown provider '{}'",
                    alias.provider
                )));
            }
        }

        for (model, fallbacks) in &self.model_fallbacks {
            if model.trim().is_empty() {
                return Err(GatewayError::Config(
                    "model_fallbacks keys must not be empty".into(),
                ));
            }
            for fallback in fallbacks {
                if fallback.provider.trim().is_empty() {
                    return Err(GatewayError::Config(format!(
                        "model_fallbacks for '{model}' must specify a provider"
                    )));
                }
                if !self.providers.contains_key(&fallback.provider) {
                    return Err(GatewayError::Config(format!(
                        "model_fallbacks for '{model}' references unknown provider '{}'",
                        fallback.provider
                    )));
                }
                if fallback.model.trim().is_empty() {
                    return Err(GatewayError::Config(format!(
                        "model_fallbacks for '{model}' must specify a model"
                    )));
                }
            }
        }

        for (agent_name, agent) in &self.agents {
            if agent.default_model.trim().is_empty() {
                return Err(GatewayError::Config(format!(
                    "agent '{agent_name}' must specify default_model"
                )));
            }
        }

        for (name, provider) in &self.providers {
            if provider.base_url.trim().is_empty() {
                return Err(GatewayError::Config(format!(
                    "provider '{name}' must specify base_url"
                )));
            }
            // Do not echo URLs: they may contain credentials in malformed input.
            let valid_url = url::Url::parse(&provider.base_url).ok().is_some_and(|u|
                matches!(u.scheme(), "http" | "https") && u.host_str().is_some()
                    && u.username().is_empty() && u.password().is_none() && u.fragment().is_none());
            if !valid_url {
                return Err(GatewayError::Config(format!("provider '{name}' requires an HTTP(S) base_url without embedded credentials or fragments")));
            }
            if let Some(proxy) = provider.proxy_url.as_deref().filter(|v| !v.trim().is_empty()) {
                if reqwest::Proxy::all(proxy).is_err() {
                    return Err(GatewayError::Config(format!("provider '{name}' has invalid proxy_url")));
                }
            }
            if provider.timeout_seconds == 0 {
                return Err(GatewayError::Config(format!(
                    "provider '{name}' timeout_seconds must be greater than 0"
                )));
            }

            if !provider.enabled {
                continue;
            }
            if provider.keys.is_empty() {
                return Err(GatewayError::Config(format!(
                    "enabled provider '{name}' must configure at least one key"
                )));
            }

            let mut seen_keys = HashSet::new();
            for key in &provider.keys {
                if !(-86399..=86399).contains(&key.daily_reset_utc_offset_secs()) {
                    return Err(GatewayError::Config(format!("provider '{name}' has invalid daily reset offset")));
                }
                let value = key.value();
                if value.trim().is_empty() {
                    return Err(GatewayError::Config(format!(
                        "provider '{name}' contains an empty key"
                    )));
                }
                if !seen_keys.insert(value) {
                    return Err(GatewayError::Config(format!(
                        "provider '{name}' contains duplicate keys"
                    )));
                }
            }
        }

        Ok(())
    }

    /// Load configuration from a YAML file, expanding environment variables.
    pub fn load(path: &str) -> GatewayResult<Self> {
        let content = std::fs::read_to_string(path)
            .map_err(|e| GatewayError::Config(format!("Cannot read config {path}: {e}")))?;
        let expanded = parse_expanded_yaml(&content)?;
        let mut config: Config = serde_yaml::from_value(expanded)
            .map_err(|e| GatewayError::Config(format!("YAML parse error at {:?}", e.location())))?;
        config.merge_keys_file(path)?;
        config.bake_channel_key_defaults();
        config.apply_disabled_keys();
        config.validate()?;
        Ok(config)
    }

    /// 合并 key 管理文件（config.keys_file，缺省 config 同目录 keys.yaml）。
    /// 职责边界（用户裁定 2026-11-01）：key 文件只管理 key——结构为
    /// `providers: { 渠道名: { keys: [...] } }`；渠道若未在 config.yaml 定义，
    /// 忽略+告警（key 文件不创建渠道）。文件不存在=跳过（keys 仍可留在
    /// config.yaml，向后兼容），两处同渠道并存时 keys.yaml 优先（拆分态）。
    fn merge_keys_file(&mut self, config_path: &str) -> GatewayResult<()> {
        if self.keys_file.trim().is_empty() {
            return Ok(());
        }
        let kf_path = std::path::Path::new(config_path)
            .parent()
            .unwrap_or(std::path::Path::new("."))
            .join(self.keys_file.trim());
        let content = match std::fs::read_to_string(&kf_path) {
            Ok(c) => c,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => {
                return Err(GatewayError::Config(format!(
                    "Cannot read keys file {}: {e}",
                    kf_path.display()
                )))
            }
        };
        let parsed = parse_expanded_yaml(&content)?;
        let Some(providers) = parsed.get("providers").and_then(|v| v.as_mapping()) else {
            return Ok(());
        };
        // 动态配置字段黑名单：这些属于 state.json/keyhub 动态 API（用户裁定
        // 2026-11-02），出现在 keys 文件=放错位置，拒绝加载并指路
        const DYNAMIC_FIELDS: [&str; 8] = [
            "tier", "rpm_limit", "rpd_limit", "tpm_limit", "tpd_limit",
            "daily_reset_utc_offset_secs", "account_id", "models",
        ];
        for (name, body) in providers {
            let name = name.as_str().unwrap_or_default().to_string();
            // 极简形态：api_key（单把）或 api_keys（多把数组，纯字符串）
            let mut keys: Vec<KeyConfig> = Vec::new();
            if let Some(v) = body.get("api_key").and_then(|v| v.as_str()) {
                keys.push(KeyConfig::Legacy(v.to_string()));
            }
            if let Some(arr) = body.get("api_keys").and_then(|v| v.as_sequence()) {
                for v in arr {
                    match v.as_str() {
                        Some(s) => keys.push(KeyConfig::Legacy(s.to_string())),
                        None => {
                            return Err(GatewayError::Config(format!(
                                "keys file [{name}] api_keys: each entry must be a plain string (per-key semantics belong to dynamic config, not the connection file)"
                            )))
                        }
                    }
                }
            }
            // Detailed 形态仍支持（keys: [...]，向后兼容既有 config 内联迁移）
            if let Some(keys_value) = body.get("keys") {
                let parsed_keys: Vec<KeyConfig> = serde_yaml::from_value(keys_value.clone())
                    .map_err(|e| {
                        GatewayError::Config(format!("keys file [{name}] keys parse error at {:?}", e.location()))
                    })?;
                keys.extend(parsed_keys);
            }
            if keys.is_empty() {
                continue;
            }
            // 动态配置字段混入检查：只看各 key 条目的键名
            for field in DYNAMIC_FIELDS {
                let found = body
                    .get("keys")
                    .and_then(|v| v.as_sequence())
                    .map(|seq| seq.iter().any(|item| item.get(field).is_some()))
                    .unwrap_or(false)
                    || body.get(field).is_some();
                if found {
                    return Err(GatewayError::Config(format!(
                        "keys file [{name}] contains dynamic-config field `{field}` — this file manages connection info only (api_key/api_keys + base_url); set {field} via admin API / state.json instead"
                    )));
                }
            }
            match self.providers.get_mut(&name) {
                Some(p) => {
                    tracing::info!(provider = %name, count = keys.len(), "Keys merged from connection file");
                    p.keys = keys;
                    // base_url 属于连接信息：keys 文件给了就以它为准
                    if let Some(url) = body.get("base_url").and_then(|v| v.as_str()) {
                        if !url.trim().is_empty() {
                            p.base_url = url.trim().to_string();
                        }
                    }
                }
                None => {
                    tracing::warn!(
                        provider = %name,
                        "connection file has keys for unknown provider (not in config.yaml); ignored — define the provider in config.yaml first"
                    );
                }
            }
        }
        Ok(())
    }

    /// ⑮ 渠道级 key 默认语义烘焙：把 provider.key_tier/key_rpm_limit 烘进该渠道
    /// 每把未显式配置的 key（Legacy→Detailed 提升）。烘完之后下游 keyhub 看到
    /// 的与「逐把手写语义」完全一致——渠道级默认只是录入简化，不产生新语义。
    fn bake_channel_key_defaults(&mut self) {
        for (name, p) in &mut self.providers {
            let (d_tier, d_rpm) = (p.key_tier, p.key_rpm_limit);
            if d_tier.is_none() && d_rpm.is_none() {
                continue;
            }
            for k in &mut p.keys {
                if let KeyConfig::Legacy(v) = k {
                    *k = KeyConfig::Detailed {
                        value: v.clone(),
                        tier: d_tier.unwrap_or(KeyTier::Unknown),
                        account_id: None,
                        rpm_limit: d_rpm,
                        rpd_limit: None,
                        tpm_limit: None,
                        tpd_limit: None,
                        daily_reset_utc_offset_secs: None,
                        disabled: false,
                    };
                }
            }
            let _ = name;
        }
    }

    /// ⑯ 把 `providers.<name>.disabled_keys`（key 指纹列表）烘焙成
    /// `KeyConfig::disabled`。
    ///
    /// 必须在 `merge_keys_file` 之后调用：key 主体来自连接文件，控制台停用
    /// 状态按指纹匹配，两者合并完成才能判定「这把 key 是否被停用」。
    ///
    /// 指纹是 `key_fingerprint(value)` 的 `key-<16hex>`，不是明文——config.yaml
    /// 里不出现密钥，控制台也只需要把 `/admin/status` 已有的 `key_id` 写进去。
    pub(crate) fn apply_disabled_keys(&mut self) {
        for provider in self.providers.values_mut() {
            let disabled = provider.disabled_keys.clone();
            if disabled.is_empty() {
                continue;
            }
            let (d_tier, d_rpm) = (provider.key_tier, provider.key_rpm_limit);
            for key in provider.keys.iter_mut() {
                if !disabled.contains(&crate::keyhub::key_fingerprint(key.value())) {
                    continue;
                }
                if let KeyConfig::Detailed { disabled: flag, .. } = key {
                    *flag = true;
                    continue;
                }
                let value = key.value().to_string();
                *key = KeyConfig::Detailed {
                    value,
                    tier: d_tier.unwrap_or(KeyTier::Unknown),
                    account_id: None,
                    rpm_limit: d_rpm,
                    rpd_limit: None,
                    tpm_limit: None,
                    tpd_limit: None,
                    daily_reset_utc_offset_secs: None,
                    disabled: true,
                };
            }
        }
    }

    /// Load configuration from a YAML string, expanding environment variables.
    pub fn from_str_yaml(content: &str) -> GatewayResult<Self> {
        let expanded = parse_expanded_yaml(content)?;
        let config: Config = serde_yaml::from_value(expanded)
            .map_err(|e| GatewayError::Config(format!("YAML parse error at {:?}", e.location())))?;
        config.validate()?;
        Ok(config)
    }
}
