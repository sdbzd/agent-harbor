use async_trait::async_trait;
use serde_json::{Map, Value, json};

use crate::config::ProviderConfig;
use crate::error::{GatewayError, GatewayResult, parse_retry_after_value};
use crate::models::ChatCompletionRequest;
use crate::providers::traits::extract_rate_limit_headers;
use crate::providers::traits::{ChatResponse, Provider, StreamResponse};
use crate::providers::{http_client, send_stream_request, streaming_client_with_proxy};

/// Fields that the OpenAI spec does not define and that some OpenAI-compatible
/// providers (e.g. Cerebras) reject as unsupported parameters.
const UNSUPPORTED_EXTRA_FIELDS: &[&str] = &["provider", "thinking"];
const MAX_SAFE_COMPLETION_TOKENS: u32 = 32_768;

/// Remove known unsupported fields from the request's `extra` map before
/// serializing and sending to the upstream provider. This prevents errors
/// from strict OpenAI-compatible providers that reject unknown fields.
///
/// `strip_reasoning` 打开时，逐条消息再剥离 `reasoning_content` / `reasoning`：
/// 这类字段不在 OpenAI 规范内，严格渠道会 400；客户端重复携带时还会因
/// `duplicate field` 被拒。按渠道开关，避免影响支持该字段的渠道。
fn strip_unsupported_extra_fields(request: &mut ChatCompletionRequest, strip_reasoning: bool) {
    for field in UNSUPPORTED_EXTRA_FIELDS {
        request.extra.remove(*field);
    }
    if strip_reasoning {
        for message in &mut request.messages {
            message.extra.remove("reasoning_content");
            message.extra.remove("reasoning");
        }
    }
}

/// Inject `stream_options.include_usage = true` when the client did not supply
/// `stream_options` itself (A1, 2026-11-16).
///
/// OpenAI-compatible streaming responses omit the usage block by default, which
/// left the gateway's token accounting ~97% empty (2026-11-16 audit). Upstreams
/// we probed (nvidia/modelscope/agnes/amd/openrouter) all accept the flag; a
/// provider that rejects it can opt out via `request_stream_usage: false` in
/// config. A client-specified `stream_options` always wins — the gateway must
/// not rewrite an explicit caller choice.
fn inject_stream_usage(request: &mut ChatCompletionRequest, enabled: bool, provider: &str) {
    if !enabled || request.extra.contains_key("stream_options") {
        return;
    }
    tracing::debug!(provider, "Injecting stream_options.include_usage for token accounting");
    request.extra.insert(
        "stream_options".to_string(),
        serde_json::json!({ "include_usage": true }),
    );
}

/// A deployed platform was observed rejecting omitted function.parameters.
/// Match the actual TLS endpoint, never the operator's arbitrary channel name.
fn requires_explicit_tool_parameters(base_url: &str) -> bool {
    reqwest::Url::parse(base_url).ok().is_some_and(|url| {
        url.scheme() == "https" && url.host_str() == Some("apihub.agnes-ai.com")
            && url.port_or_known_default() == Some(443)
            && url.username().is_empty() && url.password().is_none()
    })
}

/// The Chat API permits omission for a function with no parameters. Materialize
/// only this equivalent declaration when the upstream requires it; do not
/// "repair" explicit null, existing schemas, malformed tools or arguments.
fn materialize_missing_tool_parameters(request: &mut ChatCompletionRequest) {
    let Some(tools) = request.extra.get_mut("tools").and_then(Value::as_array_mut) else {
        return;
    };
    for tool in tools {
        if tool.get("type").and_then(Value::as_str) != Some("function") {
            continue;
        }
        let Some(function) = tool.get_mut("function").and_then(Value::as_object_mut) else {
            continue;
        };
        if function.get("name").and_then(Value::as_str)
            .is_some_and(|name| !name.is_empty() && name.len() <= 64
                && name.bytes().all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-')))
            && !function.contains_key("parameters")
        {
            function.insert("parameters".into(), json!({
                "type": "object", "properties": {}, "additionalProperties": false
            }));
        }
    }
}

fn clamp_request_limits(provider: &str, request: &mut ChatCompletionRequest) {
    if let Some(max_tokens) = request.max_tokens
        && max_tokens > MAX_SAFE_COMPLETION_TOKENS
    {
        tracing::debug!(
            provider,
            requested_max_tokens = max_tokens,
            clamped_max_tokens = MAX_SAFE_COMPLETION_TOKENS,
            "Clamping max_tokens before upstream request"
        );
        request.max_tokens = Some(MAX_SAFE_COMPLETION_TOKENS);
    }
}

pub(crate) fn is_openrouter(name: &str, base_url: &str) -> bool {
    name.eq_ignore_ascii_case("openrouter")
        || reqwest::Url::parse(base_url).ok()
            .and_then(|url| url.host_str().map(|host| host.trim_end_matches('.').to_owned()))
            .is_some_and(|host| host == "openrouter.ai" || host.ends_with(".openrouter.ai"))
}

pub(crate) fn is_openrouter_free_model(model: &str) -> bool {
    if model == "openrouter/free" {
        return true;
    }
    model.strip_suffix(":free").and_then(|id| id.split_once('/'))
        .is_some_and(|(publisher, slug)| {
            [publisher, slug].iter().all(|part| !part.is_empty() && part.bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.')))
        })
}

fn validate_openrouter_model(model: &str) -> GatewayResult<()> {
    if is_openrouter_free_model(model) {
        Ok(())
    } else {
        Err(GatewayError::PaidModel(model.to_owned()))
    }
}

fn protect_openrouter_fields(fields: &mut Map<String, Value>) -> GatewayResult<()> {
    for field in ["models", "route", "preset", "plugins", "web_search_options", "audio", "image_config"] {
        if fields.get(field).is_some_and(|value| !value.is_null()) {
            return Err(GatewayError::InvalidRequest(format!(
                "{field} is not supported for OpenRouter free-only requests"
            )));
        }
    }
    if fields.get("tools").is_some_and(|tools| {
        !tools.is_null() && !tools.as_array().is_some_and(|tools| {
            tools.iter().all(|tool| tool.get("type").and_then(Value::as_str) == Some("function"))
        })
    }) {
        return Err(GatewayError::InvalidRequest(
            "OpenRouter free-only requests support client-side function tools only".into(),
        ));
    }
    if fields.get("modalities").is_some_and(|modalities| {
        !modalities.is_null() && !modalities.as_array().is_some_and(|items| {
            items.iter().all(|item| item.as_str() == Some("text"))
        })
    }) {
        return Err(GatewayError::InvalidRequest(
            "OpenRouter free-only requests support text output only".into(),
        ));
    }
    Ok(())
}

/// Generic OpenAI-compatible provider.
///
/// Works with any service that implements the OpenAI chat completions API.
#[derive(Debug)]
pub struct OpenAiCompatibleProvider {
    name: String,
    openrouter: bool,
    base_url: String,
    proxy_url: Option<String>,
    health_check_model: String,
    timeout_seconds: u64,
    priority: u32,
    /// Header to carry the credential in. `None` = `Authorization: Bearer`.
    auth_header: Option<String>,
    /// 是否在发往上游前剥离消息里的 reasoning 字段（见 ProviderConfig 同名项）
    strip_reasoning_content: bool,
    requires_explicit_tool_parameters: bool,
    /// 流式请求是否注入 `stream_options.include_usage`（A1；见 ProviderConfig 同名项）
    request_stream_usage: bool,
}

/// Attach the credential the way this provider expects it.
///
/// Configurable rather than switched on the provider's name, so adding a provider
/// that uses a different header is a config change, not a code change.
trait ProviderAuth {
    /// Attach the credential.
    ///
    /// `bearer_too` exists because a provider may want different headers on
    /// different endpoints, and the wrong one is rejected rather than ignored.
    /// OpenCode is the worked example: `GET /models` answers `200` for
    /// `x-api-key` but `401` for `Authorization: Bearer` (it rejects the request
    /// outright when a bearer token is present, even alongside a valid
    /// `x-api-key`), while `POST /chat/completions` reads only the bearer header
    /// (`x-api-key` alone there is `401 Missing API key`). So the model list must
    /// send the configured header *only*, and inference must send the bearer
    /// header as well.
    fn auth_header(self, api_key: &str, header: Option<&str>, bearer_too: bool) -> Self;
}

impl ProviderAuth for reqwest::RequestBuilder {
    fn auth_header(self, api_key: &str, header: Option<&str>, bearer_too: bool) -> Self {
        match header.map(str::trim).filter(|name| !name.is_empty()) {
            Some(name) if bearer_too => self
                .header(name, api_key)
                .header("Authorization", format!("Bearer {api_key}")),
            Some(name) => self.header(name, api_key),
            None => self.header("Authorization", format!("Bearer {api_key}")),
        }
    }
}

impl OpenAiCompatibleProvider {
    pub fn new(name: &str, config: &ProviderConfig) -> Self {
        Self {
            name: name.to_string(),
            openrouter: is_openrouter(name, &config.base_url),
            base_url: config.base_url.clone(),
            proxy_url: config.proxy_url.clone(),
            auth_header: config.auth_header.clone(),
            health_check_model: config.health_check_model.clone(),
            timeout_seconds: config.timeout_seconds,
            priority: config.priority,
            strip_reasoning_content: config.strip_reasoning_content,
            requires_explicit_tool_parameters: requires_explicit_tool_parameters(&config.base_url),
            // 缺省 None = 注入开启（A1：上游实测全绿；个别渠道可显式关）
            request_stream_usage: config.request_stream_usage.unwrap_or(true),
        }
    }

    // Only the in-process test fixture may opt a loopback mock into the
    // observed capability. Production activation is the actual endpoint above.
    #[cfg(test)]
    pub(crate) fn require_tool_parameters_for_fixture(&mut self) {
        self.requires_explicit_tool_parameters = true;
    }

    fn apply_tool_parameters_compatibility(&self, request: &mut ChatCompletionRequest) {
        if self.requires_explicit_tool_parameters {
            materialize_missing_tool_parameters(request);
        }
    }

    fn protect_chat_request(&self, request: &mut ChatCompletionRequest) -> GatewayResult<()> {
        if self.openrouter {
            validate_openrouter_model(&request.model)?;
            protect_openrouter_fields(&mut request.extra)?;
            // Disable relevant account defaults that would add services or override model choice.
            request.extra.insert("plugins".into(), json!([
                {"id": "web", "enabled": false},
                {"id": "file-parser", "enabled": false},
                {"id": "pareto-router", "enabled": false}
            ]));
        }
        Ok(())
    }
}

async fn parse_json_body(
    resp: reqwest::Response,
    provider_name: &str,
    endpoint: &str,
) -> GatewayResult<(u16, bool, Option<u64>, serde_json::Value)> {
    let status = resp.status().as_u16();
    let is_success = resp.status().is_success();
    let retry_after_seconds = retry_after_seconds(resp.headers());
    let body = resp.text().await?;
    match serde_json::from_str::<serde_json::Value>(&body) {
        Ok(json) => Ok((status, is_success, retry_after_seconds, json)),
        Err(error) if is_success => Err(GatewayError::UpstreamError(format!(
            "non-JSON response from upstream provider={provider_name} endpoint={endpoint} status={status}: {error}; body_preview={}",
            preview_body(&body)
        ))),
        Err(_) => Ok((
            status,
            is_success,
            retry_after_seconds,
            serde_json::json!({ "error": { "message": preview_body(&body) } }),
        )),
    }
}

// Keep only the recognized scope marker when the JSON adapter extracts a
// human-readable message. Do not forward the full upstream metadata.
fn json_http_error(status: u16, body: &Value, retry_after: Option<u64>) -> GatewayError {
    let message = body["error"]["metadata"]["raw"]
        .as_str()
        .and_then(|raw| {
            serde_json::from_str::<Value>(raw)
                .ok()
                .and_then(|v| v["error"]["message"].as_str().map(str::to_owned))
        })
        .or_else(|| body["error"]["message"].as_str().map(str::to_owned))
        .unwrap_or_else(|| body.to_string());
    const SHARED_POOL: &str = "upstream_provider_shared_pool";
    let message = if status == 429
        && body["error"]["metadata"]["limit_source"].as_str() == Some(SHARED_POOL)
    {
        format!("{SHARED_POOL}: {message}")
    } else if status == 401 {
        let explicit_auth = crate::error::has_explicit_401_credential_evidence(body);
        let extracted_auth = crate::error::is_401_credential_failure(&message);
        if explicit_auth && !extracted_auth {
            // Keep recognized credential evidence when a contradictory
            // entitlement message would otherwise hide a genuine 401.
            format!("Invalid upstream credential: {message}")
        } else if !explicit_auth && extracted_auth && crate::error::has_401_entitlement_evidence(body) {
            // A known model entitlement code can outlive message extraction.
            // Preserve that typed fact, never arbitrary upstream metadata.
            format!("Upstream model is not entitled: {message}")
        } else {
            message
        }
    } else if status == 403
        && crate::error::classify_forbidden(&message) == crate::error::ForbiddenKind::Unattributed
        && crate::error::has_explicit_credential_code(body)
    {
        // The existing JSON adapter keeps only the message. Preserve known,
        // positive credential codes without leaking arbitrary upstream fields.
        format!("Invalid upstream credential: {message}")
    } else {
        message
    };
    GatewayError::http_error(status, message, retry_after)
}

fn preview_body(body: &str) -> String {
    const LIMIT: usize = 240;
    let compact = body.split_whitespace().collect::<Vec<_>>().join(" ");
    if compact.len() > LIMIT {
        format!("{}...", &compact[..LIMIT])
    } else {
        compact
    }
}

fn endpoint_url(base_url: &str, endpoint: &str) -> String {
    format!(
        "{}/{}",
        base_url.trim_end_matches('/'),
        endpoint.trim_start_matches('/')
    )
}

#[async_trait]
impl Provider for OpenAiCompatibleProvider {
    fn name(&self) -> &str {
        &self.name
    }
    fn base_url(&self) -> &str {
        &self.base_url
    }
    fn nonstream_chat_usage_is_raw(&self) -> bool { true }
    fn health_check_model(&self) -> &str {
        &self.health_check_model
    }
    fn timeout_seconds(&self) -> u64 {
        self.timeout_seconds
    }
    fn priority(&self) -> u32 {
        self.priority
    }

    async fn list_models(&self, api_key: &str, _account_id: Option<&str>) -> GatewayResult<Vec<String>> {
        let url = endpoint_url(&self.base_url, "models");
        let client = http_client(self.timeout_seconds, self.proxy_url.as_deref())?;
        let resp = client
            .get(&url)
            // Model listing gets the configured header only: OpenCode's
            // `GET /models` rejects a request that carries a bearer token.
            .auth_header(api_key, self.auth_header.as_deref(), false)
            .timeout(std::time::Duration::from_secs(self.timeout_seconds))
            .send()
            .await?;

        let status = resp.status().as_u16();
        if !resp.status().is_success() {
            let retry_after_seconds = retry_after_seconds(resp.headers());
            let body = resp.text().await.unwrap_or_default();
            if matches!(status, 404 | 405) && !self.health_check_model.trim().is_empty() {
                if let Some(models_url) = cloudflare_models_search_url(&self.base_url) {
                    match fetch_cloudflare_models(
                        &client,
                        &models_url,
                        api_key,
                        self.timeout_seconds,
                    )
                    .await
                    {
                        Ok(models) if !models.is_empty() => {
                            tracing::info!(
                                provider = %self.name,
                                models = models.len(),
                                "Discovered Cloudflare Workers AI models via models/search"
                            );
                            return Ok(models);
                        }
                        Ok(_) => {
                            tracing::warn!(
                                provider = %self.name,
                                "Cloudflare models/search returned no models"
                            );
                        }
                        Err(err) => {
                            tracing::warn!(
                                provider = %self.name,
                                error = %err,
                                "Cloudflare models/search failed"
                            );
                        }
                    }
                }
                tracing::warn!(
                    provider = %self.name,
                    status,
                    "Provider does not support GET /models; using health_check_model as model inventory"
                );
                return Ok(vec![self.health_check_model.clone()]);
            }
            return Err(GatewayError::http_error(status, body, retry_after_seconds));
        }

        let (_, _, _, json) = parse_json_body(resp, &self.name, "models").await?;
        // List everything the provider offers; do not pre-judge it.
        //
        // Deciding which models may be served belongs to the operator (the
        // allowlist plus the per-model enable toggle). A filter here would hide
        // candidates from the very control panel the operator uses to decide, and
        // there would be no way to opt in. The OpenRouter catalog used to be
        // narrowed to `:free` chat models at this point, which made paid models
        // and registered-but-not-yet-routable free variants invisible.
        let models = extract_openai_compatible_model_ids(&json);

        Ok(models)
    }

    async fn chat(
        &self,
        api_key: &str,
        mut request: ChatCompletionRequest,
    ) -> GatewayResult<ChatResponse> {
        self.protect_chat_request(&mut request)?;
        strip_unsupported_extra_fields(&mut request, self.strip_reasoning_content);
        self.apply_tool_parameters_compatibility(&mut request);
        clamp_request_limits(&self.name, &mut request);
        let url = endpoint_url(&self.base_url, "chat/completions");
        let client = http_client(self.timeout_seconds, self.proxy_url.as_deref())?;
        let resp = client
            .post(&url)
            .auth_header(api_key, self.auth_header.as_deref(), true)
            .header("Content-Type", "application/json")
            .timeout(std::time::Duration::from_secs(self.timeout_seconds))
            .json(&request)
            .send()
            .await?;

        // Extract rate-limit headers from the response before consuming the body
        let rate_limits = extract_rate_limit_headers(resp.headers());
        let (status, is_success, retry_after_seconds, body) =
            parse_json_body(resp, &self.name, "chat/completions").await?;
        if !is_success {
            crate::live_flow::received_http_error(status);
            return Err(json_http_error(status, &body, retry_after_seconds));
        }

        Ok(ChatResponse::new(body, status, Some(rate_limits)))
    }

    async fn chat_stream(
        &self,
        api_key: &str,
        mut request: ChatCompletionRequest,
    ) -> GatewayResult<StreamResponse> {
        self.protect_chat_request(&mut request)?;
        strip_unsupported_extra_fields(&mut request, self.strip_reasoning_content);
        self.apply_tool_parameters_compatibility(&mut request);
        clamp_request_limits(&self.name, &mut request);
        let mut stream_request = request.clone();
        stream_request.stream = Some(true);
        // A1：流式默认回 usage（客户端自带 stream_options 时不覆盖）
        inject_stream_usage(&mut stream_request, self.request_stream_usage, &self.name);

        let url = endpoint_url(&self.base_url, "chat/completions");
        let client = streaming_client_with_proxy(self.timeout_seconds, self.proxy_url.as_deref())?;
        let resp = send_stream_request(
            client
                .post(&url)
                .auth_header(api_key, self.auth_header.as_deref(), true)
                .header("Content-Type", "application/json")
                .header("Accept-Encoding", "identity")
                .json(&stream_request),
            self.timeout_seconds,
        )
        .await?;

        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let retry_after_seconds = retry_after_seconds(resp.headers());
            let body = resp.text().await.unwrap_or_default();
            crate::live_flow::received_http_error(status);
            return Err(GatewayError::http_error(status, body, retry_after_seconds));
        }

        let stream = futures::StreamExt::map(resp.bytes_stream(), |item| {
            item.map_err(|e| GatewayError::UpstreamError(e.to_string()))
        });
        Ok(Box::pin(stream))
    }

    async fn health_check(&self, api_key: &str) -> GatewayResult<u64> {
            let start = std::time::Instant::now();
            let models = self.list_models(api_key, None).await?;
            let elapsed = start.elapsed().as_millis() as u64;

            if models.is_empty() {
                return Err(GatewayError::UpstreamError("No models returned".into()));
            }

            Ok(elapsed)
        }

    async fn post_json(
        &self,
        api_key: &str,
        endpoint: &str,
        mut body: serde_json::Value,
    ) -> GatewayResult<ChatResponse> {
        if self.openrouter {
            let fields = body.as_object_mut().ok_or_else(|| {
                GatewayError::InvalidRequest("OpenRouter request body must be an object".into())
            })?;
            let model = fields.get("model").and_then(Value::as_str).ok_or_else(|| {
                GatewayError::InvalidRequest("OpenRouter request requires an explicit model".into())
            })?;
            validate_openrouter_model(model)?;
            protect_openrouter_fields(fields)?;
        }
        let endpoint = endpoint.trim_start_matches('/');
        let url = endpoint_url(&self.base_url, endpoint);
        let client = http_client(self.timeout_seconds, self.proxy_url.as_deref())?;
        let resp = client
            .post(&url)
            .auth_header(api_key, self.auth_header.as_deref(), true)
            .header("Content-Type", "application/json")
            .timeout(std::time::Duration::from_secs(self.timeout_seconds))
            .json(&body)
            .send()
            .await?;

        let rate_limits = extract_rate_limit_headers(resp.headers());
        let (status, is_success, retry_after_seconds, body) =
            parse_json_body(resp, &self.name, endpoint).await?;
        if !is_success {
            return Err(json_http_error(status, &body, retry_after_seconds));
        }

        Ok(ChatResponse::new(body, status, Some(rate_limits)))
    }
}

fn extract_openai_compatible_model_ids(json: &serde_json::Value) -> Vec<String> {
    let entries = json["data"]
        .as_array()
        .or_else(|| json["models"].as_array())
        .or_else(|| json["result"].as_array());

    let Some(entries) = entries else {
        return Vec::new();
    };

    let mut models: Vec<String> = entries
        .iter()
        .filter_map(|model| {
            model["id"]
                .as_str()
                .or_else(|| model["name"].as_str())
                .or_else(|| model.as_str())
        })
        .map(|model| model.strip_prefix("models/").unwrap_or(model).to_string())
        .collect();
    models.sort();
    models.dedup();
    models
}


fn retry_after_seconds(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_retry_after_value)
}

fn cloudflare_models_search_url(base_url: &str) -> Option<String> {
    if !base_url.contains("/client/v4/accounts/") {
        return None;
    }

    base_url
        .strip_suffix("/ai/v1")
        .map(|prefix| format!("{prefix}/ai/models/search"))
}

async fn fetch_cloudflare_models(
    client: &reqwest::Client,
    url: &str,
    api_key: &str,
    timeout_seconds: u64,
) -> GatewayResult<Vec<String>> {
    let resp = client
        .get(url)
        .header("Authorization", format!("Bearer {api_key}"))
        .timeout(std::time::Duration::from_secs(timeout_seconds))
        .send()
        .await?;

    let status = resp.status().as_u16();
    if !resp.status().is_success() {
        let retry_after_seconds = retry_after_seconds(resp.headers());
        let body = resp.text().await.unwrap_or_default();
        return Err(GatewayError::http_error(status, body, retry_after_seconds));
    }

    let json: serde_json::Value = resp.json().await?;
    Ok(extract_cloudflare_model_ids(&json))
}

fn extract_cloudflare_model_ids(json: &serde_json::Value) -> Vec<String> {
    let entries = match json["result"]
        .as_array()
        .or_else(|| json["data"].as_array())
    {
        Some(entries) => entries,
        None => return Vec::new(),
    };

    let mut models: Vec<String> = entries
        .iter()
        .filter(|m| {
            m["task"]["name"]
                .as_str()
                .is_none_or(|task| task.eq_ignore_ascii_case("Text Generation"))
        })
        .filter(|m| !cloudflare_requires_paid_plan(m))
        .filter_map(cloudflare_callable_model_name)
        .collect();

    if models.is_empty() {
        models = entries
            .iter()
            .filter_map(cloudflare_callable_model_name)
            .collect();
    }

    models.sort();
    models.dedup();
    models
}

fn cloudflare_callable_model_name(model: &serde_json::Value) -> Option<String> {
    ["name", "model", "id"]
        .iter()
        .filter_map(|field| model[*field].as_str())
        .find(|candidate| candidate.starts_with("@cf/"))
        .map(|candidate| candidate.to_string())
}

/// Cloudflare's catalogue advertises plan gating as a model property:
/// `{"property_id": "require_workers_paid", "value": "true"}`. Those models
/// answer `403` with `code 5035: Model is not available on the Workers Free
/// plan` on a free account, so discovering them as free candidates only burns
/// a request and a circuit-breaker slot per model. Filter them out at
/// discovery time; the property is the authoritative answer, not a guess.
fn cloudflare_requires_paid_plan(model: &serde_json::Value) -> bool {
    let Some(properties) = model["properties"].as_array() else {
        return false;
    };
    properties.iter().any(|property| {
        property["property_id"].as_str() == Some("require_workers_paid")
            && match &property["value"] {
                serde_json::Value::Bool(value) => *value,
                serde_json::Value::String(value) => value.trim().eq_ignore_ascii_case("true"),
                serde_json::Value::Null => false,
                _ => true,
            }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn omitted_tool_parameters_compatibility_is_endpoint_scoped_and_lossless() {
        assert!(requires_explicit_tool_parameters("https://apihub.agnes-ai.com/v1"));
        assert!(requires_explicit_tool_parameters("https://APIHUB.AGNES-AI.COM/v1"));
        assert!(requires_explicit_tool_parameters("https://apihub.agnes-ai.com:443/v1"));
        for other in [
            "http://apihub.agnes-ai.com/v1",
            "https://apihub.agnes-ai.com:8443/v1",
            "https://user@apihub.agnes-ai.com/v1",
            "https://apihub.agnes-ai.com.example.invalid/v1",
            "https://other.example.invalid/apihub.agnes-ai.com",
            "https://apihub.agnes-ai.com@other.example.invalid/v1",
            "http://127.0.0.1:12345/v1",
        ] {
            assert!(!requires_explicit_tool_parameters(other));
        }
        let cfg: ProviderConfig = serde_yaml::from_str(
            "type: openai_compatible\nbase_url: http://127.0.0.1:12345/v1\n"
        ).unwrap();
        assert!(!OpenAiCompatibleProvider::new("agnes_ai", &cfg).requires_explicit_tool_parameters);
        let input = json!({
            "model": "fixture", "messages": [{"role":"user","content":"probe"}],
            "tools":[
                {"type":"function","function":{"name":"zero","description":"empty","strict":true}},
                {"type":"function","function":{"name":"null_schema","parameters":null}},
                {"type":"function","function":{"name":"bad_schema","parameters":42}},
                {"type":"function","function":{"name":"existing","parameters":{}}},
                {"type":"function","function":{"name":"complex","parameters":{"type":"object","properties":{"n":{"type":"integer","enum":[1,2]}},"required":["n"],"additionalProperties":false}}},
                {"type":"custom","name":"opaque","format":{"type":"text"}},
                {"type":"function","function":{"name":" "}},
                {"type":"function","function":{"name":"vendor@tool"}},
                {"type":"function","function":{"name":"vendor/tool"}},
                {"type":"function","function":{"name":"你好"}},
                {"type":"function","function":{"name":"x".repeat(65)}},
                {"type":"function","function":null},
                {"type":"function","function":{"description":"no name"}}
            ],
            "functions":[{"name":"legacy"}],
            "tool_choice":{"type":"function","function":{"name":"zero"}}
        });
        let mut request: ChatCompletionRequest = serde_json::from_value(input.clone()).unwrap();
        let before = serde_json::to_value(&request).unwrap();
        let mut expected = before.clone();
        expected["tools"][0]["function"]["parameters"] =
            json!({"type":"object","properties":{},"additionalProperties":false});
        materialize_missing_tool_parameters(&mut request);
        assert_eq!(serde_json::to_value(&request).unwrap(), expected);
        materialize_missing_tool_parameters(&mut request);
        assert_eq!(serde_json::to_value(&request).unwrap(), expected);
        for v in [json!(null), json!(42), json!({"type":"function"})] {
            request.extra.insert("tools".into(), v.clone());
            materialize_missing_tool_parameters(&mut request);
            assert_eq!(request.extra.get("tools"), Some(&v));
        }
    }

    #[tokio::test]
    async fn json_chat_and_responses_keep_shared_429_scope_and_retry_after() {
        let mut server = mockito::Server::new_async().await;
        let config: ProviderConfig = serde_yaml::from_str(&format!(
            "type: openai_compatible\nbase_url: {}\n", server.url()
        )).unwrap();
        let provider = OpenAiCompatibleProvider::new("local", &config);
        let response = json!({"error": {"message": "Rate limited", "metadata": {
            "limit_source": "upstream_provider_shared_pool",
            "raw": r#"{"error":{"message":"Try later"}}"#,
            "private_metadata": "not forwarded"
        }}});
        let chat = server.mock("POST", "/chat/completions").with_status(429)
            .with_header("Retry-After", "10").with_body(response.to_string())
            .expect(1).create_async().await;
        let responses = server.mock("POST", "/responses").with_status(429)
            .with_header("Retry-After", "10").with_body(response.to_string())
            .expect(1).create_async().await;
        let request = serde_json::from_value(json!({
            "model": "fixture", "messages": [{"role":"user","content":"test"}]
        })).unwrap();
        for result in [
            provider.chat("mock-key", request).await,
            provider.post_json("mock-key", "responses", json!({"model":"fixture","input":"test"})).await,
        ] {
            let error = match result { Err(e) => e, Ok(_) => panic!("expected 429") };
            assert_eq!(error.http_status(), 429);
            assert_eq!(error.retry_after_seconds(), Some(10));
            assert!(!error.is_key_attributable_failure());
            assert!(error.to_string().contains("Try later"));
            assert!(!error.to_string().contains("not forwarded"));
        }
        chat.assert_async().await;
        responses.assert_async().await;
    }

    #[test]
    fn json_401_entitlement_preserves_conflicting_credential_code_and_scope() {
        use crate::error_classifier::{ErrorKind, classify_error};
        use ErrorKind::{AuthenticationFailed, ModelNotEntitled};
        for (body, expected) in [
            (json!({"error":{"message":"You do not have access to this model"}}), ModelNotEntitled),
            (json!({"error":{"message":"Model access is disabled","code":"unknown"}}), ModelNotEntitled),
            (json!({"error":{"message":"Model access is disabled","metadata":{"code":"invalid_api_key"}}}), ModelNotEntitled),
            (json!({"error":{"message":"Model access is disabled","metadata":{"debug":"Invalid API key"}}}), ModelNotEntitled),
            (json!({"error":{"message":"Invalid API key","metadata":{"raw":r#"{"error":{"message":"Model access is disabled"}}"#}}}), AuthenticationFailed),
            (json!({"error":{"message":"Invalid API key; model access is disabled"}}), AuthenticationFailed),
            (json!({"error":{"message":"Unauthorized"}}), AuthenticationFailed),
            (json!({"error":{"message":"Unauthorized","metadata":{"debug":"Model access is disabled"}}}), AuthenticationFailed),
            (json!({"error":{"message":"Model access is disabled","metadata":{"raw":r#"{"error":{"message":"Unauthorized"}}"#}}}), AuthenticationFailed),
            (json!({"error":{"code":"model_access_disabled","message":"Unauthorized"}}), ModelNotEntitled),
            (json!({"error":{"message":"Unauthorized","metadata":{"raw":r#"{"error":{"type":"FreeTierError","message":"Unauthorized"}}"#}}}), ModelNotEntitled),
            (json!({"error":{"code":"model_access_disabled","message":"Invalid API key"}}), AuthenticationFailed),
            (json!({"error":{"code":"invalid_api_key","message":"You do not have access to this model"}}), AuthenticationFailed),
            (json!({"error":{"message":"Model access is disabled","metadata":{"raw":r#"{"error":{"type":"invalid_token","message":"Model access is disabled"}}"#}}}), AuthenticationFailed),
        ] {
            let error = json_http_error(401, &body, Some(90));
            let headers = reqwest::header::HeaderMap::new();
            assert_eq!(classify_error(401, &headers, &body.to_string()), expected, "{body}");
            assert_eq!(classify_error(401, &headers, &error.to_string()), expected, "{body}");
            assert_eq!(error.is_auth_failure(), expected == AuthenticationFailed, "{body}");
            assert_eq!(error.is_key_attributable_failure(), expected == AuthenticationFailed, "{body}");
            assert_eq!(error.category(), if expected == AuthenticationFailed {"auth_failed"} else {"model_forbidden"}, "{body}");
            assert_eq!(error.http_status(), 401);
            assert_eq!(error.retry_after_seconds(), Some(90));
        }
        // 403 retains its existing model/region/quota precedence.
        let body = json!({"error":{"code":"invalid_api_key","message":"You do not have access to this model"}});
        let error = json_http_error(403, &body, None);
        assert!(!error.is_auth_failure() && !error.is_key_attributable_failure());
        assert_eq!(error.category(), "model_forbidden");
    }

    #[test]
    fn json_429_without_shared_scope_remains_key_attributable() {
        let body = json!({"error":{"message":"Rate limited","metadata":{"limit_source":"key"}}});
        let error = json_http_error(429, &body, Some(10));
        assert!(error.is_key_attributable_failure());
        assert_eq!(error.retry_after_seconds(), Some(10));
    }


    #[tokio::test]
    async fn openrouter_blocks_paid_model_and_fallback_before_network() {
        let mut server = mockito::Server::new_async().await;
        let config: ProviderConfig = serde_yaml::from_str(&format!(
            "type: openai_compatible\nbase_url: {}\n", server.url()
        )).unwrap();
        let provider = OpenAiCompatibleProvider::new("openrouter", &config);
        let blocked_chat = server.mock("POST", "/chat/completions").expect(0).create_async().await;
        let blocked_embedding = server.mock("POST", "/embeddings").expect(0).create_async().await;
        let chat = |model: &str| -> ChatCompletionRequest {
            serde_json::from_value(json!({
                "model": model, "messages": [{"role": "user", "content": "test"}]
            })).unwrap()
        };
        for model in ["vendor/model", "openrouter/auto", "@preset/team", "vendor/model:online:free"] {
            assert!(matches!(provider.chat("mock-key", chat(model)).await, Err(GatewayError::PaidModel(_))));
            assert!(matches!(provider.chat_stream("mock-key", chat(model)).await, Err(GatewayError::PaidModel(_))));
        }
        for (field, value) in [
            ("models", json!(["vendor/model"])),
            ("plugins", json!([{"id":"web"}])),
            ("tools", json!([{"type":"openrouter:web_search"}])),
        ] {
            let mut request = chat("vendor/model:free");
            request.extra.insert(field.into(), value);
            assert!(matches!(provider.chat("mock-key", request.clone()).await, Err(GatewayError::InvalidRequest(_))));
            assert!(matches!(provider.chat_stream("mock-key", request).await, Err(GatewayError::InvalidRequest(_))));
        }
        assert!(matches!(
            provider.post_json("mock-key", "embeddings", json!({"model":"vendor/paid-embed"})).await,
            Err(GatewayError::PaidModel(_))
        ));
        blocked_chat.assert_async().await;
        blocked_embedding.assert_async().await;

        blocked_chat.remove();
        let allowed = server.mock("POST", "/chat/completions")
            .match_body(mockito::Matcher::PartialJson(json!({
                "model": "vendor/model:free",
                "tools": [{"type": "function", "function": {"name": "test"}}],
                "plugins": [
                    {"id": "web", "enabled": false},
                    {"id": "file-parser", "enabled": false},
                    {"id": "pareto-router", "enabled": false}
                ]
            })))
            .with_status(200)
            .with_body(r#"{"choices":[]}"#)
            .expect(1)
            .create_async().await;
        let mut request = chat("vendor/model:free");
        request.extra.insert("tools".into(), json!([
            {"type":"function", "function":{"name":"test"}}
        ]));
        assert!(provider.chat("mock-key", request).await.is_ok());
        allowed.assert_async().await;
    }

    #[test]
    fn openrouter_host_and_free_id_are_checked_independently_of_key_tier() {
        assert!(is_openrouter("my-alias", "https://openrouter.ai/api/v1"));
        assert!(is_openrouter("openrouter", "http://localhost/v1"));
        assert!(!is_openrouter("local", "https://openrouter.ai.other.test/v1"));
        assert!(is_openrouter_free_model("vendor/model-v1.2:free"));
        assert!(is_openrouter_free_model("openrouter/free"));
        assert!(!is_openrouter_free_model("vendor/model"));
        assert!(!is_openrouter_free_model("vendor/model:free:online"));
        let mut fields = json!({"tools":[{"type":"function","function":{"name":"test"}}]});
        assert!(protect_openrouter_fields(fields.as_object_mut().unwrap()).is_ok());
    }

    #[test]
    fn cloudflare_discovery_skips_models_that_require_a_paid_plan() {
        // Measured: `@cf/deepseek-ai/deepseek-v4-flash-0731` advertises
        // `require_workers_paid: true` and answers `403` / `code 5035` on a
        // free account. Discovering it as a free candidate burns a request and
        // a breaker slot on every selection.
        let body = serde_json::json!({
            "result": [
                {
                    "name": "@cf/meta/llama-3.1-8b",
                    "task": {"name": "Text Generation"},
                    "properties": [{"property_id": "context_window", "value": "8192"}]
                },
                {
                    "name": "@cf/deepseek-ai/deepseek-v4-flash-0731",
                    "task": {"name": "Text Generation"},
                    "properties": [{"property_id": "require_workers_paid", "value": "true"}]
                },
                {
                    "name": "@cf/paid-bool",
                    "task": {"name": "Text Generation"},
                    "properties": [{"property_id": "require_workers_paid", "value": true}]
                },
                {
                    "name": "@cf/free-flag",
                    "task": {"name": "Text Generation"},
                    "properties": [{"property_id": "require_workers_paid", "value": "false"}]
                },
                {
                    "name": "@cf/bge-m3",
                    "task": {"name": "Embeddings"},
                    "properties": []
                }
            ]
        });

        let models = extract_cloudflare_model_ids(&body);
        assert_eq!(
            models,
            vec![
                "@cf/free-flag".to_string(),
                "@cf/meta/llama-3.1-8b".to_string()
            ],
            "paid-plan models and non-text tasks must be dropped"
        );
    }
}
