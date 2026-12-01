use async_trait::async_trait;

use crate::config::ProviderConfig;
use crate::error::{GatewayError, GatewayResult, parse_retry_after_value};
use crate::models::ChatCompletionRequest;
use crate::providers::traits::{ChatResponse, Provider, StreamResponse};
use crate::providers::{send_stream_request, streaming_client};

/// NVIDIA NIM provider (integrate.api.nvidia.com).
#[derive(Debug)]
pub struct NvidiaProvider {
    name: String,
    base_url: String,
    health_check_model: String,
    timeout_seconds: u64,
    priority: u32,
    /// 流式请求是否注入 `stream_options.include_usage`（A1；见 ProviderConfig 同名项）
    request_stream_usage: bool,
}

impl NvidiaProvider {
    pub fn new(name: &str, config: &ProviderConfig) -> Self {
        Self {
            name: name.to_string(),
            base_url: config.base_url.clone(),
            health_check_model: if config.health_check_model.is_empty() {
                "meta/llama-3.1-70b-instruct".into()
            } else {
                config.health_check_model.clone()
            },
            timeout_seconds: config.timeout_seconds,
            priority: config.priority,
            // 缺省 None = 注入开启（A1：nvidia 实测接受并回 usage）
            request_stream_usage: config.request_stream_usage.unwrap_or(true),
        }
    }
}

#[async_trait]
impl Provider for NvidiaProvider {
    fn name(&self) -> &str {
        &self.name
    }
    fn base_url(&self) -> &str {
        &self.base_url
    }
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
        let url = format!("{}/models", self.base_url);
        let client = reqwest::Client::new();
        let resp = client
            .get(&url)
            .header("Authorization", format!("Bearer {api_key}"))
            .timeout(std::time::Duration::from_secs(self.timeout_seconds))
            .send()
            .await?;

        let status = resp.status().as_u16();
        if !resp.status().is_success() {
            let retry_after_seconds = retry_after_seconds(resp.headers());
            let body = resp.text().await.unwrap_or_default();
            return Err(GatewayError::http_error(status, body, retry_after_seconds));
        }

        let json: serde_json::Value = resp.json().await?;
        let models = json["data"]
            .as_array()
            .map(|arr| {
                arr.iter()
                    .filter_map(|m| m["id"].as_str().map(|s| s.to_string()))
                    .collect()
            })
            .unwrap_or_default();

        Ok(models)
    }

    async fn chat(
        &self,
        api_key: &str,
        request: ChatCompletionRequest,
    ) -> GatewayResult<ChatResponse> {
        let url = format!("{}/chat/completions", self.base_url);
        let client = reqwest::Client::new();
        let resp = client
            .post(&url)
            .header("Authorization", format!("Bearer {api_key}"))
            .header("Content-Type", "application/json")
            .timeout(std::time::Duration::from_secs(self.timeout_seconds))
            .json(&request)
            .send()
            .await?;

        let status = resp.status().as_u16();
        let is_success = resp.status().is_success();
        let retry_after_seconds = retry_after_seconds(resp.headers());
        let body: serde_json::Value = resp.json().await?;
        if !is_success {
            let msg = body["error"]["message"]
                .as_str()
                .unwrap_or(&body.to_string())
                .to_string();
            return Err(GatewayError::http_error(status, msg, retry_after_seconds));
        }

        Ok(ChatResponse::new(body, status, None))
    }

    async fn chat_stream(
        &self,
        api_key: &str,
        request: ChatCompletionRequest,
    ) -> GatewayResult<StreamResponse> {
        let mut stream_request = request.clone();
        stream_request.stream = Some(true);
        // A1：流式默认回 usage（客户端自带 stream_options 时不覆盖）
        if self.request_stream_usage && !stream_request.extra.contains_key("stream_options") {
            stream_request.extra.insert(
                "stream_options".to_string(),
                serde_json::json!({ "include_usage": true }),
            );
        }

        let url = format!("{}/chat/completions", self.base_url);
        let client = streaming_client(self.timeout_seconds)?;
        let resp = send_stream_request(
            client
                .post(&url)
                .header("Authorization", format!("Bearer {api_key}"))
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
                return Err(GatewayError::UpstreamError(
                    "No models returned from NVIDIA NIM".into(),
                ));
            }

            Ok(elapsed)
        }
    }

fn retry_after_seconds(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    headers
        .get(reqwest::header::RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(parse_retry_after_value)
}
