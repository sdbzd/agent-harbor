/// Cloudflare Workers AI provider.
///
/// Cloudflare Workers AI uses a different API structure where each API token
/// belongs to a specific account, and the account_id is part of the request URL.
/// This provider extends the OpenAI-compatible base with per-account routing.
use async_trait::async_trait;

use crate::config::ProviderConfig;
use crate::error::{GatewayError, GatewayResult};
use crate::models::ChatCompletionRequest;
use crate::providers::traits::{ChatResponse, Provider, StreamResponse};
use crate::providers::{http_client};

/// Cloudflare Workers AI provider.
///
/// Each key has an associated account_id, and requests are routed to:
/// `https://api.cloudflare.com/client/v4/accounts/{account_id}/ai/v1/...`
#[derive(Debug)]
pub struct CloudflareProvider {
    name: String,
    base_url: String, // Base URL without account_id (e.g., "https://api.cloudflare.com/client/v4")
    proxy_url: Option<String>,
    health_check_model: String,
    timeout_seconds: u64,
    priority: u32,
}

#[allow(dead_code)]
impl CloudflareProvider {
    pub fn new(name: &str, config: &ProviderConfig) -> Self {
        Self {
            name: name.to_string(),
            base_url: config.base_url.clone(),
            proxy_url: config.proxy_url.clone(),
            health_check_model: config.health_check_model.clone(),
            timeout_seconds: config.timeout_seconds,
            priority: config.priority,
        }
    }

    /// Build the full API URL for a specific account and endpoint.
    fn account_url(&self, account_id: &str, endpoint: &str) -> String {
        format!(
            "{}/accounts/{}/ai/v1/{}",
            self.base_url.trim_end_matches('/'),
            account_id,
            endpoint.trim_start_matches('/')
        )
    }

    /// Extract account_id from a key config. Returns None if not configured.
    fn get_account_id(key_config: &crate::config::KeyConfig) -> Option<String> {
        key_config.account_id().map(|s| s.to_string()).filter(|s| !s.is_empty())
    }
}

#[async_trait]
impl Provider for CloudflareProvider {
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

    async fn list_models(&self, _api_key: &str, account_id: Option<&str>) -> GatewayResult<Vec<String>> {
            // For Cloudflare, we need the account_id from the key config.
            let account_id = match account_id {
                Some(id) if !id.is_empty() => id,
                _ => {
                    // No account_id provided, return health check model as fallback
                    return Ok(vec![self.health_check_model.clone()]);
                }
            };

            let client = http_client(self.timeout_seconds, self.proxy_url.as_deref())?;
            let url = format!(
                "{}/accounts/{}/ai/v1/models",
                self.base_url.trim_end_matches('/'),
                account_id
            );

            let response = client
                .get(&url)
                .header("Authorization", "Bearer")
                .header("Content-Type", "application/json")
                .send()
                .await?;

            let status = response.status();
            if !status.is_success() {
                let error_text = response.text().await.unwrap_or_default();
                return Err(GatewayError::UpstreamError(format!(
                    "Cloudflare list_models failed: {} - {}",
                    status, error_text
                )));
            }

            let body: serde_json::Value = response.json().await?;
            let models = body["result"]
                .as_array()
                .map(|arr| {
                    arr.iter()
                        .filter_map(|v| v["name"].as_str())
                        .map(|s| s.to_string())
                        .collect()
                })
                .unwrap_or_else(|| vec![self.health_check_model.clone()]);

            Ok(models)
        }

    async fn chat(
        &self,
        _api_key: &str,
        _request: ChatCompletionRequest,
    ) -> GatewayResult<ChatResponse> {
        // Cloudflare provider requires account_id per key which is not available
        // through the Provider trait. Use admin refresh for model discovery.
        return Err(GatewayError::UpstreamError(
            "Cloudflare provider requires account_id per key. Use admin refresh for model discovery.".into()
        ));
    }

    async fn chat_stream(
        &self,
        _api_key: &str,
        _request: ChatCompletionRequest,
    ) -> GatewayResult<StreamResponse> {
        // Same limitation as chat()
        return Err(GatewayError::UpstreamError(
            "Cloudflare provider requires account_id per key. Use admin refresh for model discovery.".into()
        ));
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
}