/// Chat completions handler: POST /v1/chat/completions
///
/// Supports both streaming (SSE) and non-streaming responses.
/// Routes through the router with automatic fallback.
use axum::{
    Json,
    body::Body,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use futures::StreamExt;
use std::time::Instant;

use crate::AppState;
use crate::api::SECURITY_REDACT_HEADERS;
use crate::error::GatewayError;
use crate::models::ChatCompletionRequest;

/// POST /v1/chat/completions
pub async fn chat_completions(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(request): Json<ChatCompletionRequest>,
) -> Response {
    // Extract agent name from header if present
    let agent_name = headers
        .get("x-agent-name")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());

    let request_id = headers
        .get("x-request-id")
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
        .unwrap_or_else(|| format!("req-{}", uuid::Uuid::new_v4()));

    let mut request = request;
    request.agent_name = agent_name.clone();
    request.request_id = Some(request_id.clone());
    crate::live_flow::with_request(async move {
    let started = Instant::now();

    // Log request (with sensitive headers redacted)
    let safe_headers = sanitize_headers(&headers);
    tracing::info!(
        request_id = %request_id,
        model = %request.model,
        agent = ?request.agent_name.as_deref().unwrap_or("default"),
        stage = "request_start", route = "standard",
        stream = request.stream.unwrap_or(false),
        "Chat completion request"
    );
    tracing::debug!(
        request_id = %request_id,
        headers = ?safe_headers,
        "Request headers (sanitized)"
    );

    // Increment request counter
    state
        .request_counter
        .fetch_add(1, std::sync::atomic::Ordering::Relaxed);

    let is_stream = request.stream.unwrap_or(false);

    // ⑩ 镜像体在 request 被 move 前序列化（仅非流式；流式双写另行批次）
    let mirror_body = if is_stream {
        None
    } else {
        serde_json::to_value(&request).ok()
    };

    let result = if is_stream {
        handle_stream(&state, request, &request_id).await
    } else {
        handle_non_stream(&state, request, &request_id).await
    };

    if result.is_err() {
        state
            .error_counter
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    match result {
        Ok(response) => {
            if !is_stream { crate::live_flow::finish("finished"); }
            tracing::info!(
                request_id = %request_id,
                stage = if is_stream { "request_accepted" } else { "request_complete" },
                route = "standard",
                outcome = if is_stream { "stream_accepted" } else { "nonstream_success" },
                elapsed_ms = started.elapsed().as_millis() as u64,
                stream = is_stream,
                "Chat completion request accepted"
            );
            // ⑩ 流量镜像：非流式成功后按抽样异步发影子网关（fire-and-forget，
            // 影子失败不影响本响应；消耗说明见 config MirrorConfig 注释）
            if let Some(fut) = mirror_body.and_then(|b| crate::api::mirror::maybe_mirror(&state, b, &request_id)) {
                tokio::spawn(fut);
            }
            response
        }
        Err(e) => {
            crate::live_flow::finish("failed");
            tracing::error!(
                request_id = %request_id,
                stage = "request_complete", route = "standard", outcome = "error",
                elapsed_ms = started.elapsed().as_millis() as u64,
                stream = is_stream,
                error_category = e.category(),
                error = %e,
                "Chat completion failed"
            );
            e.into_response()
        }
    }
    }).await
}

/// Handle a non-streaming chat completion.
async fn handle_non_stream(
    state: &AppState,
    request: ChatCompletionRequest,
    request_id: &str,
) -> Result<Response, GatewayError> {
    let deadline = std::time::Duration::from_secs(state.config.load().server.request_timeout);
    let result = tokio::time::timeout(deadline, state.router.chat_with_fallbacks(&request))
        .await
        .map_err(|_| GatewayError::Timeout("Gateway request deadline exceeded".into()))?;

    match result {
        Ok(response) => {
            tracing::info!(request_id = %request_id, "Chat completion completed successfully");
            let resp = Response::builder()
                .status(StatusCode::from_u16(response.status).unwrap_or(StatusCode::OK))
                .header("Content-Type", "application/json")
                .header("X-Request-Id", request_id)
                .body(Body::from(
                    serde_json::to_string(&response.body).unwrap_or_default(),
                ))
                .unwrap();
            Ok(resp)
        }
        Err(e) => Err(e),
    }
}

/// Handle a streaming (SSE) chat completion.
async fn handle_stream(
    state: &AppState,
    request: ChatCompletionRequest,
    request_id: &str,
) -> Result<Response, GatewayError> {
    let stream = state.router.chat_stream_with_fallbacks(&request).await?;
    Ok(relay_sse(state, stream, request_id))
}

/// Relay an upstream SSE stream to the client as an SSE response.
///
/// Shared by the router path and the adaptive path so both get the same
/// keep-alive, error and empty-stream handling.
pub(crate) fn relay_sse(
    state: &AppState,
    stream: crate::providers::traits::StreamResponse,
    request_id: &str,
) -> Response {
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(16);

    let req_id = request_id.to_string();
    let error_counter = state.error_counter.clone();
    let keepalive = std::time::Duration::from_secs(state.config.load().server.sse_keepalive.max(1));
    let runtime = super::routes::runtime_relay_lease();
    crate::live_flow::spawn_relay(async move {
        let _runtime = runtime;
        let mut stream = stream;
        let relay_started = std::time::Instant::now();
        let mut terminal_seen = false;
        let mut sent_data = false;
        let mut total_chunks: u64 = 0;
        let send_timeout = std::time::Duration::from_secs(30);
        let mut heartbeat = tokio::time::interval(keepalive);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        heartbeat.tick().await; // no immediate heartbeat
        loop {
            let result = tokio::select! {
                _ = tx.closed() => {
                    crate::live_flow::finish("cancelled");
                    tracing::info!(request_id = %req_id, stage = "relay_end", outcome = "downstream_cancelled", chunks = total_chunks, elapsed_ms = relay_started.elapsed().as_millis() as u64, "Stream relay ended");
                    return;
                }
                result = stream.next() => result,
                _ = heartbeat.tick() => {
                    // Router streams yield complete events; never split event bytes.
                    if !matches!(tokio::time::timeout(send_timeout,
                        tx.send(Ok(Bytes::from_static(b": keep-alive\n\n")))).await, Ok(Ok(()))) {
                        crate::live_flow::finish("cancelled");
                        tracing::info!(request_id = %req_id, stage = "relay_end", outcome = "downstream_unavailable", chunks = total_chunks, elapsed_ms = relay_started.elapsed().as_millis() as u64, "Stream relay ended during heartbeat");
                        return;
                    }
                    continue;
                }
            };
            match result {
                Some(Ok(bytes)) => {
                    sent_data = true;
                    terminal_seen |= bytes.as_ref() == b"data: [DONE]\n\n";
                    total_chunks += 1;
                    let flow_len = bytes.len();
                    let flow_data = bytes.starts_with(b"data:") && !terminal_seen;
                    let useful = flow_data && crate::live_flow::chat_frame_is_useful(&bytes);
                    if !matches!(tokio::time::timeout(send_timeout, tx.send(Ok(bytes))).await, Ok(Ok(()))) {
                        crate::live_flow::finish("cancelled");
                        tracing::info!(request_id = %req_id, stage = "relay_end", outcome = "downstream_unavailable", chunks = total_chunks, elapsed_ms = relay_started.elapsed().as_millis() as u64, "Stream relay ended");
                        return;
                    }
                    if total_chunks == 1 {
                        tracing::info!(request_id = %req_id, stage = "relay_first_event",
                            relay_elapsed_ms = relay_started.elapsed().as_millis() as u64,
                            "First SSE event queued to HTTP response; client receipt not measured");
                    }
                    if flow_data { crate::live_flow::response(flow_len); }
                    if useful { crate::live_flow::useful_output(); }
                }
                Some(Err(e)) => {
                    crate::live_flow::finish("failed");
                    error_counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    tracing::error!(request_id = %req_id, stage = "relay_end", outcome = "upstream_error", error_kind = e.category(), chunks = total_chunks, elapsed_ms = relay_started.elapsed().as_millis() as u64, "Stream error");
                    let error_body = serde_json::json!({"error": {
                        "message": sanitize_error(&e.to_string()),
                        "type": e.category(), "param": null, "code": "stream_error"
                    }});
                    // Do not send a fake successful terminal marker on failure.
                    let _ = tokio::time::timeout(send_timeout,
                        tx.send(Ok(Bytes::from(format!("data: {error_body}\n\n"))))).await;
                    return;
                }
                None => break,
            }
        }
        if !sent_data {
            crate::live_flow::finish("failed");
            tracing::warn!(request_id = %req_id, stage = "relay_end", outcome = "empty", elapsed_ms = relay_started.elapsed().as_millis() as u64, "Stream relay ended");
            error_counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let _ = tokio::time::timeout(send_timeout, tx.send(Ok(Bytes::from_static(
                b"data: {\"error\":{\"message\":\"Empty response from provider\",\"type\":\"upstream_error\",\"code\":\"empty_stream\"}}\n\n"
            )))).await;
            return;
        }
        crate::live_flow::finish(if terminal_seen { "finished" } else { "failed" });
        tracing::info!(request_id = %req_id, stage = "relay_end", outcome = if terminal_seen { "terminal_forwarded" } else { "eof_without_marker" }, chunks = total_chunks, elapsed_ms = relay_started.elapsed().as_millis() as u64, "Stream relay ended");
    });

    let body = Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx));

    let response = Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", "text/event-stream")
        .header("Cache-Control", "no-cache")
        .header("Connection", "keep-alive")
        .header("X-Accel-Buffering", "no")
        .header("X-Request-Id", request_id)
        .body(body)
        .unwrap();

    response
}

/// Sanitize headers for logging: remove sensitive values.
fn sanitize_headers(headers: &HeaderMap) -> Vec<(String, String)> {
    headers
        .iter()
        .map(|(name, value)| {
            let name_str = name.as_str().to_lowercase();
            if SECURITY_REDACT_HEADERS.contains(&name_str.as_str()) {
                (name_str, "[REDACTED]".into())
            } else {
                (name_str, value.to_str().unwrap_or("[binary]").to_string())
            }
        })
        .collect()
}

/// Sanitize error messages that might contain keys or tokens.
fn sanitize_error(msg: &str) -> String {
    crate::error::sanitize_diagnostic(msg)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::sync::atomic::AtomicU64;
    use std::time::{Duration, Instant};

    use async_trait::async_trait;
    use dashmap::DashMap;
    use parking_lot::Mutex as ParkingMutex;

    use super::handle_non_stream;
    use crate::AppState;
    use crate::config::{
        Config, CorsConfig, KeyConfig, KeyTier, ModelAlias, ProviderConfig, ProviderType,
        RoutingConfig, RoutingStrategy, ServerConfig, StateConfig, WatcherConfig,
    };
    use crate::error::{GatewayError, GatewayResult};
    use crate::health::HealthRegistry;
    use crate::keyhub::KeyHub;
    use crate::models::{ChatCompletionRequest, ChatMessage};
    use crate::providers::traits::{ChatResponse, Provider, StreamResponse};
    use crate::router::Router;
    use crate::state::PersistedState;
    use std::collections::HashSet;

    #[derive(Debug, Default)]
    struct SlowProvider {
        unpolled: Option<Arc<UnpolledProbe>>,
        nonstream_captured: Option<Arc<ParkingMutex<Vec<serde_json::Value>>>>,
    }

    #[derive(Debug, Default)]
    struct UnpolledProbe {
        dispatches: ParkingMutex<Vec<String>>,
        tail_polls: AtomicU64,
        tail_drops: AtomicU64,
    }

    struct HeldTail(Arc<UnpolledProbe>);

    impl HeldTail {
        fn poll(&self) -> std::task::Poll<Option<GatewayResult<bytes::Bytes>>> {
            self.0.tail_polls.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            std::task::Poll::Pending
        }
    }

    impl Drop for HeldTail {
        fn drop(&mut self) {
            self.0.tail_drops.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    #[async_trait]
    impl Provider for SlowProvider {
        fn name(&self) -> &str {
            "slow"
        }

        fn base_url(&self) -> &str {
            "http://slow"
        }

        async fn list_models(&self, _api_key: &str, _account_id: Option<&str>) -> GatewayResult<Vec<String>> {
            Ok(vec!["slow-model".into()])
        }

        async fn chat(
            &self,
            _api_key: &str,
            request: ChatCompletionRequest,
        ) -> GatewayResult<ChatResponse> {
            if let Some(captured) = &self.nonstream_captured {
                captured.lock().push(serde_json::to_value(&request).unwrap());
                return Ok(ChatResponse::new(serde_json::json!({
                    "id":"chatcmpl-fixture",
                    "choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],
                    "usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}
                }), 200, None));
            }
            tokio::time::sleep(Duration::from_secs(3)).await;
            Ok(ChatResponse::new(
                serde_json::json!({"id": "too-late"}),
                200,
                None,
            ))
        }

        async fn chat_stream(
            &self,
            api_key: &str,
            request: ChatCompletionRequest,
        ) -> GatewayResult<StreamResponse> {
            use bytes::Bytes;
            use futures::{StreamExt, stream};

            let probe = self.unpolled.as_ref().expect("not a streaming fixture");
            assert_eq!(api_key, "slow-key");
            assert_eq!(request.stream, Some(true));
            let label = crate::models::content_to_text(&request.messages[0].content);
            let text = match label.as_str() {
                "hold" => "held-useful-token",
                "next" => "next-useful-token",
                _ => panic!("unexpected upstream dispatch: {label}"),
            };
            probe.dispatches.lock().push(label.clone());
            let start = serde_json::json!({
                "id":"chatcmpl-fixture", "object":"chat.completion.chunk",
                "created":1, "model":"slow-model",
                "choices":[{"index":0,"delta":{"role":"assistant","content":text},"finish_reason":null}]
            });
            let first = Ok(Bytes::from(format!("data: {start}\n\n")));
            if label == "hold" {
                let tail = HeldTail(probe.clone());
                return Ok(Box::pin(stream::iter([first]).chain(
                    stream::poll_fn(move |_| tail.poll()),
                )));
            }
            Ok(Box::pin(stream::iter([
                first,
                Ok(Bytes::from_static(b"data: {\"id\":\"chatcmpl-fixture\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"slow-model\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n")),
                Ok(Bytes::from_static(b"data: [DONE]\n\n")),
            ])))
        }

        async fn health_check(&self, _api_key: &str) -> GatewayResult<u64> {
            Ok(1)
        }

        fn health_check_model(&self) -> &str {
            "slow-model"
        }

        fn timeout_seconds(&self) -> u64 {
            1
        }

        fn priority(&self) -> u32 {
            0
        }
    }

    fn fixture(provider: SlowProvider, max_concurrent_requests: usize) -> (AppState, Arc<Config>) {
        let provider_config = ProviderConfig {
            provider_type: ProviderType::OpenaiCompatible,
            enabled: true,
            key_tier: None,
            key_rpm_limit: None,
            base_url: "http://slow".into(),
            proxy_url: None,
            keys: vec![KeyConfig::detailed("slow-key", KeyTier::Free)],
            health_check_model: "slow-model".into(),
            timeout_seconds: 1,
            priority: 0,
            auth_header: None,
            disabled_keys: Vec::new(),
            strip_reasoning_content: false,
            strip_extra_fields: Vec::new(),
            request_stream_usage: None,
        };
        let config = Arc::new(Config {
            degradation: Default::default(),
            keys_file: String::new(),
            server: ServerConfig {
                host: "127.0.0.1".into(),
                port: 9000,
                log_level: "info".into(),
                request_timeout: 1,
                sse_keepalive: 15,
                max_request_body_bytes: 4 * 1024 * 1024,
                max_concurrent_requests,
            },
            routing: RoutingConfig {
                strategy: RoutingStrategy::LeastFailed,
                fail_threshold: 3,
                cooldown_seconds: 60,
                auto_discover: true,
                ..Default::default()
            },
            fallback: vec!["slow".into()],
            agents: HashMap::new(),
            models: HashMap::from([(
                "slow".into(),
                ModelAlias {
                    provider: "slow".into(),
                    model: "slow-model".into(),
                },
            )]),
            model_fallbacks: HashMap::new(),
            providers: HashMap::from([("slow".into(), provider_config)]),
            watcher: WatcherConfig::default(),
            state: StateConfig::default(),
            cors: CorsConfig::default(),
            adaptive_routing: Default::default(),
            context_compression: Default::default(),
            logging: Default::default(),
            auth: Default::default(),
        });
        let providers = Arc::new(DashMap::new());
        providers.insert(
            "slow".into(),
            Box::new(provider) as crate::providers::BoxedProvider,
        );
        let keyhub = Arc::new(KeyHub::new(config.routing.clone()));
        keyhub.register_provider("slow", config.providers["slow"].keys.clone());
        keyhub.update_models("slow", "slow-key", vec!["slow-model".into()]);
        let disabled_models = Arc::new(parking_lot::RwLock::new(
            HashMap::<String, HashSet<String>>::new(),
        ));
        let enabled_models = Arc::new(parking_lot::RwLock::new(HashSet::new()));
        let degradation = Arc::new(crate::degradation::Degradation::new(
            Default::default(),
        ));
        let live_config = crate::config::LiveConfig::new(config.clone());
let provider_gates = Arc::new(parking_lot::RwLock::new(std::collections::HashMap::from([(
            // ⑰ fail-closed：测试渠道放行目标模型，否则 ModelNotAllowed
            "slow".to_string(),
            vec!["slow".to_string()],
        )])));
        // Use the same registry for Standard Router and AppState/Auto, as in production.
        let circuit_breaker_registry = Arc::new(crate::circuit_breaker::CircuitBreakerRegistry::new(
            crate::circuit_breaker::CircuitBreakerConfig::default(),
        ));
        let router = Arc::new(Router::new(
                            live_config.clone(),
                            providers.clone(),
                            keyhub.clone(),
                            disabled_models.clone(),
                            enabled_models.clone(),
                            provider_gates.clone(),
                            Arc::new(parking_lot::RwLock::new(std::collections::HashMap::new())),
                            Arc::new(parking_lot::RwLock::new(std::collections::HashMap::new())),
                            degradation.clone(),
                            Arc::new(crate::scoring::ScoringEngine::new()),
                            None,
                            Arc::new(crate::route_learning::RouteLearning::new()),
                            circuit_breaker_registry.clone(),
                        ));
        let (sse_tx, _) = tokio::sync::broadcast::channel::<String>(256);
        let state = AppState {
            config: live_config,
            state: Arc::new(parking_lot::RwLock::new(PersistedState::new())),
            http_client: reqwest::Client::new(),
            providers,
            keyhub,
            router,
            health_registry: Arc::new(HealthRegistry::new()),
            request_counter: Arc::new(AtomicU64::new(0)),
            error_counter: Arc::new(AtomicU64::new(0)),
            mirror_sent: Arc::new(AtomicU64::new(0)),
            mirror_errors: Arc::new(AtomicU64::new(0)),
            drift_state: Arc::new(crate::drift::DriftState::new()),
            start_time: Instant::now(),
            sse_tx,
            disabled_models,
            enabled_models,
            provider_gates: provider_gates.clone(),
            logs: std::sync::Arc::new(crate::log_ring::LogRing::new()),
            scoring: Arc::new(crate::scoring::ScoringEngine::new()),

            fallback_chains: Arc::new(parking_lot::RwLock::new(std::collections::HashMap::new())),            degradation: degradation.clone(),
            model_fallbacks: Arc::new(parking_lot::RwLock::new(std::collections::HashMap::new())),
            model_meta: None,
            provider_rules: std::sync::Arc::new(
                crate::provider_rules::ProviderRuleStore::open(std::path::Path::new(":memory:"))
                    .expect("in-memory rules store"),
            ),
            route_learning: Arc::new(crate::route_learning::RouteLearning::new()),
            circuit_breaker_registry,
            hot_reloader: None,
            request_semaphore: Arc::new(tokio::sync::Semaphore::new(max_concurrent_requests)),
            _sync_handle: Arc::new(ParkingMutex::new(None)),
        };
        (state, config)
    }

    // Standard must keep independently admitted credentials after key-scoped
    // failures, matching the existing Auto classifier/plan contract.
    #[derive(Debug, Clone, Copy)]
    enum TransportFault { Timeout, Connection, Shared429, Server500 }

    impl TransportFault {
        fn error(self) -> GatewayError {
            match self {
                Self::Timeout => GatewayError::Timeout("fixture upstream timeout".into()),
                Self::Connection => GatewayError::UpstreamError("fixture connection refused".into()),
                Self::Shared429 => GatewayError::http_error(429,
                    r#"{"error":{"metadata":{"limit_source":"upstream_provider_shared_pool"}}}"#, None),
                Self::Server500 => GatewayError::http_error(500, "fixture server failure", None),
            }
        }
        fn sibling_expected(self) -> bool {
            matches!(self, Self::Timeout | Self::Connection)
        }
    }

    #[derive(Debug, Clone, Copy)]
    enum FaultPhase { Nonstream, Headers, FirstEvent, Committed }

    #[derive(Debug)]
    struct TransportSiblingProvider {
        fault: TransportFault,
        phase: FaultPhase,
        dispatches: Arc<ParkingMutex<Vec<String>>>,
    }

    #[async_trait]
    impl Provider for TransportSiblingProvider {
        fn name(&self) -> &str { "slow" }
        fn base_url(&self) -> &str { "http://slow" }
        async fn list_models(&self, _: &str, _: Option<&str>) -> GatewayResult<Vec<String>> {
            Ok(vec!["slow-model".into()])
        }
        async fn chat(&self, key: &str, _: ChatCompletionRequest) -> GatewayResult<ChatResponse> {
            self.dispatches.lock().push(key.to_owned());
            if key == "bad-key" { return Err(self.fault.error()); }
            Ok(ChatResponse::new(serde_json::json!({
                "id":"fixture","choices":[{"index":0,"message":{"role":"assistant","content":"healthy-sibling"},"finish_reason":"stop"}],
                "usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}
            }), 200, None))
        }
        async fn chat_stream(&self, key: &str, _: ChatCompletionRequest) -> GatewayResult<StreamResponse> {
            use bytes::Bytes;
            use futures::stream;
            self.dispatches.lock().push(key.to_owned());
            if key == "bad-key" && matches!(self.phase, FaultPhase::Headers) {
                return Err(self.fault.error());
            }
            if key == "bad-key" && matches!(self.phase, FaultPhase::FirstEvent) {
                return Ok(Box::pin(stream::iter([Err(self.fault.error())])));
            }
            let chunk = serde_json::json!({
                "id":"fixture","object":"chat.completion.chunk","created":1,"model":"slow-model",
                "choices":[{"index":0,"delta":{"role":"assistant","content":
                    if key == "bad-key" { "committed-primary" } else { "healthy-sibling" }},
                    "finish_reason":null}]
            });
            let first = Ok(Bytes::from(format!("data: {chunk}\n\n")));
            if key == "bad-key" {
                return Ok(Box::pin(stream::iter([first, Err(self.fault.error())])));
            }
            Ok(Box::pin(stream::iter([first,
                Ok(Bytes::from_static(b"data: {\"id\":\"fixture\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"slow-model\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n")),
                Ok(Bytes::from_static(b"data: [DONE]\n\n"))
            ])))
        }
        async fn health_check(&self, _: &str) -> GatewayResult<u64> { Ok(1) }
        fn health_check_model(&self) -> &str { "slow-model" }
        fn timeout_seconds(&self) -> u64 { 1 }
        fn priority(&self) -> u32 { 0 }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn standard_transport_failure_preserves_only_admitted_healthy_siblings() {
        use futures::StreamExt;
        for phase in [FaultPhase::Nonstream, FaultPhase::Headers, FaultPhase::FirstEvent, FaultPhase::Committed] {
            for fault in [TransportFault::Timeout, TransportFault::Connection, TransportFault::Shared429, TransportFault::Server500] {
                let (state, config) = fixture(SlowProvider::default(), 64);
                let dispatches = Arc::new(ParkingMutex::new(Vec::new()));
                state.providers.insert("slow".into(), Box::new(TransportSiblingProvider {
                    fault, phase, dispatches: dispatches.clone(),
                }) as crate::providers::BoxedProvider);
                let mut routing = config.routing.clone();
                routing.strategy = RoutingStrategy::Priority;
                state.keyhub.update_routing(&routing);
                state.keyhub.register_provider("slow", vec![
                    KeyConfig::detailed("bad-key", KeyTier::Free),
                    KeyConfig::detailed("healthy-key", KeyTier::Free),
                ]);
                for key in ["bad-key", "healthy-key"] {
                    state.keyhub.update_models("slow", key, vec!["slow-model".into()]);
                }
                state.provider_gates.write().insert("slow".into(), vec!["slow".into(), "slow-model".into()]);
                let stream = !matches!(phase, FaultPhase::Nonstream);
                let request = ChatCompletionRequest {
                    model: "slow".into(),
                    messages: vec![ChatMessage { role: "user".into(), content: serde_json::json!("hello"),
                        name: None, tool_calls: None, tool_call_id: None, extra: serde_json::Map::new() }],
                    temperature: None, top_p: None, n: None, stream: Some(stream), stop: None,
                    max_tokens: None, presence_penalty: None, frequency_penalty: None, user: None,
                    request_id: Some(format!("transport-{phase:?}-{fault:?}")), agent_name: None,
                    extra: serde_json::Map::new(),
                };
                let committed = matches!(phase, FaultPhase::Committed);
                let should_switch = fault.sibling_expected() && !committed;
                if stream {
                    match state.router.chat_stream_with_fallbacks(&request).await {
                        Ok(mut response) => {
                            let mut body = String::new();
                            while let Some(frame) = response.next().await {
                                match frame {
                                    Ok(bytes) => body.push_str(&String::from_utf8_lossy(&bytes)),
                                    Err(_) => break,
                                }
                            }
                            assert!(should_switch || committed, "{phase:?}/{fault:?}: unexpected successful opening");
                            if should_switch {
                                assert!(body.contains("healthy-sibling") && body.contains("[DONE]"), "{phase:?}/{fault:?}: {body}");
                            } else {
                                assert!(body.contains("committed-primary"), "{phase:?}/{fault:?}: {body}");
                                assert!(!body.contains("healthy-sibling"), "{phase:?}/{fault:?}: replay after commit");
                            }
                        }
                        Err(error) => assert!(!should_switch && !committed, "{phase:?}/{fault:?}: {error}"),
                    }
                } else {
                    let result = state.router.chat_with_fallbacks(&request).await;
                    assert_eq!(result.is_ok(), should_switch, "{phase:?}/{fault:?}: {result:?}");
                    if let Ok(response) = result {
                        assert_eq!(response.body["choices"][0]["message"]["content"], "healthy-sibling");
                    }
                }
                let expected = if should_switch { vec!["bad-key", "healthy-key"] } else { vec!["bad-key"] };
                assert_eq!(*dispatches.lock(), expected, "{phase:?}/{fault:?}: unexpected dispatch");
            }
        }
    }

    /// The real standard and Auto route entry points share the selected
    /// provider adapter. The private fixture switch never impersonates Agnes:
    /// all HTTP is loopback and aliases/keys are synthetic.
    #[tokio::test(flavor = "current_thread")]
    async fn explicit_tool_parameters_compatibility_keeps_agent_round_trip() {
        use crate::api::routes::{build_with_owned_drain, owned_drain::Gate};
        use crate::providers::openai_compatible::OpenAiCompatibleProvider;
        use axum::{body::{Body, to_bytes}, extract::ConnectInfo, http::Request};
        use serde_json::{Value, json};
        use std::net::SocketAddr;
        use tower::Service;

        async fn dispatch(mut app: axum::Router, path: &str, body: &Value) -> (u16, String) {
            let mut req = Request::builder().method("POST").uri(path)
                .header("content-type", "application/json")
                .body(Body::from(body.to_string())).unwrap();
            req.extensions_mut().insert(ConnectInfo("127.0.0.1:49999".parse::<SocketAddr>().unwrap()));
            tokio::time::timeout(Duration::from_secs(5), async {
                std::future::poll_fn(|cx| <axum::Router as Service<Request<Body>>>::poll_ready(&mut app, cx)).await.unwrap();
                let response = <axum::Router as Service<Request<Body>>>::call(&mut app, req).await.unwrap();
                let status = response.status().as_u16();
                let bytes = to_bytes(response.into_body(), 65536).await.unwrap();
                (status, String::from_utf8(bytes.to_vec()).unwrap())
            }).await.expect("fixture route timed out")
        }
        fn response(stream: bool, followup: bool, call: &Value) -> String {
            let choice = if followup {
                json!({"index":0,"message":{"role":"assistant","content":"fixture-result"},"finish_reason":"stop"})
            } else {
                json!({"index":0,"message":{"role":"assistant","content":null,"tool_calls":[call.clone()]},"finish_reason":"tool_calls"})
            };
            if !stream {
                return json!({"id":"chatcmpl-fixture","object":"chat.completion","model":"slow-model","created":1,
                    "choices":[choice],"usage":{"prompt_tokens":10,"completion_tokens":5,"total_tokens":15}}).to_string();
            }
            let delta = if followup {
                json!({"role":"assistant","content":"fixture-result"})
            } else {
                json!({"role":"assistant","tool_calls":[{"index":0,"id":call["id"],"type":"function",
                    "function":{"name":call["function"]["name"],"arguments":"{"}}]})
            };
            let mut deltas = vec![delta];
            if !followup {
                deltas.push(json!({"tool_calls":[{"index":0,"function":{"arguments":"}"}}]}));
            }
            let mut result = String::new();
            for delta in deltas {
                let event = json!({"id":"chatcmpl-fixture","object":"chat.completion.chunk","model":"slow-model","created":1,
                    "choices":[{"index":0,"delta":delta,"finish_reason":null}]});
                result.push_str(&format!("data: {event}\n\n"));
            }
            let event = json!({"id":"chatcmpl-fixture","object":"chat.completion.chunk","model":"slow-model","created":1,
                "choices":[{"index":0,"delta":{},"finish_reason":choice["finish_reason"]}]});
            result.push_str(&format!("data: {event}\n\ndata: [DONE]\n\n"));
            result
        }
        let (state, config) = fixture(SlowProvider::default(), 1);
        let mut upstream = mockito::Server::new_async().await;
        let mut config = (*config).clone();
        config.server.request_timeout = 4;
        config.adaptive_routing.enabled = true;
        config.routing.confirmed_free_models.insert("slow".into(), vec!["slow-model".into()]);
        config.providers.get_mut("slow").unwrap().base_url = upstream.url();
        config.providers.get_mut("slow").unwrap().request_stream_usage = Some(false);
        config.providers.get_mut("slow").unwrap().timeout_seconds = 3;
        let config = Arc::new(config);
        state.config.store(config.clone());
        state.provider_gates.write().insert("slow".into(), vec!["slow".into(), "slow-model".into()]);
        let install_adapter = |strict: bool| {
            let mut adapter = OpenAiCompatibleProvider::new("slow", &config.providers["slow"]);
            if strict { adapter.require_tool_parameters_for_fixture(); }
            state.providers.insert("slow".into(), Box::new(adapter) as crate::providers::BoxedProvider);
        };
        let key_health = || {
            let snapshot = state.keyhub.snapshot();
            let key = &snapshot[0].1[0];
            (key.status, key.cooldown_until, key.fail_count, key.last_error_status)
        };
        let fingerprint = crate::keyhub::key_fingerprint("slow-key");
        let expected_scopes = [format!("slow::slow-model"), format!("slow::slow-model::{fingerprint}")];
        // Establish closed synthetic scopes even before the first rejected
        // dispatch. No existing fixture or production breaker is reset.
        for scope in &expected_scopes {
            state.circuit_breaker_registry.get_or_create(scope);
        }
        let accounting = || {
            let snapshot = state.keyhub.snapshot();
            let key = &snapshot[0].1[0];
            assert_eq!(key.in_flight.load(std::sync::atomic::Ordering::Relaxed), 0);
            let pending = state.keyhub.pending_tokens_for_key_id("slow", &fingerprint);
            assert_eq!(pending, 0);
            let mut breakers = state.circuit_breaker_registry.all();
            breakers.sort_by(|a,b| a.0.cmp(&b.0));
            assert_eq!(breakers.len(), 2);
            assert!(breakers.iter().all(|(name, status, count)| expected_scopes.contains(name)
                && *status == crate::circuit_breaker::CircuitState::Closed && *count == 0));
            (key.rpd_count, key.tpd_prompt_count, key.tpd_completion_count, key.recovered_tpd_hold,
                pending, breakers)
        };
        let check_rejection = |response: &str, stream: bool, diagnostic: &str| {
            let body: Value = serde_json::from_str(response).unwrap();
            assert_eq!(body["error"]["code"], "http_error");
            let message = body["error"]["message"].as_str().unwrap()
                .strip_prefix("Upstream provider returned HTTP 400: ").unwrap();
            if stream {
                assert_eq!(serde_json::from_str::<Value>(message).unwrap(),
                    json!({"error":{"type":"invalid_request_error","message":diagnostic}}));
            } else {
                assert_eq!(message, diagnostic);
            }
        };
        let schema = json!({"type":"object","properties":{},"additionalProperties":false});
        let call = json!({"id":"call_fixture","type":"function","function":{"name":"fixture_clock","arguments":"{}"}});
        let app = build_with_owned_drain(state.clone(), &config, Some(Gate::new()));
        for path in ["/v1/chat/completions", "/auto/v1/chat/completions"] {
            for stream in [false, true] {
                let original = json!({
                    "model":"slow","messages":[{"role":"user","content":"Clock fixture"}],
                    "tools":[{"type":"function","function":{"name":"fixture_clock","description":"No arguments"}},
                        {"type":"function","function":{"name":"fixture_other","parameters":{"type":"object","properties":{"n":{"type":"integer","enum":[1,2]}},"required":["n"],"additionalProperties":false}}}],
                    "tool_choice":{"type":"function","function":{"name":"fixture_clock"}},
                    "max_tokens":16, "stream":stream
                });
                let mut wire = original.clone();
                wire["model"] = json!("slow-model");
                install_adapter(false);
                let health = key_health();
                let prior = accounting();
                let reject = upstream.mock("POST", "/chat/completions")
                    .match_header("authorization", "Bearer slow-key")
                    .match_body(mockito::Matcher::Json(wire.clone())).with_status(400)
                    .with_header("content-type","application/json")
                    .with_body(r#"{"error":{"type":"invalid_request_error","message":"tools.function.parameters missing"}}"#)
                    .expect(1).create_async().await;
                let (status, rejected_body) = dispatch(app.clone(), path, &original).await;
                assert_eq!(status, 400);
                check_rejection(&rejected_body, stream, "tools.function.parameters missing");
                reject.assert_async().await;
                reject.remove();
                assert_eq!(key_health(), health, "request shape 400 altered credential health");
                let after = accounting();
                assert_eq!(after.0, prior.0 + 1, "actual rejected dispatch still incurs request count");
                assert_eq!((after.1, after.2, after.3, after.4, after.5),
                    (prior.1, prior.2, prior.3, prior.4, prior.5));
                install_adapter(true);
                let mut repaired = wire.clone();
                repaired["tools"][0]["function"]["parameters"] = schema.clone();
                let result = response(stream, false, &call);
                let exact = upstream.mock("POST", "/chat/completions")
                    .match_header("authorization", "Bearer slow-key")
                    .match_body(mockito::Matcher::Json(repaired.clone())).with_status(200)
                    .with_header("content-type", if stream {"text/event-stream"} else {"application/json"})
                    .with_body(result).expect(1).create_async().await;
                let (status, result) = dispatch(app.clone(), path, &original).await;
                assert_eq!(status, 200, "{path} stream={stream}: {result}");
                exact.assert_async().await;
                exact.remove();
                if stream {
                    let mut name = String::new();
                    let mut args = String::new();
                    let mut id = String::new();
                    let mut done = 0;
                    for line in result.lines().filter_map(|line| line.strip_prefix("data: ")) {
                        if line == "[DONE]" { done += 1; continue; }
                        let event: Value = serde_json::from_str(line).unwrap();
                        if let Some(calls) = event.pointer("/choices/0/delta/tool_calls").and_then(Value::as_array) {
                            for tool in calls {
                                if let Some(v) = tool.get("id").and_then(Value::as_str) { id.push_str(v); }
                                if let Some(v) = tool.pointer("/function/name").and_then(Value::as_str) { name.push_str(v); }
                                if let Some(v) = tool.pointer("/function/arguments").and_then(Value::as_str) { args.push_str(v); }
                            }
                        }
                    }
                    assert_eq!((id.as_str(), name.as_str(), args.as_str(), done), ("call_fixture","fixture_clock","{}",1));
                } else {
                    let value: Value = serde_json::from_str(&result).unwrap();
                    assert_eq!(value.pointer("/choices/0/message/tool_calls/0"), Some(&call));
                    assert_eq!(value.pointer("/choices/0/finish_reason").and_then(Value::as_str), Some("tool_calls"));
                }

                // Replay a real second round. The client still omits the empty
                // declaration; only adapter serialization may materialize it.
                let mut second = original.clone();
                second["messages"].as_array_mut().unwrap().extend([
                    json!({"role":"assistant","content":null,"tool_calls":[call.clone()]}),
                    json!({"role":"tool","tool_call_id":"call_fixture","content":"local-time-fixture"}),
                ]);
                second["tool_choice"] = json!("auto");
                let mut second_wire = second.clone();
                second_wire["model"] = json!("slow-model");
                second_wire["tools"][0]["function"]["parameters"] = schema.clone();
                let next = upstream.mock("POST", "/chat/completions")
                    .match_header("authorization", "Bearer slow-key")
                    .match_body(mockito::Matcher::Json(second_wire)).with_status(200)
                    .with_header("content-type", if stream {"text/event-stream"} else {"application/json"})
                    .with_body(response(stream, true, &call)).expect(1).create_async().await;
                let (status, result) = dispatch(app.clone(), path, &second).await;
                assert_eq!(status, 200, "{path} second stream={stream}: {result}");
                if stream {
                    let mut text = String::new();
                    let mut done = 0;
                    for line in result.lines().filter_map(|line| line.strip_prefix("data: ")) {
                        if line == "[DONE]" { done += 1; continue; }
                        let event: Value = serde_json::from_str(line).unwrap();
                        assert!(event.pointer("/choices/0/delta/tool_calls").is_none());
                        if let Some(v) = event.pointer("/choices/0/delta/content").and_then(Value::as_str) {
                            text.push_str(v);
                        }
                    }
                    assert_eq!((text.as_str(), done), ("fixture-result", 1));
                } else {
                    let value: Value = serde_json::from_str(&result).unwrap();
                    assert_eq!(value.pointer("/choices/0/message/content").and_then(Value::as_str), Some("fixture-result"));
                    assert_eq!(value.pointer("/choices/0/finish_reason").and_then(Value::as_str), Some("stop"));
                }
                next.assert_async().await;
                next.remove();

                // Explicit null/invalid schema is not a missing field.
                for bad_schema in [Value::Null, json!(42)] {
                    let mut bad = original.clone();
                    bad["tools"][0]["function"]["parameters"] = bad_schema;
                    let mut bad_wire = bad.clone();
                    bad_wire["model"] = json!("slow-model");
                    let health = key_health();
                    let prior = accounting();
                    let rejected = upstream.mock("POST", "/chat/completions")
                        .match_header("authorization", "Bearer slow-key")
                        .match_body(mockito::Matcher::Json(bad_wire)).with_status(400)
                        .with_header("content-type","application/json")
                        .with_body(r#"{"error":{"type":"invalid_request_error","message":"invalid explicit tool schema"}}"#)
                        .expect(1).create_async().await;
                    let (status, rejected_body) = dispatch(app.clone(), path, &bad).await;
                    assert_eq!(status, 400);
                    check_rejection(&rejected_body, stream, "invalid explicit tool schema");
                    rejected.assert_async().await;
                    rejected.remove();
                    assert_eq!(key_health(), health);
                    let after = accounting();
                    assert_eq!(after.0, prior.0 + 1);
                    assert_eq!((after.1, after.2, after.3, after.4, after.5),
                        (prior.1, prior.2, prior.3, prior.4, prior.5));
                }
            }
        }
    }

    #[tokio::test]
    async fn non_stream_request_honors_gateway_timeout() {
        let (state, _) = fixture(SlowProvider::default(), 64);
        let request = ChatCompletionRequest {
            model: "slow".into(),
            messages: vec![ChatMessage {
                role: "user".into(),
                content: serde_json::json!("hello"),
                name: None,
                tool_calls: None,
                tool_call_id: None,
                extra: serde_json::Map::new(),
            }],
            temperature: None,
            top_p: None,
            n: None,
            stream: Some(false),
            stop: None,
            max_tokens: None,
            presence_penalty: None,
            frequency_penalty: None,
            user: None,
            request_id: Some("timeout-test".into()),
            agent_name: None,
            extra: serde_json::Map::new(),
        };

        let result = handle_non_stream(&state, request, "timeout-test").await;

        assert!(
            matches!(result, Err(GatewayError::Timeout(_))),
            "expected a gateway timeout, got {result:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn standard_nonstream_route_rejects_empty_and_cleans_null_parts_before_dispatch() {
        use crate::api::routes::{build_with_owned_drain, owned_drain::Gate};
        use axum::{body::{Body, to_bytes}, extract::ConnectInfo, http::Request};
        use std::net::SocketAddr;
        use tower::Service;

        async fn dispatch(mut app: axum::Router, mut body: serde_json::Value) -> axum::response::Response {
            body["model"] = serde_json::json!("slow");
            body["stream"] = serde_json::json!(false);
            let mut req = Request::builder()
                .method("POST").uri("/v1/chat/completions")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string())).unwrap();
            req.extensions_mut().insert(ConnectInfo(
                "127.0.0.1:49999".parse::<SocketAddr>().unwrap(),
            ));
            std::future::poll_fn(|cx|
                <axum::Router as Service<Request<Body>>>::poll_ready(&mut app, cx),
            ).await.unwrap();
            <axum::Router as Service<Request<Body>>>::call(&mut app, req).await.unwrap()
        }

        let captured = Arc::new(ParkingMutex::new(Vec::new()));
        let (state, config) = fixture(SlowProvider {
            nonstream_captured: Some(captured.clone()), ..Default::default()
        }, 1);
        let app = build_with_owned_drain(state.clone(), &config, Some(Gate::new()));
        let start_count = state.keyhub.snapshot()[0].1[0].rpd_count;
        for body in [
            serde_json::json!({"messages":[]}),
            serde_json::json!({"messages":[{"role":"user","content":[{"type":"text","text":null}]}]}),
            // Arbitrary metadata and empty/invalid extension placeholders are not payloads.
            serde_json::json!({"messages":[{"role":"assistant","content":null,
                "function_call":{"name":"","arguments":"{}"},"audio":{"id":""},
                "refusal":" ","metadata":{"tag":"not input"}}],
                "functions":[{"description":"missing required name"}]}),
        ] {
            let bad = dispatch(app.clone(), body).await;
            assert_eq!(bad.status(), axum::http::StatusCode::BAD_REQUEST);
            let body = to_bytes(bad.into_body(), 8192).await.unwrap();
            assert_eq!(serde_json::from_slice::<serde_json::Value>(&body).unwrap()["error"]["type"], "invalid_request");
            assert!(captured.lock().is_empty(), "dead request reached provider");
            assert_eq!(state.keyhub.snapshot()[0].1[0].rpd_count, start_count);
        }

        let valid_part = serde_json::json!({"type":"text","text":"hello"});
        let image_part = serde_json::json!({"type":"image_url","image_url":{"url":"https://example.invalid/image.png"}});
        let mixed = serde_json::json!({"messages":[{"role":"system","content":""},
            {"role":"user","content":[{"type":"text","text":null}, valid_part.clone(), image_part.clone()]}]});
        let cleaned = serde_json::json!([{"role":"system","content":""},
            {"role":"user","content":[valid_part, image_part]}]);
        // Both history forms have real serialized payload despite no visible text.
        let modern = serde_json::json!({"messages":[{"role":"assistant","content":null,
            "tool_calls":[{"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{}"}}]},
            {"role":"tool","tool_call_id":"call_1","content":""}]});
        let legacy = serde_json::json!({"messages":[{"role":"assistant","content":null,
            "function_call":{"name":"lookup","arguments":"{}"}},
            {"role":"function","name":"lookup","content":""}]});
        let functions = serde_json::json!({"messages":[{"role":"user","content":""}],
            "functions":[{"name":"lookup","parameters":{"type":"object","properties":{}}}],
            "function_call":{"name":"lookup"}});
        let refusal = serde_json::json!({"messages":[{"role":"assistant","content":"","refusal":"Cannot complete."}]});
        let audio = serde_json::json!({"messages":[{"role":"assistant","content":"","audio":{"id":"audio_1"}}]});
        let cases = [
            (mixed, cleaned),
            (modern.clone(), modern["messages"].clone()),
            (legacy.clone(), legacy["messages"].clone()),
            (functions.clone(), functions["messages"].clone()),
            (refusal.clone(), refusal["messages"].clone()),
            (audio.clone(), audio["messages"].clone()),
        ];
        for (idx, (body, expected_messages)) in cases.into_iter().enumerate() {
            let good = dispatch(app.clone(), body.clone()).await;
            assert_eq!(good.status(), axum::http::StatusCode::OK);
            let result = to_bytes(good.into_body(), 8192).await.unwrap();
            assert_eq!(serde_json::from_slice::<serde_json::Value>(&result).unwrap()["choices"][0]["message"]["content"], "ok");
            let seen = captured.lock();
            assert_eq!(seen.len(), idx + 1);
            assert_eq!(seen[idx]["model"], "slow-model");
            assert_eq!(seen[idx]["messages"], expected_messages);
            for field in ["functions", "function_call"] {
                if let Some(value) = body.get(field) {
                    assert_eq!(&seen[idx][field], value);
                }
            }
            assert_eq!(state.keyhub.snapshot()[0].1[0].rpd_count, start_count + (idx as u32) + 1);
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unpolled_responses_body_releases_owned_drain_and_admission() {
        use crate::api::routes::{build_with_owned_drain, owned_drain::{Finish, Gate}};
        use axum::{body::{Body, to_bytes}, extract::ConnectInfo, http::Request};
        use std::{net::SocketAddr, sync::atomic::Ordering};
        use tower::Service;

        async fn dispatch(mut app: axum::Router, label: &str) -> axum::response::Response {
            let body = serde_json::json!({
                "model":"slow", "input":label, "stream":true, "store":false
            });
            let mut req = Request::builder()
                .method("POST")
                .uri("/v1/responses")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string())).unwrap();
            req.extensions_mut().insert(ConnectInfo(
                "127.0.0.1:49999".parse::<SocketAddr>().unwrap(),
            ));
            tokio::time::timeout(Duration::from_secs(3), async {
                std::future::poll_fn(|cx|
                    <axum::Router as Service<Request<Body>>>::poll_ready(&mut app, cx),
                ).await.unwrap();
                <axum::Router as Service<Request<Body>>>::call(&mut app, req).await.unwrap()
            }).await.expect("fixture router did not return headers")
        }

        let probe = Arc::new(UnpolledProbe::default());
        let (state, config) = fixture(SlowProvider {
            unpolled: Some(probe.clone()), ..Default::default()
        }, 1);
        let gate = Gate::new();
        let app = build_with_owned_drain(state.clone(), &config, Some(gate.clone()));
        let in_flight = || state.keyhub.snapshot()[0].1[0].in_flight.load(Ordering::Relaxed);

        let held = dispatch(app.clone(), "hold").await;
        assert_eq!(held.status(), axum::http::StatusCode::OK);
        assert_eq!(held.headers()["content-type"], "text/event-stream");
        assert_eq!(probe.dispatches.lock().join(","), "hold");
        assert_eq!(state.request_semaphore.available_permits(), 0);
        assert_eq!(in_flight(), 1);
        assert_eq!(probe.tail_polls.load(Ordering::Relaxed), 0);
        assert_eq!(probe.tail_drops.load(Ordering::Relaxed), 0);

        // No other writer or background task exists. Cancel this probe before
        // issuing the next read so a queued writer is not the blocking cause.
        let mut write = Box::pin(state.config.runtime_write());
        assert!(futures::poll!(write.as_mut()).is_pending());
        drop(write);

        let blocked = dispatch(app, "blocked").await;
        assert_eq!(blocked.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(to_bytes(blocked.into_body(), 1024).await.unwrap().as_ref(), b"Gateway busy");
        assert_eq!(probe.dispatches.lock().join(","), "hold");
        let now = Instant::now();
        let epoch = gate.prepare(now, Duration::from_secs(10)).unwrap();
        assert_eq!(gate.commit(epoch, now), Finish::Busy);

        // Deliberately do not call into_body, poll_frame, or any reader on held.
        drop(held);
        assert_eq!(probe.tail_polls.load(Ordering::Relaxed), 0);
        assert_eq!(probe.tail_drops.load(Ordering::Relaxed), 1);
        assert_eq!(probe.dispatches.lock().join(","), "hold");
        assert_eq!(state.request_semaphore.available_permits(), 1);
        assert_eq!(in_flight(), 0);
        assert_eq!(gate.commit(epoch, now), Finish::Committed);
        {
            let _exclusive = tokio::time::timeout(Duration::from_secs(1), state.config.runtime_write())
                .await.expect("unpolled response retained runtime read lease").unwrap();
        }

        // A committed gate intentionally rejects new work. Pair a fresh gate
        // with the same runtime, KeyHub and semaphore for the recovery check.
        let recovery_app = build_with_owned_drain(state.clone(), &config, Some(Gate::new()));
        let next = dispatch(recovery_app, "next").await;
        assert_eq!(next.status(), axum::http::StatusCode::OK);
        let body = tokio::time::timeout(Duration::from_secs(3), to_bytes(next.into_body(), 32768))
            .await.unwrap().unwrap();
        let body = std::str::from_utf8(&body).unwrap();
        assert!(body.contains("next-useful-token"));
        assert_eq!(body.lines().filter(|l| *l == "event: response.completed").count(), 1);
        assert!(!body.lines().any(|l| matches!(l,
            "event: error" | "event: response.failed" | "event: response.incomplete")));
        assert_eq!(probe.dispatches.lock().join(","), "hold,next");
    }
}
