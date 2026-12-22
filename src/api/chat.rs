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
                            Arc::new(crate::circuit_breaker::CircuitBreakerRegistry::new(
                                crate::circuit_breaker::CircuitBreakerConfig::default(),
                            )),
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
            circuit_breaker_registry: Arc::new(crate::circuit_breaker::CircuitBreakerRegistry::new(
                crate::circuit_breaker::CircuitBreakerConfig::default(),
            )),
            hot_reloader: None,
            request_semaphore: Arc::new(tokio::sync::Semaphore::new(max_concurrent_requests)),
            _sync_handle: Arc::new(ParkingMutex::new(None)),
        };
        (state, config)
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
