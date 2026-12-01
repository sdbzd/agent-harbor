use axum::{
    Json,
    body::Body,
    extract::State,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use futures::StreamExt;
use llm_bridge_core::model::{ApiFormat, StreamState, TransformRequest};
use llm_bridge_core::stream as llm_stream;
use llm_bridge_core::transform as llm_transform;
use serde_json::{Value};
use std::collections::HashMap;

use crate::AppState;
use crate::error::GatewayError;
use crate::models::ChatCompletionRequest;
use crate::api::compat::{request_id, json_response};

/// Anthropic Messages API endpoint (handles both streaming and non-streaming)
/// POST /anthropic/v1/messages
pub async fn anthropic_messages(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let request_id = request_id(&headers);

    // Check if streaming is requested
    let is_stream = body.get("stream").and_then(|v| v.as_bool()).unwrap_or(false);

    if is_stream {
        anthropic_messages_stream_inner(state, headers, body, request_id).await
    } else {
        anthropic_messages_non_stream_inner(state, headers, body, request_id).await
    }
}

/// Internal: non-streaming Anthropic Messages API
async fn anthropic_messages_non_stream_inner(
    state: AppState,
    headers: HeaderMap,
    body: Value,
    request_id: String,
) -> Response {

    // Transform Anthropic -> OpenAI
    let mut req_headers = HashMap::new();
    req_headers.insert("content-type".to_string(), "application/json".to_string());
    let transform_req = TransformRequest {
        headers: req_headers,
        path: "/v1/messages".to_string(),
        body: Bytes::from(serde_json::to_vec(&body).unwrap()),
    };

    let mut oai_req = match llm_transform::anthropic_to_openai(&transform_req) {
        Ok(r) => match serde_json::from_slice::<ChatCompletionRequest>(&r.body) {
            Ok(req) => req,
            Err(e) => {
                return GatewayError::InvalidRequest(format!(
                    "Failed to parse translated request: {}",
                    e
                ))
                .into_response()
            }
        },
        Err(e) => {
            return GatewayError::InvalidRequest(format!(
                "Anthropic request transform failed: {}",
                e
            ))
            .into_response()
        }
    };

    oai_req.request_id = Some(request_id.clone());

    match state.router.chat_with_fallbacks(&oai_req).await {
        Ok(response) => {
            // Transform OpenAI response -> Anthropic
            let resp_body = serde_json::to_value(&response.body).unwrap();
            let transform_resp = TransformRequest {
                headers: HashMap::new(),
                path: "/v1/chat/completions".to_string(),
                body: Bytes::from(serde_json::to_vec(&resp_body).unwrap()),
            };

            match llm_transform::openai_response_to_anthropic_message(&transform_resp) {
                Ok(r) => {
                    let resp_value: Value = serde_json::from_slice(&r.body).unwrap_or_else(|_| serde_json::json!({}));
                    json_response(
                        StatusCode::from_u16(response.status).unwrap_or(StatusCode::OK),
                        &request_id,
                        resp_value,
                    )
                }
                Err(e) => {
                    GatewayError::UpstreamError(format!(
                        "Anthropic response transform failed: {}",
                        e
                    ))
                    .into_response()
                }
            }
        }
        Err(error) => <GatewayError as IntoResponse>::into_response(error),
    }
}

/// Internal: streaming Anthropic Messages API
async fn anthropic_messages_stream_inner(
    state: AppState,
    headers: HeaderMap,
    body: Value,
    request_id: String,
) -> Response {
    // Transform Anthropic -> OpenAI
    let mut req_headers = HashMap::new();
    req_headers.insert("content-type".to_string(), "application/json".to_string());
    let transform_req = TransformRequest {
        headers: req_headers,
        path: "/v1/messages".to_string(),
        body: Bytes::from(serde_json::to_vec(&body).unwrap()),
    };

    let mut oai_req = match llm_transform::anthropic_to_openai(&transform_req) {
        Ok(r) => match serde_json::from_slice::<ChatCompletionRequest>(&r.body) {
            Ok(req) => req,
            Err(e) => {
                return GatewayError::InvalidRequest(format!(
                    "Failed to parse translated request: {}",
                    e
                ))
                .into_response()
            }
        },
        Err(e) => {
            return GatewayError::InvalidRequest(format!(
                "Anthropic request transform failed: {}",
                e
            ))
            .into_response()
        }
    };

    oai_req.request_id = Some(request_id.clone());
    oai_req.stream = Some(true);

    match state.router.chat_stream_with_fallbacks(&oai_req).await {
        Ok(stream) => {
            // Transform OpenAI SSE -> Anthropic SSE using the core library's streaming functions
            let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(256);
            let mut st = StreamState::default();
            let req_id = request_id.clone();

            let runtime = super::routes::runtime_relay_lease();
            tokio::spawn(async move {
                let _runtime = runtime;
                let mut stream = stream;
                let mut buf = Vec::new();

                loop {
                    let item = tokio::select! {
                        _ = tx.closed() => return,
                        item = stream.next() => item,
                    };
                    let Some(item) = item else { break; };
                    match item {
                        Ok(bytes) => {
                            buf.extend_from_slice(&bytes);
                            // 只在「完整 SSE 帧」边界（空行 \n\n）上切分：半个帧交给
                            // 核心库会解析失败，导致整段内容被丢弃。
                            let mut consumed = 0usize;
                            while let Some(pos) = find_frame_end(&buf[consumed..]) {
                                let end = consumed + pos;
                                let frame = buf[consumed..end].to_vec();
                                consumed = end;
                                if frame.is_empty() {
                                    continue;
                                }
                                match llm_stream::transform_stream_to_anthropic_sse(
                                    &frame,
                                    ApiFormat::OpenaiChat,
                                    &mut st,
                                ) {
                                    Ok(out) if !out.is_empty() => {
                                        if tx.send(Ok(Bytes::from(out))).await.is_err() {
                                            return;
                                        }
                                    }
                                    Ok(_) => {}
                                    Err(e) => {
                                        tracing::debug!(
                                            request_id = %req_id,
                                            error = %e,
                                            "Skipping unparsable SSE frame"
                                        );
                                    }
                                }
                            }
                            if consumed > 0 {
                                buf.drain(..consumed);
                            }
                        }
                        Err(e) => {
                            tracing::error!(request_id = %req_id, error = %e, "Stream error");
                            let error_event = StreamEvent::Error {
                                error_type: "upstream_error".to_string(),
                                message: e.to_string(),
                            };
                            let error_bytes = llm_stream::events_to_sse(&[error_event]);
                            let _ = tx.send(Ok(Bytes::from(error_bytes))).await;
                            return;
                        }
                    }
                }

                // Flush any remaining
                if let Ok(out) = llm_stream::transform_stream_to_anthropic_sse(
                    b"", // empty input to trigger flush
                    ApiFormat::OpenaiChat,
                    &mut st,
                ) {
                    if !out.is_empty() {
                        let _ = tx.send(Ok(Bytes::from(out))).await;
                    }
                }
            });

            let response = Response::builder()
                .status(StatusCode::OK)
                .header("Content-Type", "text/event-stream")
                .header("Cache-Control", "no-cache")
                .header("Connection", "keep-alive")
                .header("X-Accel-Buffering", "no")
                .header("X-Request-Id", request_id)
                .body(Body::from_stream(tokio_stream::wrappers::ReceiverStream::new(rx)))
                .unwrap();

            response
        }
        Err(e) => <GatewayError as IntoResponse>::into_response(e),
    }
}

// Import StreamEvent from the core crate for error handling
use llm_bridge_core::model::StreamEvent;

/// 找到第一个完整 SSE 帧的结尾（含空行），返回其后的偏移。
/// 支持 `\n\n` 与 `\r\n\r\n` 两种行尾。
fn find_frame_end(input: &[u8]) -> Option<usize> {
    let mut i = 0usize;
    while i + 1 < input.len() {
        if input[i] == b'\n' && input[i + 1] == b'\n' {
            return Some(i + 2);
        }
        if i + 3 < input.len()
            && input[i] == b'\r'
            && input[i + 1] == b'\n'
            && input[i + 2] == b'\r'
            && input[i + 3] == b'\n'
        {
            return Some(i + 4);
        }
        i += 1;
    }
    None
}