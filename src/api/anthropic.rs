use axum::{
    Json,
    extract::{State, OriginalUri},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use bytes::Bytes;
use llm_bridge_core::model::TransformRequest;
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
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let request_id = request_id(&headers);

    let scope = match super::protocol_route::scope(&state, uri.path()) { Ok(v) => v, Err(e) => return e.into_response() };
    // Check if streaming is requested
    let is_stream = body.get("stream").and_then(|v| v.as_bool()).unwrap_or(false);

    if is_stream {
        anthropic_messages_stream_inner(state, scope, headers, body, request_id).await
    } else {
        anthropic_messages_non_stream_inner(state, scope, headers, body, request_id).await
    }
}

/// Internal: non-streaming Anthropic Messages API
async fn anthropic_messages_non_stream_inner(
    state: AppState,
    scope: Option<crate::adaptive::AdaptiveScope>,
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
    oai_req.agent_name = headers.get("x-agent-name").and_then(|v| v.to_str().ok()).map(str::to_owned);

    match super::protocol_route::chat(&state, scope, oai_req).await {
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
    scope: Option<crate::adaptive::AdaptiveScope>,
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
    oai_req.agent_name = headers.get("x-agent-name").and_then(|v| v.to_str().ok()).map(str::to_owned);
    oai_req.stream = Some(true);

    match super::protocol_route::stream(&state, scope, oai_req).await {
        Ok(stream) => {
            super::protocol_stream::relay_bridge(stream, &request_id, super::protocol_stream::Target::Anthropic)
        }
        Err(e) => <GatewayError as IntoResponse>::into_response(e),
    }
}

