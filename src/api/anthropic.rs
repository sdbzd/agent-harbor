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

    let scope = match super::protocol_route::scope(&state, uri.path()) { Ok(v) => v, Err(e) => return native_error(e) };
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
                return native_error(GatewayError::InvalidRequest("Invalid Anthropic request".into()))
            }
        },
        Err(e) => {
            return native_error(GatewayError::InvalidRequest("Invalid Anthropic request".into()))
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
                    native_error(GatewayError::UpstreamError("Anthropic response transform failed".into()))
                }
            }
        }
        Err(error) => native_error(error),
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
                return native_error(GatewayError::InvalidRequest("Invalid Anthropic request".into()))
            }
        },
        Err(e) => {
            return native_error(GatewayError::InvalidRequest("Invalid Anthropic request".into()))
        }
    };

    oai_req.request_id = Some(request_id.clone());
    oai_req.agent_name = headers.get("x-agent-name").and_then(|v| v.to_str().ok()).map(str::to_owned);
    oai_req.stream = Some(true);

    match super::protocol_route::stream(&state, scope, oai_req).await {
        Ok(stream) => {
            super::protocol_stream::relay_bridge(stream, &request_id, super::protocol_stream::Target::Anthropic, state.config.load().server.sse_keepalive)
        }
        Err(e) => native_error(e),
    }
}


fn native_error(e:GatewayError)->Response{
    let (status,retry,message)=super::protocol_route::public_error(e);
    let kind=match status.as_u16(){400=>"invalid_request_error",401=>"authentication_error",403=>"permission_error",404=>"not_found_error",429=>"rate_limit_error",503=>"overloaded_error",_=>"api_error"};
    let mut r=(status,Json(serde_json::json!({"type":"error","error":{"type":kind,"message":message}}))).into_response();
    if let Some(v)=retry{r.headers_mut().insert(axum::http::header::RETRY_AFTER,v);}
    r
}
pub async fn count_tokens(State(state):State<AppState>,OriginalUri(uri):OriginalUri,headers:HeaderMap,Json(mut body):Json<Value>)->Response{
    if let Err(e)=super::protocol_route::scope(&state,uri.path()){return native_error(e);}
    if !body.is_object() || !body.get("model").is_some_and(Value::is_string){return native_error(GatewayError::InvalidRequest("model is required".into()));}
    body["max_tokens"]=serde_json::json!(1);
    let req=TransformRequest{headers:HashMap::new(),path:"/v1/messages".into(),body:Bytes::from(body.to_string())};
    let translated=match llm_transform::anthropic_to_openai(&req){Ok(v)=>v,Err(_)=>return native_error(GatewayError::InvalidRequest("Invalid token count input".into()))};
    let req:ChatCompletionRequest=match serde_json::from_slice(&translated.body){Ok(v)=>v,Err(_)=>return native_error(GatewayError::InvalidRequest("Invalid token count input".into()))};
    let mut r=json_response(StatusCode::OK,&request_id(&headers),serde_json::json!({"input_tokens":super::protocol_route::estimate_input(&req)}));
    r.headers_mut().insert("x-harbor-token-count",axum::http::HeaderValue::from_static("estimated"));
    r
}
