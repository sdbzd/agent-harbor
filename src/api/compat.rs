use axum::{
    Json,
    body::Body,
    extract::{State, OriginalUri},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};

use crate::AppState;
use crate::error::GatewayError;
use crate::models::{ChatCompletionRequest, ChatMessage, StopToken};

pub async fn responses(
    State(state): State<AppState>,
    OriginalUri(uri): OriginalUri,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let request_id = request_id(&headers);
    let scope = match super::protocol_route::scope(&state, uri.path()) { Ok(v) => v, Err(e) => return e.into_response() };
    match responses_to_chat_request(body) {
        Ok(mut request) => {
            request.request_id = Some(request_id.clone());
            request.agent_name = headers.get("x-agent-name").and_then(|v| v.to_str().ok()).map(str::to_owned);
            if request.stream.unwrap_or(false) {
                return match super::protocol_route::stream(&state, scope, request).await {
                    Ok(stream) => super::protocol_stream::relay_bridge(stream, &request_id,
                        super::protocol_stream::Target::Responses),
                    Err(error) => error.into_response(),
                };
            }
            // F7（11-14 复盘）：兼容端点与 /v1/chat/completions 同链——
            // chat_with_fallbacks 让 model_fallbacks 链生效（此前绕过，
            // 主模型 5xx/429 时直接终局，与其他端点行为不一致）。
            match super::protocol_route::chat(&state, scope, request).await {
                Ok(response) => json_response(
                    StatusCode::from_u16(response.status).unwrap_or(StatusCode::OK),
                    &request_id,
                    chat_to_response_body(&response.body),
                ),
                Err(error) => <GatewayError as IntoResponse>::into_response(error),
            }
        }
        Err(error) => <GatewayError as IntoResponse>::into_response(error),
    }
}

pub async fn completions(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let request_id = request_id(&headers);
    if body.get("stream").and_then(Value::as_bool).unwrap_or(false) {
        return GatewayError::InvalidRequest("Completions streaming is not implemented yet".into())
            .into_response();
    }
    match completions_to_chat_request(body) {
        Ok(mut request) => {
            request.request_id = Some(request_id.clone());
            // F7（11-14 复盘）：同 /v1/responses——接 fallback 链，不再绕过。
            match state.router.chat_with_fallbacks(&request).await {
                Ok(response) => json_response(
                    StatusCode::from_u16(response.status).unwrap_or(StatusCode::OK),
                    &request_id,
                    chat_to_completion_body(&response.body),
                ),
                Err(error) => <GatewayError as IntoResponse>::into_response(error),
            }
        }
        Err(error) => <GatewayError as IntoResponse>::into_response(error),
    }
}

pub async fn embeddings(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> Response {
    let request_id = request_id(&headers);
    let Some(model) = body
        .get("model")
        .and_then(|value| value.as_str())
        .map(str::to_string)
    else {
        return GatewayError::InvalidRequest("Embeddings request missing model".into())
            .into_response();
    };

    match state
        .router
        .post_openai_json(&model, "embeddings", body, None)
        .await
    {
        Ok(response) => json_response(
            StatusCode::from_u16(response.status).unwrap_or(StatusCode::OK),
            &request_id,
            response.body,
        ),
        Err(error) => <GatewayError as IntoResponse>::into_response(error),
    }
}

pub fn request_id(headers: &HeaderMap) -> String {
    headers
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
        .unwrap_or_else(|| format!("req-{}", uuid::Uuid::new_v4()))
}

pub fn json_response(status: StatusCode, request_id: &str, body: Value) -> Response {
    Response::builder()
        .status(status)
        .header("Content-Type", "application/json")
        .header("X-Request-Id", request_id)
        .body(Body::from(serde_json::to_string(&body).unwrap_or_default()))
        .unwrap()
}

fn responses_to_chat_request(body: Value) -> Result<ChatCompletionRequest, GatewayError> {
    // This adapter is stateless. Do not silently discard server-side state
    // or pretend hosted tools are local function tools.
    if ["previous_response_id", "conversation"].iter().any(|key| body.get(*key).is_some_and(|v| !v.is_null()))
        || body.get("background").and_then(Value::as_bool) == Some(true)
        || body.get("tools").and_then(Value::as_array).is_some_and(|tools|
            tools.iter().any(|tool| tool.get("type").and_then(Value::as_str) != Some("function"))) {
        return Err(GatewayError::InvalidRequest("Stateful Responses, background execution and hosted tools are not supported; send explicit conversation items and function tools".into()));
    }
    let req = llm_bridge_core::model::TransformRequest {
        headers: std::collections::HashMap::new(),
        path: "/v1/responses".into(),
        body: bytes::Bytes::from(serde_json::to_vec(&body).map_err(|_| GatewayError::InvalidRequest("Invalid Responses body".into()))?),
    };
    let translated = llm_bridge_core::transform::responses_to_openai(&req)
        .map_err(|e| GatewayError::InvalidRequest(format!("Responses conversion failed: {e}")))?;
    serde_json::from_slice(&translated.body)
        .map_err(|e| GatewayError::InvalidRequest(format!("Invalid translated Responses request: {e}")))
}

fn completions_to_chat_request(body: Value) -> Result<ChatCompletionRequest, GatewayError> {
    let model = body
        .get("model")
        .and_then(|value| value.as_str())
        .ok_or_else(|| GatewayError::InvalidRequest("Completions request missing model".into()))?;
    let prompt = body
        .get("prompt")
        .ok_or_else(|| GatewayError::InvalidRequest("Completions request missing prompt".into()))?;
    let prompt_text = match prompt {
        Value::String(text) => text.clone(),
        Value::Array(parts) => parts
            .iter()
            .map(|part| {
                part.as_str()
                    .map(str::to_string)
                    .unwrap_or_else(|| part.to_string())
            })
            .collect::<Vec<_>>()
            .join("\n"),
        other => other.to_string(),
    };
    Ok(ChatCompletionRequest {
        model: model.to_string(),
        messages: vec![chat_message("user", Value::String(prompt_text))],
        temperature: body.get("temperature").and_then(Value::as_f64),
        top_p: body.get("top_p").and_then(Value::as_f64),
        n: body
            .get("n")
            .and_then(Value::as_u64)
            .map(|value| value as u32),
        stream: Some(false),
        stop: parse_stop(body.get("stop")),
        max_tokens: body
            .get("max_tokens")
            .and_then(Value::as_u64)
            .map(|value| value as u32),
        presence_penalty: body.get("presence_penalty").and_then(Value::as_f64),
        frequency_penalty: body.get("frequency_penalty").and_then(Value::as_f64),
        user: body.get("user").and_then(Value::as_str).map(str::to_string),
        request_id: None,
        agent_name: None,
        extra: serde_json::Map::new(),
    })
}

fn chat_message(role: &str, content: Value) -> ChatMessage {
    ChatMessage {
        role: role.to_string(),
        content,
        name: None,
        tool_calls: None,
        tool_call_id: None,
        extra: serde_json::Map::new(),
    }
}

fn parse_stop(value: Option<&Value>) -> Option<StopToken> {
    match value {
        Some(Value::String(text)) => Some(StopToken::Single(text.clone())),
        Some(Value::Array(items)) => Some(StopToken::Multiple(
            items
                .iter()
                .filter_map(|item| item.as_str().map(str::to_string))
                .collect(),
        )),
        _ => None,
    }
}

fn chat_to_response_body(chat: &Value) -> Value {
    let choice = &chat["choices"][0];
    let message = &choice["message"];
    let text = first_assistant_text(chat);
    let incomplete = matches!(choice["finish_reason"].as_str(), Some("length" | "content_filter"));
    let status = if incomplete { "incomplete" } else { "completed" };
    let mut output = Vec::new();
    if !text.is_empty() {
        output.push(json!({"id":format!("msg_{}",uuid::Uuid::new_v4().simple()),"type":"message",
            "status":status,"role":"assistant","content":[{"type":"output_text","text":text,"annotations":[]}]}));
    }
    if let Some(calls) = message.get("tool_calls").and_then(Value::as_array) {
        for call in calls {
            output.push(json!({"id":format!("fc_{}",uuid::Uuid::new_v4().simple()),"type":"function_call",
                "status":status,"call_id":call["id"],"name":call["function"]["name"],
                "arguments":call["function"]["arguments"]}));
        }
    }
    let usage = chat.get("usage").filter(|u| u.is_object()).map(|u| json!({
        "input_tokens":u["prompt_tokens"],"output_tokens":u["completion_tokens"],"total_tokens":u["total_tokens"],
        "input_tokens_details":{"cached_tokens":u.pointer("/prompt_tokens_details/cached_tokens").and_then(Value::as_u64).unwrap_or(0)},
        "output_tokens_details":{"reasoning_tokens":u.pointer("/completion_tokens_details/reasoning_tokens").and_then(Value::as_u64).unwrap_or(0)}
    })).unwrap_or(Value::Null);
    json!({"id":format!("resp_{}",uuid::Uuid::new_v4().simple()),"object":"response",
        "created_at":chrono::Utc::now().timestamp(),"status":status,
        "incomplete_details":if incomplete { json!({"reason":if choice["finish_reason"]=="length" {"max_output_tokens"} else {"content_filter"}}) } else {Value::Null},
        "error":null,"model":chat["model"],"output":output,"output_text":text,"usage":usage})
}

fn chat_to_completion_body(chat: &Value) -> Value {
    let text = first_assistant_text(chat);
    json!({
        "id": format!("cmpl-{}", uuid::Uuid::new_v4()),
        "object": "text_completion",
        "created": chrono::Utc::now().timestamp(),
        "model": chat.get("model").cloned().unwrap_or(Value::Null),
        "choices": [{
            "text": text,
            "index": 0,
            "logprobs": Value::Null,
            "finish_reason": chat["choices"][0].get("finish_reason").cloned().unwrap_or(Value::Null)
        }],
        "usage": chat.get("usage").cloned().unwrap_or(Value::Null)
    })
}

fn first_assistant_text(chat: &Value) -> String {
    let content = &chat["choices"][0]["message"]["content"];
    crate::models::content_to_text(content)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn responses_input_string_maps_to_chat_request() {
        let request = responses_to_chat_request(json!({
            "model": "auto",
            "instructions": "be concise",
            "input": "hello",
            "max_output_tokens": 64
        }))
        .unwrap();

        assert_eq!(request.model, "auto");
        assert!(matches!(request.messages[0].role.as_str(), "system" | "developer"));
        assert_eq!(request.messages[1].role, "user");
        assert_eq!(request.messages[1].content, "hello");
        assert_eq!(request.max_tokens, Some(64));
    }

    #[test]
    fn completions_prompt_maps_to_chat_request() {
        let request = completions_to_chat_request(json!({
            "model": "text-model",
            "prompt": ["a", "b"],
            "max_tokens": 12
        }))
        .unwrap();

        assert_eq!(request.model, "text-model");
        assert_eq!(request.messages[0].content, "a\nb");
        assert_eq!(request.max_tokens, Some(12));
    }

    #[test]
    fn chat_response_maps_to_responses_shape() {
        let body = chat_to_response_body(&json!({
            "model": "m",
            "choices": [{"message": {"role": "assistant", "content": "done"}}],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2}
        }));

        assert_eq!(body["object"], "response");
        assert_eq!(body["output_text"], "done");
        assert_eq!(body["output"][0]["content"][0]["type"], "output_text");
    }
}
