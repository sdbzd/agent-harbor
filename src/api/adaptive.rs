use axum::{
    Json,
    body::Body,
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
};

use crate::AppState;
use crate::adaptive::{self, AdaptiveScope};
use crate::models::{ChatCompletionRequest, ModelsResponse};

pub async fn adaptive_chat_completions(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(mut request): Json<ChatCompletionRequest>,
) -> Response {
    apply_request_headers(&headers, &mut request);
    // 只把「空 / auto」归一成 auto；其余一律保留：
    //   - coding-auto / reasoning-auto … → 任务型全自动（auto_models 的 task 标签）
    //   - 具体模型名 → 锁定该模型，候选仍是「所有提供它的渠道 × 每把 key」，
    //     失败自动换下家（榨干每把 key 的额度）。/v1 的精确匹配语义不受影响。
    if request.model.trim().is_empty() || request.model == "auto" {
        request.model = "auto".into();
    }
    adaptive_chat_response(&state, AdaptiveScope::Auto, request).await
}

pub async fn adaptive_agent_chat_completions(
    State(state): State<AppState>,
    Path(agent): Path<String>,
    headers: HeaderMap,
    Json(mut request): Json<ChatCompletionRequest>,
) -> Response {
    if let Some(resp) = agent_gate(&state, &agent) {
        return resp;
    }
    apply_request_headers(&headers, &mut request);
    request.agent_name = Some(agent.clone());
    adaptive_chat_response(&state, AdaptiveScope::Agent(agent), request).await
}

/// Agent 分组闸门：未知或已停用的 agent 一律 404，不带具体原因区分。
fn agent_gate(state: &AppState, agent: &str) -> Option<Response> {
    let cfg = state.config.load();
    match cfg.adaptive_routing.agent_profiles.get(agent) {
        Some(profile) if profile.enabled => None,
        Some(_) => Some(not_found(
            format!("agent group '{agent}' is disabled"),
        )),
        None => Some(not_found(format!("unknown agent group '{agent}'"))),
    }
}

fn not_found(message: String) -> Response {
    (
        StatusCode::NOT_FOUND,
        Json(serde_json::json!({
            "error": {
                "message": message,
                "type": "invalid_request_error",
                "code": "agent_group_unavailable"
            }
        })),
    )
        .into_response()
}

pub async fn adaptive_provider_chat_completions(
    State(state): State<AppState>,
    Path(provider): Path<String>,
    headers: HeaderMap,
    Json(mut request): Json<ChatCompletionRequest>,
) -> Response {
    apply_request_headers(&headers, &mut request);
    adaptive_chat_response(&state, AdaptiveScope::Provider(provider), request).await
}

pub async fn adaptive_provider_group_chat_completions(
    State(state): State<AppState>,
    Path(group): Path<String>,
    headers: HeaderMap,
    Json(mut request): Json<ChatCompletionRequest>,
) -> Response {
    apply_request_headers(&headers, &mut request);
    adaptive_chat_response(&state, AdaptiveScope::ProviderGroup(group), request).await
}

pub async fn adaptive_models(State(state): State<AppState>) -> Response {
    adaptive_models_response(&state, AdaptiveScope::Auto)
}

pub async fn adaptive_agent_models(
    State(state): State<AppState>,
    Path(agent): Path<String>,
) -> Response {
    if let Some(resp) = agent_gate(&state, &agent) {
        return resp;
    }
    adaptive_models_response(&state, AdaptiveScope::Agent(agent))
}

pub async fn adaptive_provider_models(
    State(state): State<AppState>,
    Path(provider): Path<String>,
) -> Response {
    adaptive_models_response(&state, AdaptiveScope::Provider(provider))
}

pub async fn adaptive_provider_group_models(
    State(state): State<AppState>,
    Path(group): Path<String>,
) -> Response {
    adaptive_models_response(&state, AdaptiveScope::ProviderGroup(group))
}

async fn adaptive_chat_response(
    state: &AppState,
    scope: AdaptiveScope,
    request: ChatCompletionRequest,
) -> Response {
    let request_id = request
        .request_id
        .clone()
        .unwrap_or_else(|| "adaptive".to_string());

    let started = std::time::Instant::now();
    let is_stream = request.stream.unwrap_or(false);
    crate::live_flow::with_request(async move {
    tracing::info!(request_id = %request_id, model = %request.model, scope = ?scope,
        stage = "request_start", route = "adaptive", stream = is_stream, "Adaptive chat completion request");
    let result = if is_stream {
        adaptive::chat_stream(state, scope, request).await.map(|stream|
            crate::api::chat::relay_sse(state, stream.stream, &request_id))
    } else {
        let deadline = std::time::Duration::from_secs(state.config.load().server.request_timeout);
        match tokio::time::timeout(deadline, adaptive::chat(state, scope, request)).await {
            Err(_) => Err(crate::error::GatewayError::Timeout("Gateway adaptive request deadline exceeded".into())),
            Ok(Ok(response)) => Ok(Response::builder()
                .status(StatusCode::from_u16(response.status).unwrap_or(StatusCode::OK))
                .header("Content-Type", "application/json")
                .header("X-Request-Id", request_id.as_str())
                .body(Body::from(serde_json::to_string(&response.body).unwrap_or_default()))
                .unwrap()),
            Ok(Err(error)) => Err(error),
        }
    };
    match result {
        Ok(response) => {
            if !is_stream { crate::live_flow::finish("finished"); }
            tracing::info!(request_id = %request_id, route = "adaptive", stream = is_stream,
                stage = if is_stream { "request_accepted" } else { "request_complete" },
                outcome = if is_stream { "stream_accepted" } else { "nonstream_success" },
                elapsed_ms = started.elapsed().as_millis() as u64, "Adaptive chat request accepted");
            response
        }
        Err(error) => {
            crate::live_flow::finish("failed");
            tracing::info!(request_id = %request_id, route = "adaptive", stream = is_stream,
                stage = "request_complete", outcome = "error", error_category = error.category(),
                elapsed_ms = started.elapsed().as_millis() as u64, "Adaptive chat request failed");
            let mut response = error.into_response();
            if let Ok(value) = axum::http::HeaderValue::from_str(&request_id) {
                response.headers_mut().insert("x-request-id", value);
            }
            response
        }
    }
    }).await
}

fn adaptive_models_response(state: &AppState, scope: AdaptiveScope) -> Response {
    match adaptive::scoped_models(state, &scope) {
        Ok(data) => Json(ModelsResponse {
            object: "list".into(),
            data,
        })
        .into_response(),
        Err(error) => error.into_response(),
    }
}

fn apply_request_headers(headers: &HeaderMap, request: &mut ChatCompletionRequest) {
    if request.agent_name.is_none() {
        request.agent_name = headers
            .get("x-agent-name")
            .and_then(|value| value.to_str().ok())
            .map(str::to_string);
    }
    request.request_id = headers
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string)
        .or_else(|| Some(format!("req-{}", uuid::Uuid::new_v4())));
}
