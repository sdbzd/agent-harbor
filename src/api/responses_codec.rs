//! Responses compatibility using the same GProxy codec already used by Gemini.
//! Client-executed tools are lowered and restored by the codec, never executed here.
use axum::{body::Body,http::{HeaderMap,StatusCode},response::{IntoResponse,Response}};
use bytes::Bytes;
use futures::StreamExt;
use serde_json::{Value,json};
use gproxy_protocol::{Dialect,openai::{chat, responses as wire},transform::{
    identity::{IdentityFlow,IdNamespace,TargetIdPolicy},
    generate::chat_responses::{responses_to_chat_request,chat_to_responses_response,ResponsesResponseContext,
        stream::{ChatToResponsesStream,StreamLimits}}
}};
use crate::{AppState,error::GatewayError,models::ChatCompletionRequest,providers::traits::StreamResponse};
use super::{compat::{request_id,json_response},protocol_route};

fn flow()->IdentityFlow { IdentityFlow::new(IdNamespace::with_bytes(*uuid::Uuid::new_v4().as_bytes())) }
fn invalid(msg:&str)->GatewayError{GatewayError::InvalidRequest(msg.into())}
/// Adapt the codec's output, not the public Chat schema or incoming Responses wire.
fn normalize_tool_call_history(chat: &mut Value) {
    let Some(messages)=chat.get_mut("messages").and_then(Value::as_array_mut) else { return; };
    for message in messages {
        let Some(obj)=message.as_object_mut() else { continue; };
        if obj.get("role").and_then(Value::as_str)==Some("assistant")
            && !obj.contains_key("content")
            && obj.get("tool_calls").and_then(Value::as_array).is_some_and(|calls| !calls.is_empty())
        {
            obj.insert("content".into(), Value::Null);
        }
    }
}
fn prepare(mut body:Value,id:&str)->Result<(ChatCompletionRequest,ResponsesResponseContext),GatewayError>{
    let Some(obj)=body.as_object_mut() else{return Err(invalid("Responses body must be an object"));};
    let model=obj.get("model").and_then(Value::as_str).filter(|s|!s.is_empty()).ok_or_else(||invalid("Responses model required"))?.to_owned();
    for field in ["previous_response_id","conversation"] {
        if obj.get(field).is_some_and(|v|!v.is_null()) {
            tracing::warn!(request_id=%id,field,stage="protocol_reject","Responses server state unavailable");
            return Err(invalid(if field=="previous_response_id"{"previous_response_id requires server-side history; resend full input"}else{"conversation requires server-side history; resend full input"}));
        }
    }
    if obj.get("background").and_then(Value::as_bool)==Some(true){return Err(invalid("background=true is not supported"));}
    // Stateless endpoint: explicitly opt out of upstream retention; never claim storage.
    obj.insert("store".into(),Value::Bool(false));
    // Only client-side execution can be projected into Chat tool calls.
    if let Some(tools)=obj.get("tools").and_then(Value::as_array){
        for t in tools {
            let supported=match t.get("type").and_then(Value::as_str){
                Some("function"|"custom"|"namespace"|"apply_patch")=>true,
                Some("shell")=>t.get("environment").is_none_or(|v|v.is_null()||v.get("type").and_then(Value::as_str)==Some("local")),
                Some("tool_search")=>t.get("execution").and_then(Value::as_str)==Some("client"),
                _=>false,
            };
            if !supported {
                // Do not echo arbitrary user-controlled tool names or payloads.
                tracing::warn!(request_id=%id,stage="protocol_reject",field="tools",reason="unsupported_execution","Responses tool not available");
                return Err(invalid("Responses tools contains an unsupported server-executed tool"));
            }
        }
    }
    let request:wire::GenerateContentRequestBody=serde_json::from_value(body).map_err(|e|{
        tracing::warn!(request_id=%id,stage="protocol_reject",field="request",line=e.line(),column=e.column(),"Invalid Responses wire shape");
        invalid("Invalid Responses request structure")
    })?;
    let effective_parallel_tool_calls=request.parallel_tool_calls.flatten().unwrap_or(true);
    let effective_tool_choice=request.tool_choice.clone().unwrap_or(wire::input::ToolChoice::Mode(wire::input::ToolChoiceMode::Auto));
    let converted=responses_to_chat_request(request.clone(),model).map_err(|e|{
        tracing::warn!(request_id=%id,stage="protocol_reject",error_kind=?e.kind(),"Responses codec rejected request");
        invalid("Responses request cannot be represented by upstream Chat Completions")
    })?;
    for d in &converted.report.diagnostics {
        tracing::debug!(request_id=%id,kind=?d.kind,"Responses conversion diagnostic");
    }
    let mut converted_chat=serde_json::to_value(converted.value).map_err(|_|invalid("Responses serialization failed"))?;
    // GProxy's assistant tool-call history legitimately omits content.
    // Harbor's ChatMessage requires the field: bridge only this missing field.
    normalize_tool_call_history(&mut converted_chat);
    let mut chat:ChatCompletionRequest=serde_json::from_value(converted_chat)
        .map_err(|_|invalid("Invalid converted Chat request"))?;
    chat.extra.remove("store");
    // The provider layer controls stream_options and vendor-specific parameter stripping.
    let context=ResponsesResponseContext{request,effective_parallel_tool_calls,effective_tool_choice,usage:Default::default(),effective_prompt_cache_options:None};
    Ok((chat,context))
}

pub(super) async fn handle(state:AppState,path:&str,headers:HeaderMap,body:Value)->Response{
    crate::live_flow::with_request(handle_observed(state, path, headers, body)).await
}

async fn handle_observed(state: AppState, path: &str, headers: HeaderMap, body: Value) -> Response {
    let id = request_id(&headers);
    let fail = |e: GatewayError| {
        crate::live_flow::finish("failed");
        e.into_response()
    };
    let scope = match protocol_route::scope(&state, path) {
        Ok(v) => v,
        Err(e) => return fail(e),
    };
    let (mut req, context) = match prepare(body, &id) {
        Ok(v) => v,
        Err(e) => return fail(e),
    };
    req.request_id = Some(id.clone());
    req.agent_name = headers.get("x-agent-name").and_then(|v| v.to_str().ok()).map(str::to_owned);
    tracing::info!(request_id=%id,stage="request_start",protocol="responses",stream=req.stream.unwrap_or(false),"Responses request");
    if req.stream.unwrap_or(false) {
        // Build the reverse tool mapping before dispatch, never panic on invalid input.
        let codec = match ChatToResponsesStream::new_with_policy(context, flow(), StreamLimits::default(), TargetIdPolicy::new(Dialect::OpenAi)) {
            Ok(v) => v,
            Err(_) => return fail(invalid("Responses stream context cannot be represented")),
        };
        return match protocol_route::stream(&state, scope, req).await {
            Ok(s) => relay(s, &id, codec, state.config.load().server.sse_keepalive),
            Err(e) => fail(e),
        };
    }
    match protocol_route::chat(&state, scope, req).await {
        Ok(r) => {
            let result = serde_json::from_value::<chat::GenerateContentResponseBody>(r.body).ok()
                .and_then(|v| chat_to_responses_response(v, context, &mut flow(), &TargetIdPolicy::new(Dialect::OpenAi)).ok())
                .and_then(|v| serde_json::to_value(v.value).ok());
            match result {
                Some(v) => {
                    let status = StatusCode::from_u16(r.status).unwrap_or(StatusCode::OK);
                    crate::live_flow::finish(if status.is_success() { "finished" } else { "failed" });
                    json_response(status, &id, v)
                }
                None => fail(GatewayError::UpstreamError("Cannot translate Responses result".into())),
            }
        }
        Err(e) => fail(e),
    }
}

fn frame(value: &impl serde::Serialize) -> Option<Bytes> {
    let body = serde_json::to_value(value).ok()?;
    let name = body.get("type")?.as_str()?;
    let frame = Bytes::from(format!("event: {name}\ndata: {body}\n\n"));
    if !matches!(name, "response.completed" | "response.failed" | "response.incomplete" | "error") {
        crate::live_flow::response(frame.len());
    }
    if crate::live_flow::responses_event_is_useful(&body) {
        crate::live_flow::useful_output();
    }
    // Count the outcome on actual terminal emission, not when body is built.
    if name == "response.completed" {
        crate::live_flow::finish("finished");
    } else if matches!(name, "response.failed" | "response.incomplete" | "error") {
        crate::live_flow::finish("failed");
    }
    Some(frame)
}

fn stream_error() -> Bytes {
    crate::live_flow::finish("failed");
    Bytes::from_static(b"event: error\ndata: {\"type\":\"error\",\"code\":\"upstream_error\",\"message\":\"Responses stream failed or could not be translated\",\"param\":null}\n\n")
}

fn relay(mut upstream: StreamResponse, id: &str, mut codec: ChatToResponsesStream, keepalive: u64) -> Response {
    let lease = super::routes::runtime_relay_lease();
    let rid = id.to_owned();
    let body = async_stream::stream! {
        let _lease = lease;
        let started = std::time::Instant::now();
        let mut first = true;
        loop {
            let next = match super::protocol_stream::next_or_ping(&mut upstream, keepalive).await {
                Some(v) => v,
                None => { yield Ok::<Bytes, std::io::Error>(Bytes::from_static(b": ping\n\n")); continue; }
            };
            let Some(next) = next else { break; };
            let Ok(bytes) = next else { yield Ok::<Bytes, std::io::Error>(stream_error()); return; };
            if bytes.as_ref() == b"data: [DONE]\n\n" {
                if codec.push_done().is_err() { yield Ok(stream_error()); return; }
                match codec.finish() {
                    Ok(end) => {
                        for event in end.chunks {
                            match frame(&event) {
                                Some(b) => yield Ok(b),
                                None => { yield Ok(stream_error()); return; }
                            }
                        }
                        tracing::info!(request_id=%rid,stage="relay_end",outcome="terminal_forwarded",protocol="responses","Responses SSE completed");
                        // If no terminal was emitted, finish fails closed for observation only.
                        crate::live_flow::finish("failed");
                    }
                    Err(_) => yield Ok(stream_error()),
                }
                return;
            }
            let Some(data) = bytes.strip_prefix(b"data: ") else { yield Ok(stream_error()); return; };
            let Ok(chunk) = serde_json::from_slice::<chat::stream::ChatCompletionChunk>(data) else { yield Ok(stream_error()); return; };
            match codec.push(chunk) {
                Ok(out) => for event in out.value {
                    match frame(&event) {
                        Some(b) => {
                            if first {
                                tracing::info!(request_id=%rid,stage="relay_first_event",protocol="responses",relay_elapsed_ms=started.elapsed().as_millis() as u64,"Protocol SSE event emitted");
                                first = false;
                            }
                            yield Ok(b)
                        }
                        None => { yield Ok(stream_error()); return; }
                    }
                },
                Err(e) => {
                    tracing::warn!(request_id=%rid,error_kind=?e.kind(),stage="relay_end",outcome="protocol_error","Responses stream conversion failed");
                    yield Ok(stream_error());
                    return;
                }
            }
        }
        yield Ok(stream_error());
    };
    Response::builder().status(StatusCode::OK)
        .header("Content-Type", "text/event-stream").header("Cache-Control", "no-cache")
        .header("X-Accel-Buffering", "no").header("X-Request-Id", id)
        .body(Body::from_stream(crate::live_flow::scope_body(body))).unwrap()
}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]
    fn normalize_only_missing_assistant_tool_content() {
        let call=json!({"id":"call_fixture","type":"function","function":{"name":"lookup","arguments":"{}"}});
        let mut value=json!({"messages":[
            {"role":"assistant","tool_calls":[call.clone()]},
            {"role":"assistant","tool_calls":[call.clone()],"content":""},
            {"role":"assistant","tool_calls":[call.clone()],"content":null},
            {"role":"assistant","tool_calls":[call.clone()],"content":[{"type":"text","text":"keep"}]},
            {"role":"assistant","tool_calls":[]},
            {"role":"assistant","tool_calls":null},
            {"role":"assistant","tool_calls":{}},
            {"role":"assistant"},
            {"role":"user","tool_calls":[call.clone()]},
            {"role":"tool","tool_call_id":"call_fixture","content":"result"}
        ]});
        let mut expected=value.clone();
        expected["messages"][0]["content"]=Value::Null;
        normalize_tool_call_history(&mut value);
        assert_eq!(value,expected);
        normalize_tool_call_history(&mut value);
        assert_eq!(value,expected);
        // Original Chat deserialization still rejects omitted content.
        assert!(serde_json::from_value::<crate::models::ChatMessage>(json!({
            "role":"assistant","tool_calls":[call]
        })).is_err());
    }
    #[test]
    fn stateless_tool_history_prepares_in_both_modes() {
        for custom in [false,true] {
            for stream in [false,true] {
                let (tool,call,output)=if custom {
                    (json!({"type":"custom","name":"edit","format":{"type":"text"}}),
                     json!({"type":"custom_tool_call","call_id":"call_fixture","name":"edit","input":"fixture"}),
                     json!({"type":"custom_tool_call_output","call_id":"call_fixture","output":"result"}))
                } else {
                    (json!({"type":"function","name":"lookup","parameters":{"type":"object","properties":{}},"strict":false}),
                     json!({"type":"function_call","call_id":"call_fixture","name":"lookup","arguments":"{}"}),
                     json!({"type":"function_call_output","call_id":"call_fixture","output":"result"}))
                };
                let (req,_)=prepare(json!({"model":"test","stream":stream,"store":false,"tools":[tool],
                    "input":[{"role":"user","content":[{"type":"input_text","text":"fixture"}]},call,output]}),"test").unwrap();
                assert_eq!(req.stream,Some(stream));
                assert_eq!(req.messages.iter().map(|m|m.role.as_str()).collect::<Vec<_>>(),vec!["user","assistant","tool"]);
                assert!(req.messages[1].content.is_null());
                let calls=req.messages[1].tool_calls.as_ref().unwrap().as_array().unwrap();
                assert_eq!(calls.len(),1);
                assert_eq!(calls[0]["id"].as_str(),req.messages[2].tool_call_id.as_deref());
                assert_eq!(req.messages[2].content,"result");
            }
        }
    }
    #[test]fn codex_custom_tool_is_lowered(){
        let (req,_)=prepare(json!({"model":"test","input":"hello","stream":true,"store":false,"tools":[{"type":"custom","name":"apply_patch","description":"patch","format":{"type":"text"}}]}),"test").unwrap();
        assert_eq!(req.stream,Some(true));
        assert_eq!(req.extra["tools"][0]["type"],"function");
        assert!(req.extra.get("store").is_none());
    }
    #[test]fn hosted_tool_and_state_are_explicitly_rejected(){
        assert!(prepare(json!({"model":"test","input":"hi","tools":[{"type":"web_search"}]}),"test").is_err());
        assert!(prepare(json!({"model":"test","input":"hi","previous_response_id":"resp_test"}),"test").is_err());
    }
    #[test]fn stateless_codex_text(){
        let (req,_)=prepare(json!({"model":"test","input":[{"role":"user","content":[{"type":"input_text","text":"pong"}]}],"stream":true,"store":false,"background":false}),"test").unwrap();
        assert_eq!(req.model,"test");
        assert_eq!(crate::models::content_to_text(&req.messages[0].content),"pong");
    }
}
