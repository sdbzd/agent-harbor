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
    let converted_chat=serde_json::to_value(converted.value).map_err(|_|invalid("Responses serialization failed"))?;
    // ChatMessage validates and normalizes omitted assistant tool-call content at one boundary.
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

// Some compatible providers send the final, fully reported usage as a
// sparse envelope. The shared SSE normalizer already admits usage-only
// frames. GProxy's wire type requires the repeated Chat metadata; restore
// only fields actually observed on an earlier, accepted choice frame.
#[derive(Default)]
struct ResponsesUsageTail {
    envelope: Option<[Value; 4]>,
    choice_finished: bool,
}
impl ResponsesUsageTail {
    fn observe(&mut self, chunk: &chat::stream::ChatCompletionChunk) {
        if self.envelope.is_none() && !chunk.choices.is_empty() && !chunk.id.is_empty()
            && !chunk.model.is_empty() && chunk.created >= 0
        {
            self.envelope = Some([json!(chunk.id.as_str()), json!(chunk.created),
                json!(chunk.model.as_str()), json!(chunk.object)]);
        }
        if chunk.choices.len() == 1 && chunk.choices[0].index == 0
            && matches!(&chunk.choices[0].finish_reason, Some(Some(_)))
        {
            self.choice_finished = true;
        }
    }

    // Validate only actually reported detail facts before sparse repair.
    // Unknown/null members stay unknown; no detail is synthesized. The fully
    // specified typed path intentionally retains its existing semantics.
    fn sparse_details<'a>(
        usage: &'a serde_json::Map<String, Value>, group: &str, allowed: &[&str], max: i64,
    ) -> Result<Option<&'a serde_json::Map<String, Value>>, ()> {
        let Some(value) = usage.get(group) else { return Ok(None); };
        if value.is_null() { return Ok(None); }
        let details = value.as_object().ok_or(())?;
        for (key, value) in details {
            if !allowed.contains(&key.as_str()) || (!value.is_null()
                && !value.as_i64().is_some_and(|n| n >= 0 && n <= max))
            {
                return Err(());
            }
        }
        Ok(Some(details))
    }

    fn decode(&self, data: &[u8]) -> Result<chat::stream::ChatCompletionChunk, ()> {
        // Preserve the existing strict, typed path for every complete frame.
        // Never reinterpret a real choice/delta or repair unknown extensions.
        if let Ok(chunk) = serde_json::from_slice::<chat::stream::ChatCompletionChunk>(data) {
            return Ok(chunk);
        }
        if !self.choice_finished { return Err(()); }
        let envelope = self.envelope.as_ref().ok_or(())?;
        let mut value: Value = serde_json::from_slice(data).map_err(|_| ())?;
        let obj = value.as_object_mut().ok_or(())?;
        if obj.keys().any(|key| !matches!(key.as_str(),
            "id" | "created" | "model" | "object" | "choices" | "usage"))
        {
            return Err(());
        }
        if obj.get("choices").is_some_and(|v| !v.as_array().is_some_and(Vec::is_empty)) {
            return Err(());
        }
        let usage = obj.get("usage").and_then(Value::as_object).ok_or(())?;
        if usage.keys().any(|key| !matches!(key.as_str(),
            "prompt_tokens" | "completion_tokens" | "total_tokens" |
            "prompt_tokens_details" | "completion_tokens_details"))
        {
            return Err(());
        }
        let count = |key: &str| usage.get(key).and_then(Value::as_i64).filter(|n| *n >= 0).ok_or(());
        let (prompt, completion, total) = (count("prompt_tokens")?, count("completion_tokens")?, count("total_tokens")?);
        if prompt.checked_add(completion) != Some(total) { return Err(()); }
        if let Some(details) = Self::sparse_details(usage, "prompt_tokens_details",
            &["audio_tokens", "cache_write_tokens", "cached_tokens", "image_tokens", "text_tokens"], prompt)?
        {
            // Both cache parts are subdivisions of prompt tokens. When only
            // one is known, its individual bound is all that can be checked.
            if let (Some(cached), Some(written)) = (
                details.get("cached_tokens").and_then(Value::as_i64),
                details.get("cache_write_tokens").and_then(Value::as_i64))
            {
                if cached.checked_add(written).is_none_or(|sum| sum > prompt) { return Err(()); }
            }
        }
        Self::sparse_details(usage, "completion_tokens_details",
            &["accepted_prediction_tokens", "audio_tokens", "reasoning_tokens",
                "rejected_prediction_tokens", "text_tokens"], completion)?;
        for (key, observed) in ["id", "created", "model", "object"].into_iter().zip(envelope) {
            match obj.get(key) {
                Some(explicit) if explicit != observed => return Err(()),
                Some(_) => (),
                None => { obj.insert(key.into(), observed.clone()); }
            }
        }
        obj.entry("choices").or_insert_with(|| json!([]));
        // The actual codec retains its identity, usage and DONE-validation
        // rules, including malformed details and conflicting final usage.
        serde_json::from_value(value).map_err(|_| ())
    }
}

fn relay(mut upstream: StreamResponse, id: &str, mut codec: ChatToResponsesStream, keepalive: u64) -> Response {
    let lease = super::routes::runtime_relay_lease();
    let rid = id.to_owned();
    let body = async_stream::stream! {
        let _lease = lease;
        let started = std::time::Instant::now();
        let mut first = true;
        let mut usage_tail = ResponsesUsageTail::default();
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
            let Ok(chunk) = usage_tail.decode(data) else { yield Ok(stream_error()); return; };
            // No later frame is processed if this typed frame is rejected by the codec.
            usage_tail.observe(&chunk);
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
        for content in [json!(""),json!(null),json!([{"type":"text","text":"keep"}])] {
            let explicit=json!({"role":"assistant","tool_calls":[call.clone()],"content":content});
            let message:crate::models::ChatMessage=serde_json::from_value(explicit.clone()).unwrap();
            assert_eq!(serde_json::to_value(message).unwrap(),explicit);
        }
        // Chat now accepts the same valid assistant tool-only history
        // directly and normalizes missing content to explicit null.
        let message = serde_json::from_value::<crate::models::ChatMessage>(json!({
            "role":"assistant","tool_calls":[call.clone()]
        })).unwrap();
        assert!(message.content.is_null());
        assert_eq!(message.tool_calls, Some(json!([call.clone()])));
        // All ordinary missing-content messages remain invalid, even if
        // they carry tool_calls; an empty assistant tool list is not enough.
        for invalid in [
            json!({"role":"assistant"}),
            json!({"role":"assistant","tool_calls":[]}),
            json!({"role":"user","tool_calls":[call.clone()]}),
            json!({"role":"tool","tool_call_id":"call_fixture"}),
        ] {
            assert!(serde_json::from_value::<crate::models::ChatMessage>(invalid).is_err());
        }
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
                assert_eq!(calls[0]["id"],"call_fixture");
                assert_eq!(calls[0]["type"],"function");
                assert_eq!(calls[0]["function"]["name"],req.extra["tools"][0]["function"]["name"]);
                if custom {
                    let args:Value=serde_json::from_str(calls[0]["function"]["arguments"].as_str().unwrap()).unwrap();
                    assert_eq!(args,json!({"input":"fixture"}));
                } else {
                    assert_eq!(calls[0]["function"]["name"],"lookup");
                    assert_eq!(calls[0]["function"]["arguments"],"{}");
                }
                assert_eq!(req.messages[2].content,"result");
            }
        }
    }
    #[test]
    fn stateless_parallel_and_multiround_history_preserves_call_result_ids_and_arguments() {
        for stream in [false,true] {
            let (req,_)=prepare(json!({"model":"test","stream":stream,"store":false,
                "tools":[{"type":"function","name":"lookup","parameters":{"type":"object","properties":{}},"strict":false}],
                "input":[
                    {"role":"user","content":[{"type":"input_text","text":"fixture"}]},
                    {"type":"function_call","call_id":"call_a","name":"lookup","arguments":"{"},
                    {"type":"function_call","call_id":"call_b","name":"lookup","arguments":r#"{"x":1}"#},
                    {"type":"function_call_output","call_id":"call_b","output":"result B"},
                    {"type":"function_call_output","call_id":"call_a","output":"invalid arguments"},
                    {"role":"user","content":[{"type":"input_text","text":"fixture second"}]},
                    {"type":"function_call","call_id":"call_c","name":"lookup","arguments":"{}"},
                    {"type":"function_call_output","call_id":"call_c","output":"result C"}
                ]}),"test").unwrap();
            assert_eq!(req.stream,Some(stream));
            assert_eq!(req.messages.iter().map(|m|m.role.as_str()).collect::<Vec<_>>(),
                vec!["user","assistant","tool","tool","user","assistant","tool"]);
            let calls=req.messages[1].tool_calls.as_ref().unwrap().as_array().unwrap();
            assert_eq!(calls.len(),2);
            assert_eq!(calls[0]["id"],"call_a");
            assert_eq!(calls[0]["function"]["arguments"],"{");
            assert_eq!(calls[1]["id"],"call_b");
            assert_eq!(calls[1]["function"]["arguments"],r#"{"x":1}"#);
            assert!(req.messages[1].content.is_null());
            assert_eq!(req.messages[2].tool_call_id.as_deref(),Some("call_b"));
            assert_eq!(req.messages[2].content,"result B");
            assert_eq!(req.messages[3].tool_call_id.as_deref(),Some("call_a"));
            assert_eq!(req.messages[3].content,"invalid arguments");
            let calls=req.messages[5].tool_calls.as_ref().unwrap().as_array().unwrap();
            assert_eq!(calls[0]["id"],"call_c");
            assert_eq!(calls[0]["function"]["arguments"],"{}");
            assert!(req.messages[5].content.is_null());
            assert_eq!(req.messages[6].tool_call_id.as_deref(),Some("call_c"));
            assert_eq!(req.messages[6].content,"result C");
            assert!(req.extra.get("store").is_none());
        }
    }
    #[test]
    fn stateless_custom_empty_input_keeps_binding_and_call_id() {
        let (req,_)=prepare(json!({"model":"test","tools":[{"type":"custom","name":"edit","format":{"type":"text"}}],
            "input":[{"role":"user","content":[{"type":"input_text","text":"fixture"}]},
                {"type":"custom_tool_call","call_id":"call_empty","name":"edit","input":""},
                {"type":"custom_tool_call_output","call_id":"call_empty","output":"done"}]}),"test").unwrap();
        let call=&req.messages[1].tool_calls.as_ref().unwrap()[0];
        assert_eq!(call["id"],"call_empty");
        assert_eq!(call["type"],"function");
        assert_eq!(call["function"]["name"],req.extra["tools"][0]["function"]["name"]);
        assert_eq!(serde_json::from_str::<Value>(call["function"]["arguments"].as_str().unwrap()).unwrap(),json!({"input":""}));
        assert!(req.messages[1].content.is_null());
        assert_eq!(req.messages[2].tool_call_id.as_deref(),Some("call_empty"));
        assert_eq!(req.messages[2].content,"done");
    }
    #[test]
    fn stateless_duplicate_calls_in_one_assistant_turn_cannot_bypass_boundary() {
        let body=json!({"model":"test","input":[
            {"role":"user","content":[{"type":"input_text","text":"fixture"}]},
            {"type":"function_call","call_id":"same","name":"lookup","arguments":"{}"},
            {"type":"function_call","call_id":"same","name":"lookup","arguments":"{}"}
        ]});
        assert!(prepare(body,"test").is_err());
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
    fn fixture_chunk(delta: Value, finish: Option<&str>) -> Value {
        json!({"id":"chatcmpl-sparse-tail", "object":"chat.completion.chunk", "created":1,
            "model":"sample", "choices":[{"index":0,"delta":delta,"finish_reason":finish}]})
    }
    fn valid_reported_usage() -> Value {
        json!({"prompt_tokens":20,"completion_tokens":8,"total_tokens":28,
            "prompt_tokens_details":{"cached_tokens":5,"cache_write_tokens":2},
            "completion_tokens_details":{"reasoning_tokens":3}})
    }
    fn encode_frame(value: &Value) -> Bytes {
        Bytes::from(format!("data: {value}\n\n"))
    }
    fn native_events(body: &[u8]) -> Vec<Value> {
        std::str::from_utf8(body).unwrap().lines().filter_map(|line| line.strip_prefix("data: "))
            .map(|data| serde_json::from_str(data).unwrap()).collect()
    }

    #[test]
    fn sparse_usage_tail_only_restores_observed_fields_after_choice_finish() {
        let mut tail = ResponsesUsageTail::default();
        let missing = json!({"usage":valid_reported_usage()});
        let parse = |tail: &ResponsesUsageTail, value: &Value| tail.decode(&serde_json::to_vec(value).unwrap());
        assert!(parse(&tail, &missing).is_err());
        let first = fixture_chunk(json!({"content":"hello"}), None);
        let first = parse(&tail, &first).unwrap();
        tail.observe(&first);
        assert!(parse(&tail, &missing).is_err());
        let finish = fixture_chunk(json!({}), Some("stop"));
        let finish = parse(&tail, &finish).unwrap();
        tail.observe(&finish);
        for value in [missing.clone(), json!({"choices":[],"usage":valid_reported_usage()}),
            json!({"id":"chatcmpl-sparse-tail","usage":valid_reported_usage()})]
        {
            let chunk = parse(&tail, &value).unwrap();
            assert_eq!(chunk.id, "chatcmpl-sparse-tail");
            assert_eq!(chunk.created, 1);
            assert_eq!(chunk.model, "sample");
            assert!(chunk.choices.is_empty());
            let usage = chunk.usage.unwrap().unwrap();
            assert_eq!((usage.prompt_tokens, usage.completion_tokens, usage.total_tokens), (20,8,28));
            let prompt = usage.prompt_tokens_details.unwrap().unwrap();
            let completion = usage.completion_tokens_details.unwrap().unwrap();
            assert_eq!(prompt.cached_tokens, Some(Some(5)));
            assert_eq!(prompt.cache_write_tokens, Some(Some(2)));
            assert_eq!(completion.reasoning_tokens, Some(Some(3)));
        }
        // Missing/null detail does not become zero, nor an invented detail object.
        let unknown_details = json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":28,
            "prompt_tokens_details":{"cached_tokens":null}}});
        let unknown = parse(&tail, &unknown_details).unwrap().usage.unwrap().unwrap();
        let prompt = unknown.prompt_tokens_details.unwrap().unwrap();
        assert_eq!(prompt.cached_tokens, Some(None));
        assert_eq!(prompt.cache_write_tokens, None);
        assert!(unknown.completion_tokens_details.is_none());
        for invalid in [
            json!({"usage":{"prompt_tokens":20,"total_tokens":28}}),
            json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":99}}),
            json!({"usage":{"prompt_tokens":-1,"completion_tokens":8,"total_tokens":7}}),
            json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":28,"extension":true}}),
            json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":28,
                "prompt_tokens_details":"bad"}}),
            json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":28,
                "prompt_tokens_details":{"cached_tokens":-3}}}),
            json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":28,
                "prompt_tokens_details":{"cache_write_tokens":21}}}),
            json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":28,
                "prompt_tokens_details":{"cached_tokens":15,"cache_write_tokens":6}}}),
            json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":28,
                "completion_tokens_details":{"reasoning_tokens":9}}}),
            json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":28,
                "completion_tokens_details":{"reasoning_tokens":-1}}}),
            json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":28,
                "completion_tokens_details":{"audio_tokens":-1}}}),
            json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":28,
                "prompt_tokens_details":{"unknown_extension":1}}}),
            json!({"choices":null,"usage":valid_reported_usage()}),
            json!({"choices":[{"index":0,"delta":{"content":"new"}}],"usage":valid_reported_usage()}),
            json!({"id":"not-the-observed-id","usage":valid_reported_usage()}),
            json!({"model":"other","usage":valid_reported_usage()}),
            json!({"created":2,"usage":valid_reported_usage()}),
            json!({"object":"chat.completion","usage":valid_reported_usage()}),
            json!({"id":null,"usage":valid_reported_usage()}),
            json!({"error":{"message":"fail"},"usage":valid_reported_usage()}),
            json!({"extension":"not just usage","usage":valid_reported_usage()}),
        ] { assert!(parse(&tail, &invalid).is_err(), "{invalid}"); }
        // The strict path still lets GProxy reject a fully specified,
        // inconsistent frame rather than rewriting it.
        let full_conflict = json!({"id":"another-id","object":"chat.completion.chunk",
            "created":1,"model":"sample","choices":[],"usage":valid_reported_usage()});
        assert_eq!(parse(&tail, &full_conflict).unwrap().id, "another-id");
    }

    async fn usage_tail_relay(tail: Value, done: bool, late_error: bool) -> Vec<Value> {
        let first = fixture_chunk(json!({"content":"hello"}), None);
        let finish = fixture_chunk(json!({}), Some("stop"));
        let mut frames = vec![Ok(encode_frame(&first)), Ok(encode_frame(&finish)), Ok(encode_frame(&tail))];
        if late_error {
            frames.push(Err(GatewayError::UpstreamError("late fixture error".into())));
        } else if done {
            frames.push(Ok(Bytes::from_static(b"data: [DONE]\n\n")));
        }
        let source: StreamResponse = Box::pin(futures::stream::iter(frames));
        let normalized = crate::providers::sse::normalize(source);
        let (_, context) = prepare(json!({"model":"sample","input":"hello","stream":true}), "fixture").unwrap();
        let codec = ChatToResponsesStream::new_with_policy(context, flow(), StreamLimits::default(),
            TargetIdPolicy::new(Dialect::OpenAi)).unwrap();
        let response = relay(normalized, "fixture", codec, 0);
        let body = axum::body::to_bytes(response.into_body(), 65536).await.unwrap();
        native_events(&body)
    }

    #[tokio::test]
    async fn responses_sparse_usage_tail_completes_only_after_verified_done() {
        let normal = json!({"id":"chatcmpl-sparse-tail","object":"chat.completion.chunk",
            "created":1,"model":"sample","choices":[],"usage":valid_reported_usage()});
        for (tail, done) in [(normal,true),(json!({"usage":valid_reported_usage()}),true),
            (json!({"choices":[],"usage":valid_reported_usage()}),false)]
        {
            let events = usage_tail_relay(tail,done,false).await;
            assert!(events.iter().any(|e| e["type"]=="response.output_text.delta"));
            assert!(!events.iter().any(|e| e["type"]=="error"), "{events:?}");
            let completed = events.iter().filter(|e| e["type"]=="response.completed").collect::<Vec<_>>();
            assert_eq!(completed.len(),1,"{events:?}");
            let usage = &completed[0]["response"]["usage"];
            assert_eq!(usage["input_tokens"],20);
            assert_eq!(usage["output_tokens"],8);

            assert_eq!(usage["total_tokens"],28);
            assert_eq!(usage["input_tokens_details"]["cached_tokens"],5);
            assert_eq!(usage["input_tokens_details"]["cache_write_tokens"],2);
            assert_eq!(usage["output_tokens_details"]["reasoning_tokens"],3);
        }
        // GProxy 18ab4e2 requires three real detail facts to project Responses
        // usage. A legitimate upstream that omits any still completes with
        // usage omitted, on either the old full or new sparse envelope path.
        let unknown = json!({"prompt_tokens":20,"completion_tokens":8,"total_tokens":28,
            "prompt_tokens_details":{"cached_tokens":5}});
        for tail in [json!({"id":"chatcmpl-sparse-tail","object":"chat.completion.chunk",
            "created":1,"model":"sample","choices":[],"usage":unknown.clone()}),
            json!({"usage":unknown})]
        {
            let events = usage_tail_relay(tail,true,false).await;
            assert!(!events.iter().any(|e| e["type"]=="error"), "{events:?}");
            let completed = events.iter().filter(|e| e["type"]=="response.completed").collect::<Vec<_>>();
            assert_eq!(completed.len(),1,"{events:?}");
            assert!(completed[0]["response"].get("usage").is_none(),"{events:?}");
        }
        // Completion is never synthesized after a real transport error.
        // Malformed or semantic frames are never repaired into valid usage.
        for (tail, late_error) in [(json!({"usage":valid_reported_usage()}),true),
            (json!({"usage":{"prompt_tokens":20}}),false),
            (json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":28,
                "prompt_tokens_details":{"cached_tokens":-3}}}),false),
            (json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":28,
                "prompt_tokens_details":{"cached_tokens":15,"cache_write_tokens":6}}}),false),
            (json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":28,
                "completion_tokens_details":{"reasoning_tokens":9}}}),false),
            (json!({"id":"different","usage":valid_reported_usage()}),false),
            (json!({"extension":"not just usage","usage":valid_reported_usage()}),false)]
        {
            let events = usage_tail_relay(tail,true,late_error).await;
            assert!(events.iter().any(|e| e["type"]=="response.output_text.delta"));
            assert_eq!(events.iter().filter(|e| e["type"]=="error").count(),1,"{events:?}");
            assert!(!events.iter().any(|e| e["type"]=="response.completed"),"{events:?}");
        }
    }
    #[test]fn stateless_codex_text(){
        let (req,_)=prepare(json!({"model":"test","input":[{"role":"user","content":[{"type":"input_text","text":"pong"}]}],"stream":true,"store":false,"background":false}),"test").unwrap();
        assert_eq!(req.model,"test");
        assert_eq!(crate::models::content_to_text(&req.messages[0].content),"pong");
    }
}
