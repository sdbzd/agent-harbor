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
    let mut chat:ChatCompletionRequest=serde_json::from_value(serde_json::to_value(converted.value).map_err(|_|invalid("Responses serialization failed"))?)
        .map_err(|_|invalid("Invalid converted Chat request"))?;
    chat.extra.remove("store");
    // The provider layer controls stream_options and vendor-specific parameter stripping.
    let context=ResponsesResponseContext{request,effective_parallel_tool_calls,effective_tool_choice,usage:Default::default(),effective_prompt_cache_options:None};
    Ok((chat,context))
}

pub(super) async fn handle(state:AppState,path:&str,headers:HeaderMap,body:Value)->Response{
    let id=request_id(&headers);
    let scope=match protocol_route::scope(&state,path){Ok(v)=>v,Err(e)=>return e.into_response()};
    let (mut req,context)=match prepare(body,&id){Ok(v)=>v,Err(e)=>return e.into_response()};
    req.request_id=Some(id.clone());
    req.agent_name=headers.get("x-agent-name").and_then(|v|v.to_str().ok()).map(str::to_owned);
    tracing::info!(request_id=%id,stage="request_start",protocol="responses",stream=req.stream.unwrap_or(false),"Responses request");
    if req.stream.unwrap_or(false){
        // Build the reverse tool mapping before dispatch, never panic on invalid input.
        let codec=match ChatToResponsesStream::new_with_policy(context,flow(),StreamLimits::default(),TargetIdPolicy::new(Dialect::OpenAi)){
            Ok(v)=>v,Err(_)=>return invalid("Responses stream context cannot be represented").into_response()
        };
        return match protocol_route::stream(&state,scope,req).await{Ok(s)=>relay(s,&id,codec,state.config.load().server.sse_keepalive),Err(e)=>e.into_response()};
    }
    match protocol_route::chat(&state,scope,req).await{
        Ok(r)=>{
            let result=serde_json::from_value::<chat::GenerateContentResponseBody>(r.body).ok()
                .and_then(|v|chat_to_responses_response(v,context,&mut flow(),&TargetIdPolicy::new(Dialect::OpenAi)).ok())
                .and_then(|v|serde_json::to_value(v.value).ok());
            match result{Some(v)=>json_response(StatusCode::from_u16(r.status).unwrap_or(StatusCode::OK),&id,v),None=>GatewayError::UpstreamError("Cannot translate Responses result".into()).into_response()}
        }
        Err(e)=>e.into_response()
    }
}
fn frame(value:&impl serde::Serialize)->Option<Bytes>{
    let body=serde_json::to_value(value).ok()?;
    let name=body.get("type")?.as_str()?;
    Some(Bytes::from(format!("event: {name}\ndata: {body}\n\n")))
}
fn stream_error()->Bytes{Bytes::from_static(b"event: error\ndata: {\"type\":\"error\",\"code\":\"upstream_error\",\"message\":\"Responses stream failed or could not be translated\",\"param\":null}\n\n")}
fn relay(mut upstream:StreamResponse,id:&str,mut codec:ChatToResponsesStream,keepalive:u64)->Response{
    let lease=super::routes::runtime_relay_lease();
    let rid=id.to_owned();
    let body=async_stream::stream!{
        let _lease=lease;
        let started=std::time::Instant::now();let mut first=true;
        loop{
            let next=match super::protocol_stream::next_or_ping(&mut upstream,keepalive).await{Some(v)=>v,None=>{yield Ok::<Bytes,std::io::Error>(Bytes::from_static(b": ping\n\n"));continue;}};
            let Some(next)=next else{break;};
            let Ok(bytes)=next else{yield Ok::<Bytes,std::io::Error>(stream_error());return;};
            if bytes.as_ref()==b"data: [DONE]\n\n"{
                if codec.push_done().is_err(){yield Ok(stream_error());return;}
                match codec.finish(){
                    Ok(end)=>{for event in end.chunks{match frame(&event){Some(b)=>yield Ok(b),None=>{yield Ok(stream_error());return;}}}
                        tracing::info!(request_id=%rid,stage="relay_end",outcome="terminal_forwarded",protocol="responses","Responses SSE completed");}
                    Err(_)=>yield Ok(stream_error())
                }
                return;
            }
            let Some(data)=bytes.strip_prefix(b"data: ") else{yield Ok(stream_error());return;};
            let Ok(chunk)=serde_json::from_slice::<chat::stream::ChatCompletionChunk>(data) else{yield Ok(stream_error());return;};
            match codec.push(chunk){
                Ok(out)=>for event in out.value{match frame(&event){Some(b)=>{if first{tracing::info!(request_id=%rid,stage="relay_first_event",protocol="responses",relay_elapsed_ms=started.elapsed().as_millis() as u64,"Protocol SSE event emitted");first=false;}yield Ok(b)},None=>{yield Ok(stream_error());return;}}},
                Err(e)=>{tracing::warn!(request_id=%rid,error_kind=?e.kind(),stage="relay_end",outcome="protocol_error","Responses stream conversion failed");yield Ok(stream_error());return;}
            }
        }
        yield Ok(stream_error());
    };
    Response::builder().status(StatusCode::OK).header("Content-Type","text/event-stream").header("Cache-Control","no-cache").header("X-Accel-Buffering","no").header("X-Request-Id",id).body(Body::from_stream(body)).unwrap()
}
#[cfg(test)]
mod tests{
    use super::*;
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
