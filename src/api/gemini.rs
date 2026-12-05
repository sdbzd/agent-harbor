//! Gemini Developer API adapter. All semantic conversion is delegated to the
//! pinned GProxy MIT protocol crate; no OAuth/Code Assist emulation.
use axum::{Json,body::Body,extract::{State,OriginalUri,Path},http::{HeaderMap,StatusCode},response::{IntoResponse,Response}};
use bytes::Bytes;
use futures::StreamExt;
use serde_json::{Value,json};
use crate::{AppState,error::GatewayError,models::ChatCompletionRequest,providers::traits::StreamResponse};
use gproxy_protocol::{Dialect,gemini as g,openai::chat as c,transform::{identity::{IdentityFlow,IdNamespace,TargetIdPolicy},generate::gemini_chat::{gemini_to_openai_request,openai_to_gemini_response,stream::{ChatToGeminiStream,StreamLimits}}}};
use super::{compat::{request_id,json_response},protocol_route};

fn flow()->IdentityFlow { IdentityFlow::new(IdNamespace::with_bytes(*uuid::Uuid::new_v4().as_bytes())) }
fn error(status:StatusCode,message:&str)->Response{
    let label=match status.as_u16(){400=>"INVALID_ARGUMENT",401=>"UNAUTHENTICATED",403=>"PERMISSION_DENIED",404=>"NOT_FOUND",429=>"RESOURCE_EXHAUSTED",503=>"UNAVAILABLE",504=>"DEADLINE_EXCEEDED",_=>"INTERNAL"};
    (status,Json(json!({"error":{"code":status.as_u16(),"message":message,"status":label}}))).into_response()
}
fn gateway_error(e:GatewayError)->Response{
    let (status,retry,message)=protocol_route::public_error(e);
    let mut r=error(status,&message);
    if let Some(v)=retry{r.headers_mut().insert(axum::http::header::RETRY_AFTER,v);}
    r
}
fn parse_operation(value:&str)->Option<(&str,bool)>{
    let (model,op)=value.rsplit_once(':')?;
    if model.is_empty(){return None;}
    match op{"generateContent"=>Some((model,false)),"streamGenerateContent"=>Some((model,true)),_=>None}
}
fn request(body:Value,model:&str,stream:bool)->Result<ChatCompletionRequest,GatewayError>{
    let input:g::GenerateContentRequestBody=serde_json::from_value(body).map_err(|_|GatewayError::InvalidRequest("Invalid Gemini request".into()))?;
    let converted=gemini_to_openai_request(input,model,&mut flow(),&TargetIdPolicy::new(Dialect::OpenAiChat))
        .map_err(|_|GatewayError::InvalidRequest("Gemini request cannot be represented by Chat Completions".into()))?;
    // Unsupported optional fields are visible in logs without logging payloads.
    for d in &converted.report.diagnostics{
        tracing::debug!(field=%d.field,kind=?d.kind,"Gemini protocol conversion diagnostic");
    }
    let mut req:ChatCompletionRequest=serde_json::from_value(serde_json::to_value(converted.value).map_err(|_|GatewayError::InvalidRequest("Gemini conversion serialization failed".into()))?)
        .map_err(|_|GatewayError::InvalidRequest("Invalid converted Gemini request".into()))?;
    req.stream=Some(stream);
    if stream {req.extra.insert("stream_options".into(),json!({"include_usage":true}));}
    Ok(req)
}
pub async fn generate(State(state):State<AppState>,OriginalUri(uri):OriginalUri,Path(params):Path<std::collections::HashMap<String,String>>,headers:HeaderMap,Json(body):Json<Value>)->Response{
    if let Some(model)=params.get("operation").and_then(|s|s.strip_suffix(":countTokens")) {
        if let Err(e)=protocol_route::scope(&state,uri.path()){return gateway_error(e);}
        let body=if let Some(v)=body.get("generateContentRequest"){v.clone()}else{body};
        return match request(body,model,false){Ok(req)=>{let mut r=json_response(StatusCode::OK,&request_id(&headers),json!({"totalTokens":protocol_route::estimate_input(&req)}));r.headers_mut().insert("x-harbor-token-count",axum::http::HeaderValue::from_static("estimated"));r},Err(e)=>gateway_error(e)};
    }
    let Some((model,stream))=params.get("operation").and_then(|s|parse_operation(s)) else {return error(StatusCode::NOT_FOUND,"Unknown Gemini operation");};
    if stream && !uri.query().is_some_and(|q|q.split('&').any(|p|p=="alt=sse")){
        return error(StatusCode::BAD_REQUEST,"Use alt=sse for streaming");
    }
    let scope=match protocol_route::scope(&state,uri.path()){Ok(v)=>v,Err(e)=>return gateway_error(e)};
    let mut req=match request(body,model,stream){Ok(v)=>v,Err(e)=>return gateway_error(e)};
    let id=request_id(&headers);
    req.request_id=Some(id.clone());
    req.agent_name=headers.get("x-agent-name").and_then(|v|v.to_str().ok()).map(str::to_owned);
    if stream{
        return match protocol_route::stream(&state,scope,req).await{Ok(s)=>relay(s,&id,state.config.load().server.sse_keepalive),Err(e)=>gateway_error(e)};
    }
    match protocol_route::chat(&state,scope,req).await{
        Ok(r)=>{
            let result=serde_json::from_value::<c::GenerateContentResponseBody>(r.body).ok().and_then(|v|openai_to_gemini_response(&v).ok()).and_then(|v|serde_json::to_value(v.value).ok());
            match result{Some(v)=>json_response(StatusCode::from_u16(r.status).unwrap_or(StatusCode::OK),&id,v),None=>error(StatusCode::BAD_GATEWAY,"Cannot translate upstream response")}
        }
        Err(e)=>gateway_error(e)
    }
}
pub async fn models(State(state):State<AppState>,OriginalUri(uri):OriginalUri)->Response{
    let scope=match protocol_route::scope(&state,uri.path()){Ok(v)=>v,Err(e)=>return gateway_error(e)};
    let models=match scope{Some(s)=>match crate::adaptive::scoped_models(&state,&s){Ok(v)=>v,Err(e)=>return gateway_error(e)},None=>super::models::list_models(State(state)).await.0.data};
    Json(json!({"models":models.into_iter().map(|m|json!({"name":format!("models/{}",m.id),"displayName":m.id,"supportedGenerationMethods":["generateContent","streamGenerateContent","countTokens"]})).collect::<Vec<_>>()})).into_response()
}
fn sse(value:&impl serde::Serialize)->Bytes{
    Bytes::from(format!("data: {}\n\n",serde_json::to_string(value).expect("typed Gemini response serializes")))
}
fn stream_error()->Bytes {sse(&json!({"error":{"code":502,"status":"INTERNAL","message":"Upstream stream failed or could not be translated"}}))}
fn relay(mut upstream:StreamResponse,id:&str,keepalive:u64)->Response{
    let runtime=super::routes::runtime_relay_lease();
    let id_owned=id.to_owned();
    let body=async_stream::stream!{
        let _runtime=runtime;
        let mut codec=ChatToGeminiStream::new(flow(),StreamLimits::default());
        let started=std::time::Instant::now();
        let mut first=true;
        loop {
            let next=match super::protocol_stream::next_or_ping(&mut upstream,keepalive).await{Some(v)=>v,None=>{yield Ok::<Bytes,std::io::Error>(Bytes::from_static(b": ping\n\n"));continue;}};
            let Some(next)=next else{break;};
            let Ok(frame)=next else{yield Ok::<Bytes,std::io::Error>(stream_error());return;};
            if frame.as_ref()==b"data: [DONE]\n\n"{
                if codec.push_done().is_err(){yield Ok(stream_error());return;}
                match codec.finish(){
                    Ok(end)=>{for chunk in end.chunks{yield Ok(sse(&chunk));}tracing::info!(request_id=%id_owned,stage="relay_end",outcome="terminal_forwarded",protocol="gemini","Gemini SSE completed");}
                    Err(_)=>yield Ok(stream_error())
                }
                return;
            }
            let Some(data)=frame.strip_prefix(b"data: ") else{yield Ok(stream_error());return;};
            let Ok(chunk)=serde_json::from_slice::<c::stream::ChatCompletionChunk>(data) else{yield Ok(stream_error());return;};
            match codec.push(chunk){
                Ok(out)=>for event in out.value{if first{tracing::info!(request_id=%id_owned,stage="relay_first_event",protocol="gemini",relay_elapsed_ms=started.elapsed().as_millis() as u64,"Protocol SSE event emitted");first=false;}yield Ok(sse(&event));},
                Err(_)=>{yield Ok(stream_error());return;}
            }
        }
        yield Ok(stream_error());
    };
    Response::builder().status(StatusCode::OK).header("Content-Type","text/event-stream").header("Cache-Control","no-cache").header("X-Accel-Buffering","no").header("X-Request-Id",id).body(Body::from_stream(body)).unwrap()
}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn operation_and_request(){
        assert_eq!(parse_operation("auto:streamGenerateContent"),Some(("auto",true)));
        assert_eq!(parse_operation("auto:unknown"),None);
        let req=request(json!({"contents":[{"role":"user","parts":[{"text":"hello"}]}]}),"auto",true).unwrap();
        assert_eq!(req.model,"auto");assert_eq!(req.stream,Some(true));
        assert_eq!(crate::models::content_to_text(&req.messages[0].content),"hello");
    }
    #[test]fn tool_conversion(){
        let req=request(json!({"contents":[{"role":"user","parts":[{"text":"hello"}]}],"tools":[{"functionDeclarations":[{"name":"lookup","description":"lookup","parameters":{"type":"OBJECT","properties":{"q":{"type":"STRING"}}}}]}]}),"auto",false).unwrap();
        assert_eq!(req.extra["tools"][0]["function"]["name"],"lookup");
    }
}

pub async fn get_model(State(state):State<AppState>,OriginalUri(uri):OriginalUri,Path(params):Path<std::collections::HashMap<String,String>>)->Response{
    let Some(id)=params.get("operation") else{return error(StatusCode::NOT_FOUND,"Model not found");};
    let scope=match protocol_route::scope(&state,uri.path()){Ok(v)=>v,Err(e)=>return gateway_error(e)};
    let models=match scope{Some(s)=>match crate::adaptive::scoped_models(&state,&s){Ok(v)=>v,Err(e)=>return gateway_error(e)},None=>super::models::list_models(State(state)).await.0.data};
    match models.into_iter().find(|m|m.id==*id){
        Some(m)=>Json(json!({"name":format!("models/{}",m.id),"displayName":m.id,"supportedGenerationMethods":["generateContent","streamGenerateContent","countTokens"]})).into_response(),
        None=>error(StatusCode::NOT_FOUND,"Model not found")
    }
}
