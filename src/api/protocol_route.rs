//! Shared protocol admission: use existing standard or adaptive routes.
use crate::{AppState,adaptive::{self,AdaptiveScope},error::{GatewayError,GatewayResult},models::ChatCompletionRequest,providers::traits::{ChatResponse,StreamResponse}};

pub(super) fn scope(state:&AppState,path:&str)->GatewayResult<Option<AdaptiveScope>> {
    let parts:Vec<_>=path.trim_start_matches('/').split('/').collect();
    let invalid=||GatewayError::InvalidRequest("Invalid protocol route scope".into());
    let scope=match parts.as_slice(){
        ["v1"|"v1beta",..] | ["anthropic","v1","messages",..]=>None,
        ["auto","v1"|"v1beta",..]=>Some(AdaptiveScope::Auto),
        ["agents",agent,"v1"|"v1beta",..]=>{
            if !state.config.load().adaptive_routing.agent_profiles.get(*agent).is_some_and(|p|p.enabled) {
                return Err(GatewayError::InvalidRequest("Unknown or disabled agent group".into()));
            }
            Some(AdaptiveScope::Agent((*agent).into()))
        }
        ["provider-groups",group,"v1"|"v1beta",..]=>Some(AdaptiveScope::ProviderGroup((*group).into())),
        [provider,"v1"|"v1beta",..]=>Some(AdaptiveScope::Provider((*provider).into())),
        _=>return Err(invalid()),
    };
    Ok(scope)
}

pub(super) async fn chat(state:&AppState,scope:Option<AdaptiveScope>,mut request:ChatCompletionRequest)->GatewayResult<ChatResponse>{
    if let Some(AdaptiveScope::Agent(agent))=&scope { request.agent_name=Some(agent.clone()); }
    let timeout=std::time::Duration::from_secs(state.config.load().server.request_timeout);
    tokio::time::timeout(timeout,async{
        match scope{
            Some(scope)=>adaptive::chat(state,scope,request).await,
            None=>state.router.chat_with_fallbacks(&request).await,
        }
    }).await.map_err(|_|GatewayError::Timeout("Gateway protocol request deadline exceeded".into()))?
}

pub(super) async fn stream(state:&AppState,scope:Option<AdaptiveScope>,mut request:ChatCompletionRequest)->GatewayResult<StreamResponse>{
    if let Some(AdaptiveScope::Agent(agent))=&scope { request.agent_name=Some(agent.clone()); }
    match scope{
        Some(scope)=>adaptive::chat_stream(state,scope,request).await.map(|s|s.stream),
        None=>state.router.chat_stream_with_fallbacks(&request).await,
    }
}

 // Reuse the kernel's local estimator; never reserve or bill a count-only request.
 pub(super) fn estimate_input(req:&ChatCompletionRequest)->u64{
     let mut input=req.clone();
     input.max_tokens=None;
     input.extra.remove("max_completion_tokens");
     input.extra.remove("max_tokens");
     crate::models::estimate_chat_reservation(&input)
 }
 pub(super) fn public_error(e:GatewayError)->(StatusCode,Option<axum::http::HeaderValue>,String){
     use axum::response::IntoResponse;
     let message=match &e {
         GatewayError::InvalidRequest(m)=>crate::error::sanitize_diagnostic(m),
         _=>e.category().replace('_'," "),
     };
     let r=e.into_response();
     (r.status(),r.headers().get(axum::http::header::RETRY_AFTER).cloned(),message)
 }
 use axum::http::StatusCode;
