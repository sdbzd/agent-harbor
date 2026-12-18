//! Shared downstream protocol adapter. The router already normalizes each
//! upstream SSE event and owns failover, quota settlement and cancellation.
use axum::{body::Body,http::StatusCode,response::Response};
use bytes::Bytes;
use futures::StreamExt;
use llm_bridge_core::{model::{ApiFormat, StreamState},stream};
use serde_json::json;

#[derive(Clone, Copy)]
pub(super) enum Target { Responses, Anthropic }

fn error_frame(target: Target, message: &str) -> Bytes {
    let body = match target {
        Target::Responses => json!({"type":"error","code":"upstream_error","message":message,"param":null}),
        Target::Anthropic => json!({"type":"error","error":{"type":"api_error","message":message}}),
    };
    Bytes::from(format!("event: error\ndata: {body}\n\n"))
}

fn convert(target: Target, frame: &[u8], st: &mut StreamState) -> Result<Vec<u8>,llm_bridge_core::model::TransformError> {
    match target {
        Target::Responses => stream::transform_stream_to_openai_responses_sse(frame,ApiFormat::OpenaiChat,st),
        Target::Anthropic => stream::transform_stream_to_anthropic_sse(frame,ApiFormat::OpenaiChat,st),
    }
}

pub(super) fn relay_bridge(mut upstream: crate::providers::traits::StreamResponse,
    request_id: &str, target: Target, keepalive:u64) -> Response {
    let id = request_id.to_owned();
    let runtime = super::routes::runtime_relay_lease();
    let stream = async_stream::stream! {
        let _runtime = runtime;
        let mut st = StreamState::default();
        let started = std::time::Instant::now();
        let mut first = true;
        let mut terminal = false;
        loop {
            let next=match next_or_ping(&mut upstream,keepalive).await{Some(v)=>v,None=>{yield Ok::<Bytes,std::io::Error>(Bytes::from_static(b": ping\n\n"));continue;}};
            let Some(result)=next else{break;};
            match result {
                Ok(frame) => {
                    let done = frame.as_ref() == b"data: [DONE]\n\n";
                    match convert(target, &frame, &mut st) {
                        Ok(out) => {
                            if !out.is_empty() {
                                if first {
                                    tracing::info!(request_id=%id,stage="relay_first_event",relay_elapsed_ms=started.elapsed().as_millis() as u64,"Protocol SSE event emitted");
                                    first = false;
                                }
                                if !done {
                                    crate::live_flow::response(out.len());
                                    if crate::live_flow::chat_frame_is_useful(&frame) {
                                        crate::live_flow::useful_output();
                                    }
                                } else {
                                    crate::live_flow::finish("finished");
                                }
                                yield Ok::<Bytes,std::io::Error>(Bytes::from(out));
                            }
                            if done && !terminal {
                                crate::live_flow::finish("finished");
                            }
                            terminal |= done;
                        }
                        Err(_) => {
                            tracing::warn!(request_id=%id,stage="relay_end",outcome="protocol_error","SSE conversion failed");
                            crate::live_flow::finish("failed");
                            yield Ok(error_frame(target,"Upstream event could not be translated"));
                            return;
                        }
                    }
                }
                Err(error) => {
                    tracing::warn!(request_id=%id,stage="relay_end",outcome="upstream_error",error_kind=error.category(),"Protocol stream failed");
                    crate::live_flow::finish("failed");
                    yield Ok(error_frame(target,&crate::error::sanitize_diagnostic(&error.to_string())));
                    return;
                }
            }
        }
        if !terminal {
            crate::live_flow::finish("failed");
            yield Ok(error_frame(target,"Stream ended without terminal evidence"));
        }
        tracing::info!(request_id=%id,stage="relay_end",outcome=if terminal {"terminal_forwarded"} else {"eof_without_marker"},"Protocol stream ended");
    };
    Response::builder().status(StatusCode::OK)
        .header("Content-Type","text/event-stream")
        .header("Cache-Control","no-cache")
        .header("X-Accel-Buffering","no")
        .header("X-Request-Id",request_id)
        .body(Body::from_stream(crate::live_flow::scope_body(stream))).unwrap()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn anthropic_body_tracks_real_output_and_completion_after_handler_return() {
        let frame = Bytes::from_static(b"data: {\"id\":\"chatcmpl-test\",\"model\":\"test\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"},\"finish_reason\":null}]}\n\n");
        let upstream: crate::providers::traits::StreamResponse =
            Box::pin(futures::stream::iter(vec![Ok(frame), Ok(Bytes::from_static(b"data: [DONE]\n\n"))]));
        let (id, response) = crate::live_flow::with_request(async {
            let id = crate::live_flow::observation_id().unwrap();
            crate::live_flow::attempt("test-provider", "test", 1, "waiting");
            (id, relay_bridge(upstream, "test-request", Target::Anthropic, 0))
        }).await;
        let body = axum::body::to_bytes(response.into_body(), 65536).await.unwrap();
        assert!(String::from_utf8_lossy(&body).contains("hello"));
        let snapshot = crate::live_flow::snapshot().await.0;
        let row = snapshot["requests"].as_array().unwrap().iter().find(|r| r["id"].as_str() == Some(id.as_str())).unwrap();
        assert_eq!(row["status"], "finished");
        assert!(row["bytes"].as_u64().unwrap() > 0);
        assert!(row["first_useful_output_ms"].as_u64().is_some());
        assert_eq!(row["attempts"][0]["provider"], "test-provider");
    }

    #[test]
    fn responses_bridge_emits_incremental_text() {
        let mut st = StreamState::default();
        let frame = br#"data: {"id":"chatcmpl-test","model":"test","choices":[{"index":0,"delta":{"content":"hello"},"finish_reason":null}]}

"#;
        let result=convert(Target::Responses,frame,&mut st).unwrap();
        let text=String::from_utf8(result).unwrap();
        assert!(text.contains("response.output_text.delta"));
        assert!(text.contains("hello"));
    }
}

 // None means a keepalive interval elapsed; Some(None) is actual upstream EOF.
 // Poll the same pinned stream after each timeout; no detached relay task.
 pub(super) async fn next_or_ping(upstream:&mut crate::providers::traits::StreamResponse,seconds:u64)->Option<Option<Result<Bytes,crate::error::GatewayError>>>{
     if seconds==0{return Some(upstream.next().await);}
     tokio::time::timeout(std::time::Duration::from_secs(seconds),upstream.next()).await.ok()
 }
