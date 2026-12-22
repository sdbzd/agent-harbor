//! Shared downstream protocol adapter. The router already normalizes each
//! upstream SSE event and owns failover, quota settlement and cancellation.
use axum::{body::Body,http::StatusCode,response::Response};
use bytes::Bytes;
use futures::StreamExt;
use llm_bridge_core::{model::{ApiFormat, StreamState},stream};
use serde_json::{Value, json};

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

// llm-bridge-core 0.5 finalizes on the Chat finish_reason, before the
// usage-only final chunk and verified [DONE]. Anthropic message_delta usage is
// cumulative, and its optional input_tokens can be supplied at that point.
#[derive(Default)]
struct AnthropicReportedUsage {
    prompt: Option<u64>,
    completion: Option<u64>,
    cached: Option<u64>,
}

impl AnthropicReportedUsage {
    fn observe(&mut self, frame: &[u8]) {
        let Some(data) = frame.strip_prefix(b"data: ") else { return; };
        if !data.windows(b"\"usage\"".len()).any(|part| part == b"\"usage\"") { return; }
        let Ok(value) = serde_json::from_slice::<Value>(data) else { return; };
        let Some(usage) = value.get("usage") else { return; };
        self.prompt = usage.get("prompt_tokens").and_then(Value::as_u64).or(self.prompt);
        self.completion = usage.get("completion_tokens").and_then(Value::as_u64).or(self.completion);
        self.cached = usage.pointer("/prompt_tokens_details/cached_tokens").and_then(Value::as_u64).or(self.cached);
    }

    fn apply(&self, usage: &mut serde_json::Map<String, Value>) {
        // OpenAI prompt_tokens includes the cache-read subset. Anthropic
        // input_tokens and cache_read_input_tokens are separate components.
        // Never subtract an impossible cache subset, or infer missing usage.
        if let Some(prompt) = self.prompt {
            let cache = self.cached.filter(|&cached| cached <= prompt);
            usage.insert("input_tokens".into(), json!(prompt - cache.unwrap_or(0)));
            if self.cached.is_some() && cache.is_none() {
                usage.remove("cache_read_input_tokens");
                usage.remove("cached_tokens");
            }
        }
        if let Some(cache) = self.cached.filter(|&cached| self.prompt.is_none_or(|prompt| cached <= prompt)) {
            usage.insert("cache_read_input_tokens".into(), json!(cache));
            // The library includes its own extra cached_tokens field on the
            // start event. Keep it consistent without adding it to delta usage.
            if usage.contains_key("cached_tokens") {
                usage.insert("cached_tokens".into(), json!(cache));
            }
        }
        if let Some(completion) = self.completion {
            usage.insert("output_tokens".into(), json!(completion));
        }
    }
}

#[derive(Default)]
struct AnthropicTerminal {
    usage: AnthropicReportedUsage,
    delta: Option<Value>,
    stop: Option<Vec<u8>>,
}

fn decode_anthropic_event(frame: &str, kind: &str) -> Result<Value, ()> {
    let prefix = format!("event: {kind}\ndata: ");
    let data = frame.strip_prefix(&prefix).and_then(|s| s.strip_suffix("\n\n")).ok_or(())?;
    let value: Value = serde_json::from_str(data).map_err(|_| ())?;
    if value.get("type").and_then(Value::as_str) != Some(kind) { return Err(()); }
    Ok(value)
}

fn append_anthropic_event(out: &mut Vec<u8>, kind: &str, value: &Value) {
    out.extend_from_slice(format!("event: {kind}\ndata: {value}\n\n").as_bytes());
}

impl AnthropicTerminal {
    // The pinned converter emits complete UTF-8 events with blank-line
    // delimiters. Only its two terminal events are held. Content, tool input
    // and content_block_stop still go to the client immediately.
    fn adapt(&mut self, converted: Vec<u8>, done: bool) -> Result<Vec<u8>, ()> {
        // Ordinary content/tool deltas take the existing allocation fast path.
        if !done && !converted.windows(b"event: message_".len()).any(|part| part == b"event: message_") {
            return Ok(converted);
        }
        let text = std::str::from_utf8(&converted).map_err(|_| ())?;
        let mut out = Vec::with_capacity(converted.len());
        for frame in text.split_inclusive("\n\n") {
            if frame.is_empty() { continue; }
            if !frame.ends_with("\n\n") { return Err(()); }
            if frame.starts_with("event: message_delta\n") {
                if self.delta.is_some() || self.stop.is_some() { return Err(()); }
                self.delta = Some(decode_anthropic_event(frame, "message_delta")?);
            } else if frame.starts_with("event: message_stop\n") {
                if self.delta.is_none() || self.stop.is_some() { return Err(()); }
                decode_anthropic_event(frame, "message_stop")?;
                self.stop = Some(frame.as_bytes().to_vec());
            } else if frame.starts_with("event: message_start\n") {
                let mut value = decode_anthropic_event(frame, "message_start")?;
                let usage = value.pointer_mut("/message/usage").and_then(Value::as_object_mut).ok_or(())?;
                self.usage.apply(usage);
                append_anthropic_event(&mut out, "message_start", &value);
            } else {
                out.extend_from_slice(frame.as_bytes());
            }
        }
        // Router [DONE] is the success boundary (including normalized verified
        // clean EOF), not the upstream finish_reason. On error/drop/ambiguous
        // EOF this pending terminal pair is discarded, never sent as success.
        if done {
            let mut delta = self.delta.take().ok_or(())?;
            let stop = self.stop.take().ok_or(())?;
            let usage = delta.get_mut("usage").and_then(Value::as_object_mut).ok_or(())?;
            self.usage.apply(usage);
            append_anthropic_event(&mut out, "message_delta", &delta);
            out.extend_from_slice(&stop);
        }
        Ok(out)
    }
}

pub(super) fn relay_bridge(mut upstream: crate::providers::traits::StreamResponse,
    request_id: &str, target: Target, keepalive:u64) -> Response {
    let id = request_id.to_owned();
    let runtime = super::routes::runtime_relay_lease();
    let stream = async_stream::stream! {
        let _runtime = runtime;
        let mut st = StreamState::default();
        let mut anthropic = matches!(target, Target::Anthropic).then(AnthropicTerminal::default);
        let started = std::time::Instant::now();
        let mut first = true;
        let mut terminal = false;
        loop {
            let next=match next_or_ping(&mut upstream,keepalive).await{Some(v)=>v,None=>{yield Ok::<Bytes,std::io::Error>(Bytes::from_static(b": ping\n\n"));continue;}};
            let Some(result)=next else{break;};
            match result {
                Ok(frame) => {
                    let done = frame.as_ref() == b"data: [DONE]\n\n";
                    if let Some(native) = &mut anthropic {
                        native.usage.observe(&frame);
                    }
                    let converted = convert(target, &frame, &mut st).map_err(|_| ())
                        .and_then(|out| match &mut anthropic {
                            Some(native) => native.adapt(out, done),
                            None => Ok(out),
                        });
                    match converted {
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
                                    // Anthropic's deferred terminal events moved
                                    // from finish_reason to verified [DONE].
                                    if matches!(target, Target::Anthropic) {
                                        crate::live_flow::response(out.len());
                                    }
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
        let finish = Bytes::from_static(b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n");
        let usage = Bytes::from_static(b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":8}}\n\n");
        let upstream: crate::providers::traits::StreamResponse =
            Box::pin(futures::stream::iter(vec![Ok(frame), Ok(finish), Ok(usage), Ok(Bytes::from_static(b"data: [DONE]\n\n"))]));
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
        assert_eq!(String::from_utf8_lossy(&body).matches("event: message_stop\n").count(), 1);
        // No keepalive was configured: every emitted byte, including the
        // deferred message_delta/message_stop, must be counted exactly once.
        assert_eq!(row["bytes"].as_u64(), Some(body.len() as u64));
        assert!(row["first_useful_output_ms"].as_u64().is_some());
        assert_eq!(row["attempts"][0]["provider"], "test-provider");
    }


    #[test]
    fn anthropic_reported_usage_merges_partial_axes_and_splits_cache_subset() {
        let mut reported = AnthropicReportedUsage::default();
        reported.observe(br#"data: {"usage":{"prompt_tokens":30,"prompt_tokens_details":{"cached_tokens":7}}}

"#);
        reported.observe(br#"data: {"usage":{"completion_tokens":9}}

"#);
        let mut native = json!({"output_tokens":0,"cache_read_input_tokens":0,"cache_creation_input_tokens":0});
        reported.apply(native.as_object_mut().unwrap());
        assert_eq!(native, json!({"input_tokens":23,"output_tokens":9,"cache_read_input_tokens":7,"cache_creation_input_tokens":0}));
        // Repeated cumulative values replace rather than add.
        reported.observe(br#"data: {"usage":{"completion_tokens":9}}

"#);
        reported.apply(native.as_object_mut().unwrap());
        assert_eq!(native["output_tokens"], 9);
    }

    #[test]
    fn anthropic_reported_usage_missing_zero_and_impossible_cache_are_conservative() {
        let mut usage = AnthropicReportedUsage::default();
        let mut native = json!({"output_tokens":0,"cache_creation_input_tokens":0,"cache_read_input_tokens":0});
        let old = native.clone();
        usage.apply(native.as_object_mut().unwrap());
        assert_eq!(native, old); // no reported input is invented
        usage.observe(br#"data: {"usage":{"completion_tokens":4}}

"#);
        usage.apply(native.as_object_mut().unwrap());
        assert!(native.get("input_tokens").is_none());
        assert_eq!(native["output_tokens"], 4);
        usage.observe(br#"data: {"usage":{"prompt_tokens":3,"prompt_tokens_details":{"cached_tokens":12}}}

"#);
        usage.apply(native.as_object_mut().unwrap());
        assert_eq!(native["input_tokens"], 3);
        assert!(native.get("cache_read_input_tokens").is_none());
        assert_eq!(native["cache_creation_input_tokens"], 0);
        usage.observe(br#"data: {"usage":{"prompt_tokens":0,"completion_tokens":0,"prompt_tokens_details":{"cached_tokens":0}}}

"#);
        usage.apply(native.as_object_mut().unwrap());
        assert_eq!(native, json!({"input_tokens":0,"output_tokens":0,"cache_read_input_tokens":0,"cache_creation_input_tokens":0}));
        let mut cache_only = AnthropicReportedUsage::default();
        cache_only.observe(br#"data: {"usage":{"prompt_tokens_details":{"cached_tokens":5}}}

"#);
        let mut unknown_prompt = json!({"output_tokens":0});
        cache_only.apply(unknown_prompt.as_object_mut().unwrap());
        assert!(unknown_prompt.get("input_tokens").is_none());
        assert_eq!(unknown_prompt["cache_read_input_tokens"], 5);
    }

    #[test]
    fn anthropic_terminal_pairs_are_held_without_buffering_content() {
        let mut native = AnthropicTerminal::default();
        let content = b"event: content_block_delta\ndata: {\"type\":\"content_block_delta\",\"index\":0}\n\n";
        assert_eq!(native.adapt(content.to_vec(), false).unwrap().as_slice(), content);
        let data = b"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\nevent: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":0,\"cache_creation_input_tokens\":0,\"cache_read_input_tokens\":0}}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n";
        let immediate = native.adapt(data.to_vec(), false).unwrap();
        assert_eq!(immediate.as_slice(), b"event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n");
        native.usage.observe(br#"data: {"usage":{"prompt_tokens":20,"completion_tokens":8,"prompt_tokens_details":{"cached_tokens":5}}}

"#);
        let final_frames = native.adapt(Vec::new(), true).unwrap();
        let text = std::str::from_utf8(&final_frames).unwrap();
        let (delta, stop) = text.split_once("\n\n").unwrap();
        assert_eq!(stop, "event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
        let value = decode_anthropic_event(&format!("{delta}\n\n"), "message_delta").unwrap();
        assert_eq!(value["delta"]["stop_reason"], "tool_use");
        assert_eq!(value["usage"], json!({"input_tokens":15,"output_tokens":8,"cache_read_input_tokens":5,"cache_creation_input_tokens":0}));
        assert!(AnthropicTerminal::default().adapt(Vec::new(), true).is_err());
    }

    #[test]
    fn anthropic_initial_usage_uses_the_same_cache_partition() {
        let mut native = AnthropicTerminal::default();
        native.usage.observe(br#"data: {"usage":{"prompt_tokens":30,"prompt_tokens_details":{"cached_tokens":7}}}

"#);
        let frame = b"event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":30,\"output_tokens\":0,\"cache_read_input_tokens\":7,\"cache_creation_input_tokens\":0,\"cached_tokens\":7}}}\n\n";
        let out = native.adapt(frame.to_vec(), false).unwrap();
        let decoded = decode_anthropic_event(std::str::from_utf8(&out).unwrap(), "message_start").unwrap();
        assert_eq!(decoded["message"]["usage"], json!({"input_tokens":23,"output_tokens":0,"cache_read_input_tokens":7,"cache_creation_input_tokens":0,"cached_tokens":7}));
    }

    #[tokio::test]
    async fn anthropic_real_bridge_applies_usage_after_finish_and_before_verified_done() {
        let first = Bytes::from_static(b"data: {\"id\":\"test\",\"model\":\"sample\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"},\"finish_reason\":null}]}\n\n");
        let finish = Bytes::from_static(b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n");
        let usage = Bytes::from_static(b"data: {\"choices\":[],\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":8,\"prompt_tokens_details\":{\"cached_tokens\":5}}}\n\n");
        let done = Bytes::from_static(b"data: [DONE]\n\n");
        let upstream: crate::providers::traits::StreamResponse = Box::pin(futures::stream::iter(vec![Ok(first), Ok(finish), Ok(usage), Ok(done)]));
        let response = relay_bridge(upstream, "test", Target::Anthropic, 0);
        let body = axum::body::to_bytes(response.into_body(), 65536).await.unwrap();
        let text = std::str::from_utf8(&body).unwrap();
        assert!(text.contains("hello"));
        assert_eq!(text.matches("event: message_stop\n").count(), 1);
        let final_frame = text.split_inclusive("\n\n").find(|s| s.starts_with("event: message_delta\n")).unwrap();
        let value = decode_anthropic_event(final_frame, "message_delta").unwrap();
        assert_eq!(value["usage"]["input_tokens"], 15);
        assert_eq!(value["usage"]["cache_read_input_tokens"], 5);
        assert_eq!(value["usage"]["output_tokens"], 8);
    }

    #[tokio::test]
    async fn anthropic_real_bridge_never_emits_pending_success_after_error_or_eof() {
        for late_error in [false, true] {
            let first = Bytes::from_static(b"data: {\"id\":\"test\",\"model\":\"sample\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"},\"finish_reason\":null}]}\n\n");
            let finish = Bytes::from_static(b"data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n");
            let mut frames = vec![Ok(first), Ok(finish)];
            if late_error {
                frames.push(Err(crate::error::GatewayError::UpstreamError("late error".into())));
            }
            let upstream: crate::providers::traits::StreamResponse = Box::pin(futures::stream::iter(frames));
            let response = relay_bridge(upstream, "test", Target::Anthropic, 0);
            let body = axum::body::to_bytes(response.into_body(), 65536).await.unwrap();
            let text = std::str::from_utf8(&body).unwrap();
            assert!(text.contains("hello"));
            assert!(text.contains("event: error\n"));
            assert!(!text.contains("event: message_delta\n"));
            assert!(!text.contains("event: message_stop\n"));
        }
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
