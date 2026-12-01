//! Incremental OpenAI SSE framing, shared by the ordinary and adaptive routers.
//! Never treats HTTP transport chunks as SSE events.
use bytes::Bytes;
use futures::StreamExt;
use serde_json::Value;
use crate::error::GatewayError;
use crate::providers::traits::StreamResponse;

const MAX_EVENT_BYTES: usize = 2 * 1024 * 1024;
const MAX_PREAMBLE_BYTES: usize = 256 * 1024;

fn protocol_error(message: &str) -> GatewayError {
    GatewayError::UpstreamError(format!("invalid upstream SSE: {message}"))
}

#[derive(Default)]
struct Decoder {
    line: Vec<u8>,
    data: String,
    event: String,
    event_bytes: usize,
    has_data: bool,
    skip_lf: bool,
}

impl Decoder {
    // CR, LF and CRLF delimit lines, including when split across transport chunks.
    fn byte(&mut self, byte: u8) -> Result<Option<String>, GatewayError> {
        if self.skip_lf {
            self.skip_lf = false;
            if byte == b'\n' { return Ok(None); }
        }
        self.event_bytes += 1;
        if self.event_bytes > MAX_EVENT_BYTES {
            return Err(protocol_error("event exceeds size limit"));
        }
        if byte != b'\r' && byte != b'\n' {
            self.line.push(byte);
            return Ok(None);
        }
        self.skip_lf = byte == b'\r';
        let raw = std::mem::take(&mut self.line);
        let line = std::str::from_utf8(&raw).map_err(|_| protocol_error("invalid UTF-8"))?;
        if line.is_empty() {
            let data = std::mem::take(&mut self.data);
            let event = std::mem::take(&mut self.event);
            let has_data = std::mem::take(&mut self.has_data);
            self.event_bytes = 0;
            if event == "error" { return Err(protocol_error("upstream error event")); }
            return Ok(has_data.then_some(data));
        }
        if let Some(value) = line.strip_prefix("data:") {
            if self.has_data { self.data.push('\n'); }
            self.data.push_str(value.strip_prefix(' ').unwrap_or(value));
            self.has_data = true;
        } else if let Some(value) = line.strip_prefix("event:") {
            self.event = value.trim().to_owned();
        }
        Ok(None)
    }
}

fn meaningful(value: &Value) -> bool {
    value.get("choices").and_then(Value::as_array).is_some_and(|choices| {
        choices.iter().any(|choice| {
            choice.get("finish_reason").is_some_and(|v| !v.is_null()) ||
            choice.get("delta").and_then(Value::as_object).is_some_and(|delta| {
                delta.iter().any(|(key, value)| {
                    key != "role" && match value {
                        Value::Null => false,
                        Value::String(s) => !s.is_empty(),
                        Value::Array(a) => !a.is_empty(),
                        Value::Object(o) => !o.is_empty(),
                        _ => true,
                    }
                })
            })
        })
    })
}

/// Drop comments/heartbeats, buffer role-only/usage-only preamble until actual
/// output, re-encode JSON as one complete SSE event per item, and reject EOF
/// without [DONE]. This intentionally fails closed for nonconforming providers.
/// The terminal marker is emitted only after it has been received upstream.
pub(crate) fn normalize(mut input: StreamResponse) -> StreamResponse {
    Box::pin(async_stream::stream! {
        let mut decoder = Decoder::default();
        let mut preamble = Vec::<Bytes>::new();
        let mut preamble_bytes = 0usize;
        let mut committed = false;
        let mut tool_arguments = std::collections::BTreeMap::<(i64, i64), String>::new();
        let mut tool_bytes = 0usize;
        while let Some(chunk) = input.next().await {
            let chunk = match chunk { Ok(chunk) => chunk, Err(error) => { yield Err(error); return; } };
            for byte in chunk.iter().copied() {
                let payload = match decoder.byte(byte) {
                    Ok(Some(payload)) => payload,
                    Ok(None) => continue,
                    Err(error) => { yield Err(error); return; }
                };
                let payload = payload.trim();
                if payload.is_empty() { continue; }
                if payload == "[DONE]" {
                    if !committed {
                        yield Err(protocol_error("terminal marker before useful output"));
                        return;
                    }
                    if tool_arguments.values().any(|args| !args.trim().is_empty() && serde_json::from_str::<Value>(args).is_err()) {
                        yield Err(protocol_error("incomplete tool call arguments"));
                        return;
                    }
                    yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
                    return;
                }
                let value: Value = match serde_json::from_str(payload) {
                    Ok(value) => value,
                    Err(_) => { yield Err(protocol_error("malformed JSON event")); return; }
                };
                if value.get("error").is_some_and(|v| !v.is_null()) {
                    yield Err(protocol_error("upstream error payload"));
                    return;
                }
                if !value.get("choices").is_some_and(Value::is_array) && value.get("usage").is_none() {
                    yield Err(protocol_error("missing choices or usage"));
                    return;
                }
                if let Some(choices) = value.get("choices").and_then(Value::as_array) {
                    for (position, choice) in choices.iter().enumerate() {
                        let choice_index = choice.get("index").and_then(Value::as_i64).unwrap_or(position as i64);
                        if let Some(calls) = choice.pointer("/delta/tool_calls").and_then(Value::as_array) {
                            for (position, call) in calls.iter().enumerate() {
                                let call_index = call.get("index").and_then(Value::as_i64).unwrap_or(position as i64);
                                if let Some(fragment) = call.pointer("/function/arguments").and_then(Value::as_str) {
                                    tool_bytes = tool_bytes.saturating_add(fragment.len());
                                    if tool_bytes > MAX_EVENT_BYTES || tool_arguments.len() >= 4096 && !tool_arguments.contains_key(&(choice_index, call_index)) {
                                        yield Err(protocol_error("tool call accumulation exceeds limit"));
                                        return;
                                    }
                                    tool_arguments.entry((choice_index, call_index)).or_default().push_str(fragment);
                                }
                            }
                        }
                    }
                }
                let frame = Bytes::from(format!("data: {value}\n\n"));
                if !committed {
                    preamble_bytes = preamble_bytes.saturating_add(frame.len());
                    if preamble_bytes > MAX_PREAMBLE_BYTES {
                        yield Err(protocol_error("preamble exceeds size limit"));
                        return;
                    }
                    let ready = meaningful(&value);
                    preamble.push(frame);
                    if ready {
                        committed = true;
                        for frame in preamble.drain(..) { yield Ok(frame); }
                    }
                } else {
                    yield Ok(frame);
                }
            }
        }
        yield Err(protocol_error("EOF before terminal marker"));
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    fn source(parts: Vec<Bytes>) -> StreamResponse {
        Box::pin(futures::stream::iter(parts.into_iter().map(Ok)))
    }
    #[tokio::test]
    async fn every_byte_split_unicode_crlf_and_multiple_events() {
        let data = concat!(": heartbeat\r\n\r\n", "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\r\n\r\n", "data: {\"choices\":[{\"delta\":{\"content\":\"中文\"}}]}\r\n\r\n", "data: [DONE]\r\n\r\n");
        let parts = data.as_bytes().iter().map(|b| Bytes::copy_from_slice(&[*b])).collect();
        let output: Vec<_> = normalize(source(parts)).collect().await;
        assert_eq!(output.len(), 3);
        assert!(std::str::from_utf8(output[1].as_ref().unwrap()).unwrap().contains("中文"));
        assert_eq!(output[2].as_ref().unwrap().as_ref(), b"data: [DONE]\n\n");
    }
    #[tokio::test]
    async fn role_then_error_is_not_committed() {
        let data = Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\ndata: {\"error\":{\"message\":\"bad\"}}\n\n");
        let output: Vec<_> = normalize(source(vec![data])).collect().await;
        assert_eq!(output.len(), 1);
        assert!(output[0].is_err());
    }
    #[tokio::test]
    async fn missing_done_is_failure() {
        let data = Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n");
        let output: Vec<_> = normalize(source(vec![data])).collect().await;
        assert_eq!(output.len(), 2);
        assert!(output[0].is_ok());
        assert!(output[1].is_err());
    }
    #[tokio::test]
    async fn multiline_json_and_done_in_single_chunk() {
        let data = Bytes::from_static(b"data: {\"choices\":\n data: ignored\n");
        assert!(normalize(source(vec![data])).next().await.unwrap().is_err());
        let data = Bytes::from_static(b"data: {\"choices\":\ndata: [{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n");
        let output: Vec<_> = normalize(source(vec![data])).collect().await;
        assert_eq!(output.len(), 2);
        assert!(output.iter().all(Result::is_ok));
    }
}
