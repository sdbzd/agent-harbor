//! Incremental OpenAI SSE framing, shared by the ordinary and adaptive routers.
//! Never treats HTTP transport chunks as SSE events.
use bytes::Bytes;
use futures::StreamExt;
use serde_json::Value;
use crate::error::GatewayError;
use crate::config::StreamEndPolicy;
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
    first_line_seen: bool,
}

// SSE's UTF-8 decoder ignores exactly one BOM at stream start. Line bytes
// are already buffered across transport chunks, so this also handles a
// three-byte BOM split over arbitrary chunk boundaries.
fn strip_initial_bom(line: &[u8], first_line: bool) -> &[u8] {
    if first_line {
        line.strip_prefix(b"\xef\xbb\xbf").unwrap_or(line)
    } else {
        line
    }
}

impl Decoder {
    // The clean-EOF compatibility path must recognize the same field as the
    // ordinary line decoder, including a single initial BOM.
    fn partial_line_is_sse_field(&self) -> bool {
        let line = strip_initial_bom(&self.line, !self.first_line_seen);
        line.starts_with(b"data:") || line.starts_with(b"event:")
    }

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
        let first_line = !std::mem::replace(&mut self.first_line_seen, true);
        let line = std::str::from_utf8(strip_initial_bom(&raw, first_line))
            .map_err(|_| protocol_error("invalid UTF-8"))?;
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

// Only the strictly recognized empty tool placeholders can stay buffered.
// Retain the prior commit boundary for IDs/types, nonempty function fragments,
// custom calls and unknown extensions: they may carry meaningful tool state.
fn empty_function_placeholder(value: &Value) -> bool {
    value.as_object().is_some_and(|fields| fields.iter().all(|(key, value)| {
        matches!(key.as_str(), "name" | "arguments")
            && (value.is_null() || value.as_str().is_some_and(str::is_empty))
    }))
}

fn empty_tool_placeholder(value: &Value) -> bool {
    value.as_object().is_some_and(|fields| fields.iter().all(|(key, value)| {
        match key.as_str() {
            "index" => value.as_u64().is_some(),
            "function" => value.is_null() || empty_function_placeholder(value),
            _ => false,
        }
    }))
}

fn meaningful(value: &Value) -> bool {
    value.get("choices").and_then(Value::as_array).is_some_and(|choices| {
        choices.iter().any(|choice| {
            choice.get("finish_reason").is_some_and(|v| !v.is_null()) ||
            choice.get("delta").and_then(Value::as_object).is_some_and(|delta| {
                delta.iter().any(|(key, value)| {
                    if key == "role"
                        || (key == "function_call" && empty_function_placeholder(value))
                        || (key == "tool_calls" && value.as_array()
                            .is_some_and(|calls| calls.iter().all(empty_tool_placeholder)))
                    {
                        return false;
                    }
                    match value {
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

// A compatible provider may put an SSE error in a choice, or terminate
// with finish_reason "error", while the transport itself succeeded (HTTP 200).
// Treat explicitly recognizable nested errors like the existing top-level
// error envelope. Do not infer a real upstream HTTP code from this body.
fn has_upstream_error_payload(value: &Value) -> bool {
    value.get("error").is_some_and(|error| !error.is_null())
        || value.get("choices").and_then(Value::as_array).is_some_and(|choices| {
            choices.iter().any(|choice| {
                choice.get("finish_reason").and_then(Value::as_str) == Some("error")
                    || choice.get("error").is_some_and(|error| match error {
                        Value::Object(fields) => !fields.is_empty(),
                        Value::String(message) => !message.trim().is_empty(),
                        _ => false,
                    })
            })
        })
}

/// A clean EOF after explicit finish reasons for all requested choices is also
/// a valid completion, even when an OpenAI-compatible upstream omits [DONE].
/// No terminal event is synthesized for a transport error or ambiguous EOF.
fn terminal_reason(value: &Value) -> bool {
    matches!(value.as_str(), Some("stop" | "length" | "tool_calls" | "function_call"
        | "content_filter" | "end_turn" | "max_tokens" | "stop_sequence"))
}

#[derive(Default)]
struct CompletionEvidence {
    choices: std::collections::BTreeMap<i64, bool>,
    tool_arguments: std::collections::BTreeMap<(i64, i64), String>,
    tool_bytes: usize,
    saw_text: bool,
    saw_non_text_output: bool,
    saw_finish_reason: bool,
}

impl CompletionEvidence {
    fn observe(&mut self, value: &Value) -> Result<(), GatewayError> {
        if let Some(choices) = value.get("choices").and_then(Value::as_array) {
            for (position, choice) in choices.iter().enumerate() {
                let index = choice.get("index").and_then(Value::as_i64).unwrap_or(position as i64);
                if self.choices.len() >= 4096 && !self.choices.contains_key(&index) {
                    return Err(protocol_error("too many choices"));
                }
                let finished = self.choices.entry(index).or_insert(false);
                let finish = choice.get("finish_reason").filter(|v| !v.is_null());
                self.saw_finish_reason |= finish.is_some();
                // Nonempty delta after a finish event invalidates earlier evidence.
                let mut has_output = false;
                if let Some(delta) = choice.get("delta").and_then(Value::as_object) {
                    for (key, value) in delta {
                        let nonempty = match value {
                            Value::Null => false,
                            Value::String(s) => !s.is_empty(),
                            Value::Array(a) => !a.is_empty(),
                            Value::Object(o) => !o.is_empty(),
                            _ => true,
                        };
                        if key == "role" || !nonempty { continue; }
                        has_output = true;
                        if key == "content" && value.as_str().is_some_and(|s| !s.trim().is_empty()) {
                            self.saw_text = true;
                        } else if key != "content" || !value.is_string() {
                            self.saw_non_text_output = true;
                        }
                    }
                }
                if has_output || finish.is_some() {
                    *finished = finish.is_some_and(terminal_reason);
                }
                if let Some(calls) = choice.pointer("/delta/tool_calls").and_then(Value::as_array) {
                    for (position, call) in calls.iter().enumerate() {
                        let call_index = call.get("index").and_then(Value::as_i64).unwrap_or(position as i64);
                        self.add_tool((index, call_index), call.pointer("/function/arguments").and_then(Value::as_str))?;
                    }
                }
                if let Some(call) = choice.pointer("/delta/function_call").filter(|v| v.is_object()) {
                    self.add_tool((index, i64::MIN), call.get("arguments").and_then(Value::as_str))?;
                }
            }
        }
        Ok(())
    }

    fn add_tool(&mut self, id: (i64, i64), fragment: Option<&str>) -> Result<(), GatewayError> {
        let fragment = fragment.unwrap_or_default();
        self.tool_bytes = self.tool_bytes.saturating_add(fragment.len());
        if self.tool_bytes > MAX_EVENT_BYTES || self.tool_arguments.len() >= 4096 && !self.tool_arguments.contains_key(&id) {
            return Err(protocol_error("tool call accumulation exceeds limit"));
        }
        self.tool_arguments.entry(id).or_default().push_str(fragment);
        Ok(())
    }

    fn valid_explicit_done(&self) -> bool {
        self.tool_arguments.values().all(|args| args.trim().is_empty() || serde_json::from_str::<Value>(args).is_ok())
    }

    fn valid_clean_eof(&self, expected_choices: u32) -> bool {
        expected_choices > 0 && self.choices.len() == expected_choices as usize
            && self.choices.iter().all(|(&index, finished)| {
                index >= 0 && index < i64::from(expected_choices) && *finished
            })
            && self.tool_arguments.values().all(|args| serde_json::from_str::<Value>(args).is_ok_and(|v| v.is_object()))
    }

    fn valid_text_only_eof(&self) -> bool {
        self.choices.len() == 1 && self.saw_text && !self.saw_non_text_output
            && !self.saw_finish_reason && self.tool_arguments.is_empty()
    }
}

/// A configured EOF-only exception does not apply to tool-capable or multi-choice requests.
pub(crate) fn request_end_policy(
    configured: StreamEndPolicy,
    request: &crate::models::ChatCompletionRequest,
) -> StreamEndPolicy {
    if configured == StreamEndPolicy::CleanEofText {
        let tool_request = ["tools", "functions", "tool_choice", "function_call", "response_format"]
            .iter().any(|name| request.extra.get(*name).is_some_and(|v| !v.is_null()));
        let multi_choice = request.n.is_some_and(|n| n != 1);
        if tool_request || multi_choice {
            return StreamEndPolicy::FinishOrDone;
        }
    }
    configured
}

/// Reframe upstream events and normalize verified completion to [DONE].
/// Missing [DONE] alone is not an error when clean EOF and finish evidence agree.
#[cfg(test)]
pub(crate) fn normalize(input: StreamResponse) -> StreamResponse {
    normalize_with_policy(input, StreamEndPolicy::FinishOrDone, 1)
}

pub(crate) fn normalize_with_policy(
    input: StreamResponse, policy: StreamEndPolicy, expected_choices: u32,
) -> StreamResponse {
    normalize_observed(input, policy, expected_choices, None)
}

/// Observe only checked same-frame fields from the existing normalized JSON.
/// Adapters may synthesize prompt fields (e.g. Anthropic input_tokens), so no
/// provider-inclusive, uncached or billable usage is inferred here.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct PromptCacheUsage {
    prompt: Option<u32>,
    cached: Option<u32>,
    source: &'static str,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PromptCacheTerminal {
    ExplicitDone,
    ValidatedCleanEof,
    UnverifiedTextEof,
}

impl PromptCacheTerminal {
    fn label(self) -> &'static str {
        match self {
            Self::ExplicitDone => "explicit_done",
            Self::ValidatedCleanEof => "validated_clean_eof",
            Self::UnverifiedTextEof => "unverified_text_eof",
        }
    }
}

impl PromptCacheUsage {
    fn observe(&mut self, frame: &Value) {
        let Some(usage) = frame.get("usage").and_then(Value::as_object) else { return; };
        // Ignore completion-only cumulative updates, not an explicit invalid prompt.
        let Some(prompt) = usage.get("prompt_tokens") else { return; };
        self.prompt = prompt.as_u64().and_then(|v| u32::try_from(v).ok());
        let details = usage.get("prompt_tokens_details");
        let detail = details.and_then(Value::as_object)
            .and_then(|fields| fields.get("cached_tokens"));
        self.cached = detail.and_then(Value::as_u64).and_then(|v| u32::try_from(v).ok())
            .filter(|cached| self.prompt.is_some_and(|total| *cached <= total));
        self.source = match (self.prompt, self.cached, detail) {
            (Some(_), Some(_), _) => "normalized_same_frame",
            (None, _, _) => "invalid_prompt",
            (Some(_), None, Some(v)) if !v.is_null() => "invalid_cached",
            (Some(_), None, _) if details.is_some_and(|v| !v.is_null() && !v.is_object()) => "invalid_cache_details",
            _ => "cache_unknown",
        };
    }

    /// A lone normalized prompt count is deliberately not emitted as a cache
    /// split. It may be synthesized by an adapter or use a different basis.
    /// Text-only EOF is not an independently verified completion boundary.
    fn terminal_pair(&self, terminal: PromptCacheTerminal) -> Option<(u32, u32)> {
        if terminal == PromptCacheTerminal::UnverifiedTextEof {
            return None;
        }
        self.prompt.zip(self.cached)
    }

    fn terminal_source(&self, terminal: PromptCacheTerminal) -> &'static str {
        if terminal == PromptCacheTerminal::UnverifiedTextEof {
            return "unverified_terminal";
        }
        if self.source.is_empty() { "missing_prompt" } else { self.source }
    }
}

#[cfg(test)]
#[test]
fn prompt_cache_usage_is_normalized_pair_only_never_inferred_noncached() {
    let mut sample = PromptCacheUsage::default();
    let terminal = PromptCacheTerminal::ExplicitDone;
    assert_eq!(sample.terminal_pair(terminal), None);
    assert_eq!(sample.terminal_source(terminal), "missing_prompt");
    sample.observe(&serde_json::json!({"usage":{"prompt_tokens":100,"prompt_tokens_details":{"cached_tokens":80}}}));
    assert_eq!(sample.terminal_pair(terminal), Some((100, 80)));
    assert_eq!(sample.terminal_source(terminal), "normalized_same_frame");
    assert_eq!(sample.terminal_pair(PromptCacheTerminal::ValidatedCleanEof), Some((100, 80)));
    assert_eq!(sample.terminal_pair(PromptCacheTerminal::UnverifiedTextEof), None);
    assert_eq!(sample.terminal_source(PromptCacheTerminal::UnverifiedTextEof), "unverified_terminal");
    sample.observe(&serde_json::json!({"usage":{"completion_tokens":9}}));
    assert_eq!(sample.terminal_pair(terminal), Some((100, 80)));
    sample.observe(&serde_json::json!({"usage":{"prompt_tokens_details":{"cached_tokens":0}}}));
    assert_eq!(sample.terminal_pair(terminal), Some((100, 80)));
    sample.observe(&serde_json::json!({"usage":{"prompt_tokens":120}}));
    assert_eq!(sample.terminal_pair(terminal), None);
    assert_eq!(sample.terminal_source(terminal), "cache_unknown");
    sample.observe(&serde_json::json!({"usage":{"prompt_tokens":0,"prompt_tokens_details":{"cached_tokens":0}}}));
    assert_eq!(sample.terminal_pair(terminal), Some((0, 0)));
    for invalid in [serde_json::json!(101), serde_json::json!(-1), serde_json::json!(null), serde_json::json!("0"), serde_json::json!(4294967296u64)] {
        sample.observe(&serde_json::json!({"usage":{"prompt_tokens":100,"prompt_tokens_details":{"cached_tokens":invalid}}}));
        assert_eq!(sample.terminal_pair(terminal), None);
    }
    sample.observe(&serde_json::json!({"usage":{"prompt_tokens":100,"prompt_tokens_details":"invalid"}}));
    assert_eq!(sample.terminal_pair(terminal), None);
    assert_eq!(sample.terminal_source(terminal), "invalid_cache_details");
    sample.observe(&serde_json::json!({"usage":{"prompt_tokens":4294967296u64,"prompt_tokens_details":{"cached_tokens":0}}}));
    assert_eq!(sample.terminal_pair(terminal), None);
    sample.observe(&serde_json::json!({"usage":{"prompt_tokens":null,"prompt_tokens_details":{"cached_tokens":0}}}));
    assert_eq!(sample.terminal_pair(terminal), None);
    assert_eq!(sample.terminal_source(terminal), "invalid_prompt");
}

fn context_usage_diagnostics_enabled() -> bool {
    crate::models::context_diagnostics_opt_in()
        && tracing::enabled!(target: "harbor.context_usage", tracing::Level::INFO)
}

/// Timing is captured before preamble buffering, never from a transport chunk.
pub(crate) struct StreamTrace {
    request_id: String,
    observation_id: Option<String>,
    attempt_index: i64,
    provider: String,
    model: String,
    key_id: String,
    route: &'static str,
    started: std::time::Instant,
    headers_elapsed: std::time::Duration,
    first_answer: Option<std::sync::Arc<std::sync::OnceLock<std::time::Duration>>>,
}
impl StreamTrace {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(request_id: &str, attempt_index: i64, provider: &str, model: &str,
        key: &str, route: &'static str, started: std::time::Instant,
        headers_elapsed: std::time::Duration) -> Self {
        Self { request_id: request_id.into(), observation_id: context_usage_diagnostics_enabled().then(crate::live_flow::observation_id).flatten(), attempt_index, provider: provider.into(),
            model: model.into(), key_id: crate::keyhub::key_fingerprint(key), route, started, headers_elapsed, first_answer: None }
    }
    pub(crate) fn with_first_answer(mut self, sample: std::sync::Arc<std::sync::OnceLock<std::time::Duration>>) -> Self {
        self.first_answer = Some(sample);
        self
    }
    fn prompt_cache(&self, usage: &PromptCacheUsage, terminal: PromptCacheTerminal) {
        let pair = usage.terminal_pair(terminal);
        let normalized_prompt = pair.map(|(prompt, _)| prompt);
        let normalized_cached = pair.map(|(_, cached)| cached);
        // Only fixed-size canonical IDs and bounded route metadata are added.
        // Never duplicate a caller-controlled request ID or a key fingerprint
        // into this diagnostic. Missing observation IDs cannot be joined.
        let provider = (self.provider.len() <= 256).then_some(self.provider.as_str());
        let model = (self.model.len() <= 256).then_some(self.model.as_str());
        tracing::info!(target: "harbor.context_usage",
            observation_id = ?self.observation_id, attempt_index = self.attempt_index,
            provider = ?provider, model = ?model, route = self.route,
            stage = "stream_prompt_cache_observation",
            normalized_prompt_tokens = ?normalized_prompt,
            normalized_cached_prompt_tokens = ?normalized_cached,
            pair_provenance = "normalized_frame_adapter_contract_unverified",
            cache_source = usage.terminal_source(terminal),
            terminal = terminal.label(), terminal_scope = "upstream_sse_normalizer",
            "Normalized same-frame cache observation, not downstream completion or billing");
    }
    fn event(&self, stage: &'static str, kind: &'static str) {
        let elapsed = self.started.elapsed();
        if stage == "stream_first_answer" {
            if let Some(sample) = &self.first_answer { let _ = sample.set(elapsed); }
        }
        tracing::info!(request_id = %self.request_id, attempt_index = self.attempt_index,
            provider = %self.provider, model = %self.model, key_id = %self.key_id,
            route = self.route, stage, event_kind = kind,
            elapsed_ms = elapsed.as_millis() as u64,
            response_headers_ms = self.headers_elapsed.as_millis() as u64,
            after_headers_ms = elapsed.saturating_sub(self.headers_elapsed).as_millis() as u64,
            "Upstream SSE timing");
    }
}

// Classify real output independently of the existing normalizer admission
// rule. A finish marker, role, usage or an empty tool-call placeholder is not output.
fn output_kind(value: &Value) -> Option<&'static str> {
    fn nonempty(v: &Value) -> bool {
        match v {
            Value::String(s) => !s.is_empty(),
            Value::Array(a) => a.iter().any(nonempty),
            Value::Object(o) => o.values().any(nonempty),
            _ => false,
        }
    }
    let choices = value.get("choices")?.as_array()?;
    for choice in choices {
        let Some(delta) = choice.get("delta") else { continue; };
        if delta.get("content").is_some_and(nonempty) { return Some("content"); }
        if delta.get("tool_calls").and_then(Value::as_array).is_some_and(|calls|
            calls.iter().any(|call| call.get("function").is_some_and(nonempty)
                || call.get("custom").is_some_and(nonempty)))
            || delta.get("function_call").is_some_and(nonempty) { return Some("tool_call"); }
        if ["reasoning_content", "reasoning"].iter().any(|name| delta.get(*name).is_some_and(nonempty)) {
            return Some("reasoning");
        }
        if delta.get("audio").is_some_and(nonempty) { return Some("audio"); }
        if delta.get("refusal").is_some_and(nonempty) { return Some("refusal"); }
    }
    None
}

pub(crate) fn normalize_observed(
    mut input: StreamResponse, policy: StreamEndPolicy, expected_choices: u32,
    trace: Option<StreamTrace>,
) -> StreamResponse {
    Box::pin(async_stream::stream! {
        let mut first_event_seen = false;
        let mut first_output_seen = false;
        let mut first_answer_seen = false;
        let mut prompt_cache = PromptCacheUsage::default();
        let cache_diagnostic = trace.is_some() && context_usage_diagnostics_enabled();
        if let Some(trace) = &trace { trace.event("stream_headers", "accepted"); }
        let mut decoder = Decoder::default();
        let mut preamble = Vec::<Bytes>::new();
        let mut preamble_bytes = 0usize;
        let mut committed = false;
        let mut evidence = CompletionEvidence::default();
        let mut reached_eof = false;
        let mut had_unterminated_event = false;
        loop {
            if reached_eof { break; }
            let chunk = match input.next().await {
                Some(Ok(chunk)) => chunk,
                Some(Err(error)) => { yield Err(error); return; }
                None => {
                    reached_eof = true;
                    had_unterminated_event = !decoder.line.is_empty() || decoder.has_data || !decoder.event.is_empty();
                    if !had_unterminated_event { break; }
                    // Some compatible implementations omit the final blank line.
                    // Flush only a recognized SSE field at a clean HTTP EOF; JSON
                    // and terminal evidence are still validated below.
                    if !decoder.line.is_empty() && !decoder.partial_line_is_sse_field() {
                        yield Err(protocol_error("incomplete final SSE line"));
                        return;
                    }
                    Bytes::from_static(b"\n\n")
                }
            };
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
                    if !evidence.valid_explicit_done() {
                        yield Err(protocol_error("incomplete tool call arguments"));
                        return;
                    }
                    if cache_diagnostic && let Some(trace) = &trace {
                        trace.prompt_cache(&prompt_cache, PromptCacheTerminal::ExplicitDone);
                    }
                    yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
                    return;
                }
                let value: Value = match serde_json::from_str(payload) {
                    Ok(value) => value,
                    Err(_) => { yield Err(protocol_error("malformed JSON event")); return; }
                };
                if has_upstream_error_payload(&value) {
                    yield Err(protocol_error("upstream error payload"));
                    return;
                }
                if !value.get("choices").is_some_and(Value::is_array) && value.get("usage").is_none() {
                    yield Err(protocol_error("missing choices or usage"));
                    return;
                }
                if let Err(error) = evidence.observe(&value) { yield Err(error); return; }
                if let Some(trace) = &trace {
                    if cache_diagnostic { prompt_cache.observe(&value); }
                    if !first_event_seen {
                        first_event_seen = true;
                        trace.event("stream_first_event", output_kind(&value).unwrap_or("metadata"));
                    }
                    if !first_output_seen || !first_answer_seen {
                        if let Some(kind) = output_kind(&value) {
                            if !first_output_seen {
                                first_output_seen = true;
                                trace.event("stream_first_output", kind);
                            }
                            if kind != "reasoning" && !first_answer_seen {
                                first_answer_seen = true;
                                trace.event("stream_first_answer", kind);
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
        let clean_boundary = committed && decoder.line.is_empty() && !decoder.has_data && decoder.event.is_empty();
        if clean_boundary && policy != StreamEndPolicy::StrictDone && evidence.valid_clean_eof(expected_choices) {
            tracing::debug!("Upstream omitted [DONE]; normalized clean EOF after finish_reason");
            if cache_diagnostic && let Some(trace) = &trace {
                trace.prompt_cache(&prompt_cache, PromptCacheTerminal::ValidatedCleanEof);
            }
            yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
        } else if clean_boundary && !had_unterminated_event && policy == StreamEndPolicy::CleanEofText && expected_choices == 1 && evidence.valid_text_only_eof() {
            tracing::warn!("Accepted EOF-only text completion under explicit provider policy; completeness is not independently verified");
            if cache_diagnostic && let Some(trace) = &trace {
                trace.prompt_cache(&prompt_cache, PromptCacheTerminal::UnverifiedTextEof);
            }
            yield Ok(Bytes::from_static(b"data: [DONE]\n\n"));
        } else {
            yield Err(protocol_error("EOF without completion evidence"));
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn first_output_excludes_metadata_and_empty_tool_placeholders() {
        for value in [
            serde_json::json!({"choices":[{"delta":{"role":"assistant"}}]}),
            serde_json::json!({"choices":[{"delta":{},"finish_reason":"stop"}]}),
            serde_json::json!({"choices":[],"usage":{"prompt_tokens":3}}),
            serde_json::json!({"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":""}}]}}]}),
        ] { assert_eq!(output_kind(&value), None); }
        for (delta, kind) in [
            (serde_json::json!({"reasoning_content":"think"}), "reasoning"),
            (serde_json::json!({"content":"answer"}), "content"),
            (serde_json::json!({"tool_calls":[{"function":{"name":"test"}}]}), "tool_call"),
        ] {
            assert_eq!(output_kind(&serde_json::json!({"choices":[{"delta":delta}]})), Some(kind));
        }
    }


    #[test]
    fn empty_tool_placeholders_are_not_meaningful_events() {
        for delta in [
            serde_json::json!({"tool_calls":[{"index":0}]}),
            serde_json::json!({"tool_calls":[{"index":0,"function":{"arguments":""}}]}),
            serde_json::json!({"tool_calls":[{"index":0,"function":{"name":null,"arguments":""}},{"index":1}]}),
            serde_json::json!({"function_call":{"name":"","arguments":""}}),
            serde_json::json!({"function_call":{"arguments":null}}),
        ] {
            let event = serde_json::json!({"choices":[{"delta":delta,"finish_reason":null}]});
            assert!(!meaningful(&event), "{event}");
        }
    }

    #[test]
    fn real_or_unrecognized_tool_fragments_keep_the_commit_boundary() {
        for delta in [
            serde_json::json!({"tool_calls":[{"index":0,"id":"call_1","function":{"arguments":""}}]}),
            serde_json::json!({"tool_calls":[{"index":0,"type":"function"}]}),
            serde_json::json!({"tool_calls":[{"index":0,"function":{"name":"lookup","arguments":""}}]}),
            serde_json::json!({"tool_calls":[{"index":0,"function":{"arguments":"{"}}]}),
            serde_json::json!({"tool_calls":[{"index":0,"custom":{"input":"x"}}]}),
            serde_json::json!({"tool_calls":[{"index":0},{"index":1,"function":{"arguments":"{}"}}]}),
            serde_json::json!({"tool_calls":[{"index":0,"extension":null}]}),
            serde_json::json!({"tool_calls":[{"index":0,"function":{"vendor_field":""}}]}),
            serde_json::json!({"function_call":{"name":"lookup","arguments":""}}),
            serde_json::json!({"function_call":{"arguments":"{"}}),
            serde_json::json!({"function_call":{"vendor_field":null}}),
            serde_json::json!({"content":"hello"}),
            serde_json::json!({"refusal":"no"}),
            serde_json::json!({"reasoning_content":"think"}),
            serde_json::json!({"audio":{"id":"audio_1"}}),
            serde_json::json!({"provider_extension":{"x":null}}),
        ] {
            let event = serde_json::json!({"choices":[{"delta":delta,"finish_reason":null}]});
            assert!(meaningful(&event), "{event}");
        }
        assert!(meaningful(&serde_json::json!({"choices":[{"delta":{},"finish_reason":"content_filter"}]})));
    }


    #[test]
    fn recognizes_explicit_nested_sse_errors_without_inventing_http_status() {
        for value in [
            serde_json::json!({"error":{"code":429,"message":"temporary"}}),
            serde_json::json!({"error":false}), // existing top-level semantics
            serde_json::json!({"choices":[{"error":{"code":429,"message":"temporary"}}]}),
            serde_json::json!({"choices":[{"error":"upstream failed"}]}),
            serde_json::json!({"choices":[{"finish_reason":"error"}]}),
            serde_json::json!({"choices":[{"delta":{"content":"hi"}},{"error":{"message":"failed"}}]}),
        ] {
            assert!(has_upstream_error_payload(&value), "{value}");
        }
    }

    #[test]
    fn nested_error_placeholders_and_unrecognized_extensions_keep_prior_behavior() {
        for value in [
            serde_json::json!({"error":null,"choices":[{"error":null,"finish_reason":"stop"}]}),
            serde_json::json!({"choices":[{"error":false,"finish_reason":"content_filter"}]}),
            serde_json::json!({"choices":[{"error":{},"finish_reason":"length"}]}),
            serde_json::json!({"choices":[{"error":"","finish_reason":"tool_calls"}]}),
            serde_json::json!({"choices":[{"error":" ","finish_reason":"function_call"}]}),
            serde_json::json!({"choices":[{"error":[],"finish_reason":"vendor_extension"}]}),
            serde_json::json!({"choices":[{"vendor_error":{"code":429},"finish_reason":"Error"}]}),
            serde_json::json!({"choices":[{"delta":{"content":"error","error":{"message":"extension"}}}]}),
        ] {
            assert!(!has_upstream_error_payload(&value), "{value}");
        }
    }

    fn source(parts: Vec<Bytes>) -> StreamResponse {
        Box::pin(futures::stream::iter(parts.into_iter().map(Ok)))
    }
    #[tokio::test]
    async fn nested_error_or_error_finish_before_output_never_commits() {
        let role = "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n";
        for error_frame in [
            "data: {\"choices\":[{\"delta\":{\"content\":\"unusable\"},\"error\":{\"code\":429,\"message\":\"temporary\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"error\"}]}\n\n",
        ] {
            let input = source(vec![Bytes::from(format!("{role}{error_frame}data: [DONE]\n\n"))]);
            let output: Vec<_> = normalize(input).collect().await;
            assert_eq!(output.len(), 1, "{error_frame}");
            let error = output[0].as_ref().unwrap_err();
            assert!(matches!(error, GatewayError::UpstreamError(_)));
            assert_eq!(error.retry_after_seconds(), None);
        }
    }

    #[tokio::test]
    async fn nested_error_or_error_finish_after_output_is_failure_without_done() {
        let first = "data: {\"choices\":[{\"delta\":{\"content\":\"earlier\"}}]}\n\n";
        for error_frame in [
            "data: {\"choices\":[{\"delta\":{},\"error\":{\"code\":429,\"message\":\"temporary\"},\"finish_reason\":\"error\"}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"error\"}]}\n\n",
        ] {
            let input = source(vec![Bytes::from(format!("{first}{error_frame}data: [DONE]\n\n"))]);
            let output: Vec<_> = normalize(input).collect().await;
            assert_eq!(output.len(), 2, "{error_frame}");
            assert!(std::str::from_utf8(output[0].as_ref().unwrap()).unwrap().contains("earlier"));
            assert!(output[1].is_err());
        }
    }

    #[tokio::test]
    async fn nonerror_finish_and_nested_error_placeholders_remain_compatible() {
        let first = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"error\":null}]}\n\n";
        for finish in ["stop", "content_filter", "vendor_extension", "Error"] {
            let final_frame = serde_json::json!({"choices":[{"delta":{},"error":false,
                "vendor_error":{"code":429},"finish_reason":finish}]});
            let input = source(vec![Bytes::from(format!("{first}data: {final_frame}\n\ndata: [DONE]\n\n"))]);
            let output: Vec<_> = normalize(input).collect().await;
            assert_eq!(output.len(), 3, "{finish}");
            assert!(output.iter().all(Result::is_ok));
            assert_eq!(output.last().unwrap().as_ref().unwrap().as_ref(), b"data: [DONE]\n\n");
        }
    }

    #[tokio::test]
    async fn empty_tool_placeholder_then_error_or_eof_is_not_committed() {
        let role = "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n";
        for placeholder in [
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"function_call\":{\"name\":\"\",\"arguments\":\"\"}}}]}\n\n",
        ] {
            for suffix in ["", "data: {\"error\":{\"message\":\"bad\"}}\n\n", "data: [DONE]\n\n"] {
                let input = source(vec![Bytes::from(format!("{role}{placeholder}{suffix}"))]);
                let output: Vec<_> = normalize(input).collect().await;
                assert_eq!(output.len(), 1, "{placeholder}{suffix}");
                assert!(output[0].is_err(), "{placeholder}{suffix}");
            }
        }
    }

    #[tokio::test]
    async fn valid_split_tool_metadata_and_arguments_are_preserved() {
        let events = [
            serde_json::json!({"choices":[{"delta":{"role":"assistant"}}]}),
            serde_json::json!({"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":""}}]}}]}),
            serde_json::json!({"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"arguments":""}}]}}]}),
            serde_json::json!({"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"lookup","arguments":"{\"x\":"}}]}}]}),
            serde_json::json!({"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]}}]}),
            serde_json::json!({"choices":[{"delta":{},"finish_reason":"tool_calls"}]}),
        ];
        let mut input = events.iter().map(|event| Bytes::from(format!("data: {event}\n\n"))).collect::<Vec<_>>();
        input.push(Bytes::from_static(b"data: [DONE]\n\n"));
        let output: Vec<_> = normalize(source(input)).collect().await;
        assert_eq!(output.len(), events.len() + 1);
        for (event, frame) in events.iter().zip(&output) {
            let text = std::str::from_utf8(frame.as_ref().unwrap()).unwrap();
            let decoded: Value = serde_json::from_str(text.strip_prefix("data: ").unwrap().trim()).unwrap();
            assert_eq!(&decoded, event);
        }
        assert_eq!(output.last().unwrap().as_ref().unwrap().as_ref(), b"data: [DONE]\n\n");
    }

    #[tokio::test]
    async fn actual_tool_fragment_then_error_still_commits_without_replay() {
        let input = Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"function\":{\"name\":\"lookup\",\"arguments\":\"{\"}}]}}]}\n\ndata: {\"error\":{\"message\":\"bad\"}}\n\n");
        let output: Vec<_> = normalize(source(vec![input])).collect().await;
        assert_eq!(output.len(), 2);
        assert!(output[0].is_ok());
        assert!(output[1].is_err());
    }

    #[tokio::test]
    async fn clean_eof_requires_every_requested_choice_index() {
        let first = "data: {\"choices\":[{\"index\":0,\"finish_reason\":\"stop\"}]}\n\n";
        for (index, expected) in [(None, false), (Some(1), true), (Some(2), false)] {
            let tail = index.map_or_else(String::new, |index| {
                format!("data: {{\"choices\":[{{\"index\":{index},\"finish_reason\":\"length\"}}]}}\n\n")
            });
            let input = source(vec![Bytes::from(format!("{first}{tail}"))]);
            let result = normalize_with_policy(input, StreamEndPolicy::FinishOrDone, 2)
                .collect::<Vec<_>>().await;
            assert_eq!(result.last().unwrap().is_ok(), expected);
        }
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
    async fn leading_bom_fragmented_utf8_preserves_first_content_and_one_done() {
        let value = serde_json::json!({"choices":[{"index":0,"delta":{"content":"中\u{feff}文"}}]});
        let data = format!("\u{feff}data: {value}\r\n\r\ndata: [DONE]\r\n\r\n");
        for split in [false, true] {
            let parts = if split {
                data.as_bytes().iter().map(|byte| Bytes::copy_from_slice(&[*byte])).collect()
            } else {
                vec![Bytes::copy_from_slice(data.as_bytes())]
            };
            let output: Vec<_> = normalize(source(parts)).collect().await;
            assert_eq!(output.len(), 2);
            let frame = std::str::from_utf8(output[0].as_ref().unwrap()).unwrap();
            let decoded: Value = serde_json::from_str(frame.strip_prefix("data: ").unwrap().trim()).unwrap();
            assert_eq!(decoded, value);
            assert_eq!(output[1].as_ref().unwrap().as_ref(), b"data: [DONE]\n\n");
        }
    }

    #[tokio::test]
    async fn leading_bom_cannot_hide_an_explicit_error_event() {
        // Even a success-shaped JSON payload must fail when its SSE event
        // explicitly declares an upstream error.
        let data = concat!(
            "\u{feff}event: error\r\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"unusable\"}}]}\r\n\r\n",
            "data: [DONE]\r\n\r\n",
        );
        let parts = data.as_bytes().iter().map(|byte| Bytes::copy_from_slice(&[*byte])).collect();
        let output: Vec<_> = normalize(source(parts)).collect().await;
        assert_eq!(output.len(), 1);
        assert!(output[0].as_ref().unwrap_err().to_string().contains("upstream error event"));
    }

    #[tokio::test]
    async fn leading_bom_final_line_obeys_clean_eof_and_strict_policy() {
        let final_field = "\u{feff}data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}";
        let complete: Vec<_> = normalize(source(vec![Bytes::copy_from_slice(final_field.as_bytes())])).collect().await;
        assert_eq!(complete.len(), 2);
        assert!(complete[0].is_ok());
        assert_eq!(complete[1].as_ref().unwrap().as_ref(), b"data: [DONE]\n\n");
        let strict: Vec<_> = normalize_with_policy(
            source(vec![Bytes::copy_from_slice(final_field.as_bytes())]), StreamEndPolicy::StrictDone, 1,
        ).collect().await;
        assert_eq!(strict.len(), 2);
        assert!(strict[0].is_ok());
        assert!(strict[1].is_err());
        // The same flush path must still recognize an actual final error
        // event without a terminating blank line, rather than treating EOF as done.
        let error_field = "\u{feff}event: error";
        let error: Vec<_> = normalize(source(vec![Bytes::copy_from_slice(error_field.as_bytes())])).collect().await;
        assert_eq!(error.len(), 1);
        assert!(error[0].as_ref().unwrap_err().to_string().contains("upstream error event"));
    }

    #[tokio::test]
    async fn only_one_bom_at_stream_start_is_ignored() {
        for prefix in ["\u{feff}\u{feff}", ": heartbeat\n\n\u{feff}"] {
            // The BOM remaining at a noninitial position is part of the
            // field name, not an extra invisible prefix to remove.
            let data = format!("{prefix}data: {{\"choices\":[{{\"delta\":{{\"content\":\"not emitted\"}}}}]}}\n\ndata: [DONE]\n\n");
            let output: Vec<_> = normalize(source(vec![Bytes::from(data)])).collect().await;
            assert_eq!(output.len(), 1, "{prefix:?}");
            assert!(output[0].is_err());
        }
    }

    #[tokio::test]
    async fn leading_bom_does_not_mask_interrupt_or_truncated_tail() {
        let first = "\u{feff}data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n";
        let transport: StreamResponse = Box::pin(futures::stream::iter(vec![
            Ok(Bytes::copy_from_slice(first.as_bytes())),
            Err(GatewayError::Timeout("fixture transport failure".into())),
        ]));
        let interrupted: Vec<_> = normalize(transport).collect().await;
        assert_eq!(interrupted.len(), 2);
        assert!(interrupted[0].is_ok());
        assert!(interrupted[1].is_err());
        for suffix in [
            "data: {",
            "event: error\ndata: {\"choices\":[{\"delta\":{\"content\":\"unusable\"}}]}\n\ndata: [DONE]\n\n",
        ] {
            let result: Vec<_> = normalize(source(vec![Bytes::from(format!("{first}{suffix}"))])).collect().await;
            assert_eq!(result.len(), 2);
            assert!(result[0].is_ok());
            assert!(result[1].is_err());
        }
        let incomplete: Vec<_> = normalize(source(vec![Bytes::from_static(b"\xef\xbb\xbfdata: {")])).collect().await;
        assert_eq!(incomplete.len(), 1);
        assert!(incomplete[0].is_err());
    }

    #[tokio::test]
    async fn clean_eof_keeps_parallel_function_fragments_separate_across_choices() {
        use serde_json::json;
        let first = json!({"choices":[
            {"index":0,"delta":{"tool_calls":[
                {"index":0,"id":"a","type":"function","function":{"name":"lookup","arguments":"{\"x\":"}},
                {"index":1,"id":"b","type":"function","function":{"name":"lookup","arguments":"{\"y\":"}}
            ]}},
            {"index":1,"delta":{"tool_calls":[
                {"index":0,"id":"c","type":"function","function":{"name":"lookup","arguments":"{\"z\":"}}
            ]}}
        ]});
        for (last, valid) in [("3}",true),("3",false)] {
            let tail = json!({"choices":[
                {"index":0,"delta":{"tool_calls":[
                    {"index":0,"function":{"arguments":"1}"}},
                    {"index":1,"function":{"arguments":"2}"}}
                ]},"finish_reason":"tool_calls"},
                {"index":1,"delta":{"tool_calls":[
                    {"index":0,"function":{"arguments":last}}
                ]},"finish_reason":"tool_calls"}
            ]});
            let data = format!("data: {first}\n\ndata: {tail}\n\n");
            let parts = data.as_bytes().iter().map(|byte| Bytes::copy_from_slice(&[*byte])).collect();
            let output: Vec<_> = normalize_with_policy(source(parts), StreamEndPolicy::FinishOrDone, 2).collect().await;
            assert_eq!(output.len(), 3);
            for (frame, expected) in output.iter().zip([&first,&tail]) {
                let text = std::str::from_utf8(frame.as_ref().unwrap()).unwrap();
                assert_eq!(&serde_json::from_str::<Value>(text.strip_prefix("data: ").unwrap().trim()).unwrap(),expected);
            }
            if valid {
                assert_eq!(output[2].as_ref().unwrap().as_ref(),b"data: [DONE]\n\n");
            } else {
                assert!(output[2].is_err());
            }
        }
    }

    #[tokio::test]
    async fn role_then_error_is_not_committed() {
        let data = Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\ndata: {\"error\":{\"message\":\"bad\"}}\n\n");
        let output: Vec<_> = normalize(source(vec![data])).collect().await;
        assert_eq!(output.len(), 1);
        assert!(output[0].is_err());
    }
    #[tokio::test]
    async fn eof_without_completion_evidence_is_failure() {
        let data = Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n");
        let output: Vec<_> = normalize(source(vec![data])).collect().await;
        assert_eq!(output.len(), 2);
        assert!(output[0].is_ok());
        assert!(output[1].is_err());
    }
    #[tokio::test]
    async fn clean_eof_after_finish_reason_is_normalized() {
        let data = Bytes::from_static(b"data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hi\"},\"finish_reason\":null}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[],\"usage\":{\"prompt_tokens\":4,\"completion_tokens\":1}}\n\n");
        let output: Vec<_> = normalize(source(vec![data])).collect().await;
        assert_eq!(output.len(), 4);
        assert!(output.iter().all(Result::is_ok));
        assert_eq!(output.last().unwrap().as_ref().unwrap().as_ref(), b"data: [DONE]\n\n");
    }

    #[tokio::test]
    async fn unfinished_choice_or_partial_frame_is_not_success() {
        for input in [
            "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"a\"},\"finish_reason\":\"stop\"},{\"index\":1,\"delta\":{\"content\":\"b\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"a\"},\"finish_reason\":\"stop\"}]}\n\ndata: {",
            "data: {\"choices\":[{\"delta\":{\"content\":\"a\"},\"finish_reason\":\"stop\"}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"b\"}}]}\n\n",
        ] {
            let output: Vec<_> = normalize(source(vec![Bytes::copy_from_slice(input.as_bytes())])).collect().await;
            assert!(output.last().unwrap().is_err());
        }
    }

    #[tokio::test]
    async fn transport_error_after_finish_reason_is_not_success() {
        let input: StreamResponse = Box::pin(futures::stream::iter(vec![
            Ok(Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n")),
            Err(GatewayError::Timeout("test transport failure".into())),
        ]));
        let output: Vec<_> = normalize(input).collect().await;
        assert!(output.last().unwrap().is_err());
    }

    #[tokio::test]
    async fn inferred_tool_completion_requires_complete_arguments() {
        for (args, valid) in [("{}", true), ("{", false), ("", false)] {
            let value = serde_json::json!({"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"test","arguments":args}}]},"finish_reason":"tool_calls"}]});
            let data = Bytes::from(format!("data: {value}\n\n"));
            let output: Vec<_> = normalize(source(vec![data])).collect().await;
            assert_eq!(output.last().unwrap().is_ok(), valid);
        }
    }

    #[tokio::test]
    async fn eof_only_is_explicit_opt_in_and_text_only() {
        let text = "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n";
        let normal: Vec<_> = normalize(source(vec![Bytes::copy_from_slice(text.as_bytes())])).collect().await;
        assert!(normal.last().unwrap().is_err());
        let compatible: Vec<_> = normalize_with_policy(
            source(vec![Bytes::copy_from_slice(text.as_bytes())]), StreamEndPolicy::CleanEofText, 1,
        ).collect().await;
        assert_eq!(compatible.last().unwrap().as_ref().unwrap().as_ref(), b"data: [DONE]\n\n");
        for input in [
            "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"thinking\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"hi\",\"tool_calls\":[{\"function\":{\"arguments\":\"{}\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\ndata: {",
        ] {
            let output: Vec<_> = normalize_with_policy(
                source(vec![Bytes::copy_from_slice(input.as_bytes())]), StreamEndPolicy::CleanEofText, 1,
            ).collect().await;
            assert!(output.last().unwrap().is_err());
        }
    }

    #[tokio::test]
    async fn final_terminal_frame_without_blank_line_is_accepted() {
        for suffix in [
            "data: [DONE]",
            "data: [DONE]\n",
            "data: [DONE]\r",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}",
        ] {
            let input = format!("data: {{\"choices\":[{{\"delta\":{{\"content\":\"ok\"}}}}]}}\n\n{suffix}");
            let output: Vec<_> = normalize(source(vec![Bytes::from(input)])).collect().await;
            assert!(output.iter().all(Result::is_ok), "{suffix}");
            assert_eq!(output.last().unwrap().as_ref().unwrap().as_ref(), b"data: [DONE]\n\n");
        }
    }

    #[tokio::test]
    async fn truncated_final_frame_and_ambiguous_eof_are_not_key_failures() {
        let input = Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: {");
        let output: Vec<_> = normalize_with_policy(source(vec![input]), StreamEndPolicy::CleanEofText, 1).collect().await;
        let err = output.last().unwrap().as_ref().unwrap_err();
        assert!(!crate::error_classifier::classify_error(
            err.http_status(), &reqwest::header::HeaderMap::new(), &err.to_string(),
        ).penalizes_key());
        let input = Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}");
        let output: Vec<_> = normalize_with_policy(source(vec![input]), StreamEndPolicy::CleanEofText, 1).collect().await;
        assert!(output.last().unwrap().is_err());
    }

    #[tokio::test]
    async fn strict_mode_requires_done_even_after_finish_reason() {
        let data = Bytes::from_static(b"data: {\"choices\":[{\"delta\":{\"content\":\"hi\"},\"finish_reason\":\"stop\"}]}\n\n");
        let output: Vec<_> = normalize_with_policy(source(vec![data]), StreamEndPolicy::StrictDone, 1).collect().await;
        assert!(output.last().unwrap().is_err());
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
