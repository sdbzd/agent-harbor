/// Data models for the free-agent-gateway.
///
/// Includes: OpenAI-compatible request/response types, health state, key state, etc.
use serde::{Deserialize, Serialize};

use crate::config::KeyTier;

// ─── OpenAI-compatible Chat Completion Request ───────────────────────

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ChatCompletionRequest {
    pub model: String,
    pub messages: Vec<ChatMessage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub top_p: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub n: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stop: Option<StopToken>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_tokens: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub presence_penalty: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub frequency_penalty: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    /// Internal field set by the gateway for request tracking. Never sent upstream.
    #[serde(default, skip)]
    pub request_id: Option<String>,
    /// Internal field set by the gateway to track agent context.
    #[serde(skip)]
    pub agent_name: Option<String>,
    /// All other OpenAI-compatible fields (tools, tool_choice, response_format, seed, logprobs, etc.) are captured here and forwarded verbatim to the upstream provider. This keeps the gateway a faithful pass-through: agent frameworks rely on these fields, and dropping them would silently break function calling and structured output.
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(untagged)]
pub enum StopToken {
    Single(String),
    Multiple(Vec<String>),
}

#[derive(Debug, Clone, Serialize)]
pub struct ChatMessage {
    pub role: String,
    pub content: serde_json::Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_calls: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tool_call_id: Option<String>,
    /// Forward any other message fields verbatim (e.g. refusal, annotations, audio).
    #[serde(flatten)]
    pub extra: serde_json::Map<String, serde_json::Value>,
}

// Preserve the distinction between omitted content and explicit JSON null.
// Some OpenAI-compatible clients omit content on assistant tool-call turns.
#[derive(Deserialize)]
struct ChatMessageWire {
    role: String,
    #[serde(default, deserialize_with = "deserialize_present_content")]
    content: Option<serde_json::Value>,
    name: Option<String>,
    tool_calls: Option<serde_json::Value>,
    tool_call_id: Option<String>,
    #[serde(flatten)]
    extra: serde_json::Map<String, serde_json::Value>,
}

fn deserialize_present_content<'de, D>(
    deserializer: D,
) -> Result<Option<serde_json::Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    serde_json::Value::deserialize(deserializer).map(Some)
}

fn nonempty_call_string(value: Option<&serde_json::Value>) -> Option<&str> {
    value.and_then(serde_json::Value::as_str).filter(|s| !s.trim().is_empty())
}

fn valid_history_function_call(call: &serde_json::Value) -> bool {
    nonempty_call_string(call.get("name")).is_some()
        // Standard wire uses a string; preserve compatible object arguments
        // without rewriting them. Historical invalid JSON strings may be
        // precisely what the client sent back to explain a failed tool call.
        && call.get("arguments").is_some_and(|v| v.is_string() || v.is_object())
}

fn valid_history_custom_call(call: &serde_json::Value) -> bool {
    nonempty_call_string(call.get("name")).is_some()
        && call.get("input").is_some_and(serde_json::Value::is_string)
}

fn valid_omitted_tool_call_list(value: &serde_json::Value) -> bool {
    let Some(calls) = value.as_array() else { return false; };
    let mut ids = std::collections::HashSet::new();
    !calls.is_empty() && calls.iter().all(|call| {
        let Some(id) = nonempty_call_string(call.get("id")) else { return false; };
        if !ids.insert(id) { return false; }
        let function = call.get("function").filter(|v| !v.is_null());
        let custom = call.get("custom").filter(|v| !v.is_null());
        match call.get("type") {
            Some(kind) if kind.as_str() == Some("function") =>
                function.is_some_and(valid_history_function_call),
            Some(kind) if kind.as_str() == Some("custom") =>
                custom.is_some_and(valid_history_custom_call),
            // A few compatible clients omit the discriminator. Accept only an
            // unambiguous, structurally valid recognized payload in that case.
            None => match (function, custom) {
                (Some(function), None) => valid_history_function_call(function),
                (None, Some(custom)) => valid_history_custom_call(custom),
                _ => false,
            },
            _ => false,
        }
    })
}

fn omitted_assistant_has_valid_calls(
    tool_calls: Option<&serde_json::Value>,
    function_call: Option<&serde_json::Value>,
) -> bool {
    let calls = tool_calls.filter(|v| !v.is_null());
    let legacy = function_call.filter(|v| !v.is_null());
    (calls.is_some() || legacy.is_some())
        && calls.is_none_or(valid_omitted_tool_call_list)
        && legacy.is_none_or(valid_history_function_call)
}

impl<'de> Deserialize<'de> for ChatMessage {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let ChatMessageWire { role, content, name, tool_calls, tool_call_id, extra } =
            ChatMessageWire::deserialize(deserializer)?;
        let content = match content {
            Some(value) => value,
            // OpenAI also permits the deprecated function_call field in
            // place of content. Preserve it in extra as before.
            None if role == "assistant" &&
                omitted_assistant_has_valid_calls(tool_calls.as_ref(), extra.get("function_call")) =>
                serde_json::Value::Null,
            None => return Err(serde::de::Error::missing_field("content")),
        };
        Ok(Self { role, content, name, tool_calls, tool_call_id, extra })
    }
}

// ─── Vision / Content Parts ────────────────────────────────────────

/// A single content part in a message (text or image_url).
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "type")]
pub enum ContentPart {
    #[serde(rename = "text")]
    Text { text: String },
    #[serde(rename = "image_url")]
    ImageUrl { image_url: ImageUrl },
}

/// Image URL details for vision requests.
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ImageUrl {
    pub url: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Check if a chat message contains image content (vision input).
pub fn message_has_vision(msg: &ChatMessage) -> bool {
    match &msg.content {
        serde_json::Value::Array(parts) => parts.iter().any(|part| {
            part.get("type")
                .and_then(|t| t.as_str())
                .map(|t| t == "image_url")
                .unwrap_or(false)
        }),
        _ => false,
    }
}

/// Check if any message in a request contains image content.
pub fn request_has_vision(messages: &[ChatMessage]) -> bool {
    messages.iter().any(message_has_vision)
}

/// Bounded, content-free context diagnostic. Byte counts describe only plain
/// UTF-8 message strings; arrays, objects, tools and metadata are not tokenized.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub(crate) struct ContextShape {
    pub message_count: usize,
    pub plain_utf8_bytes: usize,
    pub system_developer_bytes: usize,
    pub user_bytes: usize,
    pub assistant_bytes: usize,
    pub tool_bytes: usize,
    pub other_role_bytes: usize,
    pub non_string_content: usize,
    pub tool_call_messages: usize,
    pub declared_tools: Option<usize>,
}

pub(crate) fn context_shape(request: &ChatCompletionRequest) -> ContextShape {
    let mut shape = ContextShape {
        message_count: request.messages.len(),
        declared_tools: request.extra.get("tools").and_then(serde_json::Value::as_array).map(Vec::len),
        ..Default::default()
    };
    for message in &request.messages {
        if message.tool_calls.is_some() {
            shape.tool_call_messages += 1;
        }
        let Some(text) = message.content.as_str() else {
            shape.non_string_content += 1;
            continue;
        };
        let bytes = text.len();
        shape.plain_utf8_bytes = shape.plain_utf8_bytes.saturating_add(bytes);
        let bucket = match message.role.as_str() {
            "system" | "developer" => &mut shape.system_developer_bytes,
            "user" => &mut shape.user_bytes,
            "assistant" => &mut shape.assistant_bytes,
            "tool" => &mut shape.tool_bytes,
            _ => &mut shape.other_role_bytes,
        };
        *bucket = (*bucket).saturating_add(bytes);
    }
    shape
}

impl ContextShape {
    pub(crate) fn should_log(&self) -> bool {
        self.plain_utf8_bytes >= 64 * 1024 || self.message_count >= 128
    }
}

fn context_diagnostics_enabled_value(value: Option<&str>) -> bool {
    value.is_some_and(|value| ["1", "true", "on", "yes"].iter()
        .any(|enabled| value.trim().eq_ignore_ascii_case(enabled)))
}

/// Explicit process-start opt-in; default off to protect the request hot path.
/// Independently honor the tracing target filter after the opt-in.
pub(crate) fn context_diagnostics_opt_in() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| context_diagnostics_enabled_value(
        std::env::var("HARBOR_CONTEXT_DIAGNOSTICS").ok().as_deref()))
}

pub(crate) fn context_shape_diagnostics_enabled() -> bool {
    context_diagnostics_opt_in() && tracing::enabled!(target: "harbor.context_shape", tracing::Level::INFO)
}

#[cfg(test)]
#[test]
fn context_diagnostics_require_explicit_opt_in() {
    assert!(!context_diagnostics_enabled_value(None));
    for value in ["", "0", "false", "off", "no", "maybe"] {
        assert!(!context_diagnostics_enabled_value(Some(value)));
    }
    for value in ["1", " true ", "ON", "Yes"] {
        assert!(context_diagnostics_enabled_value(Some(value)));
    }
}

pub(crate) fn log_context_shape(before: &ContextShape, after: &ContextShape, rtk_enabled: bool) {
    // Keep routine small requests out of the diagnostic feed.
    if !before.should_log() {
        return;
    }
    tracing::info!(target: "harbor.context_shape",
        observation_id = ?crate::live_flow::observation_id(),
        stage = "request_context_shape",
        shape_scope = "normalized_chat_request_before_after_rtk",
        rtk_enabled,
        before = %serde_json::json!(before),
        after = %serde_json::json!(after),
        "Plain UTF-8 message shape, excludes structured content and tool schemas"
    );
}

#[cfg(test)]
#[test]
fn context_shape_counts_utf8_without_touching_content_or_structured_fields() {
    let request: ChatCompletionRequest = serde_json::from_value(serde_json::json!({
        "model":"fixture","tools":[{"type":"function"}],
        "messages":[
            {"role":"system","content":"s"},
            {"role":"developer","content":"d"},
            {"role":"user","content":"汉字"},
            {"role":"assistant","content":null,"tool_calls":[{"id":"call_test"}]},
            {"role":"tool","content":"abc"},
            {"role":"assistant","content":"ok"},
            {"role":"other","content":[{"type":"text","text":"not counted"}]}
        ]
    })).unwrap();
    let unchanged = serde_json::to_value(&request).unwrap();
    let shape = context_shape(&request);
    assert_eq!(shape.message_count, 7);
    assert_eq!(shape.plain_utf8_bytes, 13);
    assert_eq!(shape.system_developer_bytes, 2);
    assert_eq!(shape.user_bytes, 6);
    assert_eq!(shape.assistant_bytes, 2);
    assert_eq!(shape.tool_bytes, 3);
    assert_eq!(shape.other_role_bytes, 0);
    assert_eq!(shape.non_string_content, 2);
    assert_eq!(shape.tool_call_messages, 1);
    assert_eq!(shape.declared_tools, Some(1));
    assert!(!shape.should_log());
    assert!(ContextShape { plain_utf8_bytes: 64 * 1024, ..Default::default() }.should_log());
    assert!(ContextShape { message_count: 128, ..Default::default() }.should_log());
    assert!(!ContextShape { plain_utf8_bytes: 64 * 1024 - 1, message_count: 127, ..Default::default() }.should_log());
    assert_eq!(serde_json::to_value(&request).unwrap(), unchanged);
}

/// Extract total token counts from a chat completion response body.
pub fn extract_usage(body: &serde_json::Value) -> (Option<u32>, Option<u32>) {
    let usage = body.get("usage");
    let prompt = usage
        .and_then(|u| u.get("prompt_tokens"))
        .and_then(|v| v.as_u64())
        .and_then(|v| u32::try_from(v).ok());
    let completion = usage
        .and_then(|u| u.get("completion_tokens"))
        .and_then(|v| v.as_u64())
        .and_then(|v| u32::try_from(v).ok());
    (prompt, completion)
}

pub fn estimate_text_tokens(text: &str) -> u32 {
    let chars = text.chars().count() as u32;
    if chars == 0 { 0 } else { chars.div_ceil(4) }
}

pub fn content_to_text(content: &serde_json::Value) -> String {
    match content {
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Array(parts) => parts
            .iter()
            .filter_map(|part| {
                if let Some(text) = part.get("text").and_then(|value| value.as_str()) {
                    Some(text.to_string())
                } else if part.get("type").and_then(|value| value.as_str()) == Some("input_text") {
                    part.get("input_text")
                        .and_then(|value| value.as_str())
                        .map(str::to_string)
                } else {
                    None
                }
            })
            .collect::<Vec<_>>()
            .join("\n"),
        serde_json::Value::Null => String::new(),
        other => other.to_string(),
    }
}

/// Local admission estimate, not a tokenizer or upstream billing record.
/// Reserve an explicit output ceiling when provided; unknown output is not
/// assigned a fictitious limit. Include serialized tool/schema definitions.
pub fn estimate_chat_reservation(request: &ChatCompletionRequest) -> u64 {
    estimate_chat_reservation_parts(request).1
}

/// Separate the existing raw message estimate from the reservation estimate.
/// Auto usage fallback has always used only the former, not the CJK-weighted
/// routing estimate or the tool/output-inclusive reservation.
pub(crate) fn estimate_chat_reservation_parts(request: &ChatCompletionRequest) -> (u32, u64) {
    estimate_chat_reservation_parts_with(request, estimate_message_tokens)
}

fn estimate_chat_reservation_parts_with(
    request: &ChatCompletionRequest,
    estimate_messages: impl FnOnce(&[ChatMessage]) -> u32,
) -> (u32, u64) {
    let message_tokens = estimate_messages(&request.messages);
    let input = u64::from(message_tokens)
        .saturating_add(u64::from(estimate_text_tokens(&serde_json::Value::Object(request.extra.clone()).to_string())));
    let output = request.extra.get("max_completion_tokens").and_then(serde_json::Value::as_u64)
        .or_else(|| request.max_tokens.map(u64::from)).unwrap_or(0);
    (message_tokens, input.saturating_add(output.saturating_mul(u64::from(request.n.unwrap_or(1).max(1)))))
}

#[cfg(test)]
#[test]
fn reservation_parts_preserve_raw_prompt_and_all_output_ceiling_rules() {
    use std::cell::Cell;
    use serde_json::json;
    let request: ChatCompletionRequest = serde_json::from_value(json!({
        "model":"auto", "n":3, "max_tokens":17, "max_completion_tokens":23,
        "messages":[{"role":"user","content":[{"type":"text","text":"中文 English"},
             {"type":"input_text","input_text":"tail"}]},
             {"role":"assistant","content":null,"tool_calls":[{"id":"call_x","type":"function",
             "function":{"name":"fixture","arguments":"{}"}}]},
             {"role":"tool","tool_call_id":"call_x","content":"post RTK output"}],
        "tools":[{"type":"function","function":{"name":"fixture",
            "parameters":{"type":"object","properties":{}}}}],
        "response_format":{"type":"json_object"}
    })).unwrap();
    for (n, limit, completion) in [
        (Some(3), Some(17), Some(json!(23))),
        (Some(0), Some(0), Some(json!(0))),
        (None, Some(17), Some(json!("invalid"))),
        (Some(2), Some(17), None),
        (None, None, None),
        (Some(u32::MAX), None, Some(json!(u64::MAX))),
    ] {
        let mut req = request.clone();
        req.n = n;
        req.max_tokens = limit;
        if let Some(completion) = completion {
            req.extra.insert("max_completion_tokens".into(), completion);
        } else {
            req.extra.remove("max_completion_tokens");
        }
        // Exact old formulas (including the full extra object's JSON and
        // saturating arithmetic) form the independent reference.
        let raw = estimate_message_tokens(&req.messages);
        let extra = u64::from(estimate_text_tokens(&serde_json::Value::Object(req.extra.clone()).to_string()));
        let output = req.extra.get("max_completion_tokens").and_then(serde_json::Value::as_u64)
            .or_else(|| req.max_tokens.map(u64::from)).unwrap_or(0);
        let expected = u64::from(raw).saturating_add(extra)
            .saturating_add(output.saturating_mul(u64::from(req.n.unwrap_or(1).max(1))));
        let calls = Cell::new(0);
        let parts = estimate_chat_reservation_parts_with(&req, |messages| {
            calls.set(calls.get() + 1);
            estimate_message_tokens(messages)
        });
        assert_eq!(calls.get(), 1);
        assert_eq!(parts, (raw, expected));
        assert_eq!(estimate_chat_reservation(&req), expected);
        assert_eq!(estimate_chat_reservation_parts(&req), (raw, expected));
    }
}

/// Estimate embedding input for the supported string and token-ID shapes.
pub(crate) fn estimate_embedding_tokens(input: Option<&serde_json::Value>) -> Option<u32> {
    use serde_json::Value;

    fn token_ids(values: &[Value]) -> Option<u32> {
        values.iter().all(|value| value.as_u64().is_some())
            .then(|| u32::try_from(values.len()).unwrap_or(u32::MAX))
    }

    match input? {
        Value::String(text) => Some(estimate_text_tokens(text)),
        Value::Array(values) => match values.first() {
            Some(Value::String(_)) => values.iter().try_fold(0u32, |count, value| {
                value.as_str().map(|text| count.saturating_add(estimate_text_tokens(text)))
            }),
            Some(Value::Array(_)) => values.iter().try_fold(0u32, |count, value| {
                Some(count.saturating_add(token_ids(value.as_array()?)?))
            }),
            _ => token_ids(values),
        },
        _ => None,
    }
}

pub fn estimate_message_tokens(messages: &[ChatMessage]) -> u32 {
    messages
        .iter()
        .map(|message| {
            let mut total = estimate_text_tokens(&content_to_text(&message.content));
            if let Some(tool_calls) = &message.tool_calls {
                total += estimate_text_tokens(&tool_calls.to_string());
            }
            if let Some(tool_call_id) = &message.tool_call_id {
                total += estimate_text_tokens(tool_call_id);
            }
            total
        })
        .sum()
}

pub fn compress_large_tool_context<F>(
    mut request: ChatCompletionRequest,
    min_message_tokens: u32,
    mut compressor: F,
) -> ChatCompletionRequest
where
    F: FnMut(&str) -> Option<String>,
{
    for message in &mut request.messages {
        if message.role != "tool" {
            continue;
        }
        let text = content_to_text(&message.content);
        if estimate_text_tokens(&text) < min_message_tokens {
            continue;
        }
        let Some(compacted) = compressor(&text).filter(|value| !value.trim().is_empty()) else {
            continue;
        };
        message.content =
            serde_json::Value::String(format!("[Compressed tool output]\n{compacted}"));
    }
    request
}

pub fn response_has_useful_output(body: &serde_json::Value) -> bool {
    body.get("choices")
        .and_then(|choices| choices.as_array())
        .map(|choices| {
            choices.iter().any(|choice| {
                let Some(message) = choice.get("message") else {
                    return false;
                };
                message
                    .get("content")
                    .map(content_to_text)
                    .map(|text| !text.trim().is_empty())
                    .unwrap_or(false)
                    || message
                        .get("tool_calls")
                        .and_then(|value| value.as_array())
                        .map(|calls| calls.iter().any(tool_call_is_useful))
                        .unwrap_or(false)
            })
        })
        .unwrap_or(false)
}

fn tool_call_is_useful(call: &serde_json::Value) -> bool {
    call.get("function")
        .and_then(|function| function.get("name"))
        .and_then(|name| name.as_str())
        .map(|name| !name.trim().is_empty())
        .unwrap_or(false)
}

pub fn repair_tool_call_arguments(body: &mut serde_json::Value) {
    let Some(choices) = body
        .get_mut("choices")
        .and_then(|value| value.as_array_mut())
    else {
        return;
    };
    for choice in choices {
        let Some(tool_calls) = choice
            .get_mut("message")
            .and_then(|message| message.get_mut("tool_calls"))
            .and_then(|value| value.as_array_mut())
        else {
            continue;
        };
        for call in tool_calls {
            let Some(arguments) = call
                .get_mut("function")
                .and_then(|function| function.get_mut("arguments"))
            else {
                continue;
            };
            if arguments.is_string() {
                continue;
            }
            let repaired = if arguments.is_null() {
                "{}".to_string()
            } else {
                arguments.to_string()
            };
            *arguments = serde_json::Value::String(repaired);
        }
    }
}

pub fn extract_usage_or_estimate(
    body: &serde_json::Value,
    prompt_estimate: u32,
) -> (Option<u32>, Option<u32>, bool) {
    let (prompt, completion) = extract_usage(body);
    if prompt.is_some() || completion.is_some() {
        return (prompt, completion, true);
    }

    let completion_estimate = body
        .get("choices")
        .and_then(|choices| choices.as_array())
        .map(|choices| {
            choices
                .iter()
                .map(|choice| {
                    let Some(message) = choice.get("message") else {
                        return 0;
                    };
                    let mut total = message
                        .get("content")
                        .map(content_to_text)
                        .map(|text| estimate_text_tokens(&text))
                        .unwrap_or(0);
                    if let Some(tool_calls) = message.get("tool_calls") {
                        total += estimate_text_tokens(&tool_calls.to_string());
                    }
                    total
                })
                .sum()
        })
        .unwrap_or(0);

    (Some(prompt_estimate), Some(completion_estimate), false)
}

// ─── OpenAI-compatible Chat Completion Response ─────────────────────

#[derive(Debug, Clone, Serialize)]
pub struct ChatCompletionResponse {
    pub id: String,
    pub object: String,
    pub created: i64,
    pub model: String,
    pub choices: Vec<ChatChoice>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub usage: Option<Usage>,
    pub system_fingerprint: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ChatChoice {
    pub index: usize,
    pub message: ChatMessage,
    pub finish_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct Usage {
    pub prompt_tokens: u32,
    pub completion_tokens: u32,
    pub total_tokens: u32,
}

// ─── SSE Stream Chunk ────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize)]
pub struct ChatCompletionChunk {
    pub id: String,
    pub object: String,
    pub created: i64,
    pub model: String,
    pub choices: Vec<ChunkChoice>,
    pub system_fingerprint: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ChunkChoice {
    pub index: usize,
    pub delta: ChunkDelta,
    pub finish_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ChunkDelta {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
}

// ─── Models List Response (OpenAI-compatible) ────────────────────────

#[derive(Debug, Clone, Serialize)]
pub struct ModelsResponse {
    pub object: String,
    pub data: Vec<ModelInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelInfo {
    pub id: String,
    pub object: String,
    pub created: i64,
    pub owned_by: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    /// Context window (token limit) from metadata DB.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub context_window: Option<i64>,
    /// Whether the model supports vision/image inputs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_vision: Option<bool>,
    /// Whether the model supports tool/function calling.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_tools: Option<bool>,
    /// Whether the model supports reasoning (e.g. chain-of-thought).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub supports_reasoning: Option<bool>,
    /// Prompt price per 1M tokens (USD).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pricing_prompt: Option<f64>,
    /// Completion price per 1M tokens (USD).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pricing_completion: Option<f64>,
    /// Recent observed end-to-end response latency for this model.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub response_latency_ms: Option<u64>,
    /// Recent observed completion generation rate, estimated from output
    /// tokens and response latency.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generation_tokens_per_second: Option<f64>,
    /// Number of successful observations behind the performance fields.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub performance_samples: Option<u64>,
}

// ─── Key Status ─────────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KeyStatus {
    Available,
    Probing,
    Cooldown,
    RateLimited,
    Disabled,
}

impl std::fmt::Display for KeyStatus {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Available => write!(f, "available"),
            Self::Probing => write!(f, "probing"),
            Self::Cooldown => write!(f, "cooldown"),
            Self::RateLimited => write!(f, "rate_limited"),
            Self::Disabled => write!(f, "disabled"),
        }
    }
}

/// Independent evidence for one quota axis. All values must describe the
/// same unit, scope and window. Missing evidence is not an unlimited quota.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QuotaConstraint {
    pub configured: Option<u32>,
    pub official: Option<u32>,
    pub response_header: Option<u32>,
}

impl QuotaConstraint {
    pub fn effective(&self) -> (Option<u32>, Option<String>) {
        let mut selected = (None, None);
        for (value, source) in [(self.configured, "config"), (self.official, "official_api"), (self.response_header, "response_headers")] {
            if let Some(value) = value {
                if selected.0.is_none_or(|current| value < current) {
                    selected = (Some(value), Some(source.to_string()));
                }
            }
        }
        selected
    }

    pub fn observe(&mut self, value: u32, source: &str) {
        // Zero is ambiguous in generic provider integrations; a verified
        // explicit zero cap can still be configured by the operator.
        if value == 0 { return; }
        match source {
            "official_api" => {
                self.official = Some(value);
                // A fresh authoritative snapshot supersedes older header
                // evidence for this same axis and scope.
                self.response_header = None;
            }
            "response_headers" => {
                self.response_header = Some(self.response_header.map_or(value, |old| old.min(value)));
            }
            _ => {}
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QuotaConstraints {
    pub rpm: QuotaConstraint,
    pub rpd: QuotaConstraint,
    pub tpm: QuotaConstraint,
    pub tpd: QuotaConstraint,
}

/// Tracking state for a single API key.
#[derive(Debug, Serialize, Deserialize)]
pub struct KeyState {
    /// The key value (masked for logging).
    #[serde(skip_serializing, default)]
    pub key: String,
    /// Stable identifier used to match persisted metadata to configured keys.
    #[serde(default)]
    pub key_id: String,
    #[serde(default)]
    pub tier: KeyTier,
    #[serde(default, skip_serializing)]
    pub account_id: Option<String>,
    #[serde(default)]
    pub models: Vec<String>,
    #[serde(default)]
    pub models_updated_at: Option<i64>,
    #[serde(default)]
    pub models_last_error: String,
    /// Underlying health, independent from operator/config admission.
    pub status: KeyStatus,
    #[serde(skip)]
    pub(crate) operator_disabled: bool,
    #[serde(skip)]
    pub(crate) disabled_by_config: bool,
    /// Number of consecutive failures.
    pub fail_count: u32,
    /// Timestamp (epoch seconds) when cooldown expires. None if not in cooldown.
    pub cooldown_until: Option<u64>,
    #[serde(default)]
    pub cooldown_source: Option<String>,
    /// Last successful request time (epoch seconds).
    #[serde(default)]
    pub last_success_at: Option<u64>,
    /// Last failed request time (epoch seconds).
    #[serde(default)]
    pub last_error_at: Option<u64>,
    /// HTTP status for the last failed request.
    #[serde(default)]
    pub last_error_status: Option<u16>,
    /// Last time this key's status changed.
    #[serde(default)]
    pub status_updated_at: Option<u64>,
    /// Last time this key automatically recovered from cooldown/rate-limit.
    #[serde(default)]
    pub last_recovered_at: Option<u64>,
    /// Human-readable availability reason for the current non-available state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub availability_reason: Option<String>,
    /// ㉔ in-flight 并发计数（内存态，不持久；acquire 增/RAII guard 减）
    #[serde(skip)]
    pub in_flight: std::sync::Arc<std::sync::atomic::AtomicU32>,
    /// Model that last triggered the current availability state, if model-specific evidence exists.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub availability_model: Option<String>,
    /// Next time this key should be eligible for a recovery probe.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_probe_at: Option<u64>,
    /// Total successful requests.
    pub success_count: u64,
    /// Total failed requests.
    pub total_fail_count: u64,

    // ─── Rate tracking ──────────────────────────────────────────────
    #[serde(default)]
    pub quota_constraints: QuotaConstraints,
    /// Max requests per minute (None = unlimited).
    #[serde(default)]
    pub rpm_limit: Option<u32>,
    /// Max requests per day (None = unlimited).
    #[serde(default)]
    pub rpd_limit: Option<u32>,
    /// Source that last set the RPM limit.
    #[serde(default)]
    pub rpm_limit_source: Option<String>,
    /// Source that last set the RPD limit.
    #[serde(default)]
    pub rpd_limit_source: Option<String>,
    /// Max prompt tokens per minute (None = unlimited).
    #[serde(default)]
    pub tpm_limit: Option<u32>,
    /// Max tokens per day (None = unlimited).
    #[serde(default)]
    pub tpd_limit: Option<u32>,
    #[serde(default)]
    pub tpm_limit_source: Option<String>,
    #[serde(default)]
    pub tpd_limit_source: Option<String>,

    /// Request count in current minute window.
    #[serde(default)]
    pub rpm_count: u32,
    /// Request count in current day window.
    #[serde(default)]
    pub rpd_count: u32,
    /// Prompt tokens used in current minute window.
    #[serde(default)]
    pub tpm_prompt_count: u32,
    /// Completion tokens used in current minute window.
    #[serde(default)]
    pub tpm_completion_count: u32,
    /// Prompt tokens used today.
    #[serde(default)]
    pub tpd_prompt_count: u32,
    /// Completion tokens used today.
    #[serde(default)]
    pub tpd_completion_count: u32,
    /// Unsettled estimates recovered from an interrupted process, not billed tokens.
    #[serde(default)]
    pub recovered_tpm_hold: u32,
    #[serde(skip)]
    pub(crate) quota_restore_pending: bool,
    #[serde(default)]
    pub recovered_tpd_hold: u32,

    /// Epoch second when the current RPM window started.
    #[serde(default)]
    pub rpm_window_start: u64,
    /// Epoch day (seconds / 86400) when the current RPD window started.
    #[serde(default)]
    pub rpd_window_start: u64,
    /// ① 日窗切天用的 UTC 偏移（秒）：now_day = (now_secs + offset) / 86400。
    /// 上游按本地日切配额（如 modelscope UTC+8）时由 KeyConfig 透传，缺省 0=UTC。
    pub daily_reset_offset_secs: i64,
}

impl KeyState {
    pub(crate) fn admission_disabled(&self) -> bool {
        self.disabled_by_config || self.operator_disabled
    }

    pub(crate) fn effective_status(&self) -> KeyStatus {
        if self.admission_disabled() { KeyStatus::Disabled } else { self.status }
    }

    /// Recompute the existing effective fields used by all route selectors.
    /// Keep a non-authoritative default only when no real constraint exists.
    pub fn refresh_quota_constraints(&mut self) {
        let (value, source) = self.quota_constraints.rpm.effective();
        if value.is_some() || self.rpm_limit_source.as_deref() != Some("provider_default") {
            self.rpm_limit = value;
            self.rpm_limit_source = source;
        }
        let (value, source) = self.quota_constraints.rpd.effective();
        if value.is_some() || self.rpd_limit_source.as_deref() != Some("provider_default") {
            self.rpd_limit = value;
            self.rpd_limit_source = source;
        }
        let (value, source) = self.quota_constraints.tpm.effective();
        if value.is_some() || self.tpm_limit_source.as_deref() != Some("provider_default") {
            self.tpm_limit = value;
            self.tpm_limit_source = source;
        }
        let (value, source) = self.quota_constraints.tpd.effective();
        if value.is_some() || self.tpd_limit_source.as_deref() != Some("provider_default") {
            self.tpd_limit = value;
            self.tpd_limit_source = source;
        }
    }

    pub fn configure_quota_constraints(&mut self, config: &crate::config::KeyConfig) {
        self.quota_constraints.rpm.configured = config.rpm_limit();
        self.quota_constraints.rpd.configured = config.rpd_limit();
        self.quota_constraints.tpm.configured = config.tpm_limit();
        self.quota_constraints.tpd.configured = config.tpd_limit();
        self.refresh_quota_constraints();
    }

    /// Check if this key has exceeded any rate limit based on current time.
    pub fn is_rate_limited(&self, now_secs: u64) -> bool {
        let now_day = ((now_secs as i64 + self.daily_reset_offset_secs).max(0) as u64) / 86400;

        let now_min = now_secs / 60;

        // Check RPM
        if let Some(limit) = self.rpm_limit
            && self.rpm_window_start == now_min
            && self.rpm_count >= limit
        {
            return true;
        }

        // Check RPD
        if let Some(limit) = self.rpd_limit
            && self.rpd_window_start == now_day
            && self.rpd_count >= limit
        {
            return true;
        }

        // Check TPM (tokens per minute)
        if let Some(limit) = self.tpm_limit
            && self.rpm_window_start == now_min
            && self.tpm_prompt_count.saturating_add(self.tpm_completion_count).saturating_add(self.recovered_tpm_hold) >= limit
        {
            return true;
        }

        // Check TPD (tokens per day)
        if let Some(limit) = self.tpd_limit
            && self.rpd_window_start == now_day
            && self.tpd_prompt_count.saturating_add(self.tpd_completion_count).saturating_add(self.recovered_tpd_hold) >= limit
        {
            return true;
        }

        false
    }

    /// Reset rate counters if the window has expired.
    pub fn reset_rate_windows(&mut self, now_secs: u64) {
        let now_min = now_secs / 60;
        let now_day = ((now_secs as i64 + self.daily_reset_offset_secs).max(0) as u64) / 86400;

        if self.rpm_window_start != now_min {
            self.rpm_window_start = now_min;
            self.rpm_count = 0;
            self.tpm_prompt_count = 0;
            self.tpm_completion_count = 0;
            self.recovered_tpm_hold = 0;
        }

        if self.rpd_window_start != now_day {
            self.rpd_window_start = now_day;
            self.rpd_count = 0;
            self.tpd_prompt_count = 0;
            self.tpd_completion_count = 0;
            self.recovered_tpd_hold = 0;
        }
    }
}

impl Clone for KeyState {
    fn clone(&self) -> Self {
        Self {
            key: self.key.clone(),
            key_id: self.key_id.clone(),
            tier: self.tier.clone(),
            account_id: self.account_id.clone(),
            models: self.models.clone(),
            models_updated_at: self.models_updated_at.clone(),
            models_last_error: self.models_last_error.clone(),
            status: self.status.clone(),
            operator_disabled: self.operator_disabled,
            disabled_by_config: self.disabled_by_config,
            fail_count: self.fail_count.clone(),
            cooldown_until: self.cooldown_until.clone(),
            cooldown_source: self.cooldown_source.clone(),
            last_success_at: self.last_success_at.clone(),
            last_error_at: self.last_error_at.clone(),
            last_error_status: self.last_error_status.clone(),
            status_updated_at: self.status_updated_at.clone(),
            last_recovered_at: self.last_recovered_at.clone(),
            availability_reason: self.availability_reason.clone(),
            in_flight: std::sync::Arc::clone(&self.in_flight),  // ㉔ 共享同一计数器
            availability_model: self.availability_model.clone(),
            next_probe_at: self.next_probe_at.clone(),
            success_count: self.success_count.clone(),
            total_fail_count: self.total_fail_count.clone(),
            quota_constraints: self.quota_constraints.clone(),
            rpm_limit: self.rpm_limit.clone(),
            rpd_limit: self.rpd_limit.clone(),
            rpm_limit_source: self.rpm_limit_source.clone(),
            rpd_limit_source: self.rpd_limit_source.clone(),
            tpm_limit: self.tpm_limit.clone(),
            tpm_limit_source: self.tpm_limit_source.clone(),
            tpd_limit: self.tpd_limit.clone(),
            tpd_limit_source: self.tpd_limit_source.clone(),
            rpm_count: self.rpm_count.clone(),
            rpd_count: self.rpd_count.clone(),
            tpm_prompt_count: self.tpm_prompt_count.clone(),
            tpm_completion_count: self.tpm_completion_count.clone(),
            tpd_prompt_count: self.tpd_prompt_count.clone(),
            tpd_completion_count: self.tpd_completion_count.clone(),
            recovered_tpm_hold: self.recovered_tpm_hold,
            quota_restore_pending: self.quota_restore_pending,
            recovered_tpd_hold: self.recovered_tpd_hold,
            rpm_window_start: self.rpm_window_start.clone(),
            rpd_window_start: self.rpd_window_start.clone(),
            daily_reset_offset_secs: self.daily_reset_offset_secs.clone(),
        }
    }
}

impl KeyState {
    pub fn new(key: String) -> Self {
        Self::with_tier(key, KeyTier::Unknown)
    }

    pub fn with_tier(key: String, tier: KeyTier) -> Self {
        let key_id = crate::keyhub::key_fingerprint(&key);
        let now = chrono::Utc::now().timestamp() as u64;
        Self {
            in_flight: std::sync::Arc::new(std::sync::atomic::AtomicU32::new(0)),
            key,
            key_id,
            tier,
            account_id: None,
            models: Vec::new(),
            models_updated_at: None,
            models_last_error: String::new(),
            status: KeyStatus::Available,
            operator_disabled: false,
            disabled_by_config: false,
            fail_count: 0,
            cooldown_until: None,
            cooldown_source: None,
            last_success_at: None,
            last_error_at: None,
            last_error_status: None,
            status_updated_at: Some(now),
            last_recovered_at: None,
            availability_reason: None,
            availability_model: None,
            next_probe_at: None,
            success_count: 0,
            total_fail_count: 0,
            quota_constraints: QuotaConstraints::default(),
            rpm_limit: None,
            rpd_limit: None,
            rpm_limit_source: None,
            rpd_limit_source: None,
            tpm_limit: None,
            tpm_limit_source: None,
            tpd_limit: None,
            tpd_limit_source: None,
            rpm_count: 0,
            rpd_count: 0,
            tpm_prompt_count: 0,
            tpm_completion_count: 0,
            tpd_prompt_count: 0,
            tpd_completion_count: 0,
            recovered_tpm_hold: 0,
            quota_restore_pending: false,
            recovered_tpd_hold: 0,
            rpm_window_start: now / 60,
            rpd_window_start: now / 86400,
            daily_reset_offset_secs: 0,
        }
    }

    /// Mask the key for safe display.
        pub fn masked_key(&self) -> String {
            if self.key.len() <= 8 {
                return "****".into();
            }
            let chars: Vec<char> = self.key.chars().collect();
            format!("{}...{}", chars[..4].iter().collect::<String>(), chars[chars.len() - 4..].iter().collect::<String>())
        }
    }

// ─── Health State ───────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HealthState {
    pub provider: String,
    pub status: String,
    pub latency_ms: u64,
    pub success_count: u64,
    pub fail_count: u64,
    pub last_error: String,
    pub cooldown_until: Option<u64>,
    pub models_count: usize,
    pub available_keys: usize,
    pub total_keys: usize,
    pub last_check_at: Option<u64>,
}

// ─── Provider Model Entry (for auto-discovery cache) ─────────────────

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderModels {
    pub provider: String,
    pub models: Vec<String>,
    pub updated_at: i64,
}

// ─── Gateway Status ──────────────────────────────────────────────────

#[derive(Debug, Clone, Serialize)]
pub struct GatewayStatus {
    pub version: String,
    pub uptime_seconds: u64,
    pub providers: Vec<HealthState>,
    pub total_requests: u64,
    pub total_errors: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn omitted_assistant_tool_call_content_is_normalized_to_null() {
        use serde_json::json;
        let input = json!({
            "model": "fixture", "stream": true,
            "messages": [
                {"role":"system","content":"system"},
                {"role":"user","content":[{"type":"text","text":"probe"}]},
                {"role":"assistant","content":"working"},
                {"role":"assistant","tool_calls":[{"id":"call_fixture","type":"function",
                    "function":{"name":"lookup", "arguments":r#"{"x":1}"#}}],"reasoning_content":"opaque"},
                {"role":"tool","tool_call_id":"call_fixture","content":"result"}
            ],
            "tools":[{"type":"function","function":{"name":"lookup","parameters":{"type":"object"}}}],
            "tool_choice":"auto"
        });
        let request: ChatCompletionRequest = serde_json::from_str(&input.to_string()).unwrap();
        assert!(request.messages[3].content.is_null());
        assert_eq!(request.messages[4].tool_call_id.as_deref(), Some("call_fixture"));
        let mut expected = input.clone();
        expected["messages"][3]["content"] = serde_json::Value::Null;
        assert_eq!(serde_json::to_value(&request).unwrap(), expected);
        let explicit: ChatCompletionRequest = serde_json::from_value(expected.clone()).unwrap();
        assert_eq!(serde_json::to_value(&explicit).unwrap(), expected);
    }

    #[tokio::test]
    async fn chat_json_extractor_accepts_tool_turn_and_rejects_missing_user_content() {
        use axum::{Json, body::Body, extract::FromRequest, http::{Request, StatusCode}};
        use serde_json::json;
        let body = |messages: serde_json::Value| {
            Request::builder().method("POST").uri("/v1/chat/completions")
                .header("content-type", "application/json")
                .body(Body::from(json!({"model":"fixture","messages":messages}).to_string())).unwrap()
        };
        let accepted = Json::<ChatCompletionRequest>::from_request(body(json!([
            {"role":"user","content":"probe"},
            {"role":"assistant","tool_calls":[{"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{}"}}]},
            {"role":"tool","content":"result","tool_call_id":"call_1"}
        ])), &()).await.unwrap().0;
        assert!(accepted.messages[1].content.is_null());
        assert_eq!(accepted.messages[2].tool_call_id.as_deref(), Some("call_1"));
        let rejection = Json::<ChatCompletionRequest>::from_request(body(json!([{"role":"user"}])), &()).await.unwrap_err();
        assert_eq!(rejection.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert!(rejection.body_text().contains("missing field `content`"));
    }

    #[test]
    fn omitted_content_still_rejected_without_assistant_calls() {
        use serde_json::json;
        for message in [
            json!({"role":"user"}), json!({"role":"system"}), json!({"role":"developer"}),
            json!({"role":"assistant"}), json!({"role":"assistant","tool_calls":null}),
            json!({"role":"assistant","tool_calls":[]}),json!({"role":"assistant","tool_calls":{}}),
            json!({"role":"tool","tool_call_id":"call_fixture"}),json!({"role":"user","tool_calls":[{"id":"call_fixture"}]}),
        ] {
            let err = serde_json::from_value::<ChatMessage>(message).unwrap_err();
            assert!(err.to_string().contains("missing field `content`"), "{err}");
        }
    }

    #[test]
    fn omitted_legacy_function_call_content_and_existing_payloads_roundtrip() {
        use serde_json::json;
        let legacy = json!({"role":"assistant","function_call":{"name":"lookup","arguments":"{}"}});
        let message: ChatMessage = serde_json::from_value(legacy.clone()).unwrap();
        let mut expected = legacy;
        expected["content"] = serde_json::Value::Null;
        assert_eq!(serde_json::to_value(&message).unwrap(), expected);
        for payload in [
            json!({"role":"assistant","content":null}), json!({"role":"user","content":"hello","name":"operator"}),
            json!({"role":"user","content":[{"type":"image_url","image_url":{"url":"https://example.invalid/image"}}]}),
            json!({"role":"assistant","content":"answer","refusal":"no"}),
            json!({"role":"tool","content":"result","tool_call_id":"call_fixture"}),
        ] {
            let msg: ChatMessage = serde_json::from_value(payload.clone()).unwrap();
            assert_eq!(serde_json::to_value(&msg).unwrap(),payload);
        }
    }

    #[test]
    fn omitted_content_requires_structurally_valid_tool_history() {
        use serde_json::json;
        let ok = json!({"id":"call_a","type":"function","function":{"name":"lookup","arguments":"{}"}});
        for calls in [
            json!([{}]), json!([null]), json!([true]),
            json!([{"type":"function","function":{"name":"lookup","arguments":"{}"}}]),
            json!([{"id":" ","type":"function","function":{"name":"lookup","arguments":"{}"}}]),
            json!([{"id":"a","type":"unknown","function":{"name":"lookup","arguments":"{}"}}]),
            json!([{"id":"a","type":42,"function":{"name":"lookup","arguments":"{}"}}]),
            json!([{"id":"a","type":"function","function":{"arguments":"{}"}}]),
            json!([{"id":"a","type":"function","function":{"name":" ","arguments":"{}"}}]),
            json!([{"id":"a","type":"function","function":{"name":"lookup"}}]),
            json!([{"id":"a","type":"function","function":{"name":"lookup","arguments":null}}]),
            json!([{"id":"a","type":"function","function":{"name":"lookup","arguments":[]}}]),
            json!([{"id":"a","type":"custom","custom":{"name":"edit"}}]),
            json!([{"id":"a","type":"custom","custom":{"name":"edit","input":7}}]),
            json!([{"id":"a","function":{"name":"lookup","arguments":"{}"},"custom":{"name":"edit","input":""}}]),
            json!([ok.clone(), {}]), json!([ok.clone(), ok.clone()]),
        ] {
            let missing = json!({"role":"assistant","tool_calls":calls});
            let error = serde_json::from_value::<ChatMessage>(missing.clone()).unwrap_err();
            assert!(error.to_string().contains("missing field `content`"), "{missing}");
            // Do not impose validation globally on existing explicit-content history.
            for content in [json!(null), json!(""), json!([{"type":"text","text":"old"}])] {
                let mut explicit = missing.clone();
                explicit["content"] = content;
                let msg: ChatMessage = serde_json::from_value(explicit.clone()).unwrap();
                assert_eq!(serde_json::to_value(msg).unwrap(), explicit);
            }
        }
        for call in [json!({}),json!({"name":"lookup"}),json!({"arguments":"{}"}),
            json!({"name":"lookup","arguments":null}),json!({"name":"lookup","arguments":42})] {
            let missing = json!({"role":"assistant","function_call":call});
            assert!(serde_json::from_value::<ChatMessage>(missing.clone()).is_err());
            let mut explicit=missing;
            explicit["content"]=json!(null);
            let msg:ChatMessage=serde_json::from_value(explicit.clone()).unwrap();
            assert_eq!(serde_json::to_value(msg).unwrap(),explicit);
        }
        let mixed = json!({"role":"assistant","tool_calls":[{}],"function_call":{"name":"lookup","arguments":"{}"}});
        assert!(serde_json::from_value::<ChatMessage>(mixed).is_err());
    }

    #[test]
    fn omitted_content_keeps_parallel_custom_legacy_and_compatible_arguments() {
        use serde_json::json;
        let parallel=json!({"role":"assistant","tool_calls":[
            {"id":"call_a","type":"function","function":{"name":"lookup","arguments":"{"},"vendor_field":"preserve"},
            {"id":"call_b","function":{"name":"lookup","arguments":{"x":1}}},
            {"id":"call_c","type":"custom","custom":{"name":"edit","input":""}}
        ],"reasoning_content":"opaque"});
        let legacy=json!({"role":"assistant","function_call":{"name":"lookup","arguments":"{"}});
        for missing in [parallel,legacy] {
            let msg: ChatMessage=serde_json::from_value(missing.clone()).unwrap();
            let mut expected=missing;
            expected["content"]=json!(null);
            assert_eq!(serde_json::to_value(msg).unwrap(),expected);
        }
    }

    #[tokio::test]
    async fn omitted_malformed_history_is_rejected_before_http_handler_dispatch() {
        use axum::{Json,Router,body::Body,extract::State,http::{Request,StatusCode},routing::post};
        use serde_json::json;
        use std::sync::{Arc,atomic::{AtomicUsize,Ordering}};
        let hits=Arc::new(AtomicUsize::new(0));
        // Same Json extractor as /v1/chat/completions and /auto; no actual
        // gateway credentials, state, router or upstream requests involved.
        let mut app=Router::new().route("/v1/chat/completions",post(
            |State(hits):State<Arc<AtomicUsize>>, Json(_):Json<ChatCompletionRequest>| async move {
                hits.fetch_add(1,Ordering::Relaxed);
                StatusCode::OK
            }
        )).with_state::<()>(hits.clone());
        let request=|message:serde_json::Value|Request::builder()
            .method("POST").uri("/v1/chat/completions").header("content-type","application/json")
            .body(Body::from(json!({"model":"fixture","messages":[message]}).to_string())).unwrap();
        for malformed in [json!({"role":"assistant","tool_calls":[{}]}),
            json!({"role":"assistant","function_call":{"name":"lookup"}})] {
            let response=tower::Service::call(&mut app,request(malformed)).await.unwrap();
            assert_eq!(response.status(),StatusCode::UNPROCESSABLE_ENTITY);
        }
        assert_eq!(hits.load(Ordering::Relaxed),0);
        let valid=json!({"role":"assistant","tool_calls":[{"id":"a","type":"custom","custom":{"name":"edit","input":""}}]});
        let response=tower::Service::call(&mut app,request(valid)).await.unwrap();
        assert_eq!(response.status(),StatusCode::OK);
        let explicit=json!({"role":"assistant","content":null,"tool_calls":[{}]});
        let response=tower::Service::call(&mut app,request(explicit)).await.unwrap();
        assert_eq!(response.status(),StatusCode::OK);
        assert_eq!(hits.load(Ordering::Relaxed),2);
    }

    #[test]
    fn test_tools_field_roundtrip() {
        let input = r#"{
            "model": "test-model",
            "messages": [{"role": "user", "content": "hello"}],
            "tools": [{"type": "function", "function": {"name": "get_weather", "description": "Get weather", "parameters": {"type": "object"}}}],
            "tool_choice": "auto"
        }"#;
        let req: ChatCompletionRequest = serde_json::from_str(input).expect("deserialize");
        assert!(
            req.extra.contains_key("tools"),
            "tools should be captured in extra"
        );
        assert!(
            req.extra.contains_key("tool_choice"),
            "tool_choice should be captured in extra"
        );

        let output = serde_json::to_value(&req).expect("serialize");
        assert!(
            output.get("tools").is_some(),
            "tools should survive serialization"
        );
        assert!(
            output.get("tool_choice").is_some(),
            "tool_choice should survive serialization"
        );
        assert!(
            output.get("tool_choice").and_then(|v| v.as_str()) == Some("auto"),
            "tool_choice value should be preserved"
        );
    }

    #[test]
    fn test_tool_call_argument_objects_are_repaired_to_strings() {
        let mut body = serde_json::json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [{
                        "id": "call_1",
                        "type": "function",
                        "function": {
                            "name": "lookup",
                            "arguments": {"city": "Shanghai"}
                        }
                    }]
                }
            }]
        });

        repair_tool_call_arguments(&mut body);

        let args = body["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"]
            .as_str()
            .unwrap();
        assert_eq!(args, r#"{"city":"Shanghai"}"#);
        assert!(response_has_useful_output(&body));
    }

    #[test]
    fn test_null_tool_call_arguments_are_repaired_to_empty_object_string() {
        let mut body = serde_json::json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [{
                        "id": "call_1",
                        "type": "function",
                        "function": {
                            "name": "lookup",
                            "arguments": null
                        }
                    }]
                }
            }]
        });

        repair_tool_call_arguments(&mut body);

        assert_eq!(
            body["choices"][0]["message"]["tool_calls"][0]["function"]["arguments"],
            "{}"
        );
        assert!(response_has_useful_output(&body));
    }

    #[test]
    fn test_empty_tool_call_shell_is_not_useful_output() {
        let body = serde_json::json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": "",
                    "tool_calls": [{}]
                }
            }]
        });

        assert!(!response_has_useful_output(&body));
    }

    #[test]
    fn test_usage_estimation_marks_tokens_as_estimated() {
        let body = serde_json::json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": "12345678"
                }
            }]
        });

        let (prompt, completion, reported) = extract_usage_or_estimate(&body, 7);

        assert_eq!(prompt, Some(7));
        assert_eq!(completion, Some(2));
        assert!(!reported);
    }

    #[test]
    fn compress_large_tool_context_keeps_user_messages_unchanged() {
        let request = ChatCompletionRequest {
            model: "auto".to_string(),
            messages: vec![
                ChatMessage {
                    role: "user".to_string(),
                    content: serde_json::Value::String("x".repeat(80)),
                    name: None,
                    tool_calls: None,
                    tool_call_id: None,
                    extra: serde_json::Map::new(),
                },
                ChatMessage {
                    role: "tool".to_string(),
                    content: serde_json::Value::String("log line\n".repeat(20)),
                    name: None,
                    tool_calls: None,
                    tool_call_id: Some("call-1".to_string()),
                    extra: serde_json::Map::new(),
                },
            ],
            temperature: None,
            top_p: None,
            n: None,
            stream: None,
            stop: None,
            max_tokens: None,
            presence_penalty: None,
            frequency_penalty: None,
            user: None,
            request_id: None,
            agent_name: None,
            extra: serde_json::Map::new(),
        };

        let compressed = compress_large_tool_context(request, 10, |text| {
            assert!(text.contains("log line"));
            Some("compact log".to_string())
        });

        assert_eq!(
            compressed.messages[0].content,
            serde_json::Value::String("x".repeat(80))
        );
        assert_eq!(
            compressed.messages[1].content,
            serde_json::Value::String("[Compressed tool output]\ncompact log".to_string())
        );
    }

    #[test]
    fn compress_large_tool_context_uses_original_when_compressor_fails() {
        let request = ChatCompletionRequest {
            model: "auto".to_string(),
            messages: vec![ChatMessage {
                role: "tool".to_string(),
                content: serde_json::Value::String("log line\n".repeat(20)),
                name: None,
                tool_calls: None,
                tool_call_id: None,
                extra: serde_json::Map::new(),
            }],
            temperature: None,
            top_p: None,
            n: None,
            stream: None,
            stop: None,
            max_tokens: None,
            presence_penalty: None,
            frequency_penalty: None,
            user: None,
            request_id: None,
            agent_name: None,
            extra: serde_json::Map::new(),
        };

        let compressed = compress_large_tool_context(request, 10, |_text| None);

        assert_eq!(
            compressed.messages[0].content,
            serde_json::Value::String("log line\n".repeat(20))
        );
    }
}
