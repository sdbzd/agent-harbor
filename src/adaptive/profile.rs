use crate::models::ChatCompletionRequest;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TaskKind {
    Balanced,
    Coding,
    Reasoning,
    Tools,
    Vision,
    LongContext,
    Document,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LatencyPreference {
    Interactive,
    Batch,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CostPreference {
    Cheap,
    Balanced,
    Quality,
}

#[derive(Debug, Clone)]
pub struct TaskProfile {
    pub agent: Option<String>,
    pub task_kinds: Vec<TaskKind>,
    pub needs_vision: bool,
    pub needs_tools: bool,
    pub needs_reasoning: bool,
    pub needs_coding: bool,
    pub needs_long_context: bool,
    pub estimated_prompt_tokens: u32,
    pub reservation_tokens: u64,
    pub streaming: bool,
    pub latency_preference: LatencyPreference,
    pub cost_preference: CostPreference,
}

pub fn build_task_profile(
    agent: Option<&str>,
    request: &ChatCompletionRequest,
    route_task: Option<&str>,
) -> TaskProfile {
    build_task_profile_with_raw_prompt(agent, request, route_task).0
}

/// Preserve the independent raw message estimate already computed by the
/// reservation formula. Do not conflate it with the CJK-aware routing profile.
pub(super) fn build_task_profile_with_raw_prompt(
    agent: Option<&str>,
    request: &ChatCompletionRequest,
    route_task: Option<&str>,
) -> (TaskProfile, u32) {
    let text = request_text(request);
    // Prefer the latest user intent for soft task hints; old assistant/tool
    // output and system boilerplate are not the current task.
    let lower = request.messages.iter().rev().find(|m| m.role == "user")
        .map(|m| { let mut parts = Vec::new(); collect_value_text(&m.content, &mut parts);
            parts.join("\n").to_lowercase() })
        .unwrap_or_else(|| text.to_lowercase());
    let mut estimated_prompt_tokens = estimate_prompt_tokens(&text);
    if let Some(tools) = request.extra.get("tools") {
        estimated_prompt_tokens = estimated_prompt_tokens.saturating_add(estimate_prompt_tokens(&tools.to_string()));
    }
    for message in &request.messages {
        if let Some(calls) = &message.tool_calls {
            estimated_prompt_tokens = estimated_prompt_tokens.saturating_add(estimate_prompt_tokens(&calls.to_string()));
        }
    }
    let needs_vision = crate::models::request_has_vision(&request.messages);
    // Only protocol-level evidence is a hard capability requirement.
    // Text mentioning tools is not proof that a tool call will be requested.
    let needs_tools = request.extra.get("tools")
        .and_then(|v| v.as_array()).is_some_and(|v| !v.is_empty())
        || request.messages.iter().any(|m| m.role == "tool"
            || m.tool_calls.as_ref().and_then(|v| v.as_array()).is_some_and(|v| !v.is_empty()));
    let agent_name = agent.map(str::to_string);
    let agent_lower = agent.unwrap_or_default().to_lowercase();
    let coding_signal = lower.contains("```")
        || lower.contains("stack trace")
        || lower.contains("panic")
        || lower.contains("exception")
        || lower.contains("diff --git")
        || lower.contains(".rs")
        || lower.contains(".ts")
        || lower.contains(".py")
        || agent_lower.contains("coding")
        || ["编程", "代码", "源码", "调试", "编译", "重构"].iter().any(|hint| lower.contains(hint));
    let reasoning_signal = coding_signal
        || lower.contains("reason")
        || lower.contains("plan")
        || lower.contains("debug")
        || lower.contains("analyze")
        || ["推理", "分析", "论证", "规划"].iter().any(|hint| lower.contains(hint));
    let needs_long_context = estimated_prompt_tokens > 8_000
        || agent_lower.contains("document")
        || matches!(route_task, Some("document" | "long_context"));

    let mut task_kinds = Vec::new();
    push_task(&mut task_kinds, TaskKind::Balanced);
    if needs_vision || matches!(route_task, Some("vision")) {
        push_task(&mut task_kinds, TaskKind::Vision);
    }
    if needs_tools || matches!(route_task, Some("tools")) {
        push_task(&mut task_kinds, TaskKind::Tools);
    }
    if coding_signal || matches!(route_task, Some("coding")) {
        push_task(&mut task_kinds, TaskKind::Coding);
    }
    if reasoning_signal || matches!(route_task, Some("reasoning")) {
        push_task(&mut task_kinds, TaskKind::Reasoning);
    }
    if needs_long_context {
        push_task(&mut task_kinds, TaskKind::LongContext);
    }
    if agent_lower.contains("document") || matches!(route_task, Some("document")) {
        push_task(&mut task_kinds, TaskKind::Document);
    }

    let (raw_prompt_tokens, reservation_tokens) = crate::models::estimate_chat_reservation_parts(request);
    (TaskProfile {
        agent: agent_name,
        task_kinds,
        needs_vision,
        needs_tools,
        needs_reasoning: reasoning_signal || matches!(route_task, Some("reasoning" | "coding")),
        needs_coding: coding_signal || matches!(route_task, Some("coding")),
        needs_long_context,
        estimated_prompt_tokens,
        reservation_tokens,
        streaming: request.stream.unwrap_or(false),
        latency_preference: LatencyPreference::Interactive,
        cost_preference: CostPreference::Balanced,
    }, raw_prompt_tokens)
}

fn push_task(task_kinds: &mut Vec<TaskKind>, task: TaskKind) {
    if !task_kinds.contains(&task) {
        task_kinds.push(task);
    }
}

fn request_text(request: &ChatCompletionRequest) -> String {
    let mut parts = Vec::new();
    for message in &request.messages {
        collect_value_text(&message.content, &mut parts);
    }
    parts.join("\n")
}

fn collect_value_text(value: &serde_json::Value, parts: &mut Vec<String>) {
    match value {
        serde_json::Value::String(text) => parts.push(text.clone()),
        serde_json::Value::Array(values) => {
            for value in values {
                collect_value_text(value, parts);
            }
        }
        serde_json::Value::Object(map) => {
            if let Some(text) = map.get("text").and_then(|value| value.as_str()) {
                parts.push(text.to_string());
            }
        }
        _ => {}
    }
}

/// 估算 prompt token 数（P2-3 修复）。
///
/// ⚠️ 旧实现是 `chars / 4`，对英文成立，对中文**低估 4 倍**（中文 1 字 ≈ 1 token）。
/// 后果：`needs_long_context` 的 8000 token 阈值实际要 32000 个汉字才触发，
/// 长文档请求会被判成「短上下文」，从而选到 context_window 很小的模型。
/// 用户主要用中文，这个偏差是系统性的。
///
/// 这里按「宽字符 1 token、其余 4 字符 1 token」估算：CJK 统一表意文字、
/// 假名、谚文、全角标点都算宽字符。
fn estimate_prompt_tokens(text: &str) -> u32 {
    let mut wide = 0u32;
    let mut narrow = 0u32;
    for ch in text.chars() {
        let cp = ch as u32;
        let is_wide = matches!(
            cp,
            0x1100..=0x11FF   // Hangul Jamo
            | 0x2E80..=0x2EFF // CJK 部首
            | 0x2F00..=0x2FDF // 康熙部首
            | 0x3000..=0x303F // CJK 标点
            | 0x3040..=0x30FF // 平假名 / 片假名
            | 0x3100..=0x312F // 注音
            | 0x3130..=0x318F // 谚文兼容
            | 0x3400..=0x4DBF // CJK 扩展 A
            | 0x4E00..=0x9FFF // CJK 统一表意文字
            | 0xAC00..=0xD7AF // 谚文音节
            | 0xF900..=0xFAFF // CJK 兼容表意文字
            | 0xFF00..=0xFFEF // 全角符号
            | 0x20000..=0x2FA1F // CJK 扩展 B..F
        );
        if is_wide {
            wide = wide.saturating_add(1);
        } else {
            narrow = narrow.saturating_add(1);
        }
    }
    wide.saturating_add(narrow / 4).max(1)
}

#[cfg(test)]
mod kernel_profile_tests {
    use super::*;
    #[test]
    fn accounting_raw_prompt_is_not_weighted_routing_estimate() {
        let request: ChatCompletionRequest = serde_json::from_value(serde_json::json!({
            "model":"auto",
            "messages":[{"role":"user","content":"中".repeat(100)},
                {"role":"assistant","content":null,"tool_calls":[{"id":"call_x","type":"function",
                    "function":{"name":"fixture","arguments":"{}"}}]},
                {"role":"tool","tool_call_id":"call_x","content":"post RTK"}],
            "tools":[{"type":"function","function":{"name":"fixture","parameters":{"type":"object"}}}],
            "max_completion_tokens":123,"n":2
        })).unwrap();
        let (profile, raw) = build_task_profile_with_raw_prompt(None, &request, None);
        assert_eq!(raw, crate::models::estimate_message_tokens(&request.messages));
        assert_eq!(profile.reservation_tokens, crate::models::estimate_chat_reservation(&request));
        assert_ne!(raw, profile.estimated_prompt_tokens);
        let ordinary = build_task_profile(None, &request, None);
        assert_eq!(ordinary.estimated_prompt_tokens, profile.estimated_prompt_tokens);
        assert_eq!(ordinary.reservation_tokens, profile.reservation_tokens);
        assert_eq!(ordinary.task_kinds, profile.task_kinds);

        // The exact same pre-provider prompt estimate is used for usage
        // fallback regardless of route alias or stream flag.
        let mut dispatched = request.clone();
        dispatched.model = "provider/actual-model".into();
        dispatched.stream = Some(true);
        dispatched.agent_name = Some("fixture-agent".into());
        assert_eq!(raw, crate::models::estimate_message_tokens(&dispatched.messages));
        let body = serde_json::json!({"choices":[{"message":{"content":"ok"}}]});
        assert_eq!(crate::models::extract_usage_or_estimate(&body, raw),
            crate::models::extract_usage_or_estimate(&body, crate::models::estimate_message_tokens(&request.messages)));
        let reported = serde_json::json!({"usage":{"prompt_tokens":19,"completion_tokens":2,"total_tokens":21}});
        assert_eq!(crate::models::extract_usage_or_estimate(&reported, raw),
            crate::models::extract_usage_or_estimate(&reported, u32::MAX));
    }
    #[test]
    fn mentioning_tool_calls_does_not_require_tools() {
        let request: ChatCompletionRequest = serde_json::from_value(serde_json::json!({
            "model":"auto","messages":[{"role":"user","content":"Explain a tool call"}]
        })).unwrap();
        assert!(!build_task_profile(None, &request, None).needs_tools);
    }
    #[test]
    fn actual_tools_are_a_hard_requirement() {
        let request: ChatCompletionRequest = serde_json::from_value(serde_json::json!({
            "model":"auto","messages":[{"role":"user","content":"hello"}],
            "tools":[{"type":"function","function":{"name":"test"}}]
        })).unwrap();
        assert!(build_task_profile(None, &request, None).needs_tools);
    }
}
