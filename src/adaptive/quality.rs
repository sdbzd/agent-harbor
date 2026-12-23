//! 输出质量闸门（`/auto` 专用）。
//!
//! ## 为什么必须存在
//!
//! `/auto` 的候选池是「按内容预判 + 评分」从免费渠道里挑出来的，混着大量
//! 低能力模型。一个复杂问题被分到低能力模型时，上游**仍然返回 HTTP 200**，
//! 只是正文是：
//!
//! - 空正文（模型没答）；
//! - 只有 `reasoning_content`，`finish_reason=length` 且 `content` 为空
//!   （模型把 token 全烧在思考上）；
//! - 同一行 / 同一句 / 同一周期片段无限重复（死循环）。
//!
//! 这三种情况在 HTTP 层全是「成功」。**只看状态码的网关会把它们原样透传
//! 给客户端**，客户端只能自己发现并放弃（Hermes 的「Response Stopped —
//! Repetition Detected」就是客户端侧检测）。本模块把检测前移到网关，让
//! `/auto` 在**提交前**换下一个候选。
//!
//! ⚠️ 不要因为「200 就是成功」删掉本模块。也不要把它挪到 `/v1`：
//! 用户明确要求 `/v1` 的精确匹配语义保持不变。
//!
//! ## 判定规则（保守优先，宁可漏判不可误杀）
//!
//! 1. 空正文：`content` 去空白后为空。
//! 2. 思考耗尽：`finish_reason == "length"` 且 `content` 为空。
//! 3. 重复循环，满足任一：
//!    - 同一行连续出现 ≥ `repeat_threshold` 次（纯标点行不算）；
//!    - 同一句连续出现 ≥ `repeat_threshold` 次（纯标点片段不算）；
//!    - 周期片段（2..=200 字符）连续重复 ≥ `repeat_threshold` 次，且重复段
//!      总长 ≥ `MIN_REPEAT_SPAN`（12 字符）；
//!    - 窗口内唯一字符比例 < 10%（且窗口 ≥ 200 字符）。
//!
//! 阈值全部来自 `routing.quality_guard`，可热加载。

use crate::config::QualityGuardConfig;
use serde_json::Value;

/// 非流式检查的最小长度：太短的文本判定不可靠，会误伤正常短回复。
const MIN_CHECK_CHARS: usize = 100;

/// 周期片段检测的最大周期（字符）。
const MAX_PERIOD: usize = 200;

/// 唯一字符比例检测的窗口下限（字符）。
const MIN_UNIQUE_WINDOW: usize = 200;

/// 唯一字符比例低于该值即判为退化输出。
const MIN_UNIQUE_RATIO: f64 = 0.10;

/// 周期重复至少要覆盖这么多字符才算数。
///
/// ⚠️ 没有这个下限，`repeated_period` 会把「哈哈哈哈哈」这种正常结尾
/// （周期 2、重复 3 次 = 6 字符）误判成死循环。12 字符起才有意义。
const MIN_REPEAT_SPAN: usize = 12;

/// 质量失败原因。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QualityIssue {
    /// 正文为空。
    EmptyContent,
    /// 正文为空，但只产出了思考内容（`finish_reason=length`）。
    ReasoningOnly,
    /// 正文陷入重复循环。
    RepetitionLoop,
}

impl QualityIssue {
    /// 写入 `request_attempts.error_category` 的稳定标识。
    pub fn category(self) -> &'static str {
        match self {
            Self::EmptyContent => "empty_content",
            Self::ReasoningOnly => "reasoning_only",
            Self::RepetitionLoop => "repetition_loop",
        }
    }

    /// 写入日志与 `error_message` 的中文说明。
    pub fn describe(self) -> &'static str {
        match self {
            Self::EmptyContent => "模型返回了空正文",
            Self::ReasoningOnly => "模型只产出思考内容，正文为空且被截断",
            Self::RepetitionLoop => "模型输出陷入重复循环",
        }
    }
}

/// 检测非流式响应体。
///
/// 返回 `None` 表示响应可用；返回 `Some` 表示应换下一个候选。
pub fn detect_response_quality(body: &Value, config: &QualityGuardConfig) -> Option<QualityIssue> {
    if !config.enabled {
        return None;
    }
    let choice = body
        .get("choices")
        .and_then(|choices| choices.as_array())
        .and_then(|choices| choices.first())?;
    let text = choice
        .get("message")
        .and_then(|message| message.get("content"))
        .map(crate::models::content_to_text)
        .unwrap_or_default();
    let finish_reason = choice
        .get("finish_reason")
        .and_then(|value| value.as_str())
        .unwrap_or_default();

    // ⚠️ 工具调用是合法响应，不是「空正文」。
    //
    // 模型返回 `tool_calls` 时，`content` 通常是 `null`（或空串），正文
    // 在 `tool_calls` 里。旧实现只看 `content`，把这类响应判成
    // `EmptyContent` —— 2026-11-14 实测：同一次请求里 4 个候选模型全部
    // `empty_content`，而请求带 `tools`。控制台据此把健康模型显示成
    // 「异常」，用户误以为 key 坏了。
    //
    // 判定顺序：先看 `tool_calls`，非空就放行，不再走空正文/重复检测。
    if choice.get("message").map(has_tool_calls).unwrap_or(false)
        || (body.get("error").is_none_or(Value::is_null)
            && crate::router::core::valid_legacy_function_choice(choice))
    {
        return None;
    }

    if text.trim().is_empty() {
        // 只吐了思考内容（`reasoning_content` / `reasoning`）而正文为空：
        // 这是「思考耗尽」——模型把预算全花在思考上，正文一个字没写。
        // 低能力免费模型在 /auto 里很常见，必须和「纯空响应」区分开。
        let reasoning = choice
            .get("message")
            .and_then(|message| {
                message
                    .get("reasoning_content")
                    .or_else(|| message.get("reasoning"))
            })
            .map(crate::models::content_to_text)
            .unwrap_or_default();
        if !reasoning.trim().is_empty() || finish_reason == "length" {
            return Some(QualityIssue::ReasoningOnly);
        }
        return Some(QualityIssue::EmptyContent);
    }

    detect_repetition(&text, config).map(|_| QualityIssue::RepetitionLoop)
}

/// `value` 上是否带非空 `tool_calls`。
///
/// 非流式传 `message`，流式传 `delta`；两者字段名都是 `tool_calls`。
///
/// ⚠️ 必须判「非空数组」而不是「字段存在」：有些上游会发
/// `"tool_calls": []` 的空占位，那仍然是一次空正文。
fn has_tool_calls(value: &Value) -> bool {
    value
        .get("tool_calls")
        .and_then(|calls| calls.as_array())
        .map(|calls| !calls.is_empty())
        .unwrap_or(false)
}

/// 检测文本是否陷入重复循环。
///
/// 返回命中的重复片段（供日志），没有重复返回 `None`。
pub fn detect_repetition(text: &str, config: &QualityGuardConfig) -> Option<String> {
    if text.chars().count() < MIN_CHECK_CHARS {
        return None;
    }
    let threshold = config.repeat_threshold.max(2) as usize;
    let window = tail(text, config.window_chars);

    if let Some(segment) = repeated_line(&window, threshold) {
        return Some(segment);
    }
    if let Some(segment) = repeated_sentence(&window, threshold) {
        return Some(segment);
    }
    if let Some(segment) = repeated_period(&window, threshold) {
        return Some(segment);
    }
    low_unique_ratio(&window)
}

/// 取文本尾部 `max_chars` 个字符。
fn tail(text: &str, max_chars: usize) -> String {
    let chars: Vec<char> = text.chars().collect();
    if chars.len() <= max_chars {
        return text.to_string();
    }
    chars[chars.len() - max_chars..].iter().collect()
}

/// 同一行连续出现 ≥ `threshold` 次。
///
/// ⚠️ 只有标点/括号的行（`}`、`});`、`---`）不算「重复内容」：
/// 代码块结尾连续三行 `}` 是正常写法，不能当成死循环。
fn repeated_line(window: &str, threshold: usize) -> Option<String> {
    let lines: Vec<&str> = window
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && is_meaningful(line))
        .collect();
    repeated_run(&lines, threshold).map(str::to_string)
}

/// 同一句连续出现 ≥ `threshold` 次。
///
/// 同样过滤纯标点片段，理由见 `repeated_line`。
fn repeated_sentence(window: &str, threshold: usize) -> Option<String> {
    let sentences: Vec<&str> = window
        .split(&['.', '!', '?', '。', '！', '？', '\n'][..])
        .map(str::trim)
        .filter(|sentence| !sentence.is_empty() && is_meaningful(sentence))
        .collect();
    repeated_run(&sentences, threshold).map(str::to_string)
}

/// 片段里是否含字母/数字/汉字。
///
/// 纯标点（`}`、`);`、`---`、`|`）是格式，不是内容，不参与重复判定。
fn is_meaningful(item: &str) -> bool {
    item.chars().any(char::is_alphanumeric)
}

/// 连续相同片段计数。
fn repeated_run<'a>(items: &[&'a str], threshold: usize) -> Option<&'a str> {
    let mut previous: Option<&str> = None;
    let mut run = 0usize;
    for item in items {
        if previous == Some(*item) {
            run += 1;
            if run >= threshold {
                return Some(item);
            }
        } else {
            previous = Some(*item);
            run = 1;
        }
    }
    None
}

/// 周期片段重复：长度 `2..=MAX_PERIOD` 的片段连续重复 ≥ `threshold` 次。
///
/// ⚠️ 重复段总长度必须 ≥ `MIN_REPEAT_SPAN`，否则 2 字符周期重复 3 次
/// （6 字符，如「哈哈哈哈哈哈」）会把正常回复误判成死循环。
fn repeated_period(window: &str, threshold: usize) -> Option<String> {
    let chars: Vec<char> = window.chars().collect();
    for period in 2..=MAX_PERIOD {
        let needed = period * threshold;
        if needed < MIN_REPEAT_SPAN || chars.len() < needed {
            continue;
        }
        let start = chars.len() - needed;
        let segment = &chars[start..start + period];
        let mut repeats = true;
        for offset in 1..threshold {
            let from = start + offset * period;
            if !chars[from..from + period].iter().eq(segment.iter()) {
                repeats = false;
                break;
            }
        }
        if repeats {
            return Some(segment.iter().collect::<String>());
        }
    }
    None
}

/// 唯一字符比例过低（退化输出）。
fn low_unique_ratio(window: &str) -> Option<String> {
    let chars: Vec<char> = window.chars().collect();
    if chars.len() < MIN_UNIQUE_WINDOW {
        return None;
    }
    let unique: std::collections::HashSet<char> = chars.iter().copied().collect();
    let ratio = unique.len() as f64 / chars.len() as f64;
    if ratio < MIN_UNIQUE_RATIO {
        Some(format!("unique_ratio={ratio:.3}"))
    } else {
        None
    }
}

/// 流式累积器：把 SSE 的 `delta.content` 累积起来，供提交前判定。
///
/// 注意：`reasoning_content` 单独累积，不混进正文——思考内容不是正文，
/// 但「正文为空、只有思考」本身是失败信号。
// Stream frames are normalized before this guard. Assemble only legacy call
// fragments; never accept a placeholder, ambiguous type or incomplete JSON.
#[derive(Default)]
struct LegacyFunctionEvidence {
    name: String,
    arguments: String,
    invalid: bool,
    finished: bool,
}
impl LegacyFunctionEvidence {
    fn observe_frame(&mut self, value: &Value) {
        if self.invalid { return; }
        if value.get("error").is_some_and(|v| !v.is_null()) {
            self.invalid = true;
            return;
        }
        // The quality guard currently observes the first choice only. Do not
        // broaden that behavior: newly recognized legacy calls require one
        // explicit, stable canonical choice index 0 throughout. Usage-only
        // frames have no choice and do not affect this evidence.
        let Some(choices) = value.get("choices") else { return; };
        let Some(choices) = choices.as_array() else { self.invalid = true; return; };
        if choices.is_empty() { return; }
        if choices.len() != 1 || choices[0].get("index").and_then(Value::as_u64) != Some(0) {
            self.invalid = true;
            return;
        }
        let choice = &choices[0];
        if crate::router::core::has_meaningful_choice_error(choice) {
            self.invalid = true;
            return;
        }
        let terminal = choice.get("finish_reason").filter(|v| !v.is_null());
        if terminal.is_some_and(|v| v.as_str() == Some("error")) {
            self.invalid = true;
            return;
        }
        if self.finished {
            // Match SSE completion-evidence has_output: nonempty non-role
            // output after a terminal invalidates the previous terminal.
            let later_output = choice.get("delta").and_then(Value::as_object)
                .is_some_and(|delta| delta.iter().any(|(key, value)| {
                    key != "role" && match value {
                        Value::Null => false,
                        Value::String(s) => !s.is_empty(),
                        Value::Array(a) => !a.is_empty(),
                        Value::Object(o) => !o.is_empty(),
                        _ => true,
                    }
                }));
            if later_output || terminal.is_some_and(|v| v.as_str() != Some("function_call")) {
                self.invalid = true;
            }
            // No accumulation after the terminal, including harmless empty
            // and role-only frames; usage-only frames already returned above.
            return;
        }
        let call = choice.pointer("/delta/function_call").filter(|v| !v.is_null());
        if let Some(call) = call {
            if !call.is_object() { self.invalid = true; return; }
            for (field, target, cap) in [
                ("name", &mut self.name, 256usize),
                ("arguments", &mut self.arguments, 4 * 1024 * 1024usize),
            ] {
                match call.get(field) {
                    None | Some(Value::Null) => {}
                    Some(Value::String(fragment)) if target.len().saturating_add(fragment.len()) <= cap => target.push_str(fragment),
                    _ => { self.invalid = true; return; }
                }
            }
        }
        if let Some(reason) = terminal {
            self.finished = reason.as_str() == Some("function_call");
            if !self.finished { self.invalid = true; }
        }
    }
    fn valid(&self) -> bool {
        !self.invalid && self.finished
            && crate::router::core::valid_legacy_function_parts(&self.name, &self.arguments)
    }
}

pub struct StreamQualityGuard {
    config: QualityGuardConfig,
    text: String,
    reasoning: String,
    pending: String,
    decided: bool,
    /// 是否收到过工具调用帧。
    ///
    /// ⚠️ 没有这个字段，模型直接给 `tool_calls`（`content` 为 `null`）的
    /// 流式响应会被 `finish()` 判成空正文。见 `finish()` 的注释。
    has_tool_calls: bool,
    legacy_function: LegacyFunctionEvidence,
}

impl StreamQualityGuard {
    pub fn new(config: QualityGuardConfig) -> Self {
        Self {
            config,
            text: String::new(),
            reasoning: String::new(),
            pending: String::new(),
            decided: false,
            has_tool_calls: false,
            legacy_function: LegacyFunctionEvidence::default(),
        }
    }

    /// 喂一个原始 SSE chunk；返回 `Some` 表示已判定为质量问题。
    ///
    /// 只处理完整的行：不完整的行留在 `pending` 里，等下一个 chunk。
    pub fn push(&mut self, chunk: &[u8]) -> Option<QualityIssue> {
        if !self.config.enabled || self.decided {
            return None;
        }
        self.pending.push_str(&String::from_utf8_lossy(chunk));
        let mut consumed = 0usize;
        let mut content = String::new();
        let mut reasoning = String::new();
        let mut saw_tool_calls = false;
        for line in self.pending.split_inclusive('\n') {
            if !line.ends_with('\n') {
                break; // 不完整行，留到下一批
            }
            consumed += line.len();
            let (delta, reasoning_delta, tool_calls) = line_deltas(line, &mut self.legacy_function);
            content.push_str(&delta);
            reasoning.push_str(&reasoning_delta);
            saw_tool_calls |= tool_calls;
        }
        if consumed > 0 {
            self.pending.drain(..consumed);
        }
        self.text.push_str(&content);
        self.reasoning.push_str(&reasoning);
        self.has_tool_calls |= saw_tool_calls;

        if self.text.chars().count() < MIN_CHECK_CHARS {
            return None;
        }
        if let Some(segment) = detect_repetition(&self.text, &self.config) {
            self.decided = true;
            tracing::warn!(
                stage = "quality_repetition",
                segment = %segment,
                chars = self.text.chars().count(),
                "Streaming output entered a repetition loop"
            );
            return Some(QualityIssue::RepetitionLoop);
        }
        None
    }

    /// 缓冲是否已够（正文达到 `min_chars`，可以提交）。
    ///
    /// ⚠️ 必须同时攒够 `window_chars`（重复检测窗口），不能只攒 `min_chars`。
    /// 旧实现只按 `min_chars`（500）提交，而 `detect_repetition` 只拿
    /// `tail(text, window_chars)` —— 缓冲只有 500 字时，窗口实际只有 500 字，
    /// 第 500 字之后的重复（低能力模型最常见的死循环形态）完全看不到。
    /// 实测今日 `repetition_loop` 249 次，几乎都发生在提交后的正文里。
    /// 现在攒够 `max(min_chars, window_chars)` 再提交，闸门覆盖完整窗口；
    /// `max_wait_ms` 的到点提交仍然保留，慢流不会因此被拖住。
    pub fn is_ready(&self) -> bool {
        self.text.chars().count() >= self.config.min_chars.max(self.config.window_chars)
    }

    /// 流结束时调用：正文为空 → 空正文 / 思考耗尽。
    pub fn finish(&mut self) -> Option<QualityIssue> {
        if !self.config.enabled || self.decided {
            return None;
        }
        self.decided = true;
        if self.text.trim().is_empty() {
            // ⚠️ 工具调用是合法响应：`content` 为空、`tool_calls` 有值。
            //
            // 不先判这个，所有「直接给工具调用」的模型都会被判成空正文。
            // 2026-11-14 实测：带 `tools` 的流式请求里，4 个候选模型全部
            // 被判 `empty_content`，成功率被拉低，控制台把它们显示成
            // 「异常」——而网关自己的 `/admin/models/available` 说它们
            // 全是 `available`。工具调用不是失败，是正常响应。
            if self.has_tool_calls || self.legacy_function.valid() {
                return None;
            }
            if !self.reasoning.trim().is_empty() {
                return Some(QualityIssue::ReasoningOnly);
            }
            return Some(QualityIssue::EmptyContent);
        }
        detect_repetition(&self.text, &self.config).map(|_| QualityIssue::RepetitionLoop)
    }

    /// 已累积的正文。
    pub fn text(&self) -> &str {
        &self.text
    }
}

/// 从 SSE 行里提取 `(delta.content, delta.reasoning_content, 是否带工具调用)`。
///
/// 第三个返回值是 `tool_calls` 非空，不是 `content` 非空。模型直接给工具
/// 调用时 `content` 是 `null`、`tool_calls` 才有值 —— 忽略它会把合法响应
/// 判成空正文（见 `finish()` 的注释）。
fn line_deltas(line: &str, legacy: &mut LegacyFunctionEvidence) -> (String, String, bool) {
    let line = line.trim();
    let Some(payload) = line.strip_prefix("data:") else {
        return (String::new(), String::new(), false);
    };
    let payload = payload.trim();
    if payload.is_empty() || payload == "[DONE]" {
        return (String::new(), String::new(), false);
    }
    let Ok(value) = serde_json::from_str::<Value>(payload) else {
        return (String::new(), String::new(), false);
    };
    legacy.observe_frame(&value);
    let delta = value.get("choices").and_then(|choices| choices.get(0))
        .and_then(|choice| choice.get("delta"));
    let Some(delta) = delta else {
        return (String::new(), String::new(), false);
    };
    let content = delta
        .get("content")
        .map(crate::models::content_to_text)
        .unwrap_or_default();
    let reasoning = delta
        .get("reasoning_content")
        .map(crate::models::content_to_text)
        .unwrap_or_default();
    (content, reasoning, has_tool_calls(delta))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> QualityGuardConfig {
        QualityGuardConfig {
            enabled: true,
            min_chars: 500,
            repeat_threshold: 3,
            window_chars: 2000,
            max_wait_ms: 800,
        }
    }

    fn response(content: &str, finish_reason: &str) -> serde_json::Value {
        serde_json::json!({
            "choices": [{
                "message": { "role": "assistant", "content": content },
                "finish_reason": finish_reason
            }]
        })
    }

    #[test]
    fn empty_content_is_rejected() {
        let body = response("", "stop");
        assert_eq!(
            detect_response_quality(&body, &config()),
            Some(QualityIssue::EmptyContent)
        );
    }

    #[test]
    fn whitespace_content_is_rejected() {
        let body = response("   \n\t ", "stop");
        assert_eq!(
            detect_response_quality(&body, &config()),
            Some(QualityIssue::EmptyContent)
        );
    }

    #[test]
    fn reasoning_only_is_rejected() {
        let body = response("", "length");
        assert_eq!(
            detect_response_quality(&body, &config()),
            Some(QualityIssue::ReasoningOnly)
        );
    }

    #[test]
    fn normal_answer_passes() {
        let body = response(
            "Here is a short answer that explains the problem in one sentence.",
            "stop",
        );
        assert_eq!(detect_response_quality(&body, &config()), None);
    }

    #[test]
    fn repeated_line_is_detected() {
        let line = "I am still thinking about this problem.";
        let text = std::iter::repeat(line).take(20).collect::<Vec<_>>().join("\n");
        assert!(detect_repetition(&text, &config()).is_some());
    }

    #[test]
    fn repeated_sentence_is_detected() {
        let sentence = "Let me think about this step by step. ";
        let text = sentence.repeat(30);
        assert!(detect_repetition(&text, &config()).is_some());
    }

    #[test]
    fn repeated_period_is_detected() {
        let text = "abc123".repeat(200);
        assert!(detect_repetition(&text, &config()).is_some());
    }

    #[test]
    fn low_unique_ratio_is_detected() {
        let text = "a".repeat(1500);
        assert!(detect_repetition(&text, &config()).is_some());
    }

    #[test]
    fn normal_long_text_is_not_rejected() {
        let text = "This is a normal paragraph with a variety of words. \
                    It continues with different sentences and different characters. \
                    The quick brown fox jumps over the lazy dog. \
                    Numbers 1234567890 and symbols !@#$%^&*() also appear here. \
                    Nothing repeats three times in a row.";
        assert!(detect_repetition(text, &config()).is_none());
    }

    #[test]
    fn disabled_guard_passes_everything() {
        let mut config = config();
        config.enabled = false;
        let body = response("", "stop");
        assert_eq!(detect_response_quality(&body, &config), None);
    }

    #[test]
    fn stream_guard_accumulates_content() {
        let mut guard = StreamQualityGuard::new(config());
        let chunk = b"data: {\"choices\":[{\"delta\":{\"content\":\"Hello \"}}]}\n\n";
        assert!(guard.push(chunk).is_none());
        assert!(guard.text().contains("Hello"));
        assert!(!guard.is_ready());
    }

    #[test]
    fn stream_guard_detects_repetition() {
        let mut guard = StreamQualityGuard::new(config());
        let mut detected = None;
        for _ in 0..200 {
            let chunk = b"data: {\"choices\":[{\"delta\":{\"content\":\"spam spam spam \"}}]}\n\n";
            if let Some(issue) = guard.push(chunk) {
                detected = Some(issue);
                break;
            }
        }
        assert_eq!(detected, Some(QualityIssue::RepetitionLoop));
    }

    #[test]
    fn stream_guard_reports_empty_content_on_finish() {
        let mut guard = StreamQualityGuard::new(config());
        let chunk = b"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\"}}]}\n\n";
        assert!(guard.push(chunk).is_none());
        assert_eq!(guard.finish(), Some(QualityIssue::EmptyContent));
    }

    #[test]
    fn stream_guard_reports_reasoning_only_on_finish() {
        let mut guard = StreamQualityGuard::new(config());
        let chunk = b"data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"thinking\"}}]}\n\n";
        assert!(guard.push(chunk).is_none());
        assert_eq!(guard.finish(), Some(QualityIssue::ReasoningOnly));
    }

    #[test]
    fn stream_guard_handles_split_lines() {
        let mut guard = StreamQualityGuard::new(config());
        let full = b"data: {\"choices\":[{\"delta\":{\"content\":\"Hello\"}}]}\n\n";
        let (head, tail) = full.split_at(10);
        assert!(guard.push(head).is_none());
        assert!(guard.push(tail).is_none());
        assert!(guard.text().contains("Hello"));
    }

    /// 真实代码块结尾常见连续 3 行 `}`（缩进不同，`trim()` 后相同）。
    /// 这不是重复循环 —— 不能误杀。
    #[test]
    fn code_block_closing_braces_not_flagged() {
        let text = "fn main() {\n    let mut total = 0;\n    for i in 0..10 {\n        total += i;\n    }\n    println!(\"{}\", total);\n    if total > 0 {\n        if total < 100 {\n            println!(\"small\");\n        }\n    }\n}\n";
        assert!(text.chars().count() > 100, "测试文本必须超过 MIN_CHECK_CHARS");
        assert!(detect_repetition(text, &config()).is_none());
    }

    /// 正常中文回复里的「哈哈哈哈」不是重复循环。
    #[test]
    fn laughter_not_flagged() {
        let text = "今天开会的时候同事讲了一个特别冷的笑话，说程序员最怕的不是 bug，而是产品经理改需求，我本来想绷住，结果没忍住，从会议室一路笑到工位，中间喝水都差点呛到，同事问我怎么了，我说不出来，只能继续笑，后来整个办公室都跟着笑，气氛特别好，连老板都过来问我们在干什么，我们只好一起笑，哈哈哈哈哈哈哈哈。";
        assert!(text.chars().count() > 100, "测试文本必须超过 MIN_CHECK_CHARS");
        assert!(detect_repetition(text, &config()).is_none());
    }

    /// 工具调用是合法响应：`content` 为空、`tool_calls` 有值。
    ///
    /// 2026-11-14 的误判：带 `tools` 的请求里模型直接给工具调用，`content`
    /// 是 `null`，旧实现判成 `empty_content`，把健康模型的成功率拉低，
    /// 控制台据此显示「异常」。这里锁死「非空 tool_calls 必须放行」。
    #[test]
    fn tool_call_response_passes() {
        let body = serde_json::json!({
            "choices": [{
                "message": {
                    "role": "assistant",
                    "content": null,
                    "tool_calls": [{
                        "id": "call_1",
                        "type": "function",
                        "function": { "name": "get_weather", "arguments": "{\"city\":\"Tokyo\"}" }
                    }]
                },
                "finish_reason": "tool_calls"
            }]
        });
        assert_eq!(detect_response_quality(&body, &config()), None);
    }

    /// 空的 `tool_calls` 数组不是工具调用，仍然是空正文。
    ///
    /// 有些上游会发 `"tool_calls": []` 占位；判「非空数组」而不是「字段
    /// 存在」，就是为了不放过这种空响应。
    #[test]
    fn empty_tool_calls_array_is_still_rejected() {
        let body = serde_json::json!({
            "choices": [{
                "message": { "role": "assistant", "content": "", "tool_calls": [] },
                "finish_reason": "stop"
            }]
        });
        assert_eq!(
            detect_response_quality(&body, &config()),
            Some(QualityIssue::EmptyContent)
        );
    }

    /// 流式：只有工具调用帧、没有正文帧，`finish()` 必须放行。
    ///
    /// 这是真实 SSE 的形状：`content: null` + `tool_calls: [...]`。
    #[test]
    fn stream_guard_passes_tool_calls() {
        let mut guard = StreamQualityGuard::new(config());
        let chunk = b"data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"get_weather\",\"arguments\":\"{}\"}}]}}]}\n\n";
        assert!(guard.push(chunk).is_none());
        assert_eq!(guard.finish(), None);
    }

    /// 流式：先文字后工具调用，正文非空，照常放行。
    #[test]
    fn stream_guard_text_then_tool_call_passes() {
        let mut guard = StreamQualityGuard::new(config());
        let text = b"data: {\"choices\":[{\"delta\":{\"content\":\"Let me check the weather.\"}}]}\n\n";
        assert!(guard.push(text).is_none());
        let tool = b"data: {\"choices\":[{\"delta\":{\"content\":null,\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"type\":\"function\",\"function\":{\"name\":\"get_weather\",\"arguments\":\"{}\"}}]}}]}\n\n";
        assert!(guard.push(tool).is_none());
        assert_eq!(guard.finish(), None);
    }
}

#[cfg(test)]
mod legacy_function_quality_tests {
    use super::*;
    fn feed_frame(guard: &mut StreamQualityGuard, frame: Value) {
        let frame = format!("data: {}\n\n", frame);
        assert!(guard.push(frame.as_bytes()).is_none());
    }
    fn feed(guard: &mut StreamQualityGuard, mut choice: Value) {
        choice["index"] = serde_json::json!(0);
        feed_frame(guard, serde_json::json!({"choices":[choice]}));
    }
    #[test]
    fn legacy_nonstream_quality_requires_complete_named_object() {
        let cfg = QualityGuardConfig { enabled: true, min_chars: 500, repeat_threshold: 3, window_chars: 2000, max_wait_ms: 800 };
        for (call, finish, accepted) in [
            (serde_json::json!({"name":"lookup","arguments":"{}"}), "function_call", true),
            (serde_json::json!({"name":"","arguments":""}), "function_call", false),
            (serde_json::json!({"name":"lookup","arguments":"{"}), "function_call", false),
            (serde_json::json!({"name":"lookup","arguments":"[]"}), "function_call", false),
            (serde_json::Value::Null, "function_call", false),
            (serde_json::json!({"name":"lookup","arguments":"{}"}), "error", false),
        ] {
            let body = serde_json::json!({"choices":[{"message":{"content":null,"function_call":call},"finish_reason":finish}]});
            assert_eq!(detect_response_quality(&body, &cfg).is_none(), accepted, "{body}");
        }
    }

    #[test]
    fn legacy_nonstream_does_not_promote_error_payloads() {
        let cfg = QualityGuardConfig { enabled: true, min_chars: 500, repeat_threshold: 3, window_chars: 2000, max_wait_ms: 800 };
        let mut body = serde_json::json!({"choices":[{"message":{"content":null,"function_call":{"name":"lookup","arguments":"{}"}},"finish_reason":"function_call"}]});
        assert!(detect_response_quality(&body, &cfg).is_none());
        body["choices"][0]["error"] = serde_json::json!({"message":"upstream error"});
        assert!(detect_response_quality(&body, &cfg).is_some());
        body["choices"][0]["error"] = serde_json::Value::Null;
        body["error"] = serde_json::json!({"message":"upstream error"});
        assert!(detect_response_quality(&body, &cfg).is_some());
    }

    #[test]
    fn legacy_fragment_assembly_requires_terminal_named_object() {
        for (name, a, b, terminal, accepted) in [
            ("lookup", "{\"city\":", "\"Tokyo\"}", "function_call", true),
            ("lookup", "{", "}", "function_call", true),
            ("", "", "", "function_call", false),
            ("lookup", "{", "", "function_call", false),
            ("lookup", "[", "]", "function_call", false),
            ("lookup", "{", "}", "error", false),
            ("lookup", "{", "}", "stop", false),
        ] {
            let mut guard = StreamQualityGuard::new(QualityGuardConfig { enabled: true, min_chars: 500, repeat_threshold: 3, window_chars: 2000, max_wait_ms: 800 });
            feed(&mut guard, serde_json::json!({"delta":{"content":null,"function_call":{"name":name,"arguments":a}}}));
            feed(&mut guard, serde_json::json!({"delta":{"function_call":{"arguments":b}}}));
            feed(&mut guard, serde_json::json!({"delta":{},"finish_reason":terminal}));
            assert_eq!(guard.finish().is_none(), accepted, "{name} {a} {b} {terminal}");
        }
    }

    #[test]
    fn legacy_stream_rejects_ambiguous_choice_and_stale_terminal() {
        let cfg = || QualityGuardConfig { enabled: true, min_chars: 500, repeat_threshold: 3, window_chars: 2000, max_wait_ms: 800 };
        let name = serde_json::json!({"index":0,"delta":{"function_call":{"name":"lookup"}}});
        let args = serde_json::json!({"index":0,"delta":{"function_call":{"arguments":"{}"}}});
        let terminal = serde_json::json!({"index":0,"delta":{},"finish_reason":"function_call"});
        let mut other = args.clone(); other["index"] = serde_json::json!(1);
        let mut missing = args.clone(); missing.as_object_mut().unwrap().remove("index");
        let mut nested = terminal.clone(); nested["error"] = serde_json::json!({"message":"upstream error"});
        let cases = [
            vec![serde_json::json!({"choices":[name.clone()]}), serde_json::json!({"choices":[other.clone()]}), serde_json::json!({"choices":[terminal.clone()]})],
            vec![serde_json::json!({"choices":[name.clone(),other.clone()]}), serde_json::json!({"choices":[other.clone(),args.clone()]}), serde_json::json!({"choices":[terminal.clone()]})],
            vec![serde_json::json!({"choices":[name.clone()]}), serde_json::json!({"choices":[missing]}), serde_json::json!({"choices":[terminal.clone()]})],
            vec![serde_json::json!({"choices":[name.clone()]}), serde_json::json!({"choices":[terminal.clone()]}), serde_json::json!({"choices":[args.clone()]})],
            vec![serde_json::json!({"choices":[name.clone()]}), serde_json::json!({"choices":[args.clone()]}), serde_json::json!({"choices":[nested]})],
            vec![serde_json::json!({"choices":[name.clone()]}), serde_json::json!({"choices":[args.clone()]}), serde_json::json!({"choices":[terminal.clone()],"error":{"message":"upstream error"}})],
            vec![serde_json::json!({"choices":[name.clone()]}), serde_json::json!({"choices":[args.clone()]})],
        ];
        for frames in cases {
            let mut guard = StreamQualityGuard::new(cfg());
            for frame in frames { feed_frame(&mut guard, frame); }
            assert!(guard.push(b"data: [DONE]\n\n").is_none());
            assert!(guard.finish().is_some());
        }
        let mut guard = StreamQualityGuard::new(cfg());
        feed(&mut guard, serde_json::json!({"delta":{"function_call":{"name":"look","arguments":"{"}}}));
        feed(&mut guard, serde_json::json!({"delta":{"function_call":{"name":"up","arguments":"}"}}}));
        feed_frame(&mut guard, serde_json::json!({"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":3}}));
        feed_frame(&mut guard, serde_json::json!({"choices":[terminal.clone()]}));
        assert!(guard.finish().is_none());

        let mut guard = StreamQualityGuard::new(cfg());
        feed(&mut guard, serde_json::json!({"delta":{"function_call":{"name":"x".repeat(257),"arguments":"{}"}}}));
        feed_frame(&mut guard, serde_json::json!({"choices":[terminal.clone()]}));
        assert!(guard.finish().is_some());
        // Exercise argument cap directly without allocating an additional huge SSE frame.
        let mut evidence = LegacyFunctionEvidence::default();
        evidence.arguments = " ".repeat(4 * 1024 * 1024);
        evidence.observe_frame(&serde_json::json!({"choices":[{"index":0,"delta":{"function_call":{"name":"lookup","arguments":"{}"}}}]}));
        assert!(evidence.invalid && !evidence.valid());
    }

    #[test]
    fn legacy_terminal_rejects_later_nonrole_output_but_allows_metadata() {
        let cfg = || QualityGuardConfig { enabled: true, min_chars: 500, repeat_threshold: 3, window_chars: 2000, max_wait_ms: 800 };
        for (delta, accepted) in [
            (serde_json::json!({"reasoning_content":"late thinking"}), false),
            (serde_json::json!({"vendor_extension":{"value":1}}), false),
            (serde_json::json!({"vendor_extension":false}), false),
            (serde_json::json!({"role":"assistant"}), true),
            (serde_json::json!({}), true),
            (serde_json::json!({"content":null,"reasoning_content":"","vendor_extension":[],"other":{}}), true),
        ] {
            let mut guard = StreamQualityGuard::new(cfg());
            feed(&mut guard, serde_json::json!({"delta":{"function_call":{"name":"lookup","arguments":"{}"}}}));
            feed(&mut guard, serde_json::json!({"delta":{},"finish_reason":"function_call"}));
            feed(&mut guard, serde_json::json!({"delta":delta}));
            feed_frame(&mut guard, serde_json::json!({"choices":[],"usage":{"prompt_tokens":7,"completion_tokens":3}}));
            assert!(guard.push(b"data: [DONE]\n\n").is_none());
            assert_eq!(guard.finish().is_none(), accepted, "late output must not inherit stale terminal");
        }
    }
}
