//! 上下文压缩（RTK 引擎）：对入站请求里的大块工具输出做 token 压缩。
//!
//! 设计原则（2026-11-30 方案 A，用户裁定）：
//! - **只压 `role=tool` 的文本内容**：system/assistant/user 一律不动；
//!   文件读取/代码内容识别为「锚点型」内容也不动（arxiv 2607.12161 实测：
//!   压缩破坏 verbatim edit 锚点会让 patch 失败率翻倍）。
//! - **尽力而为**：rtk 子进程不存在/超时/崩溃 → 原文透传，绝不阻断请求。
//! - **路径可配置**：`context_compression.command`（config.yaml），不写死。
//! - **最小阈值**：`min_message_tokens` 以下的块不值得一次子进程开销。
//!
//! rtk 1.2.1 实测（Apache-2.0 oss 版）：550 行重复日志 → 19 行摘要；
//! stdin 模式可用（省去临时文件）。子命令按内容启发式选择：
//! 测试/构建日志 → `log`（dedup+摘要）；JSON → `json --keys-only`；其余 → `log` 兜底。

use crate::models::{ChatCompletionRequest, ChatMessage};
use std::sync::Arc;
use tokio::process::Command;
use tokio::io::AsyncReadExt;
use std::sync::atomic::{AtomicU64, Ordering};

static ATTEMPTS: AtomicU64 = AtomicU64::new(0);
static COMPRESSED: AtomicU64 = AtomicU64::new(0);
static ORIGINAL_CHARS: AtomicU64 = AtomicU64::new(0);
static SAVED_CHARS: AtomicU64 = AtomicU64::new(0);
static TOTAL_MS: AtomicU64 = AtomicU64::new(0);
static CACHE_HITS: AtomicU64 = AtomicU64::new(0);
static VERIFIED_NO_BENEFIT_DUPLICATE_SKIPS: AtomicU64 = AtomicU64::new(0);
static BUSY_SKIPS: AtomicU64 = AtomicU64::new(0);
static PROCESS_STARTS: AtomicU64 = AtomicU64::new(0);
static TIMEOUTS: AtomicU64 = AtomicU64::new(0);
static OUTPUT_LIMIT: AtomicU64 = AtomicU64::new(0);
static EXIT_FAILURES: AtomicU64 = AtomicU64::new(0);
static IO_FAILURES: AtomicU64 = AtomicU64::new(0);
static OVERSIZE_SKIPS: AtomicU64 = AtomicU64::new(0);
static RTK_SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);

// Opt-in, process-local, exact input matching. Count both original and result
// bytes against the bound; no cache entries or content are written to disk.
const CACHE_BYTES: usize = 8 * 1024 * 1024;
const CACHE_ENTRIES: usize = 128;
const CACHE_ITEM_BYTES: usize = 512 * 1024;
const CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(300);
struct CacheEntry {
    command: String,
    input: String,
    output: String,
    inserted: std::time::Instant,
}
impl CacheEntry {
    fn bytes(&self) -> usize { self.command.len() + self.input.len() + self.output.len() }
}
static CACHE: std::sync::LazyLock<parking_lot::Mutex<std::collections::VecDeque<CacheEntry>>> =
    std::sync::LazyLock::new(|| parking_lot::Mutex::new(std::collections::VecDeque::new()));

fn cache_get(command: &str, input: &str) -> Option<String> {
    let mut cache = CACHE.lock();
    cache.retain(|e| e.inserted.elapsed() < CACHE_TTL);
    let pos = cache.iter().position(|e| e.command == command && e.input == input)?;
    let entry = cache.remove(pos)?;
    let output = entry.output.clone();
    cache.push_back(entry);
    Some(output)
}
fn cache_put(command: &str, input: &str, output: &str) {
    if command.len().saturating_add(input.len()).saturating_add(output.len()) > CACHE_ITEM_BYTES
        || output.is_empty() || output.len() >= input.len() { return; }
    let mut cache = CACHE.lock();
    cache.retain(|e| e.inserted.elapsed() < CACHE_TTL && !(e.command == command && e.input == input));
    let entry = CacheEntry { command: command.into(), input: input.into(), output: output.into(), inserted: std::time::Instant::now() };
    let mut bytes: usize = cache.iter().map(CacheEntry::bytes).sum();
    while cache.len() >= CACHE_ENTRIES || bytes + entry.bytes() > CACHE_BYTES {
        if let Some(old) = cache.pop_front() { bytes -= old.bytes(); } else { break; }
    }
    cache.push_back(entry);
}
/// Remove a temporary tool-output file even if its request future is cancelled.
struct TempOutput(std::path::PathBuf);
impl Drop for TempOutput {
    fn drop(&mut self) { let _ = std::fs::remove_file(&self.0); }
}

/// Process-local observations, never exact tokenizer or upstream billing totals.
pub fn metrics_snapshot() -> serde_json::Value {
    let original = ORIGINAL_CHARS.load(Ordering::Relaxed);
    let saved = SAVED_CHARS.load(Ordering::Relaxed);
    serde_json::json!({
        "scope": "since_process_start",
        "attempts": ATTEMPTS.load(Ordering::Relaxed),
        "cache_hits": CACHE_HITS.load(Ordering::Relaxed),
        "verified_no_benefit_duplicate_skips": VERIFIED_NO_BENEFIT_DUPLICATE_SKIPS.load(Ordering::Relaxed),
        "rtk_process_starts": PROCESS_STARTS.load(Ordering::Relaxed),
        "busy_skips": BUSY_SKIPS.load(Ordering::Relaxed),
        "timeouts": TIMEOUTS.load(Ordering::Relaxed),
        "output_limit": OUTPUT_LIMIT.load(Ordering::Relaxed),
        "exit_failures": EXIT_FAILURES.load(Ordering::Relaxed),
        "io_failures": IO_FAILURES.load(Ordering::Relaxed),
        "oversize_skips": OVERSIZE_SKIPS.load(Ordering::Relaxed),
        "compressed_blocks": COMPRESSED.load(Ordering::Relaxed),
        "original_chars_compressed_blocks": original,
        "saved_chars": saved,
        "estimated_saved_tokens_chars_div_4": saved / 4,
        "saved_percent": if original > 0 { Some(100.0 * saved as f64 / original as f64) } else { None },
        "total_completed_attempt_ms": TOTAL_MS.load(Ordering::Relaxed),
    })
}

/// 内容分类结果：决定喂给 rtk 哪个子命令。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContentKind {
    /// 日志/测试/构建输出（多行重复文本）→ `log`
    Log,
    /// JSON（对象/数组开头且能解析）→ `json --keys-only`
    Json,
}

/// 启发式内容分类。宁可归 Log 兜底，也不要把非 JSON 判成 Json。
pub fn classify(text: &str) -> ContentKind {
    let t = text.trim_start();
    if (t.starts_with('{') || t.starts_with('[')) && serde_json::from_str::<serde_json::Value>(t).is_ok()
    {
        ContentKind::Json
    } else {
        ContentKind::Log
    }
}

/// 是否「锚点型」内容——压缩会破坏下游使用的内容，一律跳过：
/// - 看起来是文件路径 + 行号的编辑器输出（`src/foo.rs:12`）
/// - diff 格式（--- / +++ / @@）
/// - 代码围栏/缩进代码块占比高（粗判：行均含 `{`/`}`/`;`/`fn `/`=>`）
/// - 显式标记（调用方用 `<!-- no-compress -->` 开头声明不压）
pub fn is_anchor_like(text: &str) -> bool {
    if text.contains("no-compress") {
        return true;
    }
    let lines: Vec<&str> = text.lines().collect();
    if lines.is_empty() {
        return false;
    }
    let diff_markers = lines
        .iter()
        .filter(|l| l.starts_with("--- ") || l.starts_with("+++ ") || l.starts_with("@@ "))
        .count();
    if diff_markers >= 2 {
        return true;
    }
    // 代码特征行占比 > 40% → 视为源码/文件内容
    let code_like = lines
        .iter()
        .filter(|l| {
            let t = l.trim();
            t.contains('{') || t.contains('}') || t.contains(';') || t.starts_with("fn ")
                || t.contains("=>") || t.starts_with("import ") || t.starts_with("use ")
        })
        .count();
    code_like * 10 > lines.len() * 4
}

/// 粗略 token 估算（≈ chars/4，英文偏准、中文偏保守——阈值场景够用）。
pub fn est_tokens(text: &str) -> u32 {
    (text.chars().count() as u32) / 4
}

/// 对单个文本块执行 rtk 压缩。任何失败都返回原文（尽力而为）。
///
/// rtk 1.2.1 的子命令 stdin 支持不一致（实测：`log` 支持省略文件参数读 stdin，
/// `json` 必须给文件路径）——统一策略：写 `%TEMP%` 临时文件、传路径，跑完即删。
/// 这也顺带规避了 Windows 管道的编码坑。
pub async fn compress_text(command: &str, text: &str, timeout_secs: u64) -> String {
    compress_text_observed(command, text, timeout_secs).await.output
}

/// Only a completed successful child with valid unchanged output certifies
/// no benefit. Failed, busy, timed out, invalid and empty results never do.
struct TextCompression {
    output: String,
    verified_unchanged: bool,
}

impl TextCompression {
    fn passthrough(text: &str) -> Self {
        Self { output: text.to_string(), verified_unchanged: false }
    }

    fn completed(text: &str, bytes: Vec<u8>) -> Self {
        let Ok(s) = String::from_utf8(bytes) else { return Self::passthrough(text); };
        let s = s.trim_end();
        if s.is_empty() || s.len() >= text.len() {
            Self { output: text.to_string(), verified_unchanged: !s.is_empty() && s == text }
        } else {
            Self { output: s.to_string(), verified_unchanged: false }
        }
    }
}

async fn compress_text_observed(command: &str, text: &str, timeout_secs: u64) -> TextCompression {
    if text.trim().is_empty() || text.len() > CACHE_ITEM_BYTES || classify(text) == ContentKind::Json || is_anchor_like(text) {
        return TextCompression::passthrough(text);
    }
    let Ok(_slot) = RTK_SLOTS.try_acquire() else {
        BUSY_SKIPS.fetch_add(1, Ordering::Relaxed);
        return TextCompression::passthrough(text);
    };
    let (sub, mut args) = match classify(text) {
        // --keys-only 只留结构不留值：上下文里通常只需要知道「这坨 JSON 长什么样」
        ContentKind::Json => ("json", vec!["--keys-only".to_string()]),
        ContentKind::Log => ("log", vec![]),
    };
    // Unique exclusive file creation, restricted permissions on Unix.
    let path = std::env::temp_dir().join(format!("fgw_rtk_{}.txt", uuid::Uuid::new_v4()));
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let Ok(mut file) = options.open(&path) else { return TextCompression::passthrough(text); };
    let temp = TempOutput(path);
    use std::io::Write;
    if file.write_all(text.as_bytes()).is_err() { return TextCompression::passthrough(text); }
    drop(file);
    args.push(temp.0.to_string_lossy().into_owned());
    let mut process = Command::new(command);
    #[cfg(windows)]
    process.creation_flags(0x08000000); // CREATE_NO_WINDOW
    let mut child = match process
        .arg(sub)
        .args(&args)
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .kill_on_drop(true)
        .spawn() {
        Ok(child) => child,
        Err(_) => {
            tracing::warn!(stage = "rtk_spawn_failed", "RTK unavailable; passing through");
            return TextCompression::passthrough(text);
        }
    };
    PROCESS_STARTS.fetch_add(1, Ordering::Relaxed);
    let Some(stdout) = child.stdout.take() else { return TextCompression::passthrough(text); };
    // Bound child stdout by input size: anything larger cannot save context.
    let limit = text.len() as u64 + 1;
    let output = tokio::time::timeout(std::time::Duration::from_secs(timeout_secs), async {
        let mut bytes = Vec::new();
        stdout.take(limit).read_to_end(&mut bytes).await?;
        if bytes.len() as u64 >= limit { return Ok::<_, std::io::Error>(Err("output_limit")); }
        let status = child.wait().await?;
        Ok(if status.success() { Ok(bytes) } else { Err("exit_failure") })
    }).await;
    let bytes = match output {
        Ok(Ok(Ok(bytes))) => bytes,
        failed => {
            let (reason,counter) = match failed {
                Err(_) => ("timeout",&TIMEOUTS),
                Ok(Err(_)) => ("io_failure",&IO_FAILURES),
                Ok(Ok(Err("output_limit"))) => ("output_limit",&OUTPUT_LIMIT),
                _ => ("exit_failure",&EXIT_FAILURES),
            };
            let count = counter.fetch_add(1, Ordering::Relaxed)+1;
            let _ = child.kill().await;
            // Report the first occurrence and powers of two; keep exact counters.
            if count.is_power_of_two() {
                tracing::warn!(stage="rtk_passthrough",reason,count,"RTK returned original text");
            }
            return TextCompression::passthrough(text);
        }
    };
    TextCompression::completed(text, bytes)
}

/// 压缩请求的 messages（就地替换满足条件的 tool 文本块）。
/// 返回 (新请求, 压缩统计: 替换块数, 原始 chars, 压缩后 chars)。
pub async fn compress_request(
    cfg_command: &str,
    min_tokens: u32,
    timeout_secs: u64,
    request: &ChatCompletionRequest,
) -> (ChatCompletionRequest, usize, usize, usize) {
    let (request, _, replaced, before, after) = compress_request_with_stats(cfg_command, min_tokens, timeout_secs, request).await;
    (request, replaced, before, after)
}

/// Includes selected tool observations, including unsuccessful or ineffective
/// compression and request-local confirmed-no-benefit duplicate skips.
pub async fn compress_request_with_stats(
    cfg_command: &str,
    min_tokens: u32,
    timeout_secs: u64,
    request: &ChatCompletionRequest,
) -> (ChatCompletionRequest, usize, usize, usize, usize) {
    compress_request_with_cache(cfg_command, min_tokens, timeout_secs, false, request).await
}

pub async fn compress_request_with_cache(
    cfg_command: &str,
    min_tokens: u32,
    timeout_secs: u64,
    cache_enabled: bool,
    request: &ChatCompletionRequest,
) -> (ChatCompletionRequest, usize, usize, usize, usize) {
    // 每请求子进程数量上限：即使 50 个工具块也最多压前 8 个，防极端请求拖满进程表
    const MAX_COMPRESS_PER_REQUEST: usize = 8;

    if !cache_enabled { CACHE.lock().clear(); }
    // Clone the request once; messages are already deep-cloned by its derived Clone.
    let mut new_req = request.clone();
    let mut replaced = 0usize;
    let mut attempted = 0usize;
    let mut before_total = 0usize;
    let mut after_total = 0usize;
    let request_deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(timeout_secs.max(1));
    // Opt-out path only: borrow at most eight exact original inputs within
    // this request. Never share text, cache positive output, or suppress a
    // failed child. This is a best-effort passthrough optimization only.
    let mut verified_unchanged: Vec<&str> = Vec::new();

    for (msg, original) in new_req.messages.iter_mut().zip(&request.messages) {
        if attempted >= MAX_COMPRESS_PER_REQUEST || tokio::time::Instant::now() >= request_deadline {
            break;
        }
        if msg.role != "tool" {
            continue;
        }
        // 只处理纯文本 content（string 形态）；数组/多模态 content 不碰
        let Some(text) = original.content.as_str() else { continue };
        if text.len() > CACHE_ITEM_BYTES { OVERSIZE_SKIPS.fetch_add(1,Ordering::Relaxed); continue; }
        if est_tokens(text) < min_tokens || is_anchor_like(text) || classify(text) == ContentKind::Json {
            continue;
        }
        let before = text.chars().count();
        attempted += 1;
        ATTEMPTS.fetch_add(1, Ordering::Relaxed);
        // Still consume the original selection slot. Never inspect/transform
        // extra blocks just because a duplicate avoided launching a child.
        if !cache_enabled && verified_unchanged.contains(&text) {
            VERIFIED_NO_BENEFIT_DUPLICATE_SKIPS.fetch_add(1, Ordering::Relaxed);
            continue;
        }
        let started = std::time::Instant::now();
        let cached = if cache_enabled { cache_get(cfg_command, text) } else { None };
        let compressed = if let Some(hit) = cached {
            CACHE_HITS.fetch_add(1, Ordering::Relaxed);
            hit
        } else {
            let result = match tokio::time::timeout_at(request_deadline, compress_text_observed(cfg_command, text, timeout_secs)).await {
                Ok(result) => result,
                Err(_) => { TIMEOUTS.fetch_add(1,Ordering::Relaxed); TextCompression::passthrough(text) }
            };
            if cache_enabled {
                cache_put(cfg_command, text, &result.output);
            } else if result.verified_unchanged {
                verified_unchanged.push(text);
            }
            result.output
        };
        TOTAL_MS.fetch_add(started.elapsed().as_millis().min(u64::MAX as u128) as u64, Ordering::Relaxed);
        let after = compressed.chars().count();
        if after < before {
            before_total += before;
            after_total += after;
            replaced += 1;
            ORIGINAL_CHARS.fetch_add(before as u64, Ordering::Relaxed);
            SAVED_CHARS.fetch_add((before - after) as u64, Ordering::Relaxed);
            COMPRESSED.fetch_add(1, Ordering::Relaxed);
            msg.content = serde_json::Value::String(compressed);
        }
    }

    (new_req, attempted, replaced, before_total, after_total)
}

// ─── 测试 ───────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_json_vs_log() {
        assert_eq!(classify("{\"a\":1}"), ContentKind::Json);
        assert_eq!(classify("  [1,2,3]"), ContentKind::Json);
        assert_eq!(classify("{not json"), ContentKind::Log);
        assert_eq!(classify("2026-01-01 INFO started\nok"), ContentKind::Log);
    }

    #[test]
    fn anchor_diff_detected() {
        let diff = "--- a/src/lib.rs\n+++ b/src/lib.rs\n@@ -1,3 +1,4 @@\n fn main() {}";
        assert!(is_anchor_like(diff));
    }

    #[test]
    fn anchor_code_detected() {
        let code = "fn main() {\n    let x = 1;\n}\nstruct S { a: u8 }";
        assert!(is_anchor_like(code));
    }

    #[test]
    fn plain_log_not_anchor() {
        assert!(!is_anchor_like("2026-01-01 INFO service started\nok 1\nok 2\nPASS suite_a\nPASS suite_b"));
    }

    #[test]
    fn nocompress_marker_wins() {
        assert!(is_anchor_like("<!-- no-compress --> whatever"));
    }

    #[test]
    fn successful_exact_no_benefit_is_not_failure_or_positive_reuse() {
        let text = "sample diagnostic";
        let equal = TextCompression::completed(text, text.as_bytes().to_vec());
        assert_eq!(equal.output, text);
        assert!(equal.verified_unchanged);

        for output in [Vec::new(), vec![0xff], b"other diagnostic!".to_vec()] {
            let observed = TextCompression::completed(text, output);
            assert_eq!(observed.output, text);
            assert!(!observed.verified_unchanged);
        }
        let positive = TextCompression::completed(text, b"sample".to_vec());
        assert_eq!(positive.output, "sample");
        assert!(!positive.verified_unchanged);
        // Preserve the existing trimming/compression behavior for trailing LF.
        let positive = TextCompression::completed("sample\n", b"sample\n".to_vec());
        assert_eq!(positive.output, "sample");
        assert!(!positive.verified_unchanged);

        let failure = TextCompression::passthrough(text);
        assert_eq!(failure.output, text);
        assert!(!failure.verified_unchanged);
    }

    #[test]
    fn est_tokens_sanity() {
        assert_eq!(est_tokens(""), 0);
        assert_eq!(est_tokens("abcdefgh"), 2); // 8 chars / 4
    }


    #[tokio::test]
    async fn rtk_request_copy_preserves_all_fields_for_no_selection_and_missing_child() {
        // Large synthetic context, nested metadata and tools. Keep all request
        // fields and internal IDs, not just the serialized message contents.
        let huge = "synthetic history line\n".repeat(16_384);
        let mut req: ChatCompletionRequest = serde_json::from_value(serde_json::json!({
            "model": "copy-contract-local",
            "messages": [
                {"role": "system", "content": huge.clone(), "name": "system-fixture"},
                {"role": "developer", "content": "unchanged developer instruction"},
                {"role": "user", "content": [{"type":"text","text":huge.clone()}]},
                {"role": "assistant", "content": "", "tool_calls":[
                    {"id":"call_copy","type":"function","function":{"name":"diagnostics","arguments":"{}"}}
                ], "annotations":[{"fixture":1}]},
                {"role": "tool", "content": {"raw_structured":true}, "tool_call_id":"call_copy"},
                {"role": "tool", "content": format!("<!-- no-compress -->{}", huge), "tool_call_id":"call_protected"}
            ],
            "temperature": 0.25, "top_p": 0.9, "n": 2, "stream": false,
            "stop": ["STOP","END"], "max_tokens": 128,
            "presence_penalty": 0.2, "frequency_penalty": 0.3, "user":"copy-fixture",
            "tools": [{"type":"function","function":{"name":"diagnostics","parameters":{"type":"object"}}}],
            "tool_choice":"auto", "response_format":{"type":"text"}, "seed":7,
            "stream_options":{"include_usage":true}
        })).unwrap();
        req.request_id = Some("req-rtk-copy-fixture".into());
        req.agent_name = Some("rtk-copy-test".into());

        // A unique missing executable makes a real cache hit impossible.
        // Use only cache-enabled here: disabled mode clears the shared cache,
        // and unrelated parallel bounded-cache tests must not acquire new races.
        // Disabled-mode parity is covered by the isolated physical oracle.
        let missing = std::env::temp_dir().join(format!("rtk-copy-missing-{}.exe", uuid::Uuid::new_v4()));
        assert!(!missing.exists());
        for select_eligible in [false, true] {
            if select_eligible {
                req.messages.push(serde_json::from_value(serde_json::json!({
                    "role":"tool", "tool_call_id":"call_eligible", "name":"diagnostics",
                    "content":"2030-01-01 INFO synthetic diagnostic\n".repeat(512),
                    "extra_marker":{"keep":true}
                })).unwrap());
            }
            let expected = serde_json::to_value(&req).unwrap();
            let (out, attempted, replaced, before, after) =
                compress_request_with_cache(missing.to_str().unwrap(), 1, 2, true, &req).await;
            assert_eq!((attempted, replaced, before, after),
                (if select_eligible { 1 } else { 0 }, 0, 0, 0));
            assert_eq!(serde_json::to_value(&out).unwrap(), expected);
            assert_eq!(out.request_id, req.request_id);
            assert_eq!(out.agent_name, req.agent_name);
            assert_eq!(serde_json::to_value(&req).unwrap(), expected);
        }
    }

    /// rtk 不存在时必须原样透传（不 panic、不阻塞）
    #[tokio::test]
    async fn missing_binary_passes_through() {
        let out = compress_text("G:/definitely/not/exist/rtk_missing.exe", &"hello world\n".repeat(50), 2).await;
        assert_eq!(out.chars().count(), 600);
    }

    /// 空文本直接返回
    #[tokio::test]
    async fn json_values_and_large_blocks_are_never_sent_to_rtk() {
        let json = r#"{"secret":"value","result":[1,2,3]}"#;
        assert_eq!(compress_text("rtk", json, 1).await, json);
        let large = "x".repeat(CACHE_ITEM_BYTES + 1);
        assert_eq!(compress_text("rtk", &large, 1).await, large);
    }

    #[tokio::test]
    async fn empty_text_noop() {
        let out = compress_text("rtk", "", 2).await;
        assert_eq!(out, "");
    }

    #[tokio::test]
    async fn no_benefit_path_still_skips_protected_content() {
        let diagnostic = "repeat diagnostic\n".repeat(50);
        let json_text = serde_json::json!({"file": diagnostic.clone(), "number": 1}).to_string();
        let messages = serde_json::json!([
            {"role": "system", "content": diagnostic.clone()},
            {"role": "user", "content": diagnostic.clone()},
            {"role": "assistant", "content": diagnostic.clone()},
            {"role": "tool", "content": json_text},
            {"role": "tool", "content": [{"type":"text","text":diagnostic.clone()}]},
            {"role": "tool", "content": format!("<!-- no-compress -->{}", diagnostic)},
            {"role": "tool", "content": "fn main() {\n let a = 1;\n}\n".repeat(50)},
            {"role": "tool", "content": "--- a/src/lib.rs\n+++ b/src/lib.rs\n@@ -1 +1 @@\n".repeat(50)}
        ]);
        let req: ChatCompletionRequest = serde_json::from_value(serde_json::json!({
            "model":"m", "messages": messages
        })).unwrap();
        let (out, attempted, replaced, before, after) =
            compress_request_with_cache("G:/definitely/not/exist/rtk_missing.exe", 1, 2, false, &req).await;
        assert_eq!((attempted, replaced, before, after), (0, 0, 0, 0));
        assert_eq!(serde_json::to_value(&out.messages).unwrap(), serde_json::to_value(&req.messages).unwrap());
    }

    /// 请求级：非 tool 消息不动、小文本不动
    #[tokio::test]
    async fn compress_request_skips_non_tool_and_small() {
        let mk = |role: &str, content: &str| ChatMessage {
            role: role.into(),
            content: serde_json::Value::String(content.into()),
            name: None,
            tool_calls: None,
            tool_call_id: None,
            extra: Default::default(),
        };
        let req = ChatCompletionRequest {
            model: "m".into(),
            messages: vec![
                mk("system", "you are helpful"),
                mk("user", "run tests please"),
                mk("tool", &"ok line\n".repeat(100)), // ~200 token
            ],
            temperature: None, top_p: None, n: None, stream: None, stop: None,
            max_tokens: None, presence_penalty: None, frequency_penalty: None,
            user: None, request_id: None, agent_name: None, extra: Default::default(),
        };
        // 二进制不存在 → 全部透传，但统计应显示尝试过 tool 块
        let (out, replaced, _, _) =
            compress_request("G:/definitely/not/exist/rtk_missing.exe", 100, 2, &req).await;
        assert_eq!(replaced, 0);
        assert_eq!(out.messages.len(), 3);
        assert_eq!(out.messages[0].content.as_str().unwrap(), "you are helpful");
    }
}

#[cfg(test)]
mod bounded_cache_tests {
    use super::*;
    #[test]
    fn exact_cache_matching_and_bounds() {
        cache_put("test-rtk-cache", "abcabc", "abc");
        assert_eq!(cache_get("test-rtk-cache", "abcabc").as_deref(), Some("abc"));
        assert!(cache_get("test-rtk-cache-other", "abcabc").is_none());
        assert!(cache_get("test-rtk-cache", "abcabd").is_none());
        cache_put("test-rtk-cache", &"x".repeat(CACHE_ITEM_BYTES), "x");
        assert!(cache_get("test-rtk-cache", &"x".repeat(CACHE_ITEM_BYTES)).is_none());
    }
}
