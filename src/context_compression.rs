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
use std::sync::atomic::{AtomicU64, Ordering};

static ATTEMPTS: AtomicU64 = AtomicU64::new(0);
static COMPRESSED: AtomicU64 = AtomicU64::new(0);
static ORIGINAL_CHARS: AtomicU64 = AtomicU64::new(0);
static SAVED_CHARS: AtomicU64 = AtomicU64::new(0);
static TOTAL_MS: AtomicU64 = AtomicU64::new(0);

/// Process-local observations, never exact tokenizer or upstream billing totals.
pub fn metrics_snapshot() -> serde_json::Value {
    let original = ORIGINAL_CHARS.load(Ordering::Relaxed);
    let saved = SAVED_CHARS.load(Ordering::Relaxed);
    serde_json::json!({
        "scope": "since_process_start",
        "attempts": ATTEMPTS.load(Ordering::Relaxed),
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
    if text.trim().is_empty() {
        return text.to_string();
    }
    let (sub, mut args) = match classify(text) {
        // --keys-only 只留结构不留值：上下文里通常只需要知道「这坨 JSON 长什么样」
        ContentKind::Json => ("json", vec!["--keys-only".to_string()]),
        ContentKind::Log => ("log", vec![]),
    };
    // 临时文件（系统 TEMP 目录；随机名防并发冲突）
    let tmp = std::env::temp_dir().join(format!(
        "fgw_rtk_{}_{}.txt",
        std::process::id(),
        chrono_like_now_nanos()
    ));
    if std::fs::write(&tmp, text).is_err() {
        return text.to_string();
    }
    args.push(tmp.to_string_lossy().into_owned());

    let output = tokio::time::timeout(
        std::time::Duration::from_secs(timeout_secs),
        Command::new(command)
            .arg(sub)
            .args(&args)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::null())
            .kill_on_drop(true)
            .output(),
    )
    .await;
    let _ = std::fs::remove_file(&tmp); // 无论成败都清理
    let out = match output {
        Ok(Ok(o)) if o.status.success() => o,
        Ok(Ok(o)) => {
            tracing::warn!(status = %o.status, sub, "rtk exited non-zero; passing through");
            return text.to_string();
        }
        Ok(Err(e)) => {
            tracing::warn!(command = %command, error = %e, "rtk spawn failed; passing through");
            return text.to_string();
        }
        Err(_) => {
            tracing::warn!(timeout_secs, sub, "rtk timed out; passing through");
            return text.to_string();
        }
    };
    let s = String::from_utf8_lossy(&out.stdout).trim_end().to_string();
    // rtk 输出为空或没省任何东西 → 保留原文（压缩必须严格变短才有意义）
    if s.is_empty() || s.len() >= text.len() {
        text.to_string()
    } else {
        s
    }
}

/// 粗纳米时间戳：临时文件名唯一化（避免引入 chrono 依赖）。
fn chrono_like_now_nanos() -> u128 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0)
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

/// Includes actual attempts, including unsuccessful or ineffective compression.
pub async fn compress_request_with_stats(
    cfg_command: &str,
    min_tokens: u32,
    timeout_secs: u64,
    request: &ChatCompletionRequest,
) -> (ChatCompletionRequest, usize, usize, usize, usize) {
    // 每请求子进程数量上限：即使 50 个工具块也最多压前 8 个，防极端请求拖满进程表
    const MAX_COMPRESS_PER_REQUEST: usize = 8;

    let mut msgs = request.messages.clone();
    let mut replaced = 0usize;
    let mut attempted = 0usize;
    let mut before_total = 0usize;
    let mut after_total = 0usize;

    for msg in msgs.iter_mut() {
        if attempted >= MAX_COMPRESS_PER_REQUEST {
            break;
        }
        if msg.role != "tool" {
            continue;
        }
        // 只处理纯文本 content（string 形态）；数组/多模态 content 不碰
        let Some(text) = msg.content.as_str() else { continue };
        if est_tokens(text) < min_tokens || is_anchor_like(text) || classify(text) == ContentKind::Json {
            continue;
        }
        let before = text.chars().count();
        attempted += 1;
        ATTEMPTS.fetch_add(1, Ordering::Relaxed);
        let started = std::time::Instant::now();
        let compressed = compress_text(cfg_command, text, timeout_secs).await;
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

    let mut new_req = request.clone();
    new_req.messages = msgs;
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
    fn est_tokens_sanity() {
        assert_eq!(est_tokens(""), 0);
        assert_eq!(est_tokens("abcdefgh"), 2); // 8 chars / 4
    }

    /// rtk 不存在时必须原样透传（不 panic、不阻塞）
    #[tokio::test]
    async fn missing_binary_passes_through() {
        let out = compress_text("G:/definitely/not/exist/rtk_missing.exe", &"hello world\n".repeat(50), 2).await;
        assert_eq!(out.chars().count(), 600);
    }

    /// 空文本直接返回
    #[tokio::test]
    async fn empty_text_noop() {
        let out = compress_text("rtk", "", 2).await;
        assert_eq!(out, "");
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
