//! ⑩ 流量镜像/静默实验（litellm 形态）：主请求完成后按 sample_rate 抽样，
//! 把同一请求异步发给影子网关（openai-compat），响应只记日志、不返回、
//! 失败不影响主路径。
//!
//! ⚠ 消耗提示：镜像请求会消耗影子渠道的真实额度——缺省全关
//! （routing.mirror.enabled=false 且 target_base_url 为空 = 零消耗），
//! 是否开启与抽样率由操作者手动控制（单一控制点）。
//!
//! 诚实边界：当前仅镜像非流式请求（流式 SSE 双写另行批次）。

use std::sync::atomic::Ordering;

use crate::AppState;

/// 稳定抽样：以 request_id 哈希尾数判定——同一请求重试不抖动。
fn sampled(request_id: &str, rate: u64) -> bool {
    use std::collections::hash_map::DefaultHasher;
    use std::hash::{Hash, Hasher};
    let mut h = DefaultHasher::new();
    request_id.hash(&mut h);
    h.finish() % 10_000 < rate
}

/// 命中抽样则返回一个可 spawn 的镜像 future；否则 None（零开销路径）。
pub fn maybe_mirror(
    state: &AppState,
    body: serde_json::Value,
    request_id: &str,
) -> Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>> {
    let cfg = &state.config.load().routing.mirror;
    // 双重闸：enabled 且 target_base_url 非空——任一不满足=零消耗
    if !cfg.enabled || cfg.target_base_url.trim().is_empty() {
        return None;
    }
    let rate = (cfg.sample_rate.clamp(0.0, 1.0) * 10_000.0) as u64;
    if rate == 0 || !sampled(request_id, rate) {
        return None;
    }

    // 镜像体强制非流式（影子侧不要 SSE）——body 由调用方在 request 被 move
    // 之前序列化好传入（此处拿不到借用）。
    let mut body = body;
    body["stream"] = serde_json::Value::Bool(false);
    let url = format!(
        "{}/v1/chat/completions",
        cfg.target_base_url.trim_end_matches('/')
    );
    let key = cfg.target_api_key.clone();
    let timeout = std::time::Duration::from_secs(cfg.timeout_secs.max(1));
    let client = state.http_client.clone();
    let sent = state.mirror_sent.clone();
    let errors = state.mirror_errors.clone();
    let mirror_request_id = format!("{request_id}-mirror");

    Some(Box::pin(async move {
        sent.fetch_add(1, Ordering::Relaxed);
        let started = std::time::Instant::now();
        let result = client
            .post(&url)
            .bearer_auth(&key)
            .timeout(timeout)
            .json(&body)
            .send()
            .await;
        match result {
            Ok(resp) => {
                let status = resp.status();
                if status.is_success() {
                    tracing::info!(
                        request_id = %mirror_request_id,
                        status = %status,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        stage = "mirror_complete",
                        "Mirror request succeeded"
                    );
                } else {
                    // 影子侧失败只影响影子统计：这正是观察新渠道稳定性的数据
                    errors.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(
                        request_id = %mirror_request_id,
                        status = %status,
                        elapsed_ms = started.elapsed().as_millis() as u64,
                        stage = "mirror_complete",
                        "Mirror request failed on shadow target"
                    );
                }
            }
            Err(e) => {
                errors.fetch_add(1, Ordering::Relaxed);
                tracing::warn!(
                    request_id = %mirror_request_id,
                    error = %e,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    stage = "mirror_error",
                    "Mirror request errored (main path unaffected)"
                );
            }
        }
    }))
}
