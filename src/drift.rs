//! ⑭ 目录漂移防御（P0，来源：freellmpool「free tiers drift through the day」
//! + awesome-free-llm-api 实证：免费名单以天/周为单位轮换）。
//!
//! 机制：低频探活启用集里的目录模型（每周期每渠道轮转探 probe_batch 个，
//! 单次 1 token 极省配额）；判定四档——
//!   Healthy(200) / Drift(404 或「model 不存在」类 400，强下线证据) /
//!   Skip(429/401/403 = 配额或 key 问题，绝不当漂移计) / Neutral(超时/5xx 抖动)。
//! 连续 Drift ≥ suspect_after_failures → 疑似下线；再累计 remove_after_suspects
//! → 自动从启用集摘除（告警 + /admin/drift 可见，UI 可手动重开，重开清零）。
//!
//! ⚠ 消耗提示：探活请求消耗渠道真实额度（1 token/模型/周期）——缺省全关，
//! 是否开/周期/批量由操作者手动控制（单一控制点）。
//! 模块头预留：⑧ 冷却懒探测（key 探活）将复用同一探活基建。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::RwLock;

use crate::AppState;

/// 单次探活响应的判档（纯函数，直接可测）
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeVerdict {
    /// 200 且有 choices：模型在
    Healthy,
    /// 404，或 400 且报文指向 model：目录下线强证据
    Drift,
    /// 429/401/403：配额或 key 问题——不是模型下线，不计
    Skip,
    /// 超时/5xx/其他：网络抖动，不增不减
    Neutral,
}

pub fn classify_probe(status: u16, body_contains_model_error: bool) -> ProbeVerdict {
    match status {
        200 => ProbeVerdict::Healthy,
        404 => ProbeVerdict::Drift,
        // 免费渠道对未知模型常返 400+model 字样；为防误杀，400 只在报文
        // 明确指向 model 时才算漂移证据
        400 => {
            if body_contains_model_error {
                ProbeVerdict::Drift
            } else {
                ProbeVerdict::Neutral
            }
        }
        // 配额限流/凭证问题：与模型是否下线无关
        429 | 401 | 403 => ProbeVerdict::Skip,
        _ => ProbeVerdict::Neutral,
    }
}

/// 单模型漂移跟踪条目
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct DriftEntry {
    pub consec_drift: u32,
    pub suspect: bool,
    pub removed: bool,
    pub last_probe_at: u64,
    pub last_status: u16,
    pub last_verdict: &'static str,
}

/// 全局漂移状态：模型 id → 跟踪条目；per-渠道轮转指针
#[derive(Default)]
pub struct DriftState {
    entries: RwLock<HashMap<String, DriftEntry>>,
    cursor: RwLock<HashMap<String, usize>>,
    pub rounds_done: AtomicU64,
    /// 下次允许跑轮的时刻（Unix 秒）——interval/enabled 判定内聚于此，
    /// 让调用方的心跳循环不需要碰 config guard
    next_due_secs: AtomicU64,
    /// ⑧ 冷却懒探测：已发送/成功 验活计数（观测用）
    pub cp_sent: AtomicU64,
    pub cp_ok: AtomicU64,
    cp_due_secs: AtomicU64,
}

impl DriftState {
    pub fn new() -> Self {
        Self::default()
    }

    /// 供探活轮选择的轮转切片：该渠道启用∩目录模型的下一个 batch
    pub fn pick_batch(&self, provider: &str, candidates: &[String], batch: usize) -> Vec<String> {
        if candidates.is_empty() || batch == 0 {
            return Vec::new();
        }
        let mut cur = self
            .cursor
            .write()
            .ok()
            .and_then(|m| m.get(provider).copied())
            .unwrap_or(0);
        let len = candidates.len();
        let take = batch.min(len);
        let mut picked = Vec::with_capacity(take);
        for i in 0..take {
            picked.push(candidates[(cur + i) % len].clone());
        }
        cur = (cur + take) % len;
        if let Ok(mut m) = self.cursor.write() {
            m.insert(provider.to_string(), cur);
        }
        picked
    }

    /// 按判档更新条目；返回更新后的 consec_drift（供摘除判定）
    pub fn record(&self, model: &str, verdict: ProbeVerdict, status: u16, now: u64) -> u32 {
        let Ok(mut m) = self.entries.write() else {
            return 0;
        };
        let e = m.entry(model.to_string()).or_default();
        e.last_probe_at = now;
        e.last_status = status;
        e.last_verdict = match verdict {
            ProbeVerdict::Healthy => "healthy",
            ProbeVerdict::Drift => "drift",
            ProbeVerdict::Skip => "skip",
            ProbeVerdict::Neutral => "neutral",
        };
        match verdict {
            ProbeVerdict::Healthy => {
                // 恢复：清零（曾被摘除的条目保留 removed 标记供 UI 展示历史）
                e.consec_drift = 0;
                e.suspect = false;
            }
            ProbeVerdict::Drift => {
                e.consec_drift += 1;
                if e.consec_drift >= 2 {
                    e.suspect = true;
                }
            }
            ProbeVerdict::Skip | ProbeVerdict::Neutral => {}
        }
        e.consec_drift
    }

    pub fn mark_removed(&self, model: &str) {
        if let Ok(mut m) = self.entries.write() {
            if let Some(e) = m.get_mut(model) {
                e.removed = true;
            }
        }
    }

    /// 用户在 UI 重开模型时调用：清零跟踪（重新信任）
    pub fn reset(&self, model: &str) {
        if let Ok(mut m) = self.entries.write() {
            if let Some(e) = m.get_mut(model) {
                e.consec_drift = 0;
                e.suspect = false;
                e.removed = false;
            }
        }
    }

    /// /admin/drift 视图
    pub fn snapshot(&self) -> Vec<(String, DriftEntry)> {
        let mut v: Vec<(String, DriftEntry)> = self
            .entries
            .read()
            .ok()
            .map(|m| m.iter().map(|(k, e)| (k.clone(), e.clone())).collect())
            .unwrap_or_default();
        v.sort_by(|a, b| b.1.consec_drift.cmp(&a.1.consec_drift).then(a.0.cmp(&b.0)));
        v
    }
}

async fn probe_chat(
    state: &AppState,
    config: &crate::config::Config,
    provider_name: &str,
    model: &str,
    key: &str,
    max_tokens: u32,
    timeout_seconds: u64,
) -> Option<Result<crate::providers::traits::ChatResponse, crate::error::GatewayError>> {
    let provider = state.providers.get(provider_name)?;
    if !crate::model_permitted_on(state, provider_name, model)
        || crate::router::core::enforce_model_cost(&config.routing, state.model_meta.as_ref(),
            provider_name, provider.base_url(), model, false).is_err()
    {
        return None;
    }
    let request: crate::models::ChatCompletionRequest = serde_json::from_value(serde_json::json!({
        "model": model,
        "messages": [{"role": "user", "content": "ping"}],
        "max_tokens": max_tokens,
    })).ok()?;
    let prompt_estimate = crate::models::estimate_message_tokens(&request.messages);
    let _slot = state.keyhub.reserve_key_with_tokens(provider_name, key,
        crate::models::estimate_chat_reservation(&request))?;
    let result = match tokio::time::timeout(
        std::time::Duration::from_secs(timeout_seconds), provider.chat(key, request),
    ).await {
        Ok(result) => result,
        Err(_) => Err(crate::error::GatewayError::Timeout("background chat probe timed out".into())),
    };
    match &result {
        Ok(response) => {
            let (prompt, completion) = crate::models::extract_usage(&response.body);
            state.keyhub.report_reserved_success(provider_name, key,
                prompt.or(Some(prompt_estimate)), completion);
        }
        Err(_) => {
            state.keyhub.add_stream_token_usage(provider_name, key, Some(prompt_estimate), None);
        }
    }
    Some(result)
}

/// 执行一轮目录漂移探活（由 main 的周期任务调用；enabled=false 时直接返回）
pub async fn run_drift_round(state: &AppState) -> usize {
    let _runtime = state.config.runtime_read().await;
    let live = state.config.load();
    let cfg = &live.routing.drift_guard;
    if !cfg.enabled {
        return 0;
    }
    let now = chrono::Utc::now().timestamp() as u64;
    // interval 门：未到 next_due 直接空转返回
    let due = state.drift_state.next_due_secs.load(Ordering::Relaxed);
    if due > 0 && now < due {
        return 0;
    }
    state
        .drift_state
        .next_due_secs
        .store(now + cfg.probe_interval_secs.max(60), Ordering::Relaxed);
    let snapshot = state.keyhub.snapshot();
    let now = chrono::Utc::now().timestamp() as u64;
    let mut probed = 0usize;

    for (provider, keys) in &snapshot {
        // 候选 = 该渠道 key 目录里的模型 ∩ 启用集（只探闸内模型）
        // guard 限定在块内：async fn 生成器对跨 await 局部保守保留，
        // 不用 drop() 而用块作用域，确保 guard 不进生成器布局
        let mut candidates: Vec<String> = {
            // 准入闸是 provider_gates（渠道级名单），不是已退役的全局 enabled_models。
            // 用 enabled_models 过滤会让漂移探测永远为空：toggle 只写 gates。
            let gates = state.provider_gates.read();
            let gate = gates.get(provider);
            keys.iter()
                .flat_map(|k| k.models.iter().cloned())
                .filter(|m| {
                    gate.map(|g| g.iter().any(|x| x == m || x == "*"))
                        .unwrap_or(false)
                })
                .collect()
        };
        candidates.sort();
        candidates.dedup();
        if candidates.is_empty() {
            continue;
        }

        let batch = state
            .drift_state
            .pick_batch(provider, &candidates, cfg.probe_batch_size);
        for model in batch {
            let Some(key) = state.keyhub.free_candidates(provider, &model, None).into_iter().next() else {
                continue;
            };
            let Some(resp) = probe_chat(state, &live, provider, &model, &key,
                cfg.max_tokens, cfg.probe_timeout_secs).await else { continue; };
            let (status, drift_evidence) = match resp {
                Ok(response) => (response.status, false),
                Err(error) => {
                    let status = error.http_status();
                    let text = error.to_string().to_lowercase();
                    (status, status == 400 && text.contains("model")
                        && (text.contains("not found") || text.contains("does not exist") || text.contains("invalid")))
                }
            };
            let verdict = if status == 0 {
                ProbeVerdict::Neutral
            } else {
                classify_probe(status, drift_evidence)
            };
            let consec = state.drift_state.record(&model, verdict, status, now);
            probed += 1;

            // 自动摘除：连续漂移达到 阈值+容忍轮数 → 从启用集移除
            // ⑰ 修订（用户裁定 2026-11-02）：自动摘除取消——漂移证据只标记+告警，
            // 是否移除由操作者在 UI 手动裁决（名单是操作者意图，系统不得自动改动）
            let remove_at = cfg.suspect_after_failures + cfg.remove_after_suspects;
            if verdict == ProbeVerdict::Drift && consec >= remove_at {
                tracing::warn!(
                    provider = %provider,
                    model = %model,
                    consec_drift = consec,
                    "Drift guard: catalog drift evidence threshold reached — operator review required (no auto-removal)"
                );
            }
        }
    }
    state.drift_state.rounds_done.fetch_add(1, Ordering::Relaxed);
    probed
}

/// ⑧ 冷却懒探测主动版（freellmapi cooldown-probe 借鉴）：对 Probing 态 key
/// （冷却已到期、等真实请求验活）发 1-token 请求，成功即 report_success 回
/// Available——用户请求不再承担「撞上冷却尾」的验证成本。判定借用 classify_probe：
/// 200=验活成功；429=仍在限流（保持 Probing，下轮再试）；401/403=key 问题
/// （不推进熔断——探活失败不背锅，留给真实请求的错误归因）；超时/5xx=中性跳过。
pub async fn run_cooldown_probe_round(state: &AppState) -> usize {
    let _runtime = state.config.runtime_read().await;
    let catalog_cfg = state.config.load();
    let cfg = &catalog_cfg.routing.drift_guard.cooldown_probe;
    if !cfg.enabled {
        return 0;
    }
    let now = chrono::Utc::now().timestamp() as u64;
    let due = state.drift_state.cp_due_secs.load(Ordering::Relaxed);
    if due > 0 && now < due {
        return 0;
    }
    state
        .drift_state
        .cp_due_secs
        .store(now + cfg.interval_secs.max(60), Ordering::Relaxed);

    let targets = state.keyhub.probing_real_keys_by_provider();
    if targets.is_empty() {
        return 0;
    }
    let mut probed = 0usize;
    for (provider, keys) in targets {
        let Some(pcfg) = catalog_cfg.providers.get(&provider) else {
            continue;
        };
        if !pcfg.enabled || pcfg.base_url.trim().is_empty() {
            continue;
        }
        // 探活模型：渠道健康检查模型优先（语义最小、最便宜），缺省取 key 目录首模型
        let model = if pcfg.health_check_model.trim().is_empty() {
            match state.keyhub.snapshot().iter().find(|(n, _)| n == &provider) {
                Some((_, ks)) => match ks.iter().find_map(|k| k.models.first().cloned()) {
                    Some(m) => m,
                    None => continue,
                },
                None => continue,
            }
        } else {
            pcfg.health_check_model.clone()
        };
        for key in keys {
            let Some(result) = probe_chat(state, &catalog_cfg, &provider, &model, &key,
                cfg.max_tokens, 15).await else { continue; };
            state.drift_state.cp_sent.fetch_add(1, Ordering::Relaxed);
            probed += 1;
            if result.is_ok() {
                state.drift_state.cp_ok.fetch_add(1, Ordering::Relaxed);
                tracing::info!(
                    provider = %provider, key_id = %crate::keyhub::key_fingerprint(&key),
                    stage = "cooldown_probe", "Probing key verified early via active probe"
                );
            }
        }
    }
    probed
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn classify_probe_verdicts() {
        assert_eq!(classify_probe(200, false), ProbeVerdict::Healthy);
        assert_eq!(classify_probe(404, false), ProbeVerdict::Drift);
        assert_eq!(classify_probe(400, true), ProbeVerdict::Drift); // 报文指向 model
        assert_eq!(classify_probe(400, false), ProbeVerdict::Neutral); // 泛 400 不算
        assert_eq!(classify_probe(429, false), ProbeVerdict::Skip); // 配额≠下线
        assert_eq!(classify_probe(401, false), ProbeVerdict::Skip); // key≠下线
        assert_eq!(classify_probe(502, false), ProbeVerdict::Neutral);
    }

    #[test]
    fn pick_batch_rotates() {
        let ds = DriftState::new();
        let c: Vec<String> = (0..5).map(|i| format!("m{i}")).collect();
        assert_eq!(ds.pick_batch("p", &c, 2), vec!["m0", "m1"]);
        assert_eq!(ds.pick_batch("p", &c, 2), vec!["m2", "m3"]);
        assert_eq!(ds.pick_batch("p", &c, 2), vec!["m4", "m0"]); // 回绕
    }

    #[test]
    fn record_thresholds() {
        let ds = DriftState::new();
        assert_eq!(ds.record("m", ProbeVerdict::Drift, 404, 1), 1);
        assert_eq!(ds.record("m", ProbeVerdict::Drift, 404, 2), 2);
        let snap = ds.snapshot();
        assert!(snap[0].1.suspect); // 2 次即疑似
        // skip/neutral 不推进
        assert_eq!(ds.record("m", ProbeVerdict::Skip, 429, 3), 2);
        // healthy 清零
        assert_eq!(ds.record("m", ProbeVerdict::Healthy, 200, 4), 0);
    }
}
