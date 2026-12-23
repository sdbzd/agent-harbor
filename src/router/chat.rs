/// Chat completion logic.
use crate::error::{GatewayError, GatewayResult};
use crate::models::ChatCompletionRequest;
use crate::providers::traits::{ChatResponse, StreamResponse};

use crate::router::core::{
    blocks_sibling_candidates_for_request, is_request_size_error, record_model_usage,
    should_force_key_cooldown_for_stream_body,
};

use std::time::Instant;
use uuid::Uuid;
use futures::StreamExt;
use crate::error_classifier::classify_error;

// ─── Streaming failover support ─────────────────────────────────────

/// Maximum time to wait for the first stream chunk before failing over
/// to the next candidate. Bounds hung upstreams so they cannot stall
/// the entire request.

use super::bookkeeping::record_candidate_dropped;
pub(crate) use super::bookkeeping::record_stream_failure;
use super::stream::{open_failover_stream, OpenedStream, StreamCandidate};

/// Preserve each genuinely reported usage axis. Both axes must be valid and
/// any supplied total must agree before the quota estimate can be released.
/// A missing total is acceptable when both component counts are present.
fn empty_nonstream_usage(body: &serde_json::Value) -> ((Option<u32>, Option<u32>), bool) {
    let usage = crate::models::extract_usage(body);
    let supplied_total = body.get("usage").and_then(|value| value.get("total_tokens"));
    let complete = usage.0.zip(usage.1)
        .and_then(|(prompt, completion)| u64::from(prompt).checked_add(u64::from(completion)))
        .is_some_and(|sum| supplied_total.is_none_or(|total| total.as_u64() == Some(sum)));
    (usage, complete)
}

fn trusted_empty_nonstream_usage(
    raw_upstream_usage: bool,
    response: &ChatResponse,
) -> Option<((Option<u32>, Option<u32>), bool)> {
    (raw_upstream_usage && response.status == 200)
        .then(|| empty_nonstream_usage(&response.body))
}

#[cfg(test)]
mod empty_nonstream_usage_tests {
    use super::{empty_nonstream_usage, trusted_empty_nonstream_usage};
    use crate::providers::traits::ChatResponse;
    use serde_json::json;

    #[test]
    fn complete_zero_and_absent_total_are_authoritative() {
        assert_eq!(empty_nonstream_usage(&json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":28}})),
            ((Some(20), Some(8)), true));
        assert_eq!(empty_nonstream_usage(&json!({"usage":{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0}})),
            ((Some(0), Some(0)), true));
        assert_eq!(empty_nonstream_usage(&json!({"usage":{"prompt_tokens":20,"completion_tokens":8}})),
            ((Some(20), Some(8)), true));
        assert_eq!(empty_nonstream_usage(&json!({"usage":{"prompt_tokens":4294967295u64,"completion_tokens":4294967295u64,"total_tokens":8589934590u64}})),
            ((Some(u32::MAX), Some(u32::MAX)), true));
    }

    #[test]
    fn only_raw_successful_http_usage_can_settle_the_reservation() {
        let body = json!({"usage":{"prompt_tokens":0,"completion_tokens":0,"total_tokens":0}});
        // Normalized Anthropic usage: omitted axes can be synthesized as zero.
        assert_eq!(trusted_empty_nonstream_usage(false, &ChatResponse::new(body.clone(), 200, None)), None);
        assert_eq!(trusted_empty_nonstream_usage(true, &ChatResponse::new(body.clone(), 201, None)), None);
        assert_eq!(trusted_empty_nonstream_usage(true, &ChatResponse::new(body, 200, None)), Some(((Some(0), Some(0)), true)));
    }

    #[test]
    fn incomplete_or_inconsistent_usage_does_not_release_hold() {
        for (body, observed) in [
            (json!({"usage":{"completion_tokens":4}}), (None, Some(4))),
            (json!({"usage":{"prompt_tokens":0}}), (Some(0), None)),
            (json!({"usage":{"prompt_tokens":-1,"completion_tokens":4}}), (None, Some(4))),
            (json!({"usage":{"prompt_tokens":4294967296u64,"completion_tokens":4}}), (None, Some(4))),
            (json!({"usage":{"prompt_tokens":"0","completion_tokens":4}}), (None, Some(4))),
            (json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":29}}), (Some(20), Some(8))),
            (json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":null}}), (Some(20), Some(8))),
            (json!({"usage":{"prompt_tokens":20,"completion_tokens":8,"total_tokens":"28"}}), (Some(20), Some(8))),
            (json!({"usage":{"total_tokens":28}}), (None, None)),
            (json!({}), (None, None)),
        ] {
            assert_eq!(empty_nonstream_usage(&body), (observed, false), "{body}");
        }
    }
}

/// Standard routing changes only model/request_id between fallback attempts.
/// Estimate the sanitized, post-RTK request once, lazily after a provider has
/// candidate keys. No cache across logical requests or provider-specific state.
#[derive(Default)]
struct StandardAdmissionEstimate(Option<u64>);

impl StandardAdmissionEstimate {
    fn get_with(&mut self, estimate: impl FnOnce() -> u64) -> u64 {
        *self.0.get_or_insert_with(estimate)
    }

    fn get(&mut self, request: &ChatCompletionRequest) -> u64 {
        self.get_with(|| crate::models::estimate_chat_reservation(request))
    }
}

#[cfg(test)]
mod standard_admission_estimate_tests {
    use super::StandardAdmissionEstimate;
    use crate::models::{ChatCompletionRequest, estimate_chat_reservation};
    use serde_json::json;
    use std::cell::Cell;

    #[test]
    fn post_rtk_standard_estimate_is_lazy_once_and_model_independent() {
        // Treat this request as the output of sanitation and RTK: never reuse
        // a pre-compression estimate or an estimate from another request.
        let request: ChatCompletionRequest = serde_json::from_value(json!({
            "model":"primary/fixture", "n":2, "max_tokens":17,
            "max_completion_tokens":23,
            "messages":[
                {"role":"system","content":"system"},
                {"role":"user","content":[{"type":"text","text":"mixed 文"},
                  {"type":"input_text","input_text":"second text"}]},
                {"role":"assistant","content":null,"tool_calls":[
                  {"id":"fixture_call","type":"function","function":{"name":"read","arguments":"{}"}}]},
                {"role":"tool","tool_call_id":"fixture_call","content":"compressed fixture\nretained fact"}
            ],
            "tools":[{"type":"function","function":{"name":"read",
                "parameters":{"type":"object","properties":{}}}}],
            "response_format":{"type":"json_object"}
        })).unwrap();
        let mut memo = StandardAdmissionEstimate::default();
        let calls = Cell::new(0);
        // No eligible key: caller does not ask for an estimate at all.
        assert!(memo.0.is_none());
        assert_eq!(calls.get(), 0);
        let expected = estimate_chat_reservation(&request);
        for (i, model) in ["primary/fixture", "fallback:free", "alternate"].iter().enumerate() {
            let mut route = request.clone();
            route.model = (*model).to_owned();
            route.request_id = Some(format!("fixture-{i}"));
            assert_eq!(estimate_chat_reservation(&route), expected);
            // Selection and reservation share the same cached value across
            // provider/model attempts on the unchanged input.
            for _ in 0..2 {
                let actual = memo.get_with(|| {
                    calls.set(calls.get() + 1);
                    estimate_chat_reservation(&route)
                });
                assert_eq!(actual, expected);
            }
        }
        assert_eq!(calls.get(), 1);
        // A fresh logical request must recompute after changed context/output.
        let mut fresh = request.clone();
        fresh.messages[0].content = json!("different context".repeat(100));
        fresh.extra.insert("max_completion_tokens".into(), json!(100));
        let mut next = StandardAdmissionEstimate::default();
        let actual = next.get(&fresh);
        assert_eq!(actual, estimate_chat_reservation(&fresh));
        assert_ne!(actual, expected);
        // Even a literal zero is cached, not confused with no estimate yet.
        let mut zero = StandardAdmissionEstimate::default();
        assert_eq!(zero.get_with(|| 0), 0);
        assert_eq!(zero.get_with(|| panic!("zero estimate recomputed")), 0);
    }
}

impl crate::Router {
    /// 请求模型的回退链构建（纯函数，供测试）：主模型在前，按操作者在
    /// `model_fallbacks` 里配置的顺序追加备选——但只收录**当前已放行**的模型。
    /// 放行清单是唯一闸门：主模型失败不能成为绕过放行清单服务未放行模型的通道。
    /// 去重、跳过与主模型相同的项、链长上限 5。
    pub fn filter_model_fallback_chain(
        model: &str,
        fallbacks: &[crate::config::ModelAlias],
        permits: impl Fn(&str) -> bool,
    ) -> Vec<String> {
        let requested = model.trim();
        let mut chain = vec![requested.to_string()];
        for alias in fallbacks {
            let candidate = alias.model.trim();
            if candidate.is_empty() || candidate == requested {
                continue;
            }
            if chain.iter().any(|m| m == candidate) {
                continue;
            }
            if !permits(candidate) {
                continue;
            }
            chain.push(candidate.to_string());
            if chain.len() >= 5 {
                break;
            }
        }
        chain
    }

    /// 当前请求模型的可回退链：`model_fallbacks` 里操作者配置的顺序，
    /// 经放行清单过滤（未放行的备选一律跳过——用户铁律）。
    pub fn model_fallback_chain(&self, model: &str) -> Vec<String> {
        // ④ 命名链：auto:<name> 的回退链就是链表本身（主模型在首位），成员经
        // 同一放行闸过滤——与 config.model_fallbacks 的链同构，链序不改写。
        if let Some(chain_name) = model.strip_prefix("auto:") {
            if let Some(members) =
                self.fallback_chains.read().get(chain_name).cloned()
            {
                // ⑰ fail-closed：链成员须被任一渠道放行
                return members
                    .into_iter()
                    .filter(|m| self.model_permitted_anywhere(m))
                    .collect();
            }
            // 未知链名：落回默认处理（resolve 阶段已会明确报错）
        }
        // 兜底规则唯一事实源= AppState/Router.model_fallbacks(UI 可视化编辑;
        // 初始值来自 config.yaml,state.json 持久覆盖)。
        let fallbacks = self
            .model_fallbacks
            .read()
            .get(model)
            .cloned()
            .unwrap_or_default();
            Self::filter_model_fallback_chain(model, &fallbacks, |m| {
                self.model_permitted_anywhere(m)
            })
    }

    /// 跨模型自动切换（非流式）：主模型失败后按 `model_fallbacks` 链换模型重试。
    /// 只有「模型级可重试」错误才切换（见 `GatewayError::model_level_retryable`）；
    /// 链上只会有已放行的模型。
    pub async fn chat_with_fallbacks(
        &self,
        request: &ChatCompletionRequest,
    ) -> GatewayResult<ChatResponse> {
        // The public nonstream endpoint uses this fallback wrapper directly,
        // so it must apply the same pre-dispatch C5 checks as the other entry points.
        let mut request = request.clone();
        crate::router::core::sanitize_null_text_parts(&mut request);
        if let Some(reason) = crate::router::core::validate_chat_request_shape(&request) {
            return Err(GatewayError::InvalidRequest(reason));
        }
        let request_id = request.request_id.clone()
            .unwrap_or_else(|| format!("req-{}", Uuid::new_v4()));
        let mut budget = {
            let cfg = self.config.load();
            crate::router::core::AttemptBudget::new(cfg.server.request_timeout, cfg.routing.retry.as_ref())
        };
        budget.shadow = self.tinybrain.as_ref().map(|shadow| shadow.request("provider_batch"));
        let request = self.compress_context_if_enabled(&request).await;
        let mut admission_estimate = StandardAdmissionEstimate::default();
        let chain = self.model_fallback_chain(&request.model);
        let mut last_error = None;
        for (idx, model) in chain.iter().enumerate() {
            if !budget.available() { return Err(last_error.unwrap_or_else(|| budget.error())); }
            let mut req = request.clone();
            req.request_id = Some(request_id.clone());
            req.model = model.clone();
            // 全局降级期间：不再放宽 key 探测（探索预算留给已验证健康的 key）。
            let allow_relaxed = false;
            match self.chat_inner(&req, allow_relaxed, &mut budget, &mut admission_estimate).await {
                Ok(resp) => return Ok(resp),
                Err(e) => {
                    // A member of a previously authorized fallback chain can
                    // be withdrawn while another attempt is in progress. Skip
                    // that member, but do not auto-route a denied direct request.
                    let withdrawn_fallback = (idx > 0 || request.model.starts_with("auto:"))
                        && matches!(e, GatewayError::ModelNotAllowed(_));
                    let retryable = withdrawn_fallback || e.model_level_retryable();
                    tracing::warn!(
                        request_model = %request.model,
                        attempted_model = %model,
                        attempt = idx + 1,
                        chain_len = chain.len(),
                        fallback_retryable = retryable,
                        error = %e,
                        "chat attempt failed on this model of the fallback chain"
                    );
                    last_error = Some(e);
                    if !retryable || idx + 1 == chain.len() {
                        break;
                    }
                }
            }
        }
        Err(last_error.unwrap_or_else(|| GatewayError::ModelNotFound(request.model.clone())))
    }

    /// 跨模型自动切换（流式）：与 `chat_with_fallbacks` 同链。
    /// 只在**流建立之前**的失败上切换——流已经开始后再失败属于中途错误，
    /// 客户端已收到字节，无法安全换模型。
    pub async fn chat_stream_with_fallbacks(
        &self,
        request: &ChatCompletionRequest,
    ) -> GatewayResult<StreamResponse> {
        // C5：死请求发前拦截 + null text parts 清洗（与非流式入口同语义）。
        let mut request = request.clone();
        crate::router::core::sanitize_null_text_parts(&mut request);
        if let Some(reason) = crate::router::core::validate_chat_request_shape(&request) {
            return Err(GatewayError::InvalidRequest(reason));
        }
        let request_id = request.request_id.clone()
            .unwrap_or_else(|| format!("req-{}", Uuid::new_v4()));
        let mut budget = {
            let cfg = self.config.load();
            crate::router::core::AttemptBudget::new(cfg.server.request_timeout, cfg.routing.retry.as_ref())
        };
        budget.shadow = self.tinybrain.as_ref().map(|shadow| shadow.request("standard_stream_plan"));
        let request = tokio::time::timeout_at(budget.deadline(), self.compress_context_if_enabled(&request))
            .await.map_err(|_| budget.error())?;
        let mut admission_estimate = StandardAdmissionEstimate::default();
        let chain = self.model_fallback_chain(&request.model);
        let mut last_error = None;
        for (idx, model) in chain.iter().enumerate() {
            if !budget.available() { return Err(last_error.unwrap_or_else(|| budget.error())); }
            let mut req = request.clone();
            req.request_id = Some(request_id.clone());
            req.model = model.clone();
            // 全局降级期间：不再放宽 key 探测（探索预算留给已验证健康的 key）。
            let allow_relaxed = false;
            match self.chat_stream_inner(&req, allow_relaxed, &mut budget, &mut admission_estimate).await {
                Ok(stream) => return Ok(stream),
                Err(e) => {
                    // A member of a previously authorized fallback chain can
                    // be withdrawn while another attempt is in progress. Skip
                    // that member, but do not auto-route a denied direct request.
                    let withdrawn_fallback = (idx > 0 || request.model.starts_with("auto:"))
                        && matches!(e, GatewayError::ModelNotAllowed(_));
                    let retryable = withdrawn_fallback || e.model_level_retryable();
                    tracing::warn!(
                        request_model = %request.model,
                        attempted_model = %model,
                        attempt = idx + 1,
                        chain_len = chain.len(),
                        fallback_retryable = retryable,
                        error = %e,
                        "stream attempt failed on this model of the fallback chain"
                    );
                    last_error = Some(e);
                    if !retryable || idx + 1 == chain.len() {
                        break;
                    }
                }
            }
        }
        Err(last_error.unwrap_or_else(|| GatewayError::ModelNotFound(request.model.clone())))
    }

    /// Send a non-streaming chat completion request with automatic fallback.
    pub async fn chat(&self, request: &ChatCompletionRequest) -> GatewayResult<ChatResponse> {
        // C5：死请求发前拦截 + null text parts 清洗（与流式入口同语义）。
        let mut request = request.clone();
        crate::router::core::sanitize_null_text_parts(&mut request);
        if let Some(reason) = crate::router::core::validate_chat_request_shape(&request) {
            return Err(GatewayError::InvalidRequest(reason));
        }
        let mut budget = {
            let cfg = self.config.load();
            crate::router::core::AttemptBudget::new(cfg.server.request_timeout, cfg.routing.retry.as_ref())
        };
        budget.shadow = self.tinybrain.as_ref().map(|shadow| shadow.request("provider_batch"));
        let request = self.compress_context_if_enabled(&request).await;
        let mut admission_estimate = StandardAdmissionEstimate::default();
        self.chat_inner(&request, false, &mut budget, &mut admission_estimate).await
    }

    /// 实际执行体。`allow_rate_limited_keys` 供跨模型 fallback 的备选尝试：
    /// 该 key 的限流冷却证据针对的是主模型，不应阻塞备选模型（Disabled 仍排除）。
    async fn chat_inner(
        &self,
        request: &ChatCompletionRequest,
        allow_rate_limited_keys: bool,
        budget: &mut crate::router::core::AttemptBudget,
        admission_estimate: &mut StandardAdmissionEstimate,
    ) -> GatewayResult<ChatResponse> {
        let model = &request.model;
        let agent_name = request.agent_name.clone();
        let request_id = request.request_id.clone().unwrap_or_else(|| format!("req-{}", uuid::Uuid::new_v4()));

        // Resolve the model
        let (route, normalized_raw) = self.resolve_chat(model, agent_name.as_deref())?;
        // A compatibility-only normalization is bound to its exact provider.
        // Normal routes continue to use the existing cross-provider chain.
        let provider_chain = if normalized_raw.is_some() {
            vec![route.provider_name.clone()]
        } else {
            self.build_provider_chain_for_model(&route.provider_name, &route.model)
        };

        // Try each provider in the chain
        let mut last_error = None;
        // Circuits that blocked candidates, with their remaining cooldown.
        let mut blocked_circuits: Vec<(String, u64)> = Vec::new();
        let mut saw_candidate_before_admission = false;
        for (attempt_index, provider_name) in provider_chain.iter().enumerate() {
            let provider = match self.providers.get(provider_name) {
                Some(p) => p,
                None => continue,
            };

            // Check circuit breaker for this provider
            let cb_key = format!("{}::{}", provider_name, route.model);
            let circuit_breaker = self.circuit_breaker_registry.get_or_create(&cb_key);
            let (allowed, cb_state) = circuit_breaker.peek();
            if !allowed {
                tracing::debug!(provider = %provider_name, model = %route.model, state = %cb_state, "Circuit breaker open, skipping provider");
                blocked_circuits.push((cb_key.clone(), circuit_breaker.cooldown_remaining_secs()));
                continue;
            }

            // Resolve the name this provider actually publishes, from its
            // refreshed inventory; a fallback that cannot serve it is skipped.
            let published_model = if normalized_raw.is_some() {
                route.model.clone()
            } else { match self.keyhub.resolve_model_for_provider(provider_name, &route.model) {
                Some(name) => name,
                None if attempt_index == 0 && self.keyhub.providers_listing_model(&route.model).is_empty() => route.model.clone(),
                None => {
                    tracing::debug!(
                        provider = %provider_name,
                        model = %route.model,
                        "Fallback provider does not publish an equivalent model; skipping"
                    );
                    continue;
                }
            } };

            let pricing = {
                let config = self.config.load();
                crate::router::core::enforce_model_cost(&config.routing, self.model_meta.as_ref(),
                    provider_name, provider.base_url(), &published_model, false)
            };
            if let Err(error) = pricing {
                last_error = Some(error);
                continue;
            }

            // Get available keys for this provider, ordered by the configured
            // routing strategy. `free_candidates` is the only entry point that
            // applies the strategy; `free_candidate_infos` returns config order,
            // which pins every request to the first key and burns its quota
            // while the rest of the pool sits idle.
            let mut keys = self
                .keyhub
                .free_candidates(provider_name, &published_model, agent_name.as_deref());
            if keys.is_empty() && attempt_index == 0 && normalized_raw.is_none() {
                // A provider whose inventory has no per-model free key still
                // has keys; fall back to the provider's free key rather than
                // skipping the provider entirely.
                if let Some(key) = self.keyhub.any_free_key(provider_name) {
                    keys.push(key);
                }
            }
            saw_candidate_before_admission |= !keys.is_empty();
            if !keys.is_empty() {
                self.keyhub.retain_capacity(provider_name, &mut keys, admission_estimate.get(request));
            }
            // Cooldown is enforced at reservation even for model fallbacks.
            // Do not enqueue candidates already known to be rate limited.
            if keys.is_empty() {
                // F2（11-14 复盘）：渠道在本跳无可用 key——落哨兵账本行，
                // 否则断链在账本里不可见（D2'② / P6）。
                record_candidate_dropped(
                    &self.model_meta,
                    &request_id,
                    attempt_index as i64 * 100,
                    provider_name,
                    &route.model,
                    "",
                    "provider has no free key for this model",
                    attempt_index + 1 < provider_chain.len(),
                );
                continue;
            }

            // Try each key
            for (key_idx, api_key) in keys.iter().enumerate() {
                if !budget.available() { return Err(last_error.unwrap_or_else(|| budget.error())); }
                let attempt_index = attempt_index as i64;
                let _is_fallback = attempt_index > 0 || key_idx > 0;

                // Check circuit breaker for this specific key
                let key_cb_key = format!(
                    "{}::{}::{}",
                    provider_name,
                    route.model,
                    crate::keyhub::key_fingerprint(api_key)
                );
                let key_circuit_breaker = self.circuit_breaker_registry.get_or_create(&key_cb_key);
                let (allowed, cb_state) = key_circuit_breaker.peek();
                if !allowed {
                    tracing::debug!(provider = %provider_name, model = %route.model, key = %crate::keyhub::mask_key(api_key), state = %cb_state, "Key circuit breaker open, skipping key");
                    blocked_circuits.push((key_cb_key.clone(), key_circuit_breaker.cooldown_remaining_secs()));
                    continue;
                }

                let Some(_provider_probe) = circuit_breaker.acquire() else { continue; };
                let Some(_key_probe) = key_circuit_breaker.acquire() else { continue; };
                // Reserve the key
                let estimate = admission_estimate.get(request);
                let reservation = if let Some(raw) = normalized_raw.as_deref() {
                    super::reserve_normalized_key(&self.provider_gates, &self.keyhub, provider_name,
                        raw, &route.model, api_key, estimate)
                } else {
                    super::reserve_released_key(&self.provider_gates, &self.keyhub, provider_name,
                        &route.model, api_key, estimate,
                        super::matching_release_alias(&self.config, &request.model, provider_name, &route.model))
                };
                let reserved = match reservation {
                    Ok(reserved) => reserved,
                    Err(error) if normalized_raw.is_some() => return Err(error),
                    Err(error) => { last_error = Some(error); continue; }
                };
                let Some(mut in_flight_guard) = reserved else {
                    // F2（11-14 复盘）：预留失败同样落哨兵行——账本可还原完整候选链。
                    record_candidate_dropped(
                        &self.model_meta,
                        &request_id,
                        attempt_index * 100 + key_idx as i64,
                        provider_name,
                        &route.model,
                        api_key,
                        "reserve_key failed (in-flight limit or race)",
                        true,
                    );
                    continue;
                };

                let mut request = request.clone();

                // Send the exact name this provider publishes (resolved from its
                // refreshed inventory above).
                request.model = published_model.clone();

                // Send request
                let dispatch_id = budget.dispatch();
                let mut shadow_attempt = budget.shadow.as_ref().map(|shadow| {
                    shadow.dispatch(dispatch_id, shadow.route(provider_name, &published_model, api_key), || {
                        keys[key_idx..].iter().filter(|key| {
                            *key == api_key || self.circuit_breaker_registry.get(&format!(
                                "{}::{}::{}", provider_name, route.model, crate::keyhub::key_fingerprint(key)
                            )).is_none_or(|breaker| breaker.peek().0)
                        }).map(|key| shadow.route(provider_name, &published_model, key)).collect()
                    })
                });
                let started = Instant::now();
                tracing::info!(request_id = %request_id, provider = %provider_name, model = %route.model,
                    key_id = %crate::keyhub::key_fingerprint(api_key), attempt_index = dispatch_id,
                    stage = "attempt_start", "Dispatch upstream nonstream request");
                crate::live_flow::attempt(provider_name, &route.model, dispatch_id, "waiting");
                // A `200` whose message carries nothing is not a usable result. Providers
                // do return one when they drop a response mid-flight, and passing it on
                // looks exactly like success — so it is surfaced as an upstream failure and
                // the request fails over instead.
                in_flight_guard.mark_dispatched();
                let (response, observed_http_status) = match tokio::time::timeout_at(
                    budget.deadline(), crate::live_flow::observe_http_error(provider.chat(api_key, request.clone())),
                ).await {
                    Ok(result) => result,
                    Err(_) => {
                        crate::tinybrain::finish(&mut shadow_attempt, false);
                        crate::router::core::record_request_attempt(&self.model_meta, &request_id, dispatch_id,
                            provider_name, &route.model, api_key, false, "gateway_deadline", None, None, None, false);
                        return Err(budget.error());
                    }
                };
                // A rejected empty response may still carry real usage.
                // Capture it before converting the successful HTTP response to an
                // upstream error. Only raw JSON adapters can establish provenance.
                let mut empty_usage = None;
                let result = response.and_then(|response| {
                        if crate::router::core::is_empty_completion(&response.body) {
                            empty_usage = trusted_empty_nonstream_usage(
                                provider.nonstream_chat_usage_is_raw(), &response,
                            );
                            Err(GatewayError::UpstreamError(
                                "empty chat completion response".into(),
                            ))
                        } else {
                            Ok(response)
                        }
                    });

                crate::tinybrain::finish(&mut shadow_attempt, result.is_ok());
                match result {
                    Ok(response) => {
                        in_flight_guard.mark_accounted();
                        // Record success.
                        // A1（2026-11-16）：usage 缺失（部分渠道非流也不回）时用
                        // 「prompt 估算 + 响应文本估算」补账，进 estimated 列。
                        let (usage_prompt, usage_completion, usage_reported) =
                            crate::models::extract_usage_or_estimate(
                                &response.body,
                                crate::models::estimate_message_tokens(&request.messages),
                            );
                        record_model_usage(
                            &self.model_meta,
                            provider_name,
                            &route.model,
                            true,
                            usage_prompt,
                            usage_completion,
                            usage_reported,
                            Some(started.elapsed().as_millis() as u64),
                        );

                        self.keyhub.report_reserved_success(
                            provider_name,
                            api_key,
                            usage_prompt,
                            usage_completion,
                        );

                        // Record circuit breaker success
                        _provider_probe.success();
                        _key_probe.success();

                        // 非流式成功也落 attempt 账本：否则 UI 里完全看不到
                        // 非流式请求（流式路径在转发 loop 收尾处记账）。
                        crate::router::core::record_request_attempt(
                            &self.model_meta,
                            &request_id,
                            dispatch_id,
                            provider_name,
                            &route.model,
                            api_key,
                            true,
                            "",
                            None,
                            None,
                            None,
                            dispatch_id > 1,
                        );

                        tracing::info!(request_id = %request_id, provider = %provider_name, model = %route.model,
                            key_id = %crate::keyhub::key_fingerprint(api_key), stage = "attempt_end", outcome = "success",
                            elapsed_ms = started.elapsed().as_millis() as u64, prompt_tokens = ?usage_prompt,
                            completion_tokens = ?usage_completion, tokens_reported = usage_reported, "Upstream nonstream attempt ended");
                        crate::live_flow::attempt(provider_name, &route.model, dispatch_id, "success");
                        return Ok(response);
                    }
                    Err(error) => {
                        in_flight_guard.mark_if_rejected(&error);
                        if let Some((usage, complete)) = empty_usage {
                            // Quota accounting is independent of response quality.
                            // This API adds tokens only, not a success or a retry;
                            // publish usage before releasing the reserved hold.
                            if complete {
                                self.keyhub.add_stream_token_usage(
                                    provider_name, api_key, usage.0, usage.1,
                                );
                                in_flight_guard.mark_accounted();
                            }
                            // Keep the full conservative hold for partial or
                            // inconsistent reports, but retain the reported axes
                            // in the one failure usage row. No latency/throughput
                            // sample is invented, and no scoring or route learning
                            // algorithm is changed here.
                            if let Some(meta) = &self.model_meta {
                                if let Err(err) = meta.record_usage_with_speed_exclusion(
                                    provider_name, &route.model, false,
                                    usage.0.map(i64::from), usage.1.map(i64::from),
                                    crate::metadata::usage::TokenSources {
                                        prompt_reported: usage.0.is_some(),
                                        completion_reported: usage.1.is_some(),
                                    },
                                    0, true,
                                ) {
                                    tracing::warn!(provider = %provider_name, model = %route.model,
                                        error = %err, "Failed to record rejected nonstream response usage");
                                }
                            }
                        }
                        crate::live_flow::attempt_with_http_error(provider_name, &route.model, dispatch_id, error.category(), observed_http_status);
                        // 非流式失败也落 attempt 账本：否则 429/404 等
                        // 首轮失败在 UI 的请求轨迹里完全不可见（用户只看到
                        // 成功请求，误以为失败没发生）。流式路径已在
                        // open_failover_stream 补齐，这里补非流式路径。
                        // attempt_index 用 provider 索引 * 100 + key 索引，
                        // 否则同一 provider 的多个 key 会记成同一条。
                        // Record the failure on whichever breaker owns it.
                        let error_kind = classify_error(
                            error.http_status(),
                            &reqwest::header::HeaderMap::new(),
                            &error.to_string(),
                        );
                        {
                        let auth = crate::router::core::begin_deployment_attempt(&self.model_meta, provider_name, api_key, &error, false);
                        crate::router::core::record_request_attempt_with_auth(
                            &self.model_meta,
                            &request_id,
                            dispatch_id,
                            provider_name,
                            &route.model,
                            api_key,
                            false,
                            error.category(),
                            Some(error.http_status()),
                            Some(&crate::error::sanitize_diagnostic(&error.to_string())),
                            crate::router::core::attempt_ledger_cooldown_seconds(&error),
                            dispatch_id > 1,
                            auth.as_ref(),
                        );

                        if error_kind.penalizes_key() {
                            // A key-attributable failure has to reach the key pool, not only
                            // the in-memory breaker: the breaker is discarded on restart
                            // while the key's status and cooldown are persisted, and the
                            // admin view reads them. Reporting only stream-body errors left
                            // a rate-limited key marked Available, so a throttled key went
                            // straight back into rotation after every restart — and the
                            // pool never learned the limit from the 429.
                            self.keyhub
                                .report_gateway_error(provider_name, api_key, &error);
                            if should_force_key_cooldown_for_stream_body(&error) {
                                self.keyhub.record_model_error(
                                    provider_name,
                                    api_key,
                                    &crate::error::sanitize_diagnostic(&error.to_string()),
                                );
                            }
                        }
                        if error_kind.penalizes_provider() {
                            circuit_breaker.record_failure_with_retry_after(error_kind, error.retry_after_seconds());
                        }
                        if error_kind.penalizes_key() {
                            key_circuit_breaker.record_key_failure(error_kind, &error, true, provider_name, api_key);
                        }
                        }

                        // A failure the provider owns (5xx, timeout, connection) must not
                        // bench the key — but it *did* fail on that key, and the counters
                        // feed both the dashboard and the least-failed ordering. Leaving
                        // them untouched made a key that fails every single request look
                        // untouched. Model-level rejections are excluded: they imply nothing
                        // about the key.
                        if error_kind.penalizes_provider()
                            && !error_kind.penalizes_key()
                            && !blocks_sibling_candidates_for_request(provider_name, &error)
                        {
                            self.keyhub.record_attempt_failure(
                                provider_name,
                                api_key,
                                error.http_status(),
                            );
                        }

                        // Check if we should block sibling candidates
                        if blocks_sibling_candidates_for_request(provider_name, &error) {
                            // Keep the error: a model-level rejection *is* the answer.
                            // Dropping it here fell through to the empty-candidate
                            // diagnosis, so the client was told "no available keys" —
                            // a capacity problem it could retry — when the upstream had
                            // said the model does not exist. The streaming path already
                            // returns the error as-is.
                            last_error = Some(error);
                            break;
                        }

                        // Check if this is a request size error - stop fallback
                        if is_request_size_error(&error) {
                            last_error = Some(error);
                            break;
                        }

                        // Record failure for learning
                        self.learn_from_failed_chat_attempt(
                            &format!("{}-{}", request_id, attempt_index),
                            provider_name,
                            &route.model,
                            api_key,
                            &error,
                        );

                        let stop_siblings = matches!(error_kind,
                            crate::error_classifier::ErrorKind::UpstreamSharedRateLimit | crate::error_classifier::ErrorKind::ServerError);
                        tracing::info!(request_id = %request_id, provider = %provider_name, model = %route.model,
                            key_id = %crate::keyhub::key_fingerprint(api_key), stage = "attempt_end", outcome = "error",
                            error_kind = ?error_kind, elapsed_ms = started.elapsed().as_millis() as u64, stop_siblings,
                            "Upstream nonstream attempt ended");
                        last_error = Some(error);
                        if stop_siblings { break; }
                    }
                }
            }
        }

        Err(last_error.unwrap_or_else(|| {
            // Report the truth: candidates were skipped because a circuit is
            // open, not because the provider ran out of keys.
            if let Some((circuit, remaining)) = blocked_circuits
                .iter()
                .max_by_key(|(_, remaining)| *remaining)
            {
                tracing::warn!(
                    request_model = %route.model,
                    resolved_provider = %route.provider_name,
                    circuit = %circuit,
                    retry_after_seconds = remaining,
                    blocked_circuits = blocked_circuits.len(),
                    "All candidates skipped: circuit breaker open"
                );
                GatewayError::CircuitOpen {
                    circuit: circuit.clone(),
                    retry_after_seconds: *remaining,
                }
            } else {
                self.diagnose_empty_candidates(&route, saw_candidate_before_admission)
            }
        }))
    }

    /// Diagnose why no request candidates were available for a resolved route.
    ///
    /// An empty candidate list has two very different causes:
    /// - The model is absent from every loaded provider inventory →
    ///   `ModelNotFound` (404), so clients get an accurate error instead of
    ///   a misleading `no_keys`.
    /// - The model IS known somewhere but no free key can currently serve it
    ///   → `NoAvailableKeys` (503) with WARN-level detail for operators.
    /// When no inventory has been loaded at all we cannot distinguish the
    /// two, so we stay conservative and report `NoAvailableKeys`.
    fn diagnose_empty_candidates(
        &self,
        route: &crate::router::resolution::ResolvedRoute,
        saw_candidate_before_admission: bool,
    ) -> GatewayError {
        // Reachability first. If the resolved provider never managed a single model
        // lookup, nothing ever reached the host: the model cannot honestly be called
        // absent, and the key pool is not the story either. Saying so beats both
        // `model_not_found` (which claims knowledge we do not have) and `no_keys` (which
        // sends the operator to re-key a provider that was never reachable).
        if let Some(error) = self.keyhub.provider_lookup_failure(&route.provider_name) {
            tracing::warn!(
                request_model = %route.model,
                resolved_provider = %route.provider_name,
                discovery_error = %error,
                "Provider never produced an inventory; reporting it as unreachable"
            );
            return GatewayError::ProviderUnreachable(format!(
                "{} (last model lookup failed: {error})",
                route.provider_name
            ));
        }

        // Candidate spellings: as resolved, suffix-stripped, provider-prefixed.
        let stripped = crate::router::core::strip_or_suffixes(&route.model);
        let prefixed = if route.model.starts_with(&format!("{}/", route.provider_name)) {
            route.model.clone()
        } else {
            format!("{}/{}", route.provider_name, route.model)
        };

        let mut listing = self.keyhub.providers_listing_model(&route.model);
        // Same spellings, restricted to free keys: the difference between the two lists
        // is exactly "this model is listed, but only on a paid key".
        let mut free_listing = self.keyhub.free_providers_listing_model(&route.model);
        if stripped != route.model {
            for name in self.keyhub.providers_listing_model(&stripped) {
                if !listing.contains(&name) {
                    listing.push(name);
                }
            }
            for name in self.keyhub.free_providers_listing_model(&stripped) {
                if !free_listing.contains(&name) {
                    free_listing.push(name);
                }
            }
        }
        for name in self.keyhub.providers_listing_model(&prefixed) {
            if !listing.contains(&name) {
                listing.push(name);
            }
        }
        for name in self.keyhub.free_providers_listing_model(&prefixed) {
            if !free_listing.contains(&name) {
                free_listing.push(name);
            }
        }

        if listing.is_empty() && self.keyhub.any_inventory_loaded() {
            tracing::warn!(
                request_model = %route.model,
                resolved_provider = %route.provider_name,
                "Model not present in any loaded provider inventory; returning model_not_found"
            );
            return GatewayError::ModelNotFound(route.model.clone());
        }

        // The model is listed, but only by keys this gateway cannot use: that is not a
        // key shortage, it is a paid model.
        if !listing.is_empty() && free_listing.is_empty() {
            tracing::warn!(
                request_model = %route.model,
                resolved_provider = %route.provider_name,
                listing_providers = ?listing,
                "Model listed only by paid/unclassified keys; reporting a paid model"
            );
            return GatewayError::PaidModel(route.model.clone());
        }

        tracing::debug!(
            request_model = %route.model,
            resolved_provider = %route.provider_name,
            listing_providers = ?listing,
            directory_mismatch = !listing.contains(&route.provider_name),
            key_status = %self.keyhub.provider_key_status_summary(&route.provider_name),
            "Model known to inventory but no selectable free key available"
        );
        GatewayError::NoAvailableKeys {
            provider: route.provider_name.clone(),
            // A discovered candidate can fail admission for capacity or a
            // reservation race. Another key's timer is not evidence of when
            // this request can retry. Keep the existing cooldown-only path.
            retry_after_seconds: if saw_candidate_before_admission {
                None
            } else {
                self.keyhub.earliest_recovery_secs(&route.provider_name)
            },
        }
    }

    /// Send a streaming chat completion request with automatic fallback and streaming failover.
    ///
    /// Failover policy:
    /// - Connection failures and errors that occur before the first byte has been
    ///   emitted transparently retry the next candidate (provider/key).
    /// - Once bytes have been emitted downstream, a mid-stream error is recorded
    ///   (circuit breaker + key state + route learning) but no further failover is
    ///   attempted, because the client already received partial content.
    pub async fn chat_stream(
        &self,
        request: &ChatCompletionRequest,
    ) -> GatewayResult<StreamResponse> {
        let mut budget = {
            let cfg = self.config.load();
            crate::router::core::AttemptBudget::new(cfg.server.request_timeout, cfg.routing.retry.as_ref())
        };
        budget.shadow = self.tinybrain.as_ref().map(|shadow| shadow.request("standard_stream_plan"));
        let request = self.compress_context_if_enabled(request).await;
        let mut admission_estimate = StandardAdmissionEstimate::default();
        self.chat_stream_inner(&request, false, &mut budget, &mut admission_estimate).await
    }

    /// 实际执行体（流式）。`allow_rate_limited_keys` 供跨模型 fallback 的备选
    /// 尝试——该 key 的限流冷却证据针对主模型，不应阻塞备选模型。
    async fn chat_stream_inner(
        &self,
        request: &ChatCompletionRequest,
        allow_rate_limited_keys: bool,
        budget: &mut crate::router::core::AttemptBudget,
        admission_estimate: &mut StandardAdmissionEstimate,
    ) -> GatewayResult<StreamResponse> {
        // ⑤ 流中停滞判定窗口（config 可配，缺省 90s；Duration 是 Copy，可直接进生成器）
        let stall_timeout =
            std::time::Duration::from_secs(self.config.load().routing.stall_timeout_secs);
        let model = &request.model;
        let agent_name = request.agent_name.clone();
        let request_id = request
            .request_id
            .clone()
            .unwrap_or_else(|| format!("req-{}", Uuid::new_v4()));

        // Resolve the model
        let (route, normalized_raw) = self.resolve_chat(model, agent_name.as_deref())?;
        // A compatibility-only normalization is bound to its exact provider.
        // Normal routes continue to use the existing cross-provider chain.
        let provider_chain = if normalized_raw.is_some() {
            vec![route.provider_name.clone()]
        } else {
            self.build_provider_chain_for_model(&route.provider_name, &route.model)
        };

        // Build the ordered candidate list (provider + key), filtered by circuit breakers.
        let mut candidates = Vec::new();
        // Circuits that caused candidates to be skipped, with their remaining
        // cooldown. Used to report the *real* reason when nothing is left.
        let mut blocked_circuits: Vec<(String, u64)> = Vec::new();
        let mut saw_candidate_before_admission = false;
        for (attempt_index, provider_name) in provider_chain.iter().enumerate() {
            let provider_cb_key = format!("{}::{}", provider_name, route.model);
            let provider_cb = self.circuit_breaker_registry.get_or_create(&provider_cb_key);
            if !provider_cb.peek().0 {
                let remaining = provider_cb.cooldown_remaining_secs();
                tracing::debug!(
                    provider = %provider_name,
                    model = %route.model,
                    remaining_secs = remaining,
                    "Provider circuit breaker open, skipping"
                );
                blocked_circuits.push((provider_cb_key.clone(), remaining));
                continue;
            }

            // Resolve the name this provider actually publishes, from its
            // refreshed inventory. A fallback that does not publish an
            // equivalent model is skipped instead of being asked for a name it
            // does not know (previously the whole fallback attempt failed).
            let published_model = if normalized_raw.is_some() {
                route.model.clone()
            } else { match self.keyhub.resolve_model_for_provider(provider_name, &route.model) {
                Some(name) => name,
                None if attempt_index == 0 && self.keyhub.providers_listing_model(&route.model).is_empty() => route.model.clone(),
                None => {
                    tracing::debug!(
                        provider = %provider_name,
                        model = %route.model,
                        "Fallback provider does not publish an equivalent model; skipping"
                    );
                    continue;
                }
            } };

            // Same ordering contract as the non-streaming path: the strategy
            // decides which key goes first, not the order in the config file.
            let mut keys = self
                .keyhub
                .free_candidates(provider_name, &published_model, agent_name.as_deref());
            if keys.is_empty() && attempt_index == 0 && normalized_raw.is_none() {
                if let Some(key) = self.keyhub.any_free_key(provider_name) {
                    keys.push(key);
                }
            }
            saw_candidate_before_admission |= !keys.is_empty();
            if !keys.is_empty() {
                self.keyhub.retain_capacity(provider_name, &mut keys, admission_estimate.get(request));
            }
            // Cooldown is enforced at reservation even for model fallbacks.
            // Do not enqueue candidates already known to be rate limited.
            if keys.is_empty() {
                // F2（11-14 复盘）：流式路径同语义补哨兵账本行（D2'② / P6）。
                record_candidate_dropped(
                    &self.model_meta,
                    &request_id,
                    attempt_index as i64 * 100,
                    provider_name,
                    &route.model,
                    "",
                    "provider has no free key for this model (stream)",
                    attempt_index + 1 < provider_chain.len(),
                );
                continue;
            }

            for (key_idx, api_key) in keys.into_iter().enumerate() {
                let key_cb_key = format!(
                    "{}::{}::{}",
                    provider_name,
                    route.model,
                    crate::keyhub::key_fingerprint(&api_key)
                );
                let key_cb = self.circuit_breaker_registry.get_or_create(&key_cb_key);
                if !key_cb.peek().0 {
                    let remaining = key_cb.cooldown_remaining_secs();
                    tracing::debug!(
                        provider = %provider_name,
                        model = %route.model,
                        key = %crate::keyhub::mask_key(&api_key),
                        remaining_secs = remaining,
                        "Key circuit breaker open, skipping"
                    );
                    blocked_circuits.push((key_cb_key.clone(), remaining));
                    continue;
                }

                candidates.push(StreamCandidate {
                    provider_name: provider_name.clone(),
                    api_key,
                    key_cb_key,
                    provider_cb_key: provider_cb_key.clone(),
                    attempt_index: attempt_index as i64 + key_idx as i64,
                    model: published_model.clone(),
                    normalized_raw: normalized_raw.clone(),
                });
            }
        }

        if candidates.is_empty() {
            // Report the truth: candidates were skipped because a circuit is
            // open, not because the provider ran out of keys.
            if let Some((circuit, remaining)) = blocked_circuits
                .iter()
                .max_by_key(|(_, remaining)| *remaining)
            {
                tracing::warn!(
                    request_model = %route.model,
                    resolved_provider = %route.provider_name,
                    circuit = %circuit,
                    retry_after_seconds = remaining,
                    blocked_circuits = blocked_circuits.len(),
                    "All candidates skipped: circuit breaker open"
                );
                return Err(GatewayError::CircuitOpen {
                    circuit: circuit.clone(),
                    retry_after_seconds: *remaining,
                });
            }
            return Err(self.diagnose_empty_candidates(&route, saw_candidate_before_admission));
        }

        // Open a stream, transparently failing over between candidates until
        // one produces a healthy first chunk. Errors before the first byte are
        // retried on the next candidate; after the first byte the router relays
        // the stream and only records mid-stream errors.
        let stream_end_policies = self.config.load().routing.stream_end_policies.clone();
        let opened = open_failover_stream(
            &self.config,
            &self.providers,
            &self.keyhub,
            &self.circuit_breaker_registry,
            &self.model_meta,
            &self.route_learning,
            &self.disabled_models,
            &self.provider_gates,
            &candidates[..],
            &request,
            &route.model,
            &request_id,
            allow_rate_limited_keys,
            &stream_end_policies,
            budget,
            admission_estimate.get(request),
        )
        .await;

        match opened {
            OpenedStream::Healthy {
                stream,
                first,
                candidate,
                in_flight_guard,
                probe_permits,
                attempt_started,
                mut shadow_attempt,
            } => {
                // Context needed to record mid-stream failures.
                let keyhub = self.keyhub.clone();
                let cb_registry = self.circuit_breaker_registry.clone();
                let model_meta = self.model_meta.clone();
                let route_learning = self.route_learning.clone();
                let disabled_models = self.disabled_models.clone();
                let provider_cb_key = candidate.provider_cb_key.clone();
                let key_cb_key = candidate.key_cb_key.clone();
                let provider_name = candidate.provider_name.clone();
                let api_key = candidate.api_key.clone();
                // A1（2026-11-16）：prompt 估算先行——上游流没回 usage 时用它补账。
                let prompt_token_estimate =
                    crate::models::estimate_message_tokens(&request.messages);
                let route_model = route.model.clone();
                let attempt_index = candidate.attempt_index;
                let mut cancellation = crate::router::core::StreamCancellationGuard::new(
                    keyhub.clone(), model_meta.clone(), &request_id, attempt_index, &provider_name,
                    &route_model, &api_key, prompt_token_estimate, attempt_started);
                cancellation.observe(&first);
                cancellation.attach_lease(in_flight_guard);

                let wrapped = async_stream::stream! {
                    let mut cancellation = cancellation;
                    let _probe_permits = probe_permits;
                    // First chunk was already validated by open_failover_stream.
                    // A1（2026-11-16）：同时开始累积可见输出文本——上游没回 usage 时，
                    // 用「prompt 估算 + 累计文本估算」补记账（此前流式 token 约 97% 缺账）。
                    let mut stream_chars = 0u32;
                    crate::router::core::accumulate_stream_delta_chars(&first, &mut stream_chars);
                    let first_usage = crate::router::core::extract_chunk_usage(&first);
                    yield Ok(first);

                    // 累积流中各 chunk 携带的 usage 块（OpenAI 兼容流在末 chunk 回
                    // usage）。A1 起网关默认注入 stream_options.include_usage，渠道
                    // 可用 request_stream_usage=false 关闭；客户端自带的以客户端为准。
                    let mut last_usage = first_usage;
                    // A1：流终记账结果，供本生成器收尾处写 keyhub 的 token 窗口。
                    // 初值仅覆盖「Err 臂提前 return」的控制流，正常收尾必先赋值。
                    #[allow(unused_assignments)]
                    let mut usage_final: (Option<u32>, Option<u32>) = (None, None);

                    let mut stream = stream;
                    // ⑤ 流中停滞超时：把「连续 stall_timeout 无新 chunk」合成为一条
                    // Timeout 错误，交给下方流体错误的既有处理臂（记录失败 + 临时
                    // 冷却 + 尝试轨迹 + 终止流）——客户端已收到部分输出，不重试。
                    loop {
                        let next = match tokio::time::timeout(stall_timeout, stream.next()).await {
                            Ok(next) => next,
                            Err(_elapsed) => Some(Err(GatewayError::Timeout(format!(
                                "stream stalled: no new chunks for {}s",
                                stall_timeout.as_secs()
                            )))),
                        };
                        let Some(chunk) = next else {
                            // 上游正常收尾 —— 审查 N1：流式记账落地点（唯一一次）。
                            // A1（2026-11-16）：usage 缺失时用「prompt 估算 + 累计输出
                            // 文本估算」补账，进 estimated 列；有 usage 则按 reported 记。
                            let final_prompt =
                                last_usage.0.or(Some(prompt_token_estimate));
                            let final_completion = last_usage.1.or(Some(
                                stream_chars.div_ceil(4),
                            ));
                            usage_final = (final_prompt, final_completion);
                            break;
                        };
                        match chunk {
                            Ok(bytes) => {
                                if bytes.as_ref() == b"data: [DONE]\n\n" { continue; }
                                crate::live_flow::upstream_frame(&bytes);
                                cancellation.observe(&bytes);
                                // 提取本 chunk 的 usage（若有）；解析失败静默跳过。
                                // A1 修复：SSE 帧必须剥 data: 前缀再解析（整帧
                                // from_slice 必败 → usage 永远丢失 → reported 全 0）。
                                let chunk_usage =
                                    crate::router::core::extract_chunk_usage(&bytes);
                                if chunk_usage.0.is_some() || chunk_usage.1.is_some() {
                                    last_usage = (chunk_usage.0.or(last_usage.0), chunk_usage.1.or(last_usage.1));
                                }
                                // A1：本 chunk 的可见输出并入估算文本。
                                crate::router::core::accumulate_stream_delta_chars(
                                    &bytes,
                                    &mut stream_chars,
                                );
                                yield Ok(bytes)
                            }
                            Err(error) => {
                                tracing::info!(request_id = %request_id, provider = %provider_name, model = %route_model,
                                    key_id = %crate::keyhub::key_fingerprint(&api_key), attempt_index,
                                    stage = "attempt_end", route = "standard", phase = "stream_body", outcome = "error",
                                    elapsed_ms = attempt_started.elapsed().as_millis() as u64, error_kind = error.category(),
                                    "Upstream stream ended with error");
                                if !error.is_client_disconnect() {
                                    crate::tinybrain::finish(&mut shadow_attempt, false);
                                }
                                // Explicit error handling owns settlement from here.
                                cancellation.settle_partial();
                                if error.is_client_disconnect() {
                                    // Downstream client went away: the
                                    // upstream is not at fault — do NOT
                                    // penalize key/provider/circuit state.
                                    tracing::debug!(
                                        request_id = %request_id,
                                        provider = %provider_name,
                                        "Stream ended by client disconnect; not recording failure"
                                    );
                                    crate::router::core::record_request_attempt(&model_meta, &request_id,
                                        attempt_index, &provider_name, &route_model, &api_key,
                                        false, "client_disconnect", None, None, None, attempt_index > 1);
                                    yield Err(error);
                                    return;
                                }
                                // Partial content was already delivered: no
                                // further failover, but record the failure.
                                {
                                let auth = crate::router::core::begin_deployment_attempt(&model_meta, &provider_name, &api_key, &error, false);
                                record_stream_failure(
                                    &cb_registry, &keyhub, &model_meta, &route_learning,
                                    &disabled_models, &provider_cb_key, &key_cb_key,
                                    &provider_name, &api_key, &route_model, &request_id,
                                    &error, true, last_usage,
                                );
                                // The stream is already committed; never splice another model into it.

                                // Trace the attempt itself. Success is never booked for a
                                // body that died, so without this the failure left no record
                                // in the per-attempt trace at all.
                                crate::router::core::record_request_attempt_with_auth(
                                    &model_meta,
                                    &request_id,
                                    attempt_index,
                                    &provider_name,
                                    &route_model,
                                    &api_key,
                                    false,
                                    error.category(),
                                    Some(error.http_status()),
                                    Some(&crate::error::sanitize_diagnostic(&error.to_string())),
                                    crate::router::core::attempt_ledger_cooldown_seconds(&error),
                                    attempt_index > 1,
                                    auth.as_ref(),
                                );
                                }
                                yield Err(error);
                                return;
                            }
                        }
                    }

                    crate::tinybrain::finish(&mut shadow_attempt, true);
                    cancellation.disarm();
                    // The body completed, so this attempt counts as a success. Booking it
                    // when the first chunk arrived counted a stream that later died
                    // mid-body as both a success and a failure: the key's statistics
                    // stopped meaning anything and its breaker never reflected real
                    // health.
                    // A1：token 窗口同点补账（reported 与估算值都进 TPM/TPD）。
                    record_model_usage(
                        &model_meta, &provider_name, &route_model, true,
                        usage_final.0, usage_final.1,
                        crate::metadata::usage::TokenSources {
                            prompt_reported: last_usage.0.is_some(),
                            completion_reported: last_usage.1.is_some(),
                        },
                        Some(attempt_started.elapsed().as_millis().min(u64::MAX as u128) as u64),
                    );
                    keyhub.report_reserved_success(
                        &provider_name,
                        &api_key,
                        usage_final.0,
                        usage_final.1,
                    );
                    _probe_permits.0.success();
                    _probe_permits.1.success();
                    // The attempt trace is written here for the same reason: the outcome is
                    // only known once the body finished.
                    crate::router::core::record_request_attempt(
                        &model_meta,
                        &request_id,
                        attempt_index,
                        &provider_name,
                        &route_model,
                        &api_key,
                        true,
                        "",
                        None,
                        None,
                        None,
                        attempt_index > 1,
                    );
                    let elapsed = attempt_started.elapsed();
                    // End-to-end completion throughput includes connection, prefill and
                    // relay backpressure. It is not the provider's decoding speed.
                    let completion_tokens_per_second = usage_final.1
                        .filter(|_| elapsed.as_millis() > 0)
                        .map(|tokens| f64::from(tokens) / elapsed.as_secs_f64());
                    tracing::info!(request_id = %request_id, provider = %provider_name, model = %route_model,
                        key_id = %crate::keyhub::key_fingerprint(&api_key), attempt_index,
                        stage = "attempt_end", route = "standard", phase = "stream_body", outcome = "success",
                        elapsed_ms = elapsed.as_millis() as u64, prompt_tokens = ?usage_final.0,
                        completion_tokens = ?usage_final.1, tokens_reported = last_usage.0.is_some() && last_usage.1.is_some(),
                        completion_tokens_source = if last_usage.1.is_some() { "reported" } else { "estimated" },
                        completion_tokens_per_second = ?completion_tokens_per_second, rate_scope = "attempt_end_to_end",
                        "Upstream stream completed");
                    yield Ok(bytes::Bytes::from_static(b"data: [DONE]\n\n"));
                };

                Ok(Box::pin(wrapped))
            }
            OpenedStream::Failed(error) => Err(error),
        }
    }

    /// Send a generic OpenAI-compatible JSON request to an upstream endpoint with automatic routing.
    pub async fn post_openai_json(
        &self,
        model: &str,
        endpoint: &str,
        mut body: serde_json::Value,
        agent_name: Option<&str>,
    ) -> GatewayResult<ChatResponse> {
        let mut budget = {
            let cfg = self.config.load();
            crate::router::core::AttemptBudget::new(cfg.server.request_timeout, cfg.routing.retry.as_ref())
        };
        budget.shadow = self.tinybrain.as_ref().map(|shadow| shadow.request("generic_provider_batch"));
        let embedding_tokens = if endpoint.trim_start_matches('/') == "embeddings" {
            Some(crate::models::estimate_embedding_tokens(body.get("input")).ok_or_else(|| {
                GatewayError::InvalidRequest("Embeddings input must be text or token IDs".into())
            })?)
        } else {
            None
        };
        let route = self.resolve(model, agent_name)?;
        let request_id = format!("req-{}", uuid::Uuid::new_v4());
        let mut last_error: Option<GatewayError> = None;

        for provider_name in self.provider_order(&route.provider_name) {
            let Some(provider) = self.providers.get(&provider_name) else {
                continue;
            };
            let upstream_model = self.keyhub.resolve_model_for_provider(&provider_name, &route.model)
                .unwrap_or_else(|| crate::router::core::model_for_resolved_provider(&provider_name, &route.model));
            let pricing = {
                let config = self.config.load();
                crate::router::core::enforce_model_cost(&config.routing, self.model_meta.as_ref(),
                    &provider_name, provider.base_url(), &upstream_model, false)
            };
            if let Err(error) = pricing {
                last_error = Some(error);
                continue;
            }
            let mut keys = self
                .keyhub
                .free_candidates(&provider_name, &upstream_model, agent_name);
            if keys.is_empty()
                && provider_name.eq_ignore_ascii_case(&route.provider_name)
                && let Some(key) = self.keyhub.any_free_key(&provider_name)
            {
                keys.push(key);
            }

            for (key_idx, api_key) in keys.iter().enumerate() {
                if !budget.available() { return Err(last_error.unwrap_or_else(|| budget.error())); }
                let reserved = match super::reserve_released_key(&self.provider_gates, &self.keyhub,
                    &provider_name, &route.model, api_key, u64::from(embedding_tokens.unwrap_or(0)),
                    super::matching_release_alias(&self.config, model, &provider_name, &route.model)) {
                    Ok(reserved) => reserved,
                    Err(error) => { last_error = Some(error); continue; }
                };
                let Some(mut in_flight_guard) = reserved else {
                    // F2（11-14 复盘）：generic OpenAI 兼容链同样补哨兵行。
                    record_candidate_dropped(
                        &self.model_meta,
                        &request_id,
                        0,
                        &provider_name,
                        &route.model,
                        api_key,
                        "reserve_key failed (generic endpoint)",
                        true,
                    );
                    continue;
                };

                body["model"] = serde_json::Value::String(upstream_model.clone());
                tracing::info!(
                    request_id = %request_id,
                    provider = %provider_name,
                    endpoint = %endpoint,
                    model = %upstream_model,
                    key = %crate::keyhub::mask_key(api_key),
                    "Starting provider generic OpenAI request"
                );

                let dispatch_id = budget.dispatch();
                let mut shadow_attempt = budget.shadow.as_ref().map(|shadow| {
                    shadow.dispatch(dispatch_id, shadow.route(&provider_name, &upstream_model, api_key), || {
                        keys[key_idx..].iter().map(|key| shadow.route(&provider_name, &upstream_model, key)).collect()
                    })
                });
                let started = Instant::now();
                in_flight_guard.mark_dispatched();
                let response = match tokio::time::timeout_at(budget.deadline(),
                    provider.post_json(api_key, endpoint, body.clone())).await {
                    Ok(result) => result,
                    Err(_) => {
                        crate::tinybrain::finish(&mut shadow_attempt, false);
                        crate::router::core::record_request_attempt(&self.model_meta, &request_id, dispatch_id,
                            &provider_name, &upstream_model, api_key, false, "gateway_deadline", None, None, None, dispatch_id > 1);
                        return Err(budget.error());
                    }
                };
                crate::tinybrain::finish(&mut shadow_attempt, response.is_ok());
                match response {
                    Ok(response) => {
                        let (reported_prompt, reported_completion) = crate::models::extract_usage(&response.body);
                        let prompt = reported_prompt.or(embedding_tokens);
                        let completion = reported_completion.or(embedding_tokens.map(|_| 0));
                        in_flight_guard.mark_accounted();
                        self.keyhub.report_reserved_success(&provider_name, api_key, prompt, completion);
                        record_model_usage(&self.model_meta, &provider_name, &upstream_model, true,
                            prompt, completion, reported_prompt.is_some()
                                && (reported_completion.is_some() || embedding_tokens.is_some()),
                            Some(started.elapsed().as_millis() as u64));
                        crate::router::core::record_request_attempt(&self.model_meta, &request_id, dispatch_id,
                            &provider_name, &upstream_model, api_key, true, "success", Some(response.status), None, None, dispatch_id > 1);
                        return Ok(response);
                    }
                    Err(error) => {
                        in_flight_guard.mark_if_rejected(&error);
                        let status_code = error.http_status();
                        {
                            let auth = crate::router::core::begin_deployment_attempt(&self.model_meta, &provider_name, api_key, &error, false);
                            crate::router::core::record_request_attempt_with_auth(&self.model_meta, &request_id, dispatch_id,
                                &provider_name, &upstream_model, api_key, false, error.category(),
                                Some(status_code), Some(&crate::error::sanitize_diagnostic(&error.to_string())),
                                crate::router::core::attempt_ledger_cooldown_seconds(&error), dispatch_id > 1, auth.as_ref());
                            self.keyhub.report_gateway_error(&provider_name, api_key, &error);
                        }
                        if let Some(ref meta) = self.model_meta {
                            meta.learn_from_failure(
                                &provider_name,
                                &upstream_model,
                                &error.to_string(),
                                status_code,
                            );
                        }
                        tracing::warn!(
                            request_id = %request_id,
                            provider = %provider_name,
                            endpoint = %endpoint,
                            model = %upstream_model,
                            key = %crate::keyhub::mask_key(api_key),
                            http_status = status_code,
                            error_category = error.category(),
                            error = %crate::error::sanitize_diagnostic(&error.to_string()),
                            "Provider generic OpenAI request failed, trying fallback"
                        );
                        last_error = Some(error);
                    }
                }
            }
        }

        Err(last_error.unwrap_or(GatewayError::NoAvailableKeys {
            provider: route.provider_name.clone(),
            retry_after_seconds: self
                .keyhub
                .earliest_recovery_secs(&route.provider_name),
        }))
    }

    /// Compress context if enabled (RTK engine).
    ///
    /// 2026-11-30 方案 A：对 `role=tool` 的大块文本走 rtk 压缩（详见
    /// `src/context_compression.rs` 模块注释）。配置来自 config.yaml 的
    /// `context_compression`（enabled / command / min_message_tokens /
    /// timeout_seconds），热加载即时生效；任何压缩失败原样透传。
    pub(crate) async fn compress_context_if_enabled(
        &self,
        request: &ChatCompletionRequest,
    ) -> ChatCompletionRequest {
        let before_shape = crate::models::context_shape_diagnostics_enabled()
            .then(|| crate::models::context_shape(request));
        let cfg = &self.config.load().context_compression;
        if !cfg.enabled {
            if let Some(shape) = &before_shape {
                crate::models::log_context_shape(shape, shape, false);
            }
            return request.clone();
        }
        let started = std::time::Instant::now();
        let (compressed, attempted, replaced, before, after) =
            crate::context_compression::compress_request_with_cache(
                &cfg.command,
                cfg.min_message_tokens,
                cfg.timeout_seconds,
                cfg.cache_enabled,
                request,
            )
            .await;
        if attempted > 0 {
            if let Some(meta) = self.model_meta.as_ref() {
                if let Err(error) = meta.record_rtk_totals(
                    attempted, replaced, before, after, started.elapsed().as_millis() as u64,
                ) {
                    tracing::warn!(%error, "RTK aggregate write failed");
                }
            }
        }
        if attempted > 0 {
            tracing::info!(
                request_id = ?request.request_id,
                stage = "rtk_request",
                attempts = attempted,
                blocks = replaced,
                elapsed_ms = started.elapsed().as_millis() as u64,
                process_metrics = %crate::context_compression::metrics_snapshot(),
                before_chars = before,
                after_chars = after,
                saved_pct = (100.0 * (before - after) as f64 / before.max(1) as f64) as u32,
                "context compression applied (rtk)"
            );
        }
        if let Some(before_shape) = before_shape.filter(|shape| shape.should_log()) {
            let after_shape = crate::models::context_shape(&compressed);
            crate::models::log_context_shape(&before_shape, &after_shape, true);
        }
        compressed
    }
}
