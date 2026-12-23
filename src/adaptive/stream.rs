//! 自适应流包装与质量上报（2026-11-23 拆分）
use super::*;
use super::selection::*;

pub fn status_for_adaptive_error(error: &GatewayError) -> StatusCode {
    StatusCode::from_u16(error.http_status()).unwrap_or(StatusCode::BAD_GATEWAY)
}

/// Book a failed adaptive attempt across every learning system.
///
/// Shared by the non-streaming and streaming paths so a candidate that fails
/// on its first chunk is penalised exactly like a candidate that fails the
/// request outright.
#[allow(clippy::too_many_arguments)]
pub(super) async fn report_adaptive_failure(
    state: &AppState,
    scope: &AdaptiveScope,
    profile: &profile::TaskProfile,
    selection: &AdaptiveSelection,
    error: &GatewayError,
    dispatch_id: i64,
    request_id: &str,
    started: std::time::Instant,
) {
    let status_code = error.http_status();
    if error.is_client_disconnect() {
        record_request_attempt(&state.model_meta, request_id, dispatch_id,
            &selection.provider, &selection.model, &selection.api_key,
            false, "client_disconnect", None, None, None, dispatch_id > 1);
        return;
    }
    // Count observed execution failures, not local deadlines or cancellation.
    state.scoring.adaptive_learning.observe_error(
        &selection.provider, &selection.model, profile, error);
    let kind = crate::error_classifier::classify_error(status_code, &reqwest::header::HeaderMap::new(), &error.to_string());
    {
    let auth = crate::router::core::begin_deployment_attempt(&state.model_meta, &selection.provider, &selection.api_key, error, true);
    if kind.penalizes_provider() {
        state.circuit_breaker_registry.get_or_create(&format!("{}::{}", selection.provider, selection.model))
            .record_failure_with_retry_after(kind, error.retry_after_seconds());
    }
    let honor_retry_after = state
        .config
        .load()
        .routing
        .retry
        .as_ref()
        .map(|r| r.honor_retry_after)
        .unwrap_or(true);
    if kind.penalizes_key() {
        state.circuit_breaker_registry.get_or_create(&format!("{}::{}::{}", selection.provider, selection.model, key_fingerprint(&selection.api_key)))
            .record_key_failure(kind, error, honor_retry_after, &selection.provider, &selection.api_key);
    }
    // Do not route provider/request failures through key-wide cooldown.
    // Authentication must reach the persistent KeyHub state, even when the
    // model-level cooldown helper returns a duration.
    let keywide_cooldown_seconds = if kind.penalizes_key() && !error.is_client_disconnect() {
        if kind == crate::error_classifier::ErrorKind::AuthenticationFailed {
            state.keyhub.report_gateway_error(&selection.provider, &selection.api_key, error);
            None
        } else {
            let cooldown = report_real_model_key_cooldown_with(
                &state.keyhub, &selection.provider, &selection.api_key,
                &selection.model, error, honor_retry_after,
            );
            if cooldown.is_none() {
                state.keyhub.report_gateway_error(&selection.provider, &selection.api_key, error);
            }
            cooldown
        }
    } else { None };
    crate::router::core::record_request_attempt_with_auth(
        &state.model_meta,
        request_id,
        dispatch_id,
        &selection.provider,
        &selection.model,
        &selection.api_key,
        false,
        error.category(),
        Some(status_code),
        Some(&error.to_string()),
        keywide_cooldown_seconds.map(|v| v as i64).or_else(|| {
            Some(model_deployment_cooldown_seconds_with(
                &selection.provider,
                error,
                state.config.load().routing.cooldown_seconds as i64,
                honor_retry_after,
            ) as i64)
        }),
        dispatch_id > 1,
        auth.as_ref(),
    );
    }
    if let Some(meta) = state.model_meta.as_ref() {
        for task in &selection.task_kinds {
            let _ = meta.record_task_usage(
                &selection.provider,
                &selection.model,
                scope_agent(scope),
                &format!("{task:?}").to_lowercase(),
                false,
                started.elapsed().as_millis() as i64,
                None,
                None,
            );
        }
    }
    // 把这次失败也写进 model_usage（请求级）。不写的话 model_usage 只反映 `/v1`，
    // 成功率会虚高到 99.9%，`get_model_performance_summary` 改读 model_usage 后
    // 就分不出好坏了。这里用 `record_usage_failure` 而不是 `record_model_usage`，
    // 后者会额外写 `general` 行，把 `/auto` 的尝试级数据混进 `/v1` 的统计。
    crate::router::core::record_usage_failure(
        &state.model_meta,
        &selection.provider,
        &selection.model,
        Some(started.elapsed().as_millis() as u64),
    );
    // An upstream outage, auth or quota failure says nothing about task
    // capability. Keep usage/attempt accounting, but do not poison capability evidence.
    if kind == crate::error_classifier::ErrorKind::ContextWindowExceeded {
        record_profile_observations(state, &selection.provider, &selection.model, profile, "failure");
    }
    match state.route_learning.observe_deployment_failure(
        &selection.provider,
        &selection.model,
        &selection.api_key,
        error,
        Some(&state.sse_tx),
    ) {
        crate::route_learning::RouteLearningAction::Recorded {
            reason,
            count,
            threshold,
        } => {
            tracing::info!(
                request_id,
                provider = %selection.provider,
                model = %selection.model,
                reason,
                count,
                threshold,
                "Adaptive route learning recorded failure evidence"
            );
        }
        crate::route_learning::RouteLearningAction::Disabled { reason, count } => {
            tracing::warn!(
                request_id,
                provider = %selection.provider,
                model = %selection.model,
                reason,
                count,
                "Adaptive route learning disabled model"
            );
        }
        crate::route_learning::RouteLearningAction::Ignored => {}
    }
    tracing::warn!(
        provider = %selection.provider,
        model = %selection.model,
        attempt = dispatch_id,
        error = %error,
        stage = "adaptive_route_failed",
        "Adaptive route candidate failed, trying next fallback"
    );
}

/// How long a candidate gets to produce its first chunk before the adaptive
/// router gives up on it and moves to the next candidate.
pub(super) const ADAPTIVE_FIRST_CHUNK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// How long a client should wait before retrying while the model inventory is
/// still empty. Discovery normally finishes in a few seconds; five seconds keeps
/// a retry from stampeding the gateway while still being short enough to be
/// useful.
pub(super) const COLD_START_RETRY_AFTER_SECONDS: u64 = 5;

/// A streaming completion already committed by the adaptive router.
///
/// The first chunk has been consumed and is re-injected by the time this is
/// returned, so a candidate that dies on its first chunk is still replaced
/// by the next one instead of being handed to the client.
pub struct AdaptiveStream {
    pub stream: crate::providers::traits::StreamResponse,
    pub provider: String,
    pub model: String,
}

/// 记录一次「质量失败」：上游返回 200，但正文不可用。
///
/// ⚠️ 与 [`report_adaptive_failure`] 的区别：**不做 24h 模型级冷却、不扣
/// 长期额度**。这里的问题是模型能力，不是渠道/额度问题。
///
/// F1（11-14 复盘）修订——「不锁 key」改为**key 级短冷却**：此前本函数只记
/// 账本不进 keyhub breaker，同一个 key 会被反复选中又反复被质量闸门拒绝
/// （11-14 实测 openrouter 0bc8a 废 217 次仍 status=available、fail_count=0，
/// 多跳请求内渠道内 key 集合恒为单元素）。现在每次质量拒绝调用
/// [`KeyHub::report_quality_failure`]，连续 `routing.quality_threshold`（默认 2）
/// 次废即短暂冷却该 key，free_candidates 自动跳过，下一候选自然换 key。
/// 24h 级模型冷却仍由 [`report_adaptive_failure`] 独占，两者不重复。
///
/// ⚠️ 仍不要为了「省事」改成调用 `report_adaptive_failure`：那会把模型能力
/// 问题当成渠道问题，把整个 key 打进 24h 冷却，免费额度被白白浪费。
pub(super) fn report_quality_rejection(
    state: &AppState,
    scope: &AdaptiveScope,
    profile: &profile::TaskProfile,
    selection: &AdaptiveSelection,
    issue: quality::QualityIssue,
    dispatch_id: i64,
    request_id: &str,
    started: std::time::Instant,
    usage: (Option<u32>, Option<u32>),
    reported: bool,
) {
    state.scoring.adaptive_learning.observe_quality_failure(&selection.provider, &selection.model, profile);
    state.keyhub.add_stream_token_usage(
        &selection.provider, &selection.api_key, usage.0, usage.1,
    );
    if let Some(meta) = state.model_meta.as_ref() {
        // Record the failed attempt and its consumption in the same usage write.
        meta.learn_from_request_with_token_source(
            &selection.provider, &selection.model, false,
            usage.0.map(i64::from), usage.1.map(i64::from), reported,
            started.elapsed().as_millis() as i64,
        );
        for task in &selection.task_kinds {
            let _ = meta.record_task_usage(
                &selection.provider,
                &selection.model,
                scope_agent(scope),
                &format!("{task:?}").to_lowercase(),
                false,
                started.elapsed().as_millis() as i64,
                usage.0.map(i64::from),
                usage.1.map(i64::from),
            );
        }
    }
    // 质量闸门拒掉也算一次失败，同样写进 model_usage（请求级）。
    // 理由同 `report_adaptive_failure`：不写的话 model_usage 的失败项只有
    // HTTP 错误，`empty_content` / `reasoning_only` 这类「200 但正文为空」
    // 会被完全漏掉，模型看起来 100% 成功。
    // 通用准则：能力观测的 `outcome` 只有 `success` / `failure` 两个值，
    // 全仓其它调用点都按这个二元约定统计。质量失败属于 `failure`。
    // 具体的失败类别（empty_content / repetition / thinking_exhausted）走
    // `record_request_attempt` 的 `error_category`，不要在这里另开枚举值。
    record_profile_observations(
        state,
        &selection.provider,
        &selection.model,
        profile,
        "failure",
    );
    record_request_attempt(
        &state.model_meta,
        request_id,
        dispatch_id,
        &selection.provider,
        &selection.model,
        &selection.api_key,
        false,
        issue.category(),
        Some(200),
        Some(issue.describe()),
        None,
        dispatch_id > 1,
    );
    // F1（11-14 复盘）：质量拒绝进 keyhub breaker——连续 quality_threshold 次废
    // 即短冷却该 key（消灭「废 217 次 fail_count=0」的状态失真与黏滞）。
    // key 级作用域正确：内容废的根因多在 key/账号级（11-14：0bc8a 废 217 而
    // 同渠道 fa0e1 废 0），且冷却档从最短档起、探测机制自动恢复。
    if !selection.api_key.is_empty() {
        state
            .keyhub
            .report_quality_failure(&selection.provider, &selection.api_key, issue.category());
    }
    tracing::warn!(
        provider = %selection.provider,
        model = %selection.model,
        attempt = dispatch_id,
        issue = issue.category(),
        stage = "adaptive_quality_rejected",
        "Adaptive candidate returned HTTP 200 but unusable content; switching candidate"
    );
}

/// Stream a chat completion through the adaptive router.
///
/// Mirrors [`chat`]: candidates are tried in score order and a candidate that
/// fails before its first chunk is reported and replaced. The first chunk is
/// only buffered until the quality gate has enough text to judge (see
/// `src/adaptive/quality.rs`); once committed, the choice is final and later
/// failures are only recorded, because SSE cannot be re-routed in-band.
pub async fn chat_stream(
    state: &AppState,
    scope: AdaptiveScope,
    request: ChatCompletionRequest,
) -> GatewayResult<AdaptiveStream> {
    use futures::StreamExt;

    ensure_enabled(state)?;
    let mut budget = {
        let cfg = state.config.load();
        crate::router::core::AttemptBudget::new(cfg.server.request_timeout, cfg.routing.retry.as_ref())
    };
    budget.restrict_deadline(adaptive_deadline(state));
    let deadline = budget.deadline();
    // C5（2026-11-19）：死请求发前拦截 + null text parts 清洗——与 /v1 入口
    // 同语义（一处策略多消费点同步，勿只修 router 侧）。
    let mut request = request;
    crate::router::core::sanitize_null_text_parts(&mut request);
    if let Some(reason) = crate::router::core::validate_chat_request_shape(&request) {
        return Err(GatewayError::InvalidRequest(reason));
    }
    let request = tokio::time::timeout_at(deadline, state.router.compress_context_if_enabled(&request))
        .await.map_err(|_| budget.error())?;
    let route_task = route_task(state, &scope, &request.model);
    let agent = scope_agent(&scope).or(request.agent_name.as_deref());
    let profile = build_task_profile(agent, &request, route_task.as_deref());
    let mut last_error: Option<GatewayError> = None;
    let request_id = request
        .request_id
        .clone()
        .unwrap_or_else(|| format!("req-{}", uuid::Uuid::new_v4()));
    let selections = select_model_candidates_with_profile(state, &scope, &request, &profile, Some(&request_id))?;
    let shadow = state.router.tinybrain.as_ref().map(|shadow| shadow.request("adaptive_plan"));
    let mut shadow_candidates = shadow.as_ref().map(|shadow| {
        selections.iter().map(|c| shadow.route(&c.provider, &c.model, &c.api_key)).collect()
    });
    // 质量闸门配置：热加载，一次请求只读一次。
    let quality_config = state.config.load().routing.quality_guard;
    let stream_end_policies = state.config.load().routing.stream_end_policies.clone();

    let mut plan = decision::CandidatePlan::new(selections);
    while let Some((attempt_index, selection)) = plan.next_ready(&budget).await {
        if !budget.available() {
            return Err(last_error.unwrap_or_else(|| budget.error()));
        }
        if !selection_still_allowed(state, &scope, &request.model, &selection) {
            last_error = Some(GatewayError::ModelNotAllowed(selection.model.clone()));
            continue;
        }
        let Some(provider) = state.providers.get(&selection.provider) else {
            last_error = Some(GatewayError::ProviderNotFound(selection.provider));
            continue;
        };
        let pricing = {
            let config = state.config.load();
            crate::router::core::enforce_model_cost(&config.routing, state.model_meta.as_ref(),
                &selection.provider, provider.base_url(), &selection.model, selection.allow_paid)
        };
        if let Err(error) = pricing {
            last_error = Some(error);
            plan.block_deployment(&selection);
            continue;
        }
        let provider_cb_key = format!("{}::{}", selection.provider, selection.model);
        let key_cb_key = format!("{}::{}::{}", selection.provider, selection.model, key_fingerprint(&selection.api_key));
        let provider_cb = state.circuit_breaker_registry.get_or_create(&provider_cb_key);
        let key_cb = state.circuit_breaker_registry.get_or_create(&key_cb_key);
        let Some(provider_probe) = provider_cb.acquire() else {
            let recovery = provider_cb.cooldown_remaining_secs().max(key_cb.cooldown_remaining_secs()).max(state.keyhub.key_recovery_secs(&selection.provider,&selection.api_key).unwrap_or(0));
            plan.defer(&selection, recovery);
            last_error = Some(GatewayError::CircuitOpen { circuit: provider_cb_key, retry_after_seconds: recovery });
            continue;
        };
        let Some(key_probe) = key_cb.acquire() else {
            let recovery = key_cb.cooldown_remaining_secs().max(provider_cb.cooldown_remaining_secs()).max(state.keyhub.key_recovery_secs(&selection.provider,&selection.api_key).unwrap_or(0));
            plan.defer(&selection, recovery);
            last_error = Some(GatewayError::CircuitOpen { circuit: key_cb_key, retry_after_seconds: recovery });
            continue;
        };
        let reserved = match crate::router::reserve_released_key(&state.provider_gates, &state.keyhub,
            &selection.provider, &selection.model, &selection.api_key, profile.reservation_tokens, None) {
            Ok(reserved) => reserved,
            Err(error) => { last_error = Some(error); continue; }
        };
        let Some(mut in_flight_guard) = reserved else {
            // F2（11-14 复盘）：流式路径同样落账本（与非流式分支语义一致）。
            record_request_attempt(
                &state.model_meta,
                &request_id,
                -((attempt_index + 1) as i64),
                &selection.provider,
                &selection.model,
                &selection.api_key,
                false,
                "no_available_key",
                None,
                Some("reserve_key failed: all keys cooling"),
                None,
                false,
            );
            tracing::warn!(
                request_id = %request_id,
                provider = %selection.provider,
                model = %selection.model,
                stage = "candidate_dropped",
                "Adaptive stream candidate dropped: no free key (reserve failed)"
            );
            let recovery = state.keyhub.key_recovery_secs(&selection.provider, &selection.api_key);
            if let Some(seconds) = recovery { plan.defer(&selection, seconds); }
            last_error = Some(GatewayError::NoAvailableKeys {
                provider: selection.provider.clone(),
                retry_after_seconds: recovery,
            });
            continue;
        };

        let mut attempt_request = request.clone();
        attempt_request.model = selection.model.clone();
        attempt_request.agent_name = scope_agent(&scope)
            .map(str::to_string)
            .or(attempt_request.agent_name);
        attempt_request.stream = Some(true);
        let dispatch_id = budget.dispatch();
        let mut shadow_attempt = shadow.as_ref().map(|shadow| {
            shadow.dispatch(dispatch_id, shadow.route(&selection.provider, &selection.model, &selection.api_key),
                || shadow_candidates.take().unwrap_or_default())
        });
        let started = std::time::Instant::now();

        tracing::info!(
            request_id = %request_id, attempt_index = dispatch_id,
            key_id = %key_fingerprint(&selection.api_key), route = "adaptive", stream = true,
            provider = %selection.provider,
            model = %selection.model,
            score = selection.score,
            attempt = attempt_index + 1,
            task_kinds = ?selection.task_kinds,
            dispatch_id,
            stage = "adaptive_route_decision",
            "Adaptive route selected streaming candidate"
        );

        let first_timeout=state.scoring.adaptive_learning.estimate(&selection.provider,&selection.model,&profile).stream_open_timeout(ADAPTIVE_FIRST_CHUNK_TIMEOUT);
        let first_event_deadline = deadline.min(tokio::time::Instant::now() + first_timeout);
        tracing::info!(request_id = %request_id, attempt_index = dispatch_id,
            provider = %selection.provider, model = %selection.model,
            key_id = %key_fingerprint(&selection.api_key), stage = "attempt_start", route = "adaptive", stream = true,
            "Dispatch adaptive upstream stream");
        crate::live_flow::attempt(&selection.provider, &selection.model, dispatch_id, "waiting");
        in_flight_guard.mark_dispatched();
        let (opened, observed_http_status) = match tokio::time::timeout_at(
            first_event_deadline, crate::live_flow::observe_http_error(provider.chat_stream(&selection.api_key, attempt_request)),
        ).await {
            Ok(result) => result,
            Err(_) if tokio::time::Instant::now() >= deadline => {
                crate::tinybrain::finish(&mut shadow_attempt, false);
                tracing::info!(request_id = %request_id, attempt_index = dispatch_id,
                    stage = "stream_open_deadline", phase = "response_headers", route = "adaptive",
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "Stream opening exhausted the request budget");
                record_request_attempt(
                    &state.model_meta, &request_id, dispatch_id,
                    &selection.provider, &selection.model, &selection.api_key,
                    false, "gateway_deadline", None, Some("adaptive total budget expired"),
                    None, false,
                );
                return Err(adaptive_budget_error());
            }
            Err(_) => (Err(GatewayError::Timeout("adaptive stream open timed out".into())), None),
        };
        let headers_elapsed = started.elapsed();
        if opened.is_ok() && let Some(attempt) = &mut shadow_attempt {
            attempt.headers(headers_elapsed);
        }
        let first_answer = std::sync::Arc::new(std::sync::OnceLock::new());
        let mut stream = match opened {
            Ok(stream) => crate::providers::sse::normalize_observed(
                stream,
                crate::providers::sse::request_end_policy(
                    stream_end_policies.get(&selection.provider).copied().unwrap_or_default(),
                    &request,
                ),
                request.n.unwrap_or(1),
                Some(crate::providers::sse::StreamTrace::new(&request_id, dispatch_id,
                    &selection.provider, &selection.model, &selection.api_key, "adaptive",
                    started, headers_elapsed).with_first_answer(first_answer.clone())),
            ),
            Err(error) => {
                crate::tinybrain::finish(&mut shadow_attempt, false);
                in_flight_guard.mark_if_rejected(&error);
                tracing::info!(request_id = %request_id, attempt_index = dispatch_id,
                    stage = "attempt_end", phase = "response_headers", outcome = "error", route = "adaptive",
                    elapsed_ms = headers_elapsed.as_millis() as u64, error_kind = error.category(),
                    "Adaptive stream failed before response headers were accepted");
                report_adaptive_failure(
                    state,
                    &scope,
                    &profile,
                    &selection,
                    &error,
                    dispatch_id,
                    &request_id,
                    started,
                )
                .await;
                plan.on_failure(&selection, &error);
                crate::live_flow::attempt_with_http_error(
                    &selection.provider, &selection.model, dispatch_id, error.category(), observed_http_status,
                );
                last_error = Some(error);
                continue;
            }
        };

        // 流式质量闸门：先缓冲，攒够 `quality_guard.min_chars` 才判定。
        // 客户端此时还没收到任何 token，所以在这里换候选是透明的。
        // ⚠️ 不要为了「降低首字延迟」删掉这段缓冲：低能力模型会先吐几百个
        // 正常字符，然后开始无限循环；删掉缓冲就等于把整段死循环推给客户端。
        let stall_timeout = std::time::Duration::from_secs(
            state.config.load().routing.stall_timeout_secs,
        );
        // 缓冲上限：短回合一到点就提交，不能整段缓冲到流结束。
        // ⚠️ 没有这个上限，短回复（< min_chars）会完全失去流式体验。
        // ⚠️ 计时必须从「首包到达」开始，不能从循环开始算：从循环开始算的话，
        // 首包超过 max_wait_ms 的模型（大多数）会立刻触发到点提交，而那时
        // `guard` 里一个字都没有，闸门等于没生效。
        let max_wait_ms = quality_config.max_wait_ms;
        let mut guard_deadline: Option<std::time::Instant> = None;
        let mut first_event_elapsed = None;
        let mut guard = quality::StreamQualityGuard::new(quality_config);
        let mut buffered: Vec<bytes::Bytes> = Vec::new();
        let mut buffered_bytes = 0usize;
        let mut precommit_chars = 0u32;
        let mut precommit_usage: (Option<u32>, Option<u32>) = (None, None);
        let precommit_prompt = crate::models::estimate_message_tokens(&request.messages);
        let mut replaceable: Option<GatewayError> = None;
        let mut quality_issue: Option<quality::QualityIssue> = None;
        let mut stream_finished = false;

        // With quality checks disabled, commit as soon as a validated event is available.
        while buffered.is_empty() || (quality_config.enabled && !guard.is_ready()) {
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            let timeout = match guard_deadline {
                None => first_event_deadline.saturating_duration_since(tokio::time::Instant::now()),
                Some(deadline) => {
                    // ⚠️ 只有正文有内容时才允许到点提交。
                    // 如果只有 reasoning_content（正文为空），到点提交等于把
                    // 「思考耗尽」原样交给客户端 —— `finish()` 永远跑不到，
                    // 闸门就看不到这类失败。这时继续等正文或流结束。
                    if guard.text().is_empty() {
                        stall_timeout
                    } else {
                        let remaining =
                            deadline.saturating_duration_since(std::time::Instant::now());
                        if remaining.is_zero() {
                            break; // 到点：提交已缓冲内容
                        }
                        stall_timeout.min(remaining)
                    }
                }
            };
            let timeout = timeout.min(deadline.saturating_duration_since(tokio::time::Instant::now()));
            match tokio::time::timeout(timeout, stream.next()).await {
                Ok(Some(Ok(chunk))) => {
                    crate::live_flow::upstream_frame(&chunk);
                    if first_event_elapsed.is_none() { crate::live_flow::attempt(&selection.provider, &selection.model, dispatch_id, "quality_buffer"); }
                    first_event_elapsed.get_or_insert_with(|| started.elapsed());
                    // 首包到达才开始计时。
                    guard_deadline.get_or_insert_with(|| {
                        std::time::Instant::now()
                            + std::time::Duration::from_millis(max_wait_ms)
                    });
                    crate::router::core::accumulate_stream_delta_chars(&chunk, &mut precommit_chars);
                    let usage = crate::router::core::extract_chunk_usage(&chunk);
                    precommit_usage = (usage.0.or(precommit_usage.0), usage.1.or(precommit_usage.1));
                    buffered_bytes = buffered_bytes.saturating_add(chunk.len());
                    if buffered_bytes > 4 * 1024 * 1024 {
                        replaceable = Some(GatewayError::UpstreamError(
                            "adaptive quality preamble exceeds 4 MiB".into(),
                        ));
                        break;
                    }
                    if let Some(issue) = guard.push(&chunk) {
                        quality_issue = Some(issue);
                        break;
                    }
                    buffered.push(chunk);
                }
                Ok(Some(Err(error))) => {
                    replaceable = Some(error);
                    break;
                }
                Ok(None) => {
                    stream_finished = true;
                    break;
                }
                Err(_) => {
                    if !guard.text().is_empty()
                        && guard_deadline
                            .is_some_and(|deadline| std::time::Instant::now() >= deadline)
                    {
                        // 缓冲到点，不是上游故障：把已有内容提交出去。
                        break;
                    }
                    replaceable = Some(if buffered.is_empty() {
                        GatewayError::Timeout(format!(
                            "first stream chunk not received within {}s",
                            first_timeout.as_secs()
                        ))
                    } else {
                        GatewayError::Timeout(format!(
                            "stream stalled: no new chunks for {}s",
                            timeout.as_secs()
                        ))
                    });
                    break;
                }
            }
        }

        if tokio::time::Instant::now() >= deadline {
            crate::tinybrain::finish(&mut shadow_attempt, false);
            if precommit_usage.0.is_some() && precommit_usage.1.is_some() {
                state.keyhub.add_stream_token_usage(&selection.provider, &selection.api_key, precommit_usage.0, precommit_usage.1);
                in_flight_guard.mark_accounted();
            }
            tracing::info!(request_id = %request_id, attempt_index = dispatch_id,
                stage = "stream_open_deadline", route = "adaptive",
                phase = if first_event_elapsed.is_some() { "quality_buffer" } else { "first_event" },
                response_headers_ms = headers_elapsed.as_millis() as u64,
                elapsed_ms = started.elapsed().as_millis() as u64,
                "Stream opening exhausted the request budget");
            record_request_attempt(
                &state.model_meta, &request_id, dispatch_id,
                &selection.provider, &selection.model, &selection.api_key,
                false, "gateway_deadline", None, Some("adaptive pre-commit budget expired"),
                None, false,
            );
            return Err(adaptive_budget_error());
        }

        if let Some(issue) = quality_issue {
            crate::tinybrain::finish(&mut shadow_attempt, false);
            in_flight_guard.mark_accounted();
            report_quality_rejection(
                state,
                &scope,
                &profile,
                &selection,
                issue,
                dispatch_id,
                &request_id,
                started,
                (
                    precommit_usage.0.or(Some(precommit_prompt)),
                    precommit_usage.1.or(Some(precommit_chars.div_ceil(4))),
                ),
                precommit_usage.0.is_some() && precommit_usage.1.is_some(),
            );
            plan.on_quality_rejection(&selection);
            crate::live_flow::attempt(&selection.provider, &selection.model, dispatch_id, "quality_rejected");
            last_error = Some(GatewayError::QualityRejected(format!(
                "{}: {}",
                selection.model,
                issue.describe()
            )));
            continue;
        }

        if let Some(error) = replaceable {
            crate::tinybrain::finish(&mut shadow_attempt, false);
            // A complete upstream usage pair can settle the reservation.
            // Without it, keep the existing uncertain hold (do not charge
            // observed estimates on top of the same reservation).
            let settled_usage = if precommit_usage.0.is_some() && precommit_usage.1.is_some() {
                state.keyhub.add_stream_token_usage(&selection.provider, &selection.api_key,
                    precommit_usage.0, precommit_usage.1);
                in_flight_guard.mark_accounted();
                precommit_usage
            } else { (None, None) };
            state.scoring.adaptive_learning.observe_error(&selection.provider, &selection.model, &profile, &error);
            {
            let auth = crate::router::core::begin_deployment_attempt(&state.model_meta, &selection.provider, &selection.api_key, &error, false);
            report_stream_failure(state, &selection, &request_id, &error, settled_usage);
            crate::router::core::record_request_attempt_with_auth(
                &state.model_meta, &request_id, dispatch_id,
                &selection.provider, &selection.model, &selection.api_key,
                false, error.category(), Some(error.http_status()),
                Some(&error.to_string()),
                crate::router::core::attempt_ledger_cooldown_seconds(&error),
                dispatch_id > 1,
                auth.as_ref(),
            );
            }
            plan.on_failure(&selection, &error);
            crate::live_flow::attempt(&selection.provider, &selection.model, dispatch_id, error.category());
            last_error = Some(error);
            continue;
        }

        if stream_finished {
            // 流在攒够 `min_chars` 前就结束了：用 finish() 做最后一次判定。
            if let Some(issue) = guard.finish() {
                crate::tinybrain::finish(&mut shadow_attempt, false);
                in_flight_guard.mark_accounted();
                report_quality_rejection(
                    state,
                    &scope,
                    &profile,
                    &selection,
                    issue,
                    dispatch_id,
                    &request_id,
                    started,
                    (
                        precommit_usage.0.or(Some(precommit_prompt)),
                        precommit_usage.1.or(Some(precommit_chars.div_ceil(4))),
                    ),
                    precommit_usage.0.is_some() && precommit_usage.1.is_some(),
                );
                plan.on_quality_rejection(&selection);
                crate::live_flow::attempt(&selection.provider, &selection.model, dispatch_id, "quality_rejected");
            last_error = Some(GatewayError::QualityRejected(format!(
                    "{}: {}",
                    selection.model,
                    issue.describe()
                )));
                continue;
            }
            if buffered.is_empty() {
                crate::tinybrain::finish(&mut shadow_attempt, false);
                let error = GatewayError::UpstreamError(
                    "upstream closed stream without data".into(),
                );
                state.scoring.adaptive_learning.observe_error(&selection.provider, &selection.model, &profile, &error);
            report_stream_failure(state, &selection, &request_id, &error, (None, None));
            record_request_attempt(
                &state.model_meta, &request_id, dispatch_id,
                &selection.provider, &selection.model, &selection.api_key,
                false, error.category(), Some(error.http_status()),
                Some(&error.to_string()),
                crate::router::core::attempt_ledger_cooldown_seconds(&error),
                dispatch_id > 1,
            );
                plan.on_failure(&selection, &error);
                crate::live_flow::attempt(&selection.provider, &selection.model, dispatch_id, error.category());
                last_error = Some(error);
                continue;
            }
        }

        // One commit event per selected attempt. The normalized first frame
        // may be a previously buffered role event, not the true first SSE event.
        let first_usable = started.elapsed();
        tracing::info!(request_id = %request_id, provider = %selection.provider, model = %selection.model,
            key_id = %key_fingerprint(&selection.api_key), attempt_index = dispatch_id,
            stage = "stream_commit", route = "adaptive",
            response_headers_ms = headers_elapsed.as_millis() as u64,
            normalized_ready_ms = ?first_event_elapsed.map(|t| t.as_millis() as u64),
            quality_buffer_ms = ?first_event_elapsed.map(|t| first_usable.saturating_sub(t).as_millis() as u64),
            commit_ms = first_usable.as_millis() as u64,
            "Adaptive stream selected; not a completed request");
        crate::live_flow::attempt(&selection.provider, &selection.model, dispatch_id, "upstream_ready");
        let outcome_state = AppState::clone(state);
        let outcome_scope = scope.clone();
        let outcome_profile = profile.clone();
        let outcome_selection = selection.clone();

        let keyhub = state.keyhub.clone();
        let cb_registry = state.circuit_breaker_registry.clone();
        let model_meta = state.model_meta.clone();
        let route_learning = state.route_learning.clone();
        let disabled_models = state.disabled_models.clone();
        let provider_name = selection.provider.clone();
        let route_model = selection.model.clone();
        let api_key = selection.api_key.clone();
        let provider_cb_key = format!("{provider_name}::{route_model}");
        let key_cb_key = format!("{provider_name}::{route_model}::{}", crate::keyhub::key_fingerprint(&api_key));
        let stream_request_id = request_id.clone();
        // A1（2026-11-16）：prompt 估算——上游流没回 usage 时补账用。
        let prompt_token_estimate = crate::models::estimate_message_tokens(&request.messages);
        // ⑤ 流中停滞判定窗口（config 可配，缺省 90s，中文注释见 RoutingConfig）
        // 注意：`stall_timeout` 已在上面质量闸门缓冲阶段声明，这里不再重复。

        let mut cancellation = crate::router::core::StreamCancellationGuard::new(
            keyhub.clone(), model_meta.clone(), &stream_request_id, dispatch_id,
            &provider_name, &route_model, &api_key, prompt_token_estimate, started);
        // All buffered frames were already consumed upstream, even when the
        // client drops the returned stream without polling it.
        for frame in &buffered { cancellation.observe(frame); }
        cancellation.attach_lease(in_flight_guard);
        let wrapped = async_stream::stream! {
            let mut cancellation = cancellation;
            let probe_permits = (provider_probe, key_probe);
            // 质量闸门已放行：把缓冲的首段一次性提交给客户端。
            // A1：缓冲首段同样计入可见输出文本与 usage 捕获。
            let mut stream_chars = 0u32;
            let mut last_usage: (Option<u32>, Option<u32>) = (None, None);
            for chunk in buffered {
                if chunk.as_ref() == b"data: [DONE]\n\n" { continue; }
                crate::router::core::accumulate_stream_delta_chars(&chunk, &mut stream_chars);
                let chunk_usage = crate::router::core::extract_chunk_usage(&chunk);
                if chunk_usage.0.is_some() || chunk_usage.1.is_some() {
                    last_usage = (chunk_usage.0.or(last_usage.0), chunk_usage.1.or(last_usage.1));
                }
                yield Ok(chunk);
            }
            let mut stream = stream;
            // ⑤ 流中停滞超时：合成为 Timeout 错误走既有失败臂（同 chat.rs 的处理）
            loop {
                let next = match tokio::time::timeout(stall_timeout, stream.next()).await {
                    Ok(next) => next,
                    Err(_elapsed) => Some(Err(crate::error::GatewayError::Timeout(format!(
                        "stream stalled: no new chunks for {}s",
                        stall_timeout.as_secs()
                    )))),
                };
                let Some(chunk) = next else {
                    crate::tinybrain::finish(&mut shadow_attempt, true);
                    cancellation.disarm();
                    // The normalized stream has validated the terminal event.
                    // Book the request and token usage together, exactly once.
                    let reported = last_usage.0.is_some() && last_usage.1.is_some();
                    let final_prompt = last_usage.0.or(Some(prompt_token_estimate));
                    let final_completion = last_usage.1.or(Some(stream_chars.div_ceil(4)));
                    let completion_elapsed = started.elapsed();
                    super::outcome::record_success(&outcome_state, &outcome_scope, &outcome_profile,
                        &outcome_selection, &stream_request_id, dispatch_id, 200,
                        completion_elapsed, first_answer.get().copied(), (final_prompt, final_completion),
                        crate::metadata::usage::TokenSources {
                            prompt_reported: last_usage.0.is_some(),
                            completion_reported: last_usage.1.is_some(),
                        });
                    probe_permits.0.success();
                    probe_permits.1.success();
                    let elapsed = started.elapsed();
                    let completion_tokens_per_second = final_completion
                        .filter(|_| elapsed.as_millis() > 0)
                        .map(|tokens| f64::from(tokens) / elapsed.as_secs_f64());
                    tracing::info!(request_id = %stream_request_id, provider = %provider_name, model = %route_model,
                        key_id = %crate::keyhub::key_fingerprint(&api_key), attempt_index = dispatch_id,
                        stage = "attempt_end", phase = "stream_body", outcome = "success",
                        elapsed_ms = elapsed.as_millis() as u64, prompt_tokens = ?final_prompt,
                        completion_tokens = ?final_completion, tokens_reported = reported, route = "adaptive",
                        completion_tokens_source = if last_usage.1.is_some() { "reported" } else { "estimated" },
                        completion_tokens_per_second = ?completion_tokens_per_second, rate_scope = "attempt_end_to_end",
                        "Adaptive stream completed");
                    yield Ok(bytes::Bytes::from_static(b"data: [DONE]\n\n"));
                    break;
                };
                match chunk {
                    Ok(bytes) => {
                        if bytes.as_ref() == b"data: [DONE]\n\n" { continue; }
                        crate::live_flow::upstream_frame(&bytes);
                        cancellation.observe(&bytes);
                        crate::router::core::accumulate_stream_delta_chars(
                            &bytes,
                            &mut stream_chars,
                        );
                        // A1 修复：剥 data: 前缀解析 usage（整帧 from_slice 必败）。
                        let chunk_usage = crate::router::core::extract_chunk_usage(&bytes);
                        if chunk_usage.0.is_some() || chunk_usage.1.is_some() {
                            last_usage = (chunk_usage.0.or(last_usage.0), chunk_usage.1.or(last_usage.1));
                        }
                        yield Ok(bytes)
                    }
                    Err(error) => {
                        tracing::info!(request_id = %stream_request_id, provider = %provider_name, model = %route_model,
                            key_id = %crate::keyhub::key_fingerprint(&api_key), attempt_index = dispatch_id,
                            stage = "attempt_end", phase = "stream_body", route = "adaptive", outcome = "error",
                            elapsed_ms = started.elapsed().as_millis() as u64, error_kind = error.category(),
                            "Adaptive upstream stream ended with error");
                        if !error.is_client_disconnect() {
                            crate::tinybrain::finish(&mut shadow_attempt, false);
                        }
                        cancellation.settle_partial();
                        if error.is_client_disconnect() {
                            record_request_attempt(
                                &model_meta, &stream_request_id, dispatch_id,
                                &provider_name, &route_model, &api_key, false, error.category(),
                                Some(error.http_status()),
                                Some(&crate::error::sanitize_diagnostic(&error.to_string())),
                                None, dispatch_id > 1,
                            );
                            // The downstream client went away; the upstream is
                            // not at fault, so no state is penalised.
                            yield Err(error);
                            return;
                        }
                        outcome_state.scoring.adaptive_learning.observe_error(
                            &provider_name, &route_model, &outcome_profile, &error);
                        {
                        let auth = crate::router::core::begin_deployment_attempt(&model_meta, &provider_name, &api_key, &error, false);
                        let cooldown = if error.is_auth_failure() {
                            crate::router::core::attempt_ledger_cooldown_seconds(&error)
                        } else { None };
                        crate::router::core::record_request_attempt_with_auth(
                            &model_meta, &stream_request_id, dispatch_id,
                            &provider_name, &route_model, &api_key, false, error.category(),
                            Some(error.http_status()),
                            Some(&crate::error::sanitize_diagnostic(&error.to_string())),
                            cooldown, dispatch_id > 1, auth.as_ref(),
                        );
                        crate::router::chat::record_stream_failure(
                            &cb_registry,
                            &keyhub,
                            &model_meta,
                            &route_learning,
                            &disabled_models,
                            &provider_cb_key,
                            &key_cb_key,
                            &provider_name,
                            &api_key,
                            &route_model,
                            &stream_request_id,
                            &error,
                            outcome_state.config.load().routing.retry.as_ref()
                                .map(|r| r.honor_retry_after).unwrap_or(true),
                            last_usage,
                        );
                        }

                        yield Err(error);
                        return;
                    }
                }
            }
        };

        return Ok(AdaptiveStream {
            provider: selection.provider,
            model: selection.model,
            stream: Box::pin(wrapped),
        });
    }

    Err(last_error.unwrap_or_else(|| GatewayError::ModelNotFound(request.model.clone())))
}

/// Record a failure that happened before the first chunk was committed.
pub(super) fn report_stream_failure(
    state: &AppState,
    selection: &AdaptiveSelection,
    request_id: &str,
    error: &GatewayError,
    reported_usage: (Option<u32>, Option<u32>),
) {
    crate::router::chat::record_stream_failure(
        &state.circuit_breaker_registry,
        &state.keyhub,
        &state.model_meta,
        &state.route_learning,
        &state.disabled_models,
        &format!("{}::{}", selection.provider, selection.model),
        &format!("{}::{}::{}", selection.provider, selection.model, crate::keyhub::key_fingerprint(&selection.api_key)),
        &selection.provider,
        &selection.api_key,
        &selection.model,
        request_id,
        error,
        state.config.load().routing.retry.as_ref()
            .map(|r| r.honor_retry_after).unwrap_or(true),
        reported_usage,
    );
}
