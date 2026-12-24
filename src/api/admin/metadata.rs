use std::collections::{HashMap, HashSet};
use axum::extract::{Query, State};
use axum::{http::StatusCode, response::Json};
use serde_json::json;
use crate::AppState;

// A successful empty ledger and an unreadable/absent ledger are distinct.
type MetadataResponse = (StatusCode, Json<serde_json::Value>);

fn metadata_success(body: serde_json::Value) -> MetadataResponse {
    (StatusCode::OK, Json(body))
}

fn metadata_unavailable(section: &'static str) -> MetadataResponse {
    (StatusCode::SERVICE_UNAVAILABLE, Json(json!({
        "error": "metadata store unavailable", "section": section,
    })))
}

fn metadata_read_failure(section: &'static str, error: impl std::fmt::Display) -> MetadataResponse {
    tracing::warn!(section, error = %error, "Metadata report section unavailable");
    (StatusCode::SERVICE_UNAVAILABLE, Json(json!({
        "error": "metadata read unavailable", "section": section,
    })))
}

/// GET /admin/metadata — Summary stats about learned model metadata.
pub async fn admin_metadata_stats(State(state): State<AppState>) -> MetadataResponse {
    metadata_stats_response(state.model_meta.as_ref())
}

fn metadata_stats_response(meta: Option<&crate::metadata::ModelMetaStore>) -> MetadataResponse {
    let Some(meta) = meta else {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(json!({
            "enabled": false, "message": "Metadata DB not available",
            "error": "metadata store unavailable", "section": "stats",
        })));
    };

    let stats = match meta.get_stats() {
        Ok(s) => s,
        Err(e) => return metadata_read_failure("stats", e),
    };

    let error_summary = match meta.get_error_summary(30) {
        Ok(rows) => rows,
        Err(error) => return metadata_read_failure("error-summary", error),
    };
    let mut error_categories: std::collections::BTreeMap<String, i64> =
        std::collections::BTreeMap::new();
    let mut error_total = 0i64;
    let mut top_failing_models: Vec<serde_json::Value> = Vec::new();
    let mut model_fails: std::collections::HashMap<String, i64> = std::collections::HashMap::new();

    for e in &error_summary {
        *error_categories.entry(e.category.clone()).or_insert(0) += e.total;
        error_total += e.total;
        let key = format!("{}/{}", e.provider, e.model_id);
        *model_fails.entry(key).or_insert(0) += e.total;
    }

    let mut model_fails_vec: Vec<(String, i64)> = model_fails.into_iter().collect();
    model_fails_vec.sort_by_key(|b| std::cmp::Reverse(b.1));
    for (key, total) in model_fails_vec.iter().take(10) {
        top_failing_models.push(json!({ "model": key, "errors": total }));
    }

    metadata_success(json!({
        "enabled": true,
        "total_models": stats.total_models,
        "with_context_window": stats.with_context_window,
        "with_vision": stats.with_vision,
        "with_pricing": stats.with_pricing,
        "synced_sources": stats.synced_sources,
        "usage_records": stats.usage_records,
        "learned_rate_limits": stats.learned_rate_limits,
        "error_total": error_total,
        "error_categories": error_categories,
        "top_failing_models": top_failing_models,
    }))
}

/// GET /admin/metadata/models — List all learned model metadata.
pub async fn admin_metadata_models(State(state): State<AppState>) -> MetadataResponse {
    let Some(ref meta) = state.model_meta else {
        return metadata_unavailable("models");
    };

    match meta.list_models(None) {
        Ok(rows) => {
            let models: Vec<serde_json::Value> = rows
                .iter()
                .map(|m| {
                    json!({
                        "provider": m.provider,
                        "model_id": m.model_id,
                        "display_name": m.display_name,
                        "context_window": m.context_window,
                        "max_completion_tokens": m.max_completion_tokens,
                        "supports_vision": m.supports_vision,
                        "supports_tools": m.supports_tools,
                        "supports_reasoning": m.supports_reasoning,
                        "pricing_prompt": m.pricing_prompt,
                        "pricing_completion": m.pricing_completion,
                        "architecture_modality": m.architecture_modality,
                        "rpm_limit": m.rpm_limit,
                        "rpd_limit": m.rpd_limit,
                        "tpm_limit": m.tpm_limit,
                        "tpd_limit": m.tpd_limit,
                        "source": m.source,
                        "first_seen_at": m.first_seen_at,
                        "last_updated_at": m.last_updated_at,
                        "update_count": m.update_count,
                    })
                })
                .collect();
            metadata_success(json!({ "models": models, "total": models.len() }))
        }
        Err(e) => metadata_read_failure("models", e),
    }
}

/// GET /admin/metadata/usage — Usage summary. Defaults to all known history.
#[derive(serde::Deserialize)]
pub struct AttemptsQuery {
    limit: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct AttemptCategorySummary {
    pub category: String,
    pub count: usize,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct AttemptDeploymentSummary {
    pub deployment: String,
    pub provider: String,
    pub model_id: String,
    pub key_id: String,
    pub attempts: usize,
    pub failures: usize,
    pub last_error_category: Option<String>,
    pub last_http_status: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct AttemptRoutingAnalysis {
    pub total_attempts: usize,
    pub successful_attempts: usize,
    pub failed_attempts: usize,
    pub fallback_attempts: usize,
    pub top_error_categories: Vec<AttemptCategorySummary>,
    pub hot_deployments: Vec<AttemptDeploymentSummary>,
    pub recommendations: Vec<String>,
}

#[derive(serde::Deserialize)]
pub struct AttemptAnalysisQuery {
    limit: Option<i64>,
    #[serde(default)]
    use_model: bool,
    model: Option<String>,
}

pub fn summarize_attempts_for_routing(
    attempts: &[crate::metadata::RequestAttemptRow],
) -> AttemptRoutingAnalysis {
    let mut category_counts: HashMap<String, usize> = HashMap::new();
    let mut deployments: HashMap<(String, String, String), AttemptDeploymentSummary> = HashMap::new();
    let mut latest_failures: HashMap<(String, String, String), (i64, i64)> = HashMap::new();
    let mut provider_model_errors: HashMap<(String, String, String), HashSet<String>> =
        HashMap::new();
    let mut successful_attempts = 0;
    let mut fallback_attempts = 0;

    for attempt in attempts {
        if attempt.success {
            successful_attempts += 1;
        } else if let Some(category) = attempt.error_category.as_deref() {
            *category_counts.entry(category.to_string()).or_default() += 1;
            provider_model_errors
                .entry((
                    attempt.provider.clone(),
                    attempt.model_id.clone(),
                    category.to_string(),
                ))
                .or_default()
                .insert(attempt.key_id.clone());
        }
        if attempt.fallback {
            fallback_attempts += 1;
        }

        let deployment = format!(
            "{}/{}/{}",
            attempt.provider, attempt.model_id, attempt.key_id
        );
        let deployment_key = (attempt.provider.clone(), attempt.model_id.clone(), attempt.key_id.clone());
        let entry =
            deployments
                .entry(deployment_key.clone())
                .or_insert_with(|| AttemptDeploymentSummary {
                    deployment,
                    provider: attempt.provider.clone(),
                    model_id: attempt.model_id.clone(),
                    key_id: attempt.key_id.clone(),
                    attempts: 0,
                    failures: 0,
                    last_error_category: None,
                    last_http_status: None,
                });
        entry.attempts += 1;
        if !attempt.success {
            entry.failures += 1;
            // Match SQL newest-first ordering (created_at DESC, id DESC).
            // Keep the newest failure even if callers supply a different order.
            let order = (attempt.created_at, attempt.id);
            if latest_failures.get(&deployment_key).is_none_or(|last| order > *last) {
                latest_failures.insert(deployment_key, order);
                entry.last_error_category = attempt.error_category.clone();
                entry.last_http_status = attempt.http_status;
            }
        }
    }

    let mut top_error_categories: Vec<_> = category_counts
        .into_iter()
        .map(|(category, count)| AttemptCategorySummary { category, count })
        .collect();
    top_error_categories.sort_by(|a, b| b.count.cmp(&a.count).then(a.category.cmp(&b.category)));

    let mut hot_deployments: Vec<_> = deployments
        .into_values()
        .filter(|deployment| deployment.failures > 0)
        .collect();
    hot_deployments.sort_by(|a, b| {
        b.failures
            .cmp(&a.failures)
            .then(b.attempts.cmp(&a.attempts))
            .then(a.deployment.cmp(&b.deployment))
            .then(a.provider.cmp(&b.provider))
            .then(a.model_id.cmp(&b.model_id))
            .then(a.key_id.cmp(&b.key_id))
    });
    hot_deployments.truncate(10);

    let mut recommendations = Vec::new();
    let mut saturated: Vec<_> = provider_model_errors
        .into_iter()
        .filter(|((_, _, category), key_ids)| category == "rate_limited" && key_ids.len() >= 2)
        .collect();
    saturated.sort_by(|a, b| {
        b.1.len()
            .cmp(&a.1.len())
            .then(a.0.0.cmp(&b.0.0))
            .then(a.0.1.cmp(&b.0.1))
    });
    for ((provider, model_id, _category), key_ids) in saturated.into_iter().take(5) {
        recommendations.push(format!(
            "{provider}/{model_id} has {} distinct key IDs with rate_limited failures in the sample; account/quota-pool independence is unknown. Check the current limit scope and available routes before changing routing",
            key_ids.len()
        ));
    }
    for deployment in &hot_deployments {
        match deployment.last_error_category.as_deref() {
            Some("rate_limited") => recommendations.push(format!(
                "{} had a rate_limited failure in the sample; check current cooldown, limit scope and newer results before changing routing",
                deployment.deployment
            )),
            Some("upstream_error" | "malformed_stream" | "empty_response") => {
                recommendations.push(format!(
                    "{} should be deprioritized and retried only after healthier deployments",
                    deployment.deployment
                ));
            }
            Some("region_forbidden" | "model_forbidden") => recommendations.push(format!(
                "{} should be treated as model/provider access restricted, not generic key exhaustion",
                deployment.deployment
            )),
            Some("auth_failed") => recommendations.push(format!(
                "{} should be disabled until credentials are manually fixed",
                deployment.deployment
            )),
            _ => recommendations.push(format!(
                "{} needs more evidence before changing global routing",
                deployment.deployment
            )),
        }
    }
    if recommendations.is_empty() {
        recommendations.push(if attempts.is_empty() {
            "No attempts observed in the sample; routing health is unknown".to_string()
        } else {
            "No failing deployments in the sampled attempts; this is not a current health guarantee".to_string()
        });
    }

    AttemptRoutingAnalysis {
        total_attempts: attempts.len(),
        successful_attempts,
        failed_attempts: attempts.len().saturating_sub(successful_attempts),
        fallback_attempts,
        top_error_categories,
        hot_deployments,
        recommendations,
    }
}

pub fn build_attempt_analysis_prompt(
    attempts: &[crate::metadata::RequestAttemptRow],
    limit: i64,
) -> String {
    let mut lines = vec![
        "You are analyzing free LLM gateway routing logs.".to_string(),
        "This diagnostic model call is a real upstream request and consumes the same key/provider quota budget as user traffic.".to_string(),
        "Keys below are stable fingerprints, not raw secrets.".to_string(),
        format!("Analyze the newest {limit} routing attempts and recommend cooldown, probing, provider preference, and model fallback changes."),
        "Return concise JSON with: findings, likely_root_causes, routing_actions, confidence.".to_string(),
        String::new(),
    ];
    for attempt in attempts.iter().take(limit as usize) {
        lines.push(format!(
            "request_id={} attempt={} provider={} model={} key_id={} success={} category={} status={} fallback={} cooldown_s={}",
            attempt.request_id,
            attempt.attempt_index,
            attempt.provider,
            attempt.model_id,
            attempt.key_id,
            attempt.success,
            attempt.error_category.as_deref().unwrap_or("success"),
            attempt
                .http_status
                .map(|status| status.to_string())
                .unwrap_or_else(|| "none".to_string()),
            attempt.fallback,
            attempt
                .cooldown_seconds
                .map(|seconds| seconds.to_string())
                .unwrap_or_else(|| "none".to_string()),
        ));
    }
    lines.join("\n")
}

fn read_attempts(
    meta: Option<&crate::metadata::ModelMetaStore>,
    limit: i64,
    section: &'static str,
) -> Result<Vec<crate::metadata::RequestAttemptRow>, MetadataResponse> {
    meta.ok_or_else(|| metadata_unavailable(section))?
        .get_recent_attempts(limit)
        .map_err(|error| metadata_read_failure(section, error))
}

/// GET /admin/metadata/attempts - Recent structured routing attempts.
pub async fn admin_metadata_attempts(
    State(state): State<AppState>,
    Query(query): Query<AttemptsQuery>,
) -> MetadataResponse {
    let limit = query.limit.unwrap_or(100).clamp(1, 1000);
    match read_attempts(state.model_meta.as_ref(), limit, "attempts") {
        Ok(attempts) => metadata_success(json!({
            "attempts": attempts,
            "total": attempts.len(),
            "limit": limit,
        })),
        Err(response) => response,
    }
}

/// GET /admin/metadata/attempts/analyze - Analyze recent routing attempts locally or with a model.
/// ㉕ 工作流轨迹 UI:按请求分组的最近 N 条轨迹(每条含全部节点)
pub async fn admin_metadata_request_traces(
    State(state): State<AppState>,
    Query(query): Query<AttemptsQuery>,
) -> MetadataResponse {
    let Some(ref meta) = state.model_meta else {
        return metadata_unavailable("request-traces");
    };
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    match meta.get_recent_request_traces(limit) {
        Ok(traces) => metadata_success(serde_json::json!({ "traces": traces, "total": traces.len() })),
        Err(e) => metadata_read_failure("request-traces", e),
    }
}

pub async fn admin_metadata_observed_request_trace(
    State(state): State<AppState>,
    axum::extract::Path(id): axum::extract::Path<String>,
) -> (axum::http::StatusCode, Json<serde_json::Value>) {
    use axum::http::StatusCode;
    if !id.strip_prefix("flow-").is_some_and(|raw| {
        uuid::Uuid::parse_str(raw).is_ok_and(|parsed| parsed.hyphenated().to_string() == raw)
    }) {
        return (StatusCode::BAD_REQUEST, Json(serde_json::json!({ "error": "Invalid observation ID" })));
    }
    let Some(ref meta) = state.model_meta else {
        return (StatusCode::SERVICE_UNAVAILABLE, Json(serde_json::json!({ "error": "Trace store unavailable" })));
    };
    match meta.get_observed_request_trace(&id) {
        Ok(trace) => (StatusCode::OK, Json(serde_json::json!({
            "observation_id": id, "found": trace.is_some(), "trace": trace,
        }))),
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({ "error": "Trace lookup failed" }))),
    }
}

pub async fn admin_metadata_attempts_analyze(
    State(state): State<AppState>,
    Query(query): Query<AttemptAnalysisQuery>,
) -> MetadataResponse {
    let limit = query.limit.unwrap_or(100).clamp(1, 200);
    let attempts = match read_attempts(state.model_meta.as_ref(), limit, "attempts-analyze") {
        Ok(attempts) => attempts,
        Err(response) => return response,
    };
    let analysis = summarize_attempts_for_routing(&attempts);

    if !query.use_model {
        return metadata_success(json!({
            "analysis": analysis,
            "attempts": attempts,
            "total": attempts.len(),
            "limit": limit,
            "model_analysis": null,
            "model_call_costs_quota": false,
        }));
    }

    let model = query.model.unwrap_or_else(|| "chat".to_string());
    let prompt = build_attempt_analysis_prompt(&attempts, limit);
    let request = crate::models::ChatCompletionRequest {
        model: model.clone(),
        messages: vec![crate::models::ChatMessage {
            role: "user".to_string(),
            content: serde_json::Value::String(prompt),
            name: None,
            tool_calls: None,
            tool_call_id: None,
            extra: serde_json::Map::new(),
        }],
        temperature: Some(0.1),
        top_p: None,
        n: None,
        stream: Some(false),
        stop: None,
        max_tokens: Some(700),
        presence_penalty: None,
        frequency_penalty: None,
        user: Some("admin-log-analysis".to_string()),
        request_id: Some(format!("admin-log-analysis-{}", uuid::Uuid::new_v4())),
        agent_name: Some("admin".to_string()),
        extra: serde_json::Map::new(),
    };

    match state.router.chat(&request).await {
        Ok(response) => metadata_success(json!({
            "analysis": analysis,
            "attempts": attempts,
            "total": attempts.len(),
            "limit": limit,
            "model_analysis": crate::models::content_to_text(
                &response.body["choices"][0]["message"]["content"]
            ),
            "model": model,
            "model_call_costs_quota": true,
        })),
        Err(error) => metadata_success(json!({
            "analysis": analysis,
            "attempts": attempts,
            "total": attempts.len(),
            "limit": limit,
            "model_analysis": null,
            "model": model,
            "model_call_costs_quota": true,
            "model_error": error.to_string(),
        })),
    }
}

/// GET /admin/metadata/deployments - Provider/model/key health learned from attempts.
pub async fn admin_metadata_deployments(State(state): State<AppState>) -> MetadataResponse {
    let Some(ref meta) = state.model_meta else {
        return metadata_unavailable("deployments");
    };

    match meta.get_deployment_states() {
        Ok(deployments) => metadata_success(json!({
            "deployments": deployments,
            "total": deployments.len(),
        })),
        Err(e) => metadata_read_failure("deployments", e),
    }
}

pub async fn admin_metadata_usage(
    State(state): State<AppState>,
    Query(query): Query<HashMap<String, String>>,
) -> MetadataResponse {
    let Some(ref meta) = state.model_meta else {
        return metadata_unavailable("usage");
    };

    let days = query
        .get("days")
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(0);

    match meta.get_usage_summary(days) {
        Ok(rows) => {
            let total_requests: i64 = rows.iter().map(|u| u.total_requests).sum();
            let total_prompt_tokens: i64 = rows.iter().map(|u| u.total_prompt_tokens).sum();
            let total_completion_tokens: i64 = rows.iter().map(|u| u.total_completion_tokens).sum();
            let reported_prompt_tokens: i64 = rows.iter().map(|u| u.reported_prompt_tokens).sum();
            let reported_completion_tokens: i64 =
                rows.iter().map(|u| u.reported_completion_tokens).sum();
            let estimated_prompt_tokens: i64 = rows.iter().map(|u| u.estimated_prompt_tokens).sum();
            let estimated_completion_tokens: i64 =
                rows.iter().map(|u| u.estimated_completion_tokens).sum();
            let total_success: i64 = rows.iter().map(|u| u.total_success).sum();
            let total_errors: i64 = rows.iter().map(|u| u.total_errors).sum();
            let token_reported_requests: i64 = rows.iter().map(|u| u.token_reported_requests).sum();
            let token_estimated_requests = total_requests.saturating_sub(token_reported_requests);
            let usage: Vec<serde_json::Value> = rows
                .iter()
                .map(|u| {
                    let token_reporting_coverage = if u.total_requests > 0 {
                        Some(u.token_reported_requests as f64 / u.total_requests as f64)
                    } else {
                        None
                    };
                    json!({
                        "provider": u.provider,
                        "model_id": u.model_id,
                        "total_requests": u.total_requests,
                        "total_prompt_tokens": u.total_prompt_tokens,
                        "total_completion_tokens": u.total_completion_tokens,
                        "reported_prompt_tokens": u.reported_prompt_tokens,
                        "reported_completion_tokens": u.reported_completion_tokens,
                        "reported_tokens": u.reported_prompt_tokens + u.reported_completion_tokens,
                        "estimated_prompt_tokens": u.estimated_prompt_tokens,
                        "estimated_completion_tokens": u.estimated_completion_tokens,
                        "estimated_tokens": u.estimated_prompt_tokens + u.estimated_completion_tokens,
                        "token_reported_requests": u.token_reported_requests,
                        "token_estimated_requests": u.total_requests.saturating_sub(u.token_reported_requests),
                        "token_reporting_coverage": token_reporting_coverage,
                        "total_success": u.total_success,
                        "total_errors": u.total_errors,
                        "last_used_at": u.last_used_at,
                    })
                })
                .collect();
            let lifetime = meta.get_usage_lifetime().ok();
            metadata_success(json!({
                "usage": usage,
                "total": usage.len(),
                "lifetime": lifetime,
                "summary": {
                    "window_days": if days > 0 { serde_json::Value::from(days) } else { serde_json::Value::Null },
                    "total_requests": total_requests,
                    "total_prompt_tokens": total_prompt_tokens,
                    "total_completion_tokens": total_completion_tokens,
                    "total_tokens": total_prompt_tokens + total_completion_tokens,
                    "reported_prompt_tokens": reported_prompt_tokens,
                    "reported_completion_tokens": reported_completion_tokens,
                    "reported_tokens": reported_prompt_tokens + reported_completion_tokens,
                    "estimated_prompt_tokens": estimated_prompt_tokens,
                    "estimated_completion_tokens": estimated_completion_tokens,
                    "estimated_tokens": estimated_prompt_tokens + estimated_completion_tokens,
                    "total_success": total_success,
                    "total_errors": total_errors,
                    "token_reported_requests": token_reported_requests,
                    "token_estimated_requests": token_estimated_requests,
                    "token_reporting_coverage": if total_requests > 0 { serde_json::Value::from(token_reported_requests as f64 / total_requests as f64) } else { serde_json::Value::Null },
                    "token_source_note": "reported_tokens come from upstream usage fields; estimated_tokens are local approximations",
                }
            }))
        }
        Err(e) => metadata_read_failure("usage", e),
    }
}

/// GET /admin/metadata/usage/daily — Dense daily usage buckets.
/// Pass `by_model=true` to include sparse provider/model rows from the daily ledger.
pub async fn admin_metadata_usage_daily(
    State(state): State<AppState>,
    Query(query): Query<HashMap<String, String>>,
) -> MetadataResponse {
    let by_model = query.get("by_model").is_some_and(|value| value == "true");
    let Some(ref meta) = state.model_meta else {
        return metadata_unavailable("usage-daily");
    };

    let days = query
        .get("days")
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(7)
        .clamp(1, 366);

    if by_model {
        return match meta.get_usage_daily_with_models(days) {
            Ok((daily, models)) => metadata_success(json!({
                "total": daily.len(),
                "days": daily,
                "models": models,
                "window_days": days,
                "date_basis": "gateway_local",
            })),
            Err(e) => metadata_read_failure("usage-daily-models", e),
        };
    }

    match meta.get_usage_daily_summary(days) {
        Ok(rows) => metadata_success(json!({
            "days": rows,
            "total": rows.len(),
            "window_days": days,
        })),
        Err(e) => metadata_read_failure("usage-daily", e),
    }
}

/// GET /admin/metadata/usage/hourly — Dense hourly usage buckets.
pub async fn admin_metadata_usage_hourly(
    State(state): State<AppState>,
    Query(query): Query<HashMap<String, String>>,
) -> MetadataResponse {
    let Some(ref meta) = state.model_meta else {
        return metadata_unavailable("usage-hourly");
    };

    let hours = query
        .get("hours")
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(24)
        .clamp(1, 24 * 366);

    match meta.get_usage_hourly_summary(hours) {
        Ok(rows) => metadata_success(json!({
            "hours": rows,
            "total": rows.len(),
            "window_hours": hours,
        })),
        Err(e) => metadata_read_failure("usage-hourly", e),
    }
}

/// GET /admin/metadata/usage/lifetime — All-time aggregate usage totals.
pub async fn admin_metadata_usage_lifetime(
    State(state): State<AppState>,
) -> Json<serde_json::Value> {
    let Some(ref meta) = state.model_meta else {
        return Json(json!({ "lifetime": null }));
    };

    match meta.get_usage_lifetime() {
        Ok(lifetime) => Json(json!({ "lifetime": lifetime })),
        Err(e) => Json(json!({ "error": e.to_string() })),
    }
}

pub async fn admin_metadata_tasks(
    State(state): State<AppState>,
    Query(query): Query<HashMap<String, String>>,
) -> MetadataResponse {
    let Some(ref meta) = state.model_meta else {
        return metadata_unavailable("tasks");
    };

    let days = query
        .get("days")
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(state.config.load().adaptive_routing.learning_window_days);

    match meta.get_task_stats_summary(days) {
        Ok(rows) => {
            let tasks: Vec<serde_json::Value> = rows
                .iter()
                .map(|row| {
                    let success_rate = if row.request_count > 0 {
                        Some(row.success_count as f64 / row.request_count as f64)
                    } else {
                        None
                    };
                    let avg_latency_ms = if row.request_count > 0 {
                        Some(row.total_latency_ms / row.request_count)
                    } else {
                        None
                    };
                    json!({
                        "provider": row.provider,
                        "model_id": row.model_id,
                        "agent": row.agent,
                        "task_kind": row.task_kind,
                        "request_count": row.request_count,
                        "success_count": row.success_count,
                        "error_count": row.error_count,
                        "success_rate": success_rate,
                        "avg_latency_ms": avg_latency_ms,
                        "prompt_tokens": row.prompt_tokens,
                        "completion_tokens": row.completion_tokens,
                        "last_used_at": row.last_used_at,
                    })
                })
                .collect();
            metadata_success(json!({
                "tasks": tasks,
                "total": tasks.len(),
                "window_days": days,
            }))
        }
        Err(e) => metadata_read_failure("tasks", e),
    }
}

/// GET /admin/metadata/capabilities — Learned model capability observations.
pub async fn admin_metadata_capabilities(State(state): State<AppState>) -> MetadataResponse {
    let Some(ref meta) = state.model_meta else {
        return metadata_unavailable("capabilities");
    };

    match meta.get_capability_observation_summary() {
        Ok(rows) => {
            let capabilities: Vec<serde_json::Value> = rows
                .iter()
                .map(|row| {
                    json!({
                        "provider": row.provider,
                        "model_id": row.model_id,
                        "capability": row.capability,
                        "outcome": row.outcome,
                        "count": row.count,
                        "last_observed_at": row.last_observed_at,
                    })
                })
                .collect();
            metadata_success(json!({ "capabilities": capabilities, "total": capabilities.len() }))
        }
        Err(e) => metadata_read_failure("capabilities", e),
    }
}

/// GET /admin/routing/adaptive — Explain adaptive routing for a synthetic request.
pub async fn admin_adaptive_routing_diagnostics(
    State(state): State<AppState>,
    Query(query): Query<HashMap<String, String>>,
) -> Json<serde_json::Value> {
    let model = query
        .get("model")
        .cloned()
        .unwrap_or_else(|| "auto".to_string());
    let content = query
        .get("q")
        .cloned()
        .unwrap_or_else(|| "diagnose adaptive route".to_string());
    let agent = query.get("agent").cloned();
    let scope = if let Some(provider) = query.get("provider") {
        crate::adaptive::AdaptiveScope::Provider(provider.clone())
    } else if let Some(group) = query.get("group") {
        crate::adaptive::AdaptiveScope::ProviderGroup(group.clone())
    } else if let Some(agent) = agent.clone() {
        crate::adaptive::AdaptiveScope::Agent(agent)
    } else {
        crate::adaptive::AdaptiveScope::Auto
    };

    let request = crate::models::ChatCompletionRequest {
        model,
        messages: vec![crate::models::ChatMessage {
            role: "user".into(),
            content: serde_json::Value::String(content),
            name: None,
            tool_calls: None,
            tool_call_id: None,
            extra: serde_json::Map::new(),
        }],
        temperature: None,
        top_p: None,
        n: None,
        stream: Some(false),
        stop: None,
        max_tokens: None,
        presence_penalty: None,
        frequency_penalty: None,
        user: None,
        request_id: None,
        agent_name: agent,
        extra: serde_json::Map::new(),
    };

    match crate::adaptive::routing_diagnostics(&state, &scope, &request) {
        Ok(diagnostics) => Json(json!({ "success": true, "diagnostics": diagnostics })),
        Err(error) => Json(json!({ "success": false, "error": error.to_string() })),
    }
}

/// GET /admin/routing/groups — List adaptive provider groups visible to users.
pub async fn admin_adaptive_routing_groups(
    State(state): State<AppState>,
) -> Json<serde_json::Value> {
    let groups = crate::adaptive::routing_groups_summary(&state);
    Json(json!({
        "enabled": state.config.load().adaptive_routing.enabled,
        "groups": groups,
        "total": groups.len(),
    }))
}

/// GET /admin/routing/routes — List adaptive OpenAI-compatible route prefixes.
pub async fn admin_adaptive_routing_routes(
    State(state): State<AppState>,
) -> Json<serde_json::Value> {
    let routes = crate::adaptive::routing_routes_summary(&state);
    Json(json!({
        "enabled": state.config.load().adaptive_routing.enabled,
        "routes": routes,
        "total": routes.len(),
    }))
}

/// GET /admin/metadata/errors — Error summary across all models (last 30 days).
pub async fn admin_metadata_errors(State(state): State<AppState>) -> MetadataResponse {
    let Some(ref meta) = state.model_meta else {
        return metadata_unavailable("errors");
    };

    match meta.get_error_summary(30) {
        Ok(rows) => {
            let errors: Vec<serde_json::Value> = rows
                .iter()
                .map(|e| {
                    json!({
                        "provider": e.provider,
                        "model_id": e.model_id,
                        "category": e.category,
                        "total": e.total,
                    })
                })
                .collect();
            metadata_success(json!({ "errors": errors, "total": errors.len() }))
        }
        Err(e) => metadata_read_failure("errors", e),
    }
}

/// GET /admin/metadata/sync — Sync status from public sources.
pub async fn admin_metadata_sync_status(State(state): State<AppState>) -> MetadataResponse {
    let Some(ref meta) = state.model_meta else {
        return metadata_unavailable("sync-status");
    };

    match meta.get_sync_status() {
        Ok(rows) => {
            let sources: Vec<serde_json::Value> = rows
                .iter()
                .map(|s| {
                    json!({
                        "source_name": s.source_name,
                        "last_sync_at": s.last_sync_at,
                        "items_found": s.items_found,
                        "items_updated": s.items_updated,
                        "error_message": s.error_message,
                    })
                })
                .collect();
            metadata_success(json!({ "sources": sources, "total": sources.len() }))
        }
        Err(e) => metadata_read_failure("sync-status", e),
    }
}

#[cfg(test)]
mod metadata_reporting_tests {
    use super::*;
    use crate::metadata::{ModelMetaStore, RequestAttemptRow};

    #[test]
    fn absent_or_failed_metadata_is_not_a_successful_empty_report() {
        for section in ["models", "request-traces", "deployments", "usage",
            "usage-daily", "usage-hourly", "tasks", "capabilities", "errors", "sync-status"] {
            let (status, Json(body)) = metadata_unavailable(section);
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(body, json!({"error":"metadata store unavailable","section":section}));
        }

        let (status, Json(body)) = metadata_stats_response(None);
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body["enabled"], false);
        assert!(body["error"].is_string());
        assert!(body.get("error_total").is_none());

        for section in ["attempts", "attempts-analyze"] {
            let (status, Json(body)) = read_attempts(None, 100, section).unwrap_err();
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(body, json!({"error":"metadata store unavailable","section":section}));

            let store = ModelMetaStore::open(":memory:").unwrap();
            assert!(read_attempts(Some(&store), 100, section).unwrap().is_empty());
            store.inner_db().lock().execute_batch("DROP TABLE request_attempts").unwrap();
            assert!(store.get_recent_attempts(100).is_err());
            let (status, Json(body)) = read_attempts(Some(&store), 100, section).unwrap_err();
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(body, json!({"error":"metadata read unavailable","section":section}));
        }
    }

    #[test]
    fn metadata_stats_does_not_fabricate_zero_on_sql_failure() {
        let store = ModelMetaStore::open(":memory:").unwrap();
        let (status, Json(body)) = metadata_stats_response(Some(&store));
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["enabled"], true);
        assert_eq!(body["error_total"], 0);
        assert_eq!(body["error_categories"], json!({}));
        assert_eq!(body["top_failing_models"], json!([]));
        assert_eq!(body["usage_records"], 0);
        assert_eq!(body["total_models"], 0);
        assert!(body.get("error").is_none());

        store.inner_db().lock().execute_batch("DROP TABLE model_errors").unwrap();
        // Previously get_error_summary(...).unwrap_or_default() silently hid
        // this failure behind zero errors and a successful report.
        assert!(store.get_stats().is_ok());
        assert!(store.get_error_summary(30).is_err());
        let (status, Json(body)) = metadata_stats_response(Some(&store));
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, json!({"error":"metadata read unavailable","section":"error-summary"}));

        for table in ["model_meta", "sync_state", "model_usage", "rate_limit_learned"] {
            let store = ModelMetaStore::open(":memory:").unwrap();
            store.inner_db().lock().execute_batch(&format!("DROP TABLE {table}")).unwrap();
            assert!(store.get_stats().is_err());
            let (status, Json(body)) = metadata_stats_response(Some(&store));
            assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(body, json!({"error":"metadata read unavailable","section":"stats"}));
        }
    }

    fn attempt(id: i64, at: i64, provider: &str, model: &str, key: &str,
               category: Option<&str>, status: Option<i64>) -> RequestAttemptRow {
        RequestAttemptRow {
            id, created_at: at, request_id: format!("synthetic-{id}"), attempt_index: 1,
            provider: provider.into(), model_id: model.into(), key_id: key.into(),
            success: category.is_none(), error_category: category.map(String::from),
            http_status: status, error_message: None, cooldown_seconds: None, fallback: false,
        }
    }

    #[test]
    fn attempt_report_uses_latest_failure_and_does_not_infer_account_or_cooldown() {
        let rows = [
            attempt(4, 20, "p", "m", "k1", None, Some(200)),
            attempt(3, 10, "p", "m", "k1", Some("rate_limited"), Some(429)),
            attempt(2, 10, "p", "m", "k1", Some("upstream_error"), Some(502)),
            attempt(1, 9, "p", "m", "k2", Some("rate_limited"), Some(429)),
        ];
        for sample in [rows.to_vec(), rows.iter().rev().cloned().collect()] {
            let result = summarize_attempts_for_routing(&sample);
            assert_eq!((result.total_attempts, result.successful_attempts, result.failed_attempts), (4,1,3));
            let k1 = result.hot_deployments.iter().find(|d| d.key_id == "k1").unwrap();
            assert_eq!((k1.attempts,k1.failures,k1.last_error_category.as_deref(),k1.last_http_status),
                       (3,2,Some("rate_limited"),Some(429)));
            let advice = result.recommendations.join("\n");
            assert!(advice.contains("2 distinct key IDs"));
            assert!(advice.contains("account/quota-pool independence is unknown"));
            assert!(advice.contains("check current cooldown, limit scope and newer results"));
            assert!(!advice.contains("independent account keys"));
            assert!(!advice.contains("should stay in cooldown"));
        }

        let empty = summarize_attempts_for_routing(&[]);
        assert_eq!(empty.total_attempts, 0);
        assert!(empty.hot_deployments.is_empty());
        assert!(empty.recommendations.join(" ").contains("health is unknown"));
        let healthy = summarize_attempts_for_routing(&rows[..1]);
        assert_eq!(healthy.successful_attempts, 1);
        assert!(healthy.recommendations.join(" ").contains("not a current health guarantee"));
    }

    #[test]
    fn attempt_deployment_grouping_does_not_collide_on_slashes() {
        let result = summarize_attempts_for_routing(&[
            attempt(2, 10, "provider/a", "b", "k", Some("rate_limited"), Some(429)),
            attempt(1, 9, "provider", "a/b", "k", Some("upstream_error"), Some(502)),
        ]);
        assert_eq!(result.hot_deployments.len(), 2);
        assert!(result.hot_deployments.iter().all(|d| d.attempts == 1 && d.failures == 1));
        assert!(result.hot_deployments.iter().any(|d| d.provider == "provider/a" && d.model_id == "b" && d.last_http_status == Some(429)));
        assert!(result.hot_deployments.iter().any(|d| d.provider == "provider" && d.model_id == "a/b" && d.last_http_status == Some(502)));
    }
}
