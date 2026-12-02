use std::collections::{HashMap, HashSet};
use axum::extract::{Query, State};
use axum::response::Json;
use serde_json::json;
use crate::AppState;

/// Keep blocking SQLite work off Tokio's inference and SSE workers. A permit
/// stays with the blocking job even if the requesting client disconnects.
async fn run_metadata_report<F>(job: F) -> Json<serde_json::Value>
where
    F: FnOnce() -> Json<serde_json::Value> + Send + 'static,
{
    static SLOTS: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);
    let Ok(permit) = SLOTS.try_acquire() else {
        return Json(json!({"error": "Metadata reports busy; retry shortly"}));
    };
    match tokio::task::spawn_blocking(move || {
        let _permit = permit;
        job()
    }).await {
        Ok(result) => result,
        Err(e) => {
            tracing::warn!(error = %e, "Metadata report worker failed");
            Json(json!({"error": "Metadata report worker failed"}))
        }
    }
}


/// GET /admin/metadata — Summary stats about learned model metadata.
pub async fn admin_metadata_stats(State(state): State<AppState>) -> Json<serde_json::Value> {
    run_metadata_report(move || {
        let Some(ref meta) = state.model_meta else {
            return Json(json!({ "enabled": false, "message": "Metadata DB not available" }));
        };
    
        let stats = match meta.get_stats() {
            Ok(s) => s,
            Err(e) => return Json(json!({ "enabled": true, "error": e.to_string() })),
        };
    
        let error_summary = meta.get_error_summary(30).unwrap_or_default();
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
    
        Json(json!({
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
    }).await
}

/// GET /admin/metadata/models — List all learned model metadata.
pub async fn admin_metadata_models(State(state): State<AppState>) -> Json<serde_json::Value> {
    run_metadata_report(move || {
        let Some(ref meta) = state.model_meta else {
            return Json(json!({ "models": [], "total": 0 }));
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
                Json(json!({ "models": models, "total": models.len() }))
            }
            Err(e) => Json(json!({ "error": e.to_string() })),
        }
    }).await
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
    let mut deployments: HashMap<String, AttemptDeploymentSummary> = HashMap::new();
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
        let entry =
            deployments
                .entry(deployment.clone())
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
            entry.last_error_category = attempt.error_category.clone();
            entry.last_http_status = attempt.http_status;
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
            "{provider}/{model_id} has {} independent account keys rate-limited in the sample; switch provider/model family first, then add more independent accounts if this model must stay primary",
            key_ids.len()
        ));
    }
    for deployment in &hot_deployments {
        match deployment.last_error_category.as_deref() {
            Some("rate_limited") => recommendations.push(format!(
                "{} should stay in cooldown/probing until a successful half-open request proves recovery",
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
        recommendations.push(
            "No failing deployments in the sampled attempts; keep routing by quota headroom and latency"
                .to_string(),
        );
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

/// GET /admin/metadata/attempts - Recent structured routing attempts.
pub async fn admin_metadata_attempts(
    State(state): State<AppState>,
    Query(query): Query<AttemptsQuery>,
) -> Json<serde_json::Value> {
    run_metadata_report(move || {
        let Some(ref meta) = state.model_meta else {
            return Json(json!({ "attempts": [], "total": 0 }));
        };
    
        let limit = query.limit.unwrap_or(100).clamp(1, 1000);
        match meta.get_recent_attempts(limit) {
            Ok(attempts) => Json(json!({
                "attempts": attempts,
                "total": attempts.len(),
                "limit": limit,
            })),
            Err(e) => Json(json!({ "error": e.to_string(), "attempts": [], "total": 0 })),
        }
    }).await
}

/// GET /admin/metadata/attempts/analyze - Analyze recent routing attempts locally or with a model.
/// ㉕ 工作流轨迹 UI:按请求分组的最近 N 条轨迹(每条含全部节点)
pub async fn admin_metadata_request_traces(
    State(state): State<AppState>,
    Query(query): Query<AttemptsQuery>,
) -> Json<serde_json::Value> {
    run_metadata_report(move || {
        let Some(ref meta) = state.model_meta else {
            return Json(serde_json::json!({ "traces": [], "total": 0 }));
        };
        let limit = query.limit.unwrap_or(50).clamp(1, 200);
        match meta.get_recent_request_traces(limit) {
            Ok(traces) => Json(serde_json::json!({ "traces": traces, "total": traces.len() })),
            Err(e) => Json(serde_json::json!({ "error": e.to_string(), "traces": [], "total": 0 })),
        }
    }).await
}

pub async fn admin_metadata_attempts_analyze(
    State(state): State<AppState>,
    Query(query): Query<AttemptAnalysisQuery>,
) -> Json<serde_json::Value> {
    let Some(ref meta) = state.model_meta else {
        return Json(json!({
            "analysis": summarize_attempts_for_routing(&[]),
            "attempts": [],
            "total": 0,
            "model_analysis": null,
        }));
    };

    let limit = query.limit.unwrap_or(100).clamp(1, 200);
    let meta = meta.clone();
    let result = tokio::task::spawn_blocking(move || meta.get_recent_attempts(limit)).await;
    let attempts = match result {
        Ok(Ok(attempts)) => attempts,
        Err(error) => return Json(json!({"error": format!("Attempt report worker failed: {error}")})),
        Ok(Err(error)) => {
            return Json(json!({
                "error": error.to_string(),
                "analysis": summarize_attempts_for_routing(&[]),
                "attempts": [],
                "total": 0,
                "model_analysis": null,
            }));
        }
    };
    let analysis = summarize_attempts_for_routing(&attempts);

    if !query.use_model {
        return Json(json!({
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
        Ok(response) => Json(json!({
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
        Err(error) => Json(json!({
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
pub async fn admin_metadata_deployments(State(state): State<AppState>) -> Json<serde_json::Value> {
    run_metadata_report(move || {
        let Some(ref meta) = state.model_meta else {
            return Json(json!({ "deployments": [], "total": 0 }));
        };
    
        match meta.get_deployment_states() {
            Ok(deployments) => Json(json!({
                "deployments": deployments,
                "total": deployments.len(),
            })),
            Err(e) => Json(json!({ "error": e.to_string(), "deployments": [], "total": 0 })),
        }
    }).await
}

pub async fn admin_metadata_usage(
    State(state): State<AppState>,
    Query(query): Query<HashMap<String, String>>,
) -> Json<serde_json::Value> {
    run_metadata_report(move || {
        let Some(ref meta) = state.model_meta else {
            return Json(json!({ "usage": [], "total": 0 }));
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
                Json(json!({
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
            Err(e) => Json(json!({ "error": e.to_string() })),
        }
    }).await
}

/// GET /admin/metadata/tasks — Adaptive routing task performance summary.
/// GET /admin/metadata/usage/daily — Dense daily usage buckets.
pub async fn admin_metadata_usage_daily(
    State(state): State<AppState>,
    Query(query): Query<HashMap<String, String>>,
) -> Json<serde_json::Value> {
    run_metadata_report(move || {
        let Some(ref meta) = state.model_meta else {
            return Json(json!({ "days": [], "total": 0 }));
        };
    
        let days = query
            .get("days")
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(7)
            .clamp(1, 366);
    
        match meta.get_usage_daily_summary(days) {
            Ok(rows) => Json(json!({
                "days": rows,
                "total": rows.len(),
                "window_days": days,
            })),
            Err(e) => Json(json!({ "error": e.to_string() })),
        }
    }).await
}

/// GET /admin/metadata/usage/hourly — Dense hourly usage buckets.
pub async fn admin_metadata_usage_hourly(
    State(state): State<AppState>,
    Query(query): Query<HashMap<String, String>>,
) -> Json<serde_json::Value> {
    run_metadata_report(move || {
        let Some(ref meta) = state.model_meta else {
            return Json(json!({ "hours": [], "total": 0 }));
        };
    
        let hours = query
            .get("hours")
            .and_then(|value| value.parse::<i64>().ok())
            .unwrap_or(24)
            .clamp(1, 24 * 366);
    
        match meta.get_usage_hourly_summary(hours) {
            Ok(rows) => Json(json!({
                "hours": rows,
                "total": rows.len(),
                "window_hours": hours,
            })),
            Err(e) => Json(json!({ "error": e.to_string() })),
        }
    }).await
}

/// GET /admin/metadata/usage/lifetime — All-time aggregate usage totals.
pub async fn admin_metadata_usage_lifetime(
    State(state): State<AppState>,
) -> Json<serde_json::Value> {
    run_metadata_report(move || {
        let Some(ref meta) = state.model_meta else {
            return Json(json!({ "lifetime": null }));
        };
    
        match meta.get_usage_lifetime() {
            Ok(lifetime) => Json(json!({ "lifetime": lifetime })),
            Err(e) => Json(json!({ "error": e.to_string() })),
        }
    }).await
}

pub async fn admin_metadata_tasks(
    State(state): State<AppState>,
    Query(query): Query<HashMap<String, String>>,
) -> Json<serde_json::Value> {
    run_metadata_report(move || {
        let Some(ref meta) = state.model_meta else {
            return Json(json!({ "tasks": [], "total": 0 }));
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
                Json(json!({
                    "tasks": tasks,
                    "total": tasks.len(),
                    "window_days": days,
                }))
            }
            Err(e) => Json(json!({ "error": e.to_string() })),
        }
    }).await
}

/// GET /admin/metadata/capabilities — Learned model capability observations.
pub async fn admin_metadata_capabilities(State(state): State<AppState>) -> Json<serde_json::Value> {
    run_metadata_report(move || {
        let Some(ref meta) = state.model_meta else {
            return Json(json!({ "capabilities": [], "total": 0 }));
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
                Json(json!({ "capabilities": capabilities, "total": capabilities.len() }))
            }
            Err(e) => Json(json!({ "error": e.to_string() })),
        }
    }).await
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
pub async fn admin_metadata_errors(State(state): State<AppState>) -> Json<serde_json::Value> {
    run_metadata_report(move || {
        let Some(ref meta) = state.model_meta else {
            return Json(json!({ "errors": [], "total": 0 }));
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
                Json(json!({ "errors": errors, "total": errors.len() }))
            }
            Err(e) => Json(json!({ "error": e.to_string() })),
        }
    }).await
}

/// GET /admin/metadata/sync — Sync status from public sources.
pub async fn admin_metadata_sync_status(State(state): State<AppState>) -> Json<serde_json::Value> {
    run_metadata_report(move || {
        let Some(ref meta) = state.model_meta else {
            return Json(json!({ "sources": [], "total": 0 }));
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
                Json(json!({ "sources": sources, "total": sources.len() }))
            }
            Err(e) => Json(json!({ "error": e.to_string() })),
        }
    }).await
}
