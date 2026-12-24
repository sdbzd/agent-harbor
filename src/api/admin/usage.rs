//! ② token 账本报表端点：把既有 SQLite 聚合函数暴露为 JSON（零新增表/SQL）。
//! 五视图：每日总量 / 按模型 / 近 24h 小时分布 / per-agent（adaptive 路径，
//! model_task_stats 按 (provider, model, agent, task_kind, date) 聚合）/
//! 配额对照（今日用量 vs routing.scoring.model_daily_limits，UI 覆盖优先）。
//! 主 chat 路径的 agent 列记账需表迁移，另行批次（诚实边界，此处不伪造）。

use axum::extract::{Query, State};
use axum::{http::StatusCode, Json};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::{AppState, error::GatewayResult, metadata::ModelMetaStore};

#[derive(Deserialize)]
pub struct UsageReportQuery {
    /// 统计窗口（天），缺省 7，上限 90
    pub days: Option<i64>,
}

// The combined report declares all five views as arrays. A failed read must
// not become an empty successful array or a zero-valued today's ledger.
fn read_report_section<T>(result: GatewayResult<T>, section: &'static str) -> Result<T, &'static str> {
    result.map_err(|error| {
        tracing::warn!(section, error = %error, "Usage report section unavailable");
        section
    })
}

fn collect_usage_report(
    meta: &ModelMetaStore,
    days: i64,
    today_local: chrono::NaiveDate,
) -> Result<Value, &'static str> {
    // Preserve the same gateway-local date boundary for both ledger reads.
    let daily = read_report_section(meta.get_usage_daily_summary_on(days, today_local), "daily")?;
    let models = read_report_section(meta.get_usage_summary_on(days, today_local), "models")?;
    let today = today_local.format("%Y-%m-%d").to_string();
    // The dense reader already produces a real zero row for an empty store.
    // Missing today's row is unavailable, not a measured zero.
    let today_row = daily.iter().find(|row| row.date == today).ok_or_else(|| {
        tracing::warn!("Usage report daily rows did not include today");
        "daily"
    })?;
    let today_totals = json!({
        "date": today,
        "requests": today_row.total_requests,
        "prompt_tokens": today_row.total_prompt_tokens,
        "completion_tokens": today_row.total_completion_tokens,
    });

    let hourly = read_report_section(meta.get_usage_hourly_summary(24), "hourly_last24")?;
    let agents = read_report_section(meta.get_task_stats_summary(days), "agents")?;
    let failures: Vec<Value> = read_report_section(meta.get_error_summary(days), "failures")?
        .into_iter()
        .map(|row| {
            json!({
                "provider": row.provider,
                "model_id": row.model_id,
                "category": row.category,
                "total": row.total,
                "scope": crate::error_classifier::scope_label(&row.category),
            })
        })
        .collect();

    Ok(json!({
        "days": days,
        "daily": daily,
        "models": models,
        "hourly_last24": hourly,
        "agents": agents,
        "failures": failures,
        "quota": { "today": today_totals }
    }))
}

fn usage_report_response(
    report: Result<Value, &'static str>,
    effective_limits: impl FnOnce() -> Value,
) -> (StatusCode, Json<Value>) {
    match report {
        Ok(mut report) => {
            report["quota"]["model_daily_limits"] = effective_limits();
            (StatusCode::OK, Json(report))
        }
        Err(section) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "usage report unavailable", "section": section })),
        ),
    }
}

/// GET /admin/usage/report?days=N —— 账本报表
pub async fn admin_usage_report(
    State(state): State<AppState>,
    Query(q): Query<UsageReportQuery>,
) -> (StatusCode, Json<Value>) {
    let days = q.days.unwrap_or(7).clamp(1, 90);
    let Some(meta) = state.model_meta.as_ref() else {
        return (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({ "error": "metadata store unavailable" })),
        );
    };
    let today_local = chrono::Local::now().date_naive();
    usage_report_response(collect_usage_report(meta, days, today_local), || {
        // Display only: keep the existing effective limits and routing policy.
        // Never consult or alter quota enforcement on a reporting error.
        let base_cfg = state.config.load();
        let limits = state
            .scoring
            .effective_scoring(&base_cfg.routing.scoring)
            .model_daily_limits;
        json!(limits)
    })
}

#[cfg(test)]
mod usage_report_tests {
    use super::*;

    fn today() -> chrono::NaiveDate {
        chrono::NaiveDate::from_ymd_opt(2027, 3, 15).unwrap()
    }

    fn fixture() -> ModelMetaStore {
        let store = ModelMetaStore::open(":memory:").unwrap();
        store.inner_db().lock().execute_batch(
            "INSERT INTO model_usage (date,provider,model_id,request_count,prompt_tokens,
                completion_tokens,success_count,error_count,token_reported_requests,
                reported_prompt_tokens,reported_completion_tokens,
                estimated_prompt_tokens,estimated_completion_tokens)
             VALUES ('2027-03-09','synthetic_a','same-model',2,30,12,1,1,1,20,8,10,4),
                ('2027-03-15','synthetic_b','same-model',1,60,20,1,0,1,60,20,0,0);"
        ).unwrap();
        store
    }

    // The production responder is exercised; error responses expose only a
    // bounded section name, never SQL text, state paths, or false data.
    fn assert_unavailable(result: Result<Value, &'static str>, section: &'static str) {
        assert_eq!(result.as_ref().unwrap_err(), &section);
        let (status, Json(body)) = usage_report_response(result, || panic!("limits read on failed report"));
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(body, json!({"error":"usage report unavailable","section":section}));
    }

    #[test]
    fn usage_report_preserves_healthy_shape_and_real_empty_day() {
        let empty = ModelMetaStore::open(":memory:").unwrap();
        let (status, Json(body)) = usage_report_response(
            collect_usage_report(&empty, 7, today()), || json!({}));
        assert_eq!(status, StatusCode::OK);
        let keys = body.as_object().unwrap().keys().map(String::as_str)
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(keys, ["days","daily","models","hourly_last24","agents","failures","quota"]
            .into_iter().collect::<std::collections::BTreeSet<_>>());
        let daily = body["daily"].as_array().unwrap();
        assert_eq!(daily.len(), 7);
        assert_eq!(daily.first().unwrap()["date"], "2027-03-09");
        assert_eq!(daily.last().unwrap()["date"], "2027-03-15");
        assert!(daily.iter().all(|row| row["total_requests"] == 0
            && row["total_prompt_tokens"] == 0 && row["total_completion_tokens"] == 0
            && row["token_reporting_coverage"].is_null()));
        assert_eq!(body["models"], json!([]));
        assert_eq!(body["agents"], json!([]));
        assert_eq!(body["failures"], json!([]));
        assert!(body["hourly_last24"].is_array());
        assert_eq!(body["quota"], json!({
            "model_daily_limits":{}, "today":{"date":"2027-03-15","requests":0,
                "prompt_tokens":0,"completion_tokens":0}
        }));

        let seeded = fixture();
        let (status, Json(body)) = usage_report_response(
            collect_usage_report(&seeded, 7, today()), || json!({"same-model":1234}));
        assert_eq!(status, StatusCode::OK);
        let daily = body["daily"].as_array().unwrap();
        assert_eq!(daily.len(), 7);
        assert_eq!(daily.iter().map(|r| r["total_requests"].as_i64().unwrap()).sum::<i64>(), 3);
        assert_eq!(daily.iter().map(|r| r["total_prompt_tokens"].as_i64().unwrap()).sum::<i64>(), 90);
        assert_eq!(daily.iter().map(|r| r["total_completion_tokens"].as_i64().unwrap()).sum::<i64>(), 32);
        assert_eq!(body["models"].as_array().unwrap().len(), 2);
        assert_eq!(body["quota"], json!({
            "model_daily_limits":{"same-model":1234}, "today":{"date":"2027-03-15",
                "requests":1,"prompt_tokens":60,"completion_tokens":20}
        }));
    }

    #[test]
    fn usage_report_fails_closed_on_daily_or_model_sql_error() {
        let daily_failure = fixture();
        // RED witness: this is the exact previous unwrap_or_default behavior
        // on a deterministic failing SQL read in a private in-memory fixture.
        daily_failure.inner_db().lock().execute_batch("DROP TABLE model_usage").unwrap();
        assert!(daily_failure.get_usage_daily_summary_on(7, today()).is_err());
        let old_daily = daily_failure.get_usage_daily_summary_on(7, today()).unwrap_or_default();
        assert!(old_daily.is_empty());
        assert_eq!(old_daily.iter().filter(|r| r.date == "2027-03-15")
            .map(|r| r.total_requests).sum::<i64>(), 0);
        // GREEN: the same store cannot be represented as a successful report.
        assert_unavailable(collect_usage_report(&daily_failure, 7, today()), "daily");

        let model_failure = fixture();
        // Only model summary reads last_used_at; the dense daily query
        // remains valid and nonzero. The combined contract still fails.
        model_failure.inner_db().lock().execute_batch(
            "ALTER TABLE model_usage RENAME COLUMN last_used_at TO fixture_unused_last_used_at"
        ).unwrap();
        let actual_daily = model_failure.get_usage_daily_summary_on(7, today()).unwrap();
        assert_eq!(actual_daily.last().unwrap().total_prompt_tokens, 60);
        assert!(model_failure.get_usage_summary_on(7, today()).is_err());
        assert_unavailable(collect_usage_report(&model_failure, 7, today()), "models");
    }

    #[test]
    fn usage_report_does_not_mask_other_declared_section_errors() {
        // No optional/null array contract exists for this combined endpoint.
        // Preserve the existing independent ledger readers and healthy
        // report shape; reject a partial combined report explicitly.
        for (table, section) in [
            ("model_usage_hourly","hourly_last24"),
            ("model_task_stats","agents"),
            ("model_errors","failures"),
        ] {
            let store = fixture();
            store.inner_db().lock().execute_batch(&format!("DROP TABLE {table}")).unwrap();
            assert_eq!(store.get_usage_daily_summary_on(7, today()).unwrap()
                .last().unwrap().total_requests, 1);
            assert_eq!(store.get_usage_summary_on(7, today()).unwrap().len(), 2);
            assert_unavailable(collect_usage_report(&store, 7, today()), section);
        }
    }
}

/// GET /admin/drift —— ⑭ 目录漂移防御观测：各模型探活状态
/// （consec_drift 连续漂移轮数 / suspect 疑似下线 / removed 已摘除 / last_status）
pub async fn admin_drift_index(State(state): State<AppState>) -> Json<serde_json::Value> {
    let cfg = &state.config.load().routing.drift_guard;
    let entries: Vec<serde_json::Value> = state
        .drift_state
        .snapshot()
        .into_iter()
        .map(|(model, e)| {
            serde_json::json!({
                "model": model,
                "consec_drift": e.consec_drift,
                "suspect": e.suspect,
                "removed": e.removed,
                "last_probe_at": e.last_probe_at,
                "last_status": e.last_status,
                "last_verdict": e.last_verdict,
            })
        })
        .collect();
    Json(serde_json::json!({
        "enabled": cfg.enabled,
        "probe_interval_secs": cfg.probe_interval_secs,
        "suspect_after_failures": cfg.suspect_after_failures,
        "remove_after_suspects": cfg.remove_after_suspects,
        "rounds_done": state.drift_state.rounds_done.load(std::sync::atomic::Ordering::Relaxed),
        "cooldown_probe": {
            "enabled": cfg.cooldown_probe.enabled,
            "interval_secs": cfg.cooldown_probe.interval_secs,
            "sent": state.drift_state.cp_sent.load(std::sync::atomic::Ordering::Relaxed),
            "ok": state.drift_state.cp_ok.load(std::sync::atomic::Ordering::Relaxed),
        },
        "entries": entries,
    }))
}
