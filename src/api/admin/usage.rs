//! ② token 账本报表端点：把既有 SQLite 聚合函数暴露为 JSON（零新增表/SQL）。
//! 五视图：每日总量 / 按模型 / 近 24h 小时分布 / per-agent（adaptive 路径，
//! model_task_stats 按 (provider, model, agent, task_kind, date) 聚合）/
//! 配额对照（今日用量 vs routing.scoring.model_daily_limits，UI 覆盖优先）。
//! 主 chat 路径的 agent 列记账需表迁移，另行批次（诚实边界，此处不伪造）。

use axum::extract::{Query, State};
use axum::Json;
use serde::Deserialize;

use crate::AppState;

#[derive(Deserialize)]
pub struct UsageReportQuery {
    /// 统计窗口（天），缺省 7，上限 90
    pub days: Option<i64>,
}

/// GET /admin/usage/report?days=N —— 账本报表
pub async fn admin_usage_report(
    State(state): State<AppState>,
    Query(q): Query<UsageReportQuery>,
) -> Json<serde_json::Value> {
    let days = q.days.unwrap_or(7).clamp(1, 90);
    let Some(meta) = state.model_meta.as_ref() else {
        return Json(serde_json::json!({ "error": "metadata store unavailable" }));
    };

    // Capture the same local calendar boundary for the two ledger reports.
    // They use the local date recorded in model_usage, not elapsed UTC days.
    let today_local = chrono::Local::now().date_naive();
    let daily = meta.get_usage_daily_summary_on(days, today_local).unwrap_or_default();
    let models = meta.get_usage_summary_on(days, today_local).unwrap_or_default();
    let hourly = meta.get_usage_hourly_summary(24).unwrap_or_default();
    let agents = meta.get_task_stats_summary(days).unwrap_or_default();
    // ⑨ 失败归因视图：按 (渠道, 模型, 类别) 聚合的近期失败 + scope 标签——
    // 渠道瞬时故障（重试可解）/请求侧（换渠道无用）/凭证类（需操作者裁决）
    let failures: Vec<serde_json::Value> = meta
        .get_error_summary(days)
        .unwrap_or_default()
        .into_iter()
        .map(|row| {
            serde_json::json!({
                "provider": row.provider,
                "model_id": row.model_id,
                "category": row.category,
                "total": row.total,
                "scope": crate::error_classifier::scope_label(&row.category),
            })
        })
        .collect();

    // 配额视图：effective 日限（UI 覆盖优先于 config 缺省，与评分路由同一生效语义）
    let base_cfg = state.config.load();
    let limits = state
        .scoring
        .effective_scoring(&base_cfg.routing.scoring)
        .model_daily_limits;
    let today = today_local.format("%Y-%m-%d").to_string();
    // 今日总量（账本的网关本地日期；仅展示，不改变评分或配额执行规则）
    let (mut t_req, mut t_pt, mut t_ct) = (0i64, 0i64, 0i64);
    for r in daily.iter().filter(|r| r.date == today) {
        t_req += r.total_requests;
        t_pt += r.total_prompt_tokens;
        t_ct += r.total_completion_tokens;
    }
    let today_totals = serde_json::json!({
        "date": today,
        "requests": t_req,
        "prompt_tokens": t_pt,
        "completion_tokens": t_ct,
    });

    Json(serde_json::json!({
        "days": days,
        "daily": daily,
        "models": models,
        "hourly_last24": hourly,
        "agents": agents,
        "failures": failures,
        "quota": {
            "model_daily_limits": limits,
            "today": today_totals,
        }
    }))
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
