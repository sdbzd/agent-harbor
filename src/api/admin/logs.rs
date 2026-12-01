//! GET /admin/logs —— 控制台日志页的数据面。
//!
//! 数据来自 `crate::log_ring`（进程内 `tracing` 环形缓冲），不是伪造的占位数据。
//! 查询参数与 freellmapi 的 `GET /api/logs` 对齐：
//! `levels`（CSV，必填语义：空=全部）、`q`、`provider`、`event`、`sinceId`、`limit`。

use axum::extract::{Query, State};
use axum::Json;
use serde::Deserialize;

use crate::log_ring::LEVELS;
use crate::AppState;

#[derive(Deserialize)]
pub struct LogsQuery {
    /// CSV，如 `info,warn,error`；缺省按 `info,warn,error`（debug 默认关）。
    pub levels: Option<String>,
    /// 自由文本，命中 message 子串（大小写不敏感）。
    pub q: Option<String>,
    /// 结构化字段 `provider` 精确匹配。
    pub provider: Option<String>,
    /// 结构化字段 `event` 精确匹配。
    pub event: Option<String>,
    /// 增量游标：只返回 id 大于它的条目。
    #[serde(rename = "sinceId", alias = "since_id")]
    pub since_id: Option<u64>,
    /// 单页最多条数，缺省 200，上限 1000。
    pub limit: Option<usize>,
}

/// GET /admin/logs
pub async fn admin_logs(
    State(state): State<AppState>,
    Query(q): Query<LogsQuery>,
) -> Json<serde_json::Value> {
    let raw = q.levels.as_deref().unwrap_or("info,warn,error");
    let mut levels: Vec<&str> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .filter(|s| LEVELS.contains(s))
        .collect();
    // 空选择 = 不过滤级别（前端会显式提示「没选级别」）。
    if levels.is_empty() {
        levels = LEVELS.to_vec();
    }
    let limit = q.limit.unwrap_or(200).clamp(1, 1000);
    Json(state.logs.query(
        &levels,
        q.q.as_deref(),
        q.provider.as_deref(),
        q.event.as_deref(),
        q.since_id,
        limit,
    ))
}
