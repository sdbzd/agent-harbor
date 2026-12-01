use crate::metadata::ModelMetaStore;
use serde_json::json;

/// F6（11-14 复盘）：key 级「7 天内容废率」——消灭状态页"假健康"
/// （11-14 实测：openrouter 0bc8a 废 217 次仍 status=available、fail_count=0，
/// 管理员看面板得出"全部健康"的错误结论）。
///
/// 定义：最近 7 天 request_attempts 里，http200 且 success=0
/// （error_category ∈ empty_content/repetition_loop/reasoning_only）
/// 的占比。数据源是账本（真实质量），不是 keyhub 状态（可达性）。
///
/// 返回 provider -> key_id -> { total, waste, waste_rate_pct }
pub fn key_waste_stats_7d(meta: &Option<ModelMetaStore>) -> serde_json::Value {
    use std::collections::HashMap;

    let Some(meta) = meta else {
        return json!({});
    };
    let now: i64 = chrono::Utc::now().timestamp();
    let min_ts = now - 7 * 24 * 3600;
    // ModelMetaStore 未暴露 db 句柄——走它自带的查询入口不可行（没有对应查询），
    // 这里复制既有模式：锁内部连接。为不破坏封装，改走 SQL via 专用方法。
    let db = meta.inner_db();
    let conn = db.lock();
    let Ok(mut stmt) = conn.prepare_cached(
        "SELECT provider, key_id,
                COUNT(*) AS total,
                SUM(CASE WHEN http_status = 200 AND success = 0 THEN 1 ELSE 0 END) AS waste
         FROM request_attempts
         WHERE created_at >= ?1
         GROUP BY provider, key_id",
    ) else {
        return json!({});
    };
    let Ok(rows) = stmt.query_map([min_ts], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, String>(1)?,
            row.get::<_, i64>(2)?,
            row.get::<_, i64>(3)?,
        ))
    }) else {
        return json!({});
    };

    // (provider -> (key_id -> (total, waste)))
    let mut by_provider: HashMap<String, HashMap<String, (i64, i64)>> = HashMap::new();
    let mut max_waste_pct: HashMap<String, f64> = HashMap::new();
    for row in rows.flatten() {
        let (provider, key_id, total, waste) = row;
        let pct = if total > 0 {
            waste as f64 * 100.0 / total as f64
        } else {
            0.0
        };
        let entry = by_provider
            .entry(provider.clone())
            .or_default()
            .entry(key_id)
            .or_insert((0, 0));
        entry.0 += total;
        entry.1 += waste;
        let slot = max_waste_pct.entry(provider).or_insert(0.0);
        if pct > *slot {
            *slot = pct;
        }
    }

    let providers: serde_json::Map<String, serde_json::Value> = by_provider
        .into_iter()
        .map(|(provider, keys)| {
            let keys_json: serde_json::Map<String, serde_json::Value> = keys
                .into_iter()
                .map(|(key_id, (total, waste))| {
                    let pct = if total > 0 {
                        (waste as f64 * 100.0 / total as f64 * 10.0).round() / 10.0
                    } else {
                        0.0
                    };
                    (
                        key_id,
                        json!({
                            "total": total,
                            "waste": waste,
                            "waste_rate_pct": pct,
                        }),
                    )
                })
                .collect();
            (provider, json!(keys_json))
        })
        .collect();

    json!(providers)
}
