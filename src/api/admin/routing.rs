//! 策略可视化/调整 API（⑬ 的 UI 数据面）：
//! - GET  /admin/routing/strategy — 生效策略 + 评分快照（控制台「策略」页展示）
//! - PUT  /admin/routing/strategy — 调整策略/权重（立即生效 + 落盘 state.json）
//!
//! 控制点语义（用户裁定）：config.yaml 是缺省，UI 覆盖存 state.json；
//! 覆盖随引擎在重启后恢复，单点生效、无第二套开关。

use axum::extract::Query;
use axum::extract::State;
use axum::extract::Json as RequestJson;
use axum::response::Json;
use serde::Deserialize;
use serde_json::json;

use crate::AppState;
use crate::scoring::ScoringOverrides;

/// GET /admin/routing/strategy
pub async fn admin_routing_strategy_get(State(state): State<AppState>) -> Json<serde_json::Value> {
    let base = state.config.load().routing.clone();
    let scoring = state.scoring.effective_scoring(&base.scoring);
    let strategy = state.scoring.effective_strategy(&base.strategy);
    let entries = state.scoring.entries();
    Json(json!({
        "strategy": { "config": base.strategy, "effective": strategy },
        "scoring": scoring,
        "entries": entries,
    }))
}

#[derive(Debug, Deserialize)]
pub struct StrategyUpdateRequest {
    /// 策略变体（snake_case：scored / least_failed / round_robin / priority ...）
    pub strategy: Option<crate::config::RoutingStrategy>,
    /// 评分参数部分更新（只覆盖显式给出的字段）
    pub scoring: Option<ScoringOverrides>,
}

/// PUT /admin/routing/strategy
pub async fn admin_routing_strategy_put(
    State(state): State<AppState>,
    RequestJson(request): RequestJson<StrategyUpdateRequest>,
) -> Result<Json<serde_json::Value>, (axum::http::StatusCode, Json<serde_json::Value>)> {
    if request.strategy.is_none() && request.scoring.is_none() {
        return Err((
            axum::http::StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "error": "nothing to update" })),
        ));
    }
    // 部分更新：合并既有覆盖（不传的字段保持不变）
    let mut merged = state.scoring.override_ref();
    if let Some(s) = &request.strategy {
        merged.strategy = Some(s.clone());
    }
    if let Some(sc) = &request.scoring {
        let mut cur = merged.scoring.clone().unwrap_or_default();
        cur.merge(sc);
        merged.scoring = Some(cur);
    }

    // 权重防御：三轴全非正则拒绝（避免出现「永远选不出」的死配置）
    let probe = state.scoring.effective_scoring(&state.config.load().routing.scoring);
    let probe = {
        let mut p = probe;
        if let Some(sc) = &merged.scoring {
            p = sc.apply_to(&p);
        }
        p
    };
    if probe.weight_reliability + probe.weight_speed + probe.weight_intelligence <= 0.0 {
        return Err((
            axum::http::StatusCode::BAD_REQUEST,
            Json(json!({ "success": false, "error": "weights must sum to a positive value" })),
        ));
    }

    // 生效 + 持久化（persist_state 走 config 指定的 state 文件，立即落盘防重启丢失）
    state.scoring.set_override(merged.clone());
    {
        let mut st = state.state.write();
        st.routing = Some(merged);
    }
    if let Err(e) = crate::api::admin::state::persist_state(&state) {
        tracing::warn!(error = %e, "failed to persist routing override");
    }
    tracing::info!(?request, "routing strategy updated via admin API");

    // 返回与 GET 同构的生效视图（前端一次往返即可刷新）
    let base = state.config.load().routing.clone();
    let scoring = state.scoring.effective_scoring(&base.scoring);
    let strategy = state.scoring.effective_strategy(&base.strategy);
    Ok(Json(json!({
        "success": true,
        "strategy": { "config": base.strategy, "effective": strategy },
        "scoring": scoring,
        "entries": state.scoring.entries(),
    })))
}


/// GET /admin/routing/chains — ④ 命名回退链全量视图
pub async fn admin_routing_chains_get(State(state): State<AppState>) -> Json<serde_json::Value> {
    let chains = state.fallback_chains.read().clone();
    Json(serde_json::json!({ "chains": chains }))
}

/// PUT /admin/routing/chains 的请求体：整表替换（链名 → 成员顺序表）
#[derive(serde::Deserialize)]
pub struct ChainsUpdateRequest {
    pub chains: std::collections::HashMap<String, Vec<String>>,
}

/// PUT /admin/routing/chains — 整表替换命名链。这里只做形态校验（链名/成员非空、
/// 去重、至少一个成员）；成员是否放行由解析期统一启用闸裁决（铁律：未放行成员
/// 不可经链绕过）。落盘 state.json，重启保留。
pub async fn admin_routing_chains_put(
    State(state): State<AppState>,
    Json(request): Json<ChainsUpdateRequest>,
) -> Json<serde_json::Value> {
    let mut cleaned: std::collections::HashMap<String, Vec<String>> = Default::default();
    for (name, members) in &request.chains {
        let name = name.trim();
        if name.is_empty() {
            continue;
        }
        let mut seen = std::collections::HashSet::new();
        let ms: Vec<String> = members
            .iter()
            .map(|m| m.trim().to_string())
            .filter(|m| !m.is_empty() && seen.insert(m.clone()))
            .collect();
        if ms.is_empty() {
            continue;
        }
        cleaned.insert(name.to_string(), ms);
    }
    *state.fallback_chains.write() = cleaned.clone();
    {
        let mut st = state.state.write();
        st.fallback_chains = cleaned.clone();
    }
    // 立即落盘（与策略 PUT 同语义：UI 改动即持久化，防重启丢失）
    if let Err(e) = crate::api::admin::state::persist_state(&state) {
        tracing::warn!(error = %e, "failed to persist fallback chains");
    }
    tracing::info!(count = cleaned.len(), "fallback chains updated via admin API");
    Json(serde_json::json!({ "success": true, "chains": cleaned }))
}


// ── ㉖ 兜底规则可视化配置（镜像 chains 模式）────────────────────────
// 数据源=AppState.model_fallbacks(唯一事实源;初始值来自 config.yaml,
// state.json 持久覆盖)。PUT 整表替换+立即落盘热生效。候选是否在真实
// 链路中生效由解析期放行闸逐一裁决——**编辑未放行候选不会打开任何绕过
// 白名单的通道**(链构建时 filter_model_fallback_chain 统一过滤)。

/// GET /admin/routing/fallbacks — 兜底模型规则全量视图(触发模型 → 有序候选)
pub async fn admin_routing_fallbacks_get(State(state): State<AppState>) -> Json<serde_json::Value> {
    let map = state.model_fallbacks.read().clone();
    Json(json!({ "fallbacks": map }))
}

/// PUT /admin/routing/fallbacks 请求体:整表替换
#[derive(serde::Deserialize)]
pub struct FallbacksUpdateRequest {
    pub fallbacks: std::collections::HashMap<
        String,
        Vec<crate::config::ModelAlias>,
    >,
}

/// PUT /admin/routing/fallbacks — 整表替换兜底规则。只做形态校验(触发名/候选
/// 非空、provider 已知、去重);放行裁决在链构建期由统一闸执行(铁律不变)。
pub async fn admin_routing_fallbacks_put(
    State(state): State<AppState>,
    Json(request): Json<FallbacksUpdateRequest>,
) -> Json<serde_json::Value> {
    let cfg = state.config.load();
    let mut cleaned: std::collections::HashMap<String, Vec<crate::config::ModelAlias>> =
        Default::default();
    for (model, chain) in &request.fallbacks {
        let model = model.trim();
        if model.is_empty() {
            continue;
        }
        let mut seen = std::collections::HashSet::new();
        let mut list: Vec<crate::config::ModelAlias> = Vec::new();
        for alias in chain {
            let name = alias.model.trim();
            if name.is_empty() || !seen.insert(name.to_string()) {
                continue;
            }
            if !alias.provider.is_empty() && !cfg.providers.contains_key(&alias.provider) {
                return Json(json!({
                    "error": "unknown provider in fallback chain",
                    "trigger": model,
                    "provider": alias.provider
                }));
            }
            list.push(crate::config::ModelAlias {
                provider: alias.provider.clone(),
                model: name.to_string(),
            });
        }
        if list.is_empty() {
            continue;
        }
        cleaned.insert(model.to_string(), list);
    }
    *state.model_fallbacks.write() = cleaned.clone();
    {
        let mut st = state.state.write();
        st.model_fallbacks = cleaned.clone();
    }
    if let Err(e) = crate::api::admin::state::persist_state(&state) {
        tracing::warn!(error = %e, "failed to persist model fallbacks");
    }
    tracing::info!(count = cleaned.len(), "model fallback rules updated via admin API");
    Json(json!({ "success": true, "fallbacks": cleaned }))
}

// ── ㉖ 链路诊断白盒(黑盒→白盒)──────────────────────────────────────
/// GET /admin/routing/diagnostics/resolve?model=X — 对一个请求模型输出**当前**
/// 路由决策全貌(只读重放谓词,不改任何状态、不发上游请求):
///   resolution: 解析后的主渠道/模型拼写/失败原因
///   provider_chain: 链上每个候选的三道闸判定(名单闸/渠道可用性/目录发布)
///   fallback_chain: 兜底规则原始配置 vs 经放行闸过滤后的实际生效链
///   paid_guard: allow_paid 开关现状(转收费模型的唯一总闸)
/// 供控制台「决策链」视图渲染;判定公式与路由热路径同源,不存在第二套规则。
pub async fn admin_routing_diagnostics_resolve(
    State(state): State<AppState>,
    Query(q): Query<std::collections::HashMap<String, String>>,
) -> Json<serde_json::Value> {
    let Some(model) = q.get("model").map(|s| s.trim()).filter(|s| !s.is_empty()) else {
        return Json(json!({"error": "missing ?model=" }));
    };
    // Auto aliases have different semantics from /v1 resolve. Use the same
    // ranking implementation with an explicit synthetic diagnostic request.
    if model == "auto" || state.config.load().adaptive_routing.auto_models.contains_key(model)
        || q.get("mode").is_some_and(|m| m == "auto") {
        let request = match serde_json::from_value::<crate::models::ChatCompletionRequest>(
            json!({"model":model,"messages":[{"role":"user","content":"diagnostic sample"}]})
        ) {
            Ok(r) => r,
            Err(e) => return Json(json!({"model":model,"auto_error":e.to_string()})),
        };
        return match crate::adaptive::routing_diagnostics(&state, &crate::adaptive::AdaptiveScope::Auto, &request) {
            Ok(d) => Json(json!({"model":model,"auto_diagnostics":d,"sample_only":true})),
            Err(e) => Json(json!({"model":model,"auto_error":e.to_string(),"sample_only":true})),
        };
    }
    let router = &state.router;

    // 1) 解析形态(与热路径同一个 resolve)
    let resolution = match router.resolve(model, None) {
        Ok(route) => json!({
            "ok": true,
            "provider": route.provider_name,
            "spelling": route.model,
        }),
        Err(e) => json!({ "ok": false, "error": format!("{e}") }),
    };

    // 2) 候选渠道逐闸判定——与 provider_chain 相同的谓词逐项重放
    let gates = state.provider_gates.read();
    let cfg = state.config.load();
    let mut candidates = Vec::new();
    for name in cfg.providers.keys() {
        if !cfg.providers[name].enabled {
            candidates.push(json!({"provider": name, "in_chain": false, "reason": "渠道停用"}));
            continue;
        }
        let gate_listed = gates
            .get(name)
            .map(|l| {
                l.iter().any(|m| {
                    m == model
                        || m == &router
                            .resolve(model, None)
                            .map(|r| r.model.clone())
                            .unwrap_or_default()
                })
            })
            .unwrap_or(false);
        if !gate_listed {
            candidates.push(json!({"provider": name, "in_chain": false, "reason": "名单未放行(⑰ fail-closed)"}));
            continue;
        }
        let listed = router.provider_lists_model_safe(name, model);
        candidates.push(json!({
            "provider": name,
            "in_chain": true,
            "gates": "放行",
            "inventory_lists_model": listed,
        }));
    }

    // 3) 兜底规则:原始配置 vs 实际生效链(经放行闸过滤)
    let raw: Vec<String> = state
        .model_fallbacks
        .read()
        .get(model)
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .map(|a| if a.provider.is_empty() { a.model } else { format!("{} ({})", a.model, a.provider) })
        .collect();
    let effective = router.model_fallback_chain(model);

    Json(json!({
        "model": model,
        "resolution": resolution,
        "provider_candidates": candidates,
        "fallback_rules_configured": raw,
        "fallback_chain_effective": effective,
        "allow_paid": cfg.adaptive_routing.allow_paid,
    }))
}
