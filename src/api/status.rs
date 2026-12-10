/// Status endpoints: /health, /status, /metrics, /metrics/prometheus, /providers
use axum::{
    extract::State,
    http::header,
    response::{IntoResponse, Json},
};
use serde_json::json;

use crate::AppState;
use crate::models::{GatewayStatus, HealthState};

/// GET /health
pub async fn health(State(state): State<AppState>) -> Json<serde_json::Value> {
    let (degraded_mode, healthy_ratio, degraded_for) = state.degradation.snapshot();
    let health_states = state.health_registry.snapshot();
    let healthy_count = health_states
        .iter()
        .filter(|h| h.status == "healthy")
        .count();
    let total_count = health_states.len();

    // `available_keys` 是 watcher 每 `watcher.interval_seconds`（默认 600s）写一次
    // 的快照，不是实时值。实测 modelscope 报 1/1，而 key 实际已 rate_limited
    // （rpd 19/19），看板会长期显示假健康。这里按 keyhub 现算，只覆盖这两个字段，
    // 其余字段（status/latency/error）仍用 watcher 快照 —— 健康检查本身是 10 分钟
    // 一次，key 可用性却是每个请求都在变，两者不该混在一起。
    let providers_detail: Vec<serde_json::Value> = health_states
        .iter()
        .map(|snapshot| {
            let mut live = snapshot.clone();
            live.available_keys = state.keyhub.available_count(&live.provider);
            live.total_keys = state.keyhub.total_count(&live.provider);
            serde_json::to_value(live).unwrap_or(serde_json::Value::Null)
        })
        .collect();

    Json(json!({
        // 顶层状态跟随③降级机的滞回判定（2026-10-30 修正：此前用
        // healthy_count==total，一个常死渠道就永久 degraded，与降级机脱节）
        "status": if degraded_mode { "degraded" } else { "ok" },
        "degradation": {
            "degraded": degraded_mode,
            "healthy_ratio": healthy_ratio,
            "degraded_since_secs": degraded_for.map(|d| d.as_secs()),
        },
        "scoring": {
            // 评分引擎快照条目数（⑬）；0=尚无统计数据或未启用
            "entries": state.scoring.len(),
            "enabled": state.config.load().routing.scoring.enabled,
        },
        // ⑩ 流量镜像观测（消耗说明见 config MirrorConfig 注释；缺省关）
        "mirror": {
            "enabled": state.config.load().routing.mirror.enabled,
            "sent": state.mirror_sent.load(std::sync::atomic::Ordering::Relaxed),
            "shadow_errors": state.mirror_errors.load(std::sync::atomic::Ordering::Relaxed),
        },
        "version": env!("CARGO_PKG_VERSION"),
        "providers": {
            "total": total_count,
            "healthy": healthy_count,
            "unhealthy": total_count - healthy_count,
        },
        "providers_detail": providers_detail,
    }))
}

/// GET /status
pub async fn status(State(state): State<AppState>) -> Json<GatewayStatus> {
    let uptime = state.start_time.elapsed().as_secs();
    // key 的可用性每个请求都在变，watcher 快照是 10 分钟一次，不能直接拿去当
    // 现状。这里只覆盖 available_keys / total_keys，其余字段（status/latency/
    // error_count）仍用健康检查快照 —— 那本来就是健康检查的结论。
    let providers: Vec<HealthState> = state
        .health_registry
        .snapshot()
        .into_iter()
        .map(|mut hs| {
            hs.available_keys = state.keyhub.available_count(&hs.provider);
            hs.total_keys = state.keyhub.total_count(&hs.provider);
            hs
        })
        .collect();

    Json(GatewayStatus {
        version: env!("CARGO_PKG_VERSION").into(),
        uptime_seconds: uptime,
        providers,
        total_requests: state
            .request_counter
            .load(std::sync::atomic::Ordering::Relaxed),
        total_errors: state
            .error_counter
            .load(std::sync::atomic::Ordering::Relaxed),
    })
}

/// GET /metrics
pub async fn metrics(State(state): State<AppState>) -> Json<serde_json::Value> {
    let health_states = state.health_registry.snapshot();
    let keyhub_snapshot = state.keyhub.snapshot();

    let mut provider_metrics = Vec::new();
    for hs in &health_states {
        let keys = keyhub_snapshot
            .iter()
            .find(|(name, _)| name == &hs.provider)
            .map(|(_, keys)| keys.clone())
            .unwrap_or_default();
        let total_keys = keys.len();
        let available_keys = state.keyhub.available_count(&hs.provider);

        provider_metrics.push(json!({
            "provider": hs.provider,
            "status": hs.status,
            "latency_ms": hs.latency_ms,
            "success_count": hs.success_count,
            "fail_count": hs.fail_count,
            "models_count": hs.models_count,
            "keys": {
                // 与 /health 同源：现算，不用 watcher 的 10 分钟快照。
                // `keys` 是本次请求刚取的快照，长度即实时总数。
                "total": total_keys,
                "available": available_keys,
                "detail": keys,
            },
            "last_error": if hs.last_error.is_empty() { serde_json::Value::Null } else { json!(hs.last_error) },
        }));
    }

    Json(json!({
        "gateway": {
            "version": env!("CARGO_PKG_VERSION"),
            "uptime_seconds": state.start_time.elapsed().as_secs(),
            "routing_strategy": format!("{:?}", state.config.load().routing.strategy),
            "total_requests": state.request_counter.load(std::sync::atomic::Ordering::Relaxed),
            "total_errors": state.error_counter.load(std::sync::atomic::Ordering::Relaxed),
            "telemetry_rejected": state.model_meta.as_ref().map(|meta| meta.telemetry_rejected_count()).unwrap_or(0),
            // ⑩ 镜像观测：抽样发送数与影子侧失败数（主路径失败不在此列）
            "mirror": {
                "enabled": state.config.load().routing.mirror.enabled,
                "sent": state.mirror_sent.load(std::sync::atomic::Ordering::Relaxed),
                "shadow_errors": state.mirror_errors.load(std::sync::atomic::Ordering::Relaxed),
            },
        },
        "providers": provider_metrics,
        "model_aliases": state.config.load().models,
        "agents": state.config.load().agents,
        "fallback_chain": state.config.load().fallback,
    }))
}

/// GET /metrics/prometheus
pub async fn metrics_prometheus(State(state): State<AppState>) -> impl IntoResponse {
    let health_states = state.health_registry.snapshot();
    let uptime = state.start_time.elapsed().as_secs();
    let total_requests = state
        .request_counter
        .load(std::sync::atomic::Ordering::Relaxed);
    let total_errors = state
        .error_counter
        .load(std::sync::atomic::Ordering::Relaxed);

    let mut body = String::new();
    push_metric_help(
        &mut body,
        "free_agent_gateway_uptime_seconds",
        "Gateway process uptime in seconds.",
        "gauge",
    );
    push_metric_line(&mut body, "free_agent_gateway_uptime_seconds", &[], uptime);

    push_metric_help(
        &mut body,
        "free_agent_gateway_requests_total",
        "Total chat completion requests accepted by the gateway.",
        "counter",
    );
    push_metric_line(
        &mut body,
        "free_agent_gateway_requests_total",
        &[],
        total_requests,
    );

    push_metric_help(
        &mut body,
        "free_agent_gateway_errors_total",
        "Total chat completion requests that ended in an error.",
        "counter",
    );
    push_metric_line(
        &mut body,
        "free_agent_gateway_errors_total",
        &[],
        total_errors,
    );

    push_metric_help(
        &mut body,
        "free_agent_gateway_provider_up",
        "Provider health status, 1 for healthy and 0 otherwise.",
        "gauge",
    );
    push_metric_help(
        &mut body,
        "free_agent_gateway_provider_latency_ms",
        "Last observed provider health-check latency in milliseconds.",
        "gauge",
    );
    push_metric_help(
        &mut body,
        "free_agent_gateway_provider_success_total",
        "Provider health-check success count.",
        "counter",
    );
    push_metric_help(
        &mut body,
        "free_agent_gateway_provider_failures_total",
        "Provider health-check failure count.",
        "counter",
    );
    push_metric_help(
        &mut body,
        "free_agent_gateway_provider_models",
        "Number of models discovered for a provider.",
        "gauge",
    );
    push_metric_help(
        &mut body,
        "free_agent_gateway_provider_keys",
        "Provider API key count by state.",
        "gauge",
    );

    for provider in health_states {
        let labels = [("provider", provider.provider.as_str())];
        push_metric_line(
            &mut body,
            "free_agent_gateway_provider_up",
            &labels,
            u64::from(provider.status == "healthy"),
        );
        push_metric_line(
            &mut body,
            "free_agent_gateway_provider_latency_ms",
            &labels,
            provider.latency_ms,
        );
        push_metric_line(
            &mut body,
            "free_agent_gateway_provider_success_total",
            &labels,
            provider.success_count,
        );
        push_metric_line(
            &mut body,
            "free_agent_gateway_provider_failures_total",
            &labels,
            provider.fail_count,
        );
        push_metric_line(
            &mut body,
            "free_agent_gateway_provider_models",
            &labels,
            provider.models_count as u64,
        );

        // 与 /health、/metrics 同源：现算，不用 watcher 的 10 分钟快照。
        // 否则 Prometheus 会长期抓到「available=1」的假健康。
        let available = state.keyhub.available_count(&provider.provider) as u64;
        let total = state.keyhub.total_count(&provider.provider) as u64;
        push_metric_line(
            &mut body,
            "free_agent_gateway_provider_keys",
            &[
                ("provider", provider.provider.as_str()),
                ("state", "available"),
            ],
            available,
        );
        push_metric_line(
            &mut body,
            "free_agent_gateway_provider_keys",
            &[
                ("provider", provider.provider.as_str()),
                ("state", "unavailable"),
            ],
            total.saturating_sub(available),
        );
        push_metric_line(
            &mut body,
            "free_agent_gateway_provider_keys",
            &[("provider", provider.provider.as_str()), ("state", "total")],
            total,
        );
    }

    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        body,
    )
}

/// GET /providers
pub async fn providers(State(state): State<AppState>) -> Json<serde_json::Value> {
    let health_states = state.health_registry.snapshot();

    let mut provider_list = Vec::new();
    let live_config = state.config.load();
    for hs in &health_states {
        let config = live_config.providers.get(&hs.provider);
        provider_list.push(json!({
            "name": hs.provider,
            "status": hs.status,
            "latency_ms": hs.latency_ms,
            "success_count": hs.success_count,
            "fail_count": hs.fail_count,
            "models_count": hs.models_count,
            "available_keys": state.keyhub.available_count(&hs.provider),
            "total_keys": state.keyhub.total_count(&hs.provider),
            "type": config.map(|c| format!("{:?}", c.provider_type)).unwrap_or_else(|| "unknown".into()),
            "base_url": config.map(|c| &c.base_url).map(|s| s.to_string()),
            "priority": config.map(|c| c.priority).unwrap_or(0),
            "last_error": if hs.last_error.is_empty() { serde_json::Value::Null } else { json!(hs.last_error) },
        }));
    }

    Json(json!({
        "providers": provider_list,
        "fallback_chain": state.config.load().fallback,
    }))
}

fn push_metric_help(body: &mut String, name: &str, help: &str, metric_type: &str) {
    body.push_str("# HELP ");
    body.push_str(name);
    body.push(' ');
    body.push_str(help);
    body.push('\n');
    body.push_str("# TYPE ");
    body.push_str(name);
    body.push(' ');
    body.push_str(metric_type);
    body.push('\n');
}

fn push_metric_line(body: &mut String, name: &str, labels: &[(&str, &str)], value: u64) {
    body.push_str(name);
    if !labels.is_empty() {
        body.push('{');
        for (index, (key, value)) in labels.iter().enumerate() {
            if index > 0 {
                body.push(',');
            }
            body.push_str(key);
            body.push_str("=\"");
            push_escaped_label_value(body, value);
            body.push('"');
        }
        body.push('}');
    }
    body.push(' ');
    body.push_str(&value.to_string());
    body.push('\n');
}

fn push_escaped_label_value(body: &mut String, value: &str) {
    for ch in value.chars() {
        match ch {
            '\\' => body.push_str("\\\\"),
            '"' => body.push_str("\\\""),
            '\n' => body.push_str("\\n"),
            _ => body.push(ch),
        }
    }
}
