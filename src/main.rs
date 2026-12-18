/// free-agent-gateway — Main entry point.
///
/// Single EXE deployment. No Docker, no Kubernetes, no external databases.
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::{Duration, Instant, SystemTime};

use dashmap::DashMap;
use parking_lot::RwLock;

use free_agent_gateway::{
    AppState, api,
    circuit_breaker::CircuitBreakerRegistry,
    config::{Config, LoggingConfig},
    health::HealthRegistry,
    keyhub::KeyHub,
    metadata::{ModelMetaStore, sync::SyncScheduler},
    providers::create_provider,
    rate_rules::{start_cloudflare_key_rule_sync, start_openrouter_key_rule_sync},
    router::Router,
    state::PersistedState,
    watcher::Watcher,
};

/// Gateway version, embedded at compile time.
const VERSION: &str = env!("CARGO_PKG_VERSION");
const BUILD_ID: &str = env!("HARBOR_BUILD_ID");

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // ─── Initialize tracing ────────────────────────────────────────
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.as_slice() {
        [flag] if flag == "--version" || flag == "-V" => {
            println!("Agent Harbor {VERSION} ({BUILD_ID})");
            return Ok(());
        }
        [flag] if flag == "--owned-drain-version" && cfg!(windows) => {
            // Preflight only: no config, state, tracing or listeners. Version 1
            // requires persisted config and SQLite to remain readable after restoring
            // the previous executable. A breaking migration must use a new version.
            println!("1");
            return Ok(());
        }
        [flag] if flag == "--help" || flag == "-h" => {
            println!("Agent Harbor {VERSION}\nUsage: free-agent-gateway [--check-config [PATH] | --version | --help]\nRun from the directory containing config.yaml.");
            return Ok(());
        }
        [flag] if flag == "--check-config" => {
            Config::load("config.yaml")?;
            println!("Configuration valid");
            return Ok(());
        }
        [flag, path] if flag == "--check-config" => {
            Config::load(path)?;
            println!("Configuration valid");
            return Ok(());
        }
        [] => {}
        _ => anyhow::bail!("Unknown arguments; use --help"),
    }
    let config = Config::load("config.yaml")?;
    // 控制台日志页的环形缓冲：必须在 init_tracing 之前建好，才能挂上 Layer。
    let log_ring = std::sync::Arc::new(free_agent_gateway::log_ring::LogRing::new());
    let _log_guard = init_tracing(
        &config.server.log_level,
        &config.logging,
        log_ring.clone(),
    );
    start_log_cleanup_task(config.logging.clone());

    tracing::info!(stage = "gateway_start", version = VERSION, build_id = BUILD_ID,
        log_schema = 2, "🦀 Agent Harbor v{}", VERSION);
    tracing::info!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");

    // ─── Initialize state ──────────────────────────────────────────
        let config = Arc::new(config);
        // Every request reads the config through this handle, so hot reload
        // reaches the router, the watcher, the auth middleware and the admin
        // API instead of only the provider instances.
        let live_config = free_agent_gateway::config::LiveConfig::new(config.clone());
        let providers: Arc<DashMap<String, _>> = Arc::new(DashMap::new());
        let meta_db_path = format!("{}.db", config.state.state_file.trim_end_matches(".json"));
        let _instance_lock = free_agent_gateway::state::StateProcessLock::acquire(&meta_db_path)?;
        let quota_journal = free_agent_gateway::keyhub::QuotaJournal::open(&meta_db_path)?;
        let keyhub = Arc::new(KeyHub::with_quota_journal(config.routing.clone(), quota_journal));

        // 渠道规则库（provider-rules.db，与 config.yaml 同目录）：同步间隔/端点/
        // 限额数字/恢复策略全部迁出代码（用户裁定 2026-11-17），admin API 改库即生效。
        // 须在 keyhub 渠道注册（register_provider→set_provider_rules）之前就绪。
        let provider_rules = Arc::new(
            free_agent_gateway::provider_rules::ProviderRuleStore::open(std::path::Path::new(
                "provider-rules.db",
            ))?,
        );
        let health_registry = Arc::new(HealthRegistry::new());
        // ⑥ 熔断配置接入 config（此前硬编码 default，config.yaml 的 circuit_breaker 节
        // 未生效）+ per-provider/per-kind 覆盖装载；缺省空表=行为与旧版一致
        let cb_cfg = config
            .routing
            .circuit_breaker
            .as_ref()
            .map(free_agent_gateway::config::to_runtime_breaker_config)
            .unwrap_or_default();
        let circuit_breaker_registry = Arc::new(CircuitBreakerRegistry::new(cb_cfg));
        if let Some(cb) = config.routing.circuit_breaker.as_ref() {
            circuit_breaker_registry
                .set_provider_overrides(cb.provider_overrides.clone());
        }

        // ─── Load persisted state ──────────────────────────────────────
    let mut persisted = PersistedState::load(&config.state.state_file)?;

    // ─── Unified enable gate: migrate the retired release list, then load ──
    // model-allowlist.yaml 已退役：首启（或迁移未完成时）把它的条目并入启用集，
    // 并把文件归档为 .migrated-<日期>。此后它不参与任何逻辑。
    let mut enabled_set: std::collections::HashSet<String> =
        persisted.enabled_models.iter().cloned().collect();
    let migrated_entries =
        free_agent_gateway::model_allowlist::ModelAllowlist::migrate_to_enabled(".");
    if !migrated_entries.is_empty() {
        enabled_set.extend(migrated_entries.iter().cloned());
        persisted.enabled_models = enabled_set.iter().cloned().collect();
    }
    tracing::info!("Enabled models gate: {} model(s)", enabled_set.len());
    let enabled_models = Arc::new(RwLock::new(enabled_set));
    // ⑰ 渠道级放行名单：唯一事实源（fail-closed，无全局 fail-open）
    let provider_gates = Arc::new(RwLock::new(persisted.provider_gates.clone()));
    tracing::info!(
        providers = provider_gates.read().len(),
        "Provider gates loaded (fail-closed allow-lists)"
    );
    // ④ 命名回退链：启动时从持久层恢复（成员的启用闸过滤在解析期进行）
    let fallback_chains = Arc::new(RwLock::new(persisted.fallback_chains.clone()));
    // 兜底规则初始化:config.yaml 作缺省,state.json 持久化过的触发模型条目
    // 优先(操作者经 UI 改过的那部分)。UI PUT 全量覆盖并即时落盘。
    let mut fallbacks_init = config.model_fallbacks.clone();
    for (k, v) in persisted.model_fallbacks.clone() {
        fallbacks_init.insert(k, v);
    }
    let model_fallbacks = Arc::new(RwLock::new(fallbacks_init));

    // ─── F3（11-14 复盘）：加载期一致性校验 ───────────────────────────────
    // model_fallbacks / fallback_chains 的每个候选必须被目标渠道的放行名单
    // （provider_gates，语义=逐字符精确匹配或 '*'）放行；不放行则启动即 WARN。
    // 11-14 的 D2'①：glm 链第三跳 openrouter/qwen3.5-122b-a10b 被 gate 静默
    // 滤除——链断裂、运行期零感知，考古三轮才定位（P6）。
    {
        let gates = provider_gates.read();
        let permitted_exact = |provider: &str, model: &str| -> bool {
            gates
                .get(provider)
                .map(|list| list.iter().any(|m| m == model || m == "*"))
                .unwrap_or(false)
        };
        let mut warned = 0usize;
        for (trigger, chain) in model_fallbacks.read().iter() {
            for alias in chain {
                if permitted_exact(&alias.provider, &alias.model) {
                    continue;
                }
                warned += 1;
                // 变体提示：大小写/空格差异是最常见的静默失配原因（R3 复核结论）
                let variant_hint = gates.iter().find_map(|(p, list)| {
                    list.iter()
                        .find(|m| m.eq_ignore_ascii_case(&alias.model) && p.eq_ignore_ascii_case(&alias.provider))
                        .map(|m| format!("gate 中存在近似变体 '{p}/{m}'——gate 是大小写敏感精确匹配"))
                });
                tracing::warn!(
                    trigger = %trigger,
                    provider = %alias.provider,
                    model = %alias.model,
                    stage = "fallback_chain_gate_mismatch",
                    hint = variant_hint.as_deref().unwrap_or("目标渠道名单不含该模型（且无 '*'）"),
                    "model_fallbacks candidate will be SILENTLY dropped at runtime: not permitted by provider_gates"
                );
            }
        }
        // 命名链（成员只有模型名，逐渠道找放行方）
        for (chain_name, members) in fallback_chains.read().iter() {
            for model in members {
                if gates.iter().any(|(_, list)| list.iter().any(|m| m == model || m == "*")) {
                    continue;
                }
                warned += 1;
                tracing::warn!(
                    chain = %chain_name,
                    model = %model,
                    stage = "fallback_chain_gate_mismatch",
                    "named fallback chain member is not permitted by any provider_gates; hop will be silently dropped"
                );
            }
        }
        tracing::info!(
            warned,
            "Fallback chain ↔ provider_gates consistency check completed"
        );
    }

    // ─── 全局降级状态机（健康渠道比例过低→降级；效果=停止放宽探测+如实上 UI）──
    let degradation_state = Arc::new(free_agent_gateway::degradation::Degradation::new(
        config.degradation.clone(),
    ));

    // ─── 路由评分引擎（⑬）：快照由下方任务周期刷新；Scored 策略据此选起点 ───
    let scoring_engine = Arc::new(free_agent_gateway::scoring::ScoringEngine::new());
    // UI 策略覆盖恢复（state.json → 引擎；config.yaml 只是无覆盖时的缺省）
    if let Some(ov) = persisted.routing.clone() {
        scoring_engine.set_override(ov);
    }
    for (provider_name, provider_keys) in &persisted.providers {
        for key_state in &provider_keys.keys {
            tracing::info!(
                provider = %provider_name,
                key = %key_state.masked_key(),
                status = %key_state.status,
                "Restored key state"
            );
        }
    }
    let persisted_state = Arc::new(parking_lot::RwLock::new(persisted.clone()));

    keyhub.load_operator_switches(persisted.disabled_keys.clone());

    // ─── Register providers ────────────────────────────────────────
    for (name, provider_config) in &config.providers {
        if !provider_config.enabled {
            tracing::info!(provider = %name, "Provider disabled, skipping");
            continue;
        }

        match create_provider(name, provider_config) {
            Ok(provider) => {
                tracing::info!(
                    provider = %name,
                    r#type = %provider_config.provider_type,
                    base_url = %provider_config.base_url,
                    keys_count = provider_config.keys.len(),
                    "Provider registered"
                );
                providers.insert(name.clone(), provider);
                keyhub.register_provider(name, provider_config.keys.clone());
                // R49 消费端：注入规则库 + 平台域名锚（429 冷却时长按渠道
                // 规则取值——Retry-After > 规则 cooldown_seconds > 本地链）。
                keyhub.set_provider_rules(
                    name,
                    provider_rules.clone(),
                    provider_config.base_url.clone(),
                );
                if let Some(provider_state) = persisted.providers.get(name) {
                    keyhub.restore_provider_states(name, &provider_state.keys);
                }
                health_registry.register(name, provider_config);
            }
            Err(e) => {
                tracing::error!(provider = %name, error = %e, "Failed to create provider");
            }
        }
    }

    // ─── Load disabled models from persisted state ────────────────────
    let disabled_models: HashMap<String, HashSet<String>> = persisted
        .disabled_models
        .iter()
        .map(|(provider, models)| (provider.clone(), models.iter().cloned().collect()))
        .collect();
    tracing::info!(
        "Loaded disabled models: {:?}",
        disabled_models
            .iter()
            .map(|(p, ms)| format!("{}={}", p, ms.len()))
            .collect::<Vec<_>>()
    );
    let disabled_models = Arc::new(RwLock::new(disabled_models));

    // ─── Initialize metadata database ───────────────────────────────
    let model_meta = match ModelMetaStore::open(&meta_db_path) {
        Ok(mut store) => {
            if let Err(error) = store.enable_telemetry_batching() {
                tracing::warn!(%error, "Could not start telemetry batch worker; using synchronous writes");
            }
            tracing::info!("📚 Model metadata DB opened: {meta_db_path}");
            Some(store)
        }
        Err(e) => {
            tracing::warn!("Could not open model metadata DB: {e}");
            None
        }
    };

        // ─── Create SSE broadcast channel ───────────────────────────────
        let (sse_tx, _) = tokio::sync::broadcast::channel::<String>(256);
        let route_learning = Arc::new(
            free_agent_gateway::route_learning::RouteLearning::from_snapshot(&persisted.route_learning),
        );

        // ─── Restore persisted circuit breaker states ────────────────────
        // Known-bad provider/key/model combos stay open across restarts so
        // the gateway does not re-probe them on every boot.
        circuit_breaker_registry.restore_from(&persisted.circuit_breakers);

        // ─── Initialize router ─────────────────────────────────────────
                let router = Arc::new(Router::new(
                    live_config.clone(),
                    providers.clone(),
                    keyhub.clone(),
                    disabled_models.clone(),
                    enabled_models.clone(),
            provider_gates.clone(),
                    fallback_chains.clone(),
                    model_fallbacks.clone(),
                    degradation_state.clone(),
                    scoring_engine.clone(),
                    model_meta.clone(),
                    route_learning.clone(),
                    circuit_breaker_registry.clone(),
                ).with_tinybrain_shadow().await);

    // ─── Build app state ──────────────────────────────────────────
        // Hot reload: watch config.yaml for provider/key changes (created
        // before AppState so the handle can be shared with admin endpoints).
        let hot_reloader = Arc::new(free_agent_gateway::hot_reload::HotReloader::new(
            "config.yaml",
            live_config.clone(),
            providers.clone(),
            keyhub.clone(),
            health_registry.clone(),
        ).with_provider_rules(provider_rules.clone()));
        let state = AppState {
            config: live_config.clone(),
            state: persisted_state,
            http_client: reqwest::Client::new(),
            providers: providers.clone(),
            keyhub: keyhub.clone(),
            router,
            health_registry: health_registry.clone(),
            request_counter: Arc::new(AtomicU64::new(0)),
            error_counter: Arc::new(AtomicU64::new(0)),
            mirror_sent: Arc::new(AtomicU64::new(0)),
            mirror_errors: Arc::new(AtomicU64::new(0)),
            drift_state: std::sync::Arc::new(free_agent_gateway::drift::DriftState::new()),
            provider_gates: provider_gates.clone(),
            start_time: Instant::now(),
            sse_tx,
            logs: log_ring.clone(),
            disabled_models,
            enabled_models: enabled_models.clone(),
            fallback_chains: fallback_chains.clone(),
            model_fallbacks: model_fallbacks.clone(),
            degradation: degradation_state.clone(),
            scoring: scoring_engine.clone(),
            model_meta: model_meta.clone(),
            provider_rules: provider_rules.clone(),
            route_learning,
            circuit_breaker_registry: circuit_breaker_registry.clone(),
            hot_reloader: Some(hot_reloader.clone()),
            request_semaphore: Arc::new(tokio::sync::Semaphore::new(
                config.server.max_concurrent_requests,
            )),
            _sync_handle: Arc::new(parking_lot::Mutex::new(None)),
        };

    // Auto history is refreshed off the request path; live feedback remains
    // in the existing RuntimeLearning and KeyHub. One task, no idle polling of requests.
    if let Some(meta) = model_meta.clone() {
        let live = live_config.clone();
        let days = live.load().adaptive_routing.learning_window_days.clamp(1,30);
        let initial = meta.clone();
        match tokio::task::spawn_blocking(move || initial.refresh_routing_history(days)).await {
            Ok(Ok(())) => {},
            Ok(Err(error)) => tracing::warn!(%error, "Initial routing history unavailable"),
            Err(error) => tracing::warn!(%error, "Initial routing history worker failed"),
        }
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                let cfg = live.load();
                if !cfg.adaptive_routing.enabled { continue; }
                let days = cfg.adaptive_routing.learning_window_days.clamp(1,30);
                drop(cfg);
                let store = meta.clone();
                match tokio::task::spawn_blocking(move || store.refresh_routing_history(days)).await {
                    Ok(Ok(())) => {},
                    Ok(Err(error)) => tracing::warn!(%error, "Routing history refresh failed; retaining previous snapshot"),
                    Err(error) => tracing::warn!(%error, "Routing history worker failed"),
                }
            }
        });
    }

    // ─── Start metadata sync scheduler ───────────────────────────────
    // Local-only validation can skip public network catalog discovery without
    // disabling the SQLite metadata store or changing paid-model admission.
    if std::env::var("HARBOR_OFFLINE_PUBLIC_CATALOG").as_deref() == Ok("1") {
        tracing::info!("Public catalog network sync disabled by HARBOR_OFFLINE_PUBLIC_CATALOG");
    } else if let Some(ref meta_store) = model_meta {
        let sync_scheduler = Arc::new(SyncScheduler::new(
            meta_store.clone(),
            reqwest::Client::new(),
        ));
        sync_scheduler.start_background_sync();
    }

    // 渠道规则库已在 AppState 构造前初始化（provider_rules / provider_base_url）。

    let _openrouter_rule_sync = start_openrouter_key_rule_sync(
        keyhub.clone(),
        reqwest::Client::new(),
        provider_rules.clone(),
        live_config.clone(),
    );

    // Cloudflare limits sync：循环常驻，跑不跑由规则库 `cloudflare.sync_enabled`
    // 决定（预制 0——旧 /ai/limits 端点 400；规则库里改 1 即启用 running-month）。
    let _cloudflare_rule_sync = start_cloudflare_key_rule_sync(
        keyhub.clone(),
        reqwest::Client::new(),
        provider_rules.clone(),
        live_config.clone(),
    );

    // ─── Spawn watcher background task ─────────────────────────────
    let watcher = Arc::new(Watcher::new(
        live_config.clone(),
        providers.clone(),
        keyhub.clone(),
        health_registry.clone(),
    ));
    let watcher_task = watcher.clone();
    // ⑭ 目录漂移防御周期任务：缺省关（routing.drift_guard.enabled=false 零行为）；
// 每周期每渠道轮转探 probe_batch_size 个启用模型（1 token），连续目录下线证据自动摘除。
{
    let drift_state_state = state.clone();
    tokio::spawn(async move {
        // 60s 心跳；enabled/interval/配额判定全部在 run_drift_round 内部
        // （spawn 块内不碰 config guard——arc-swap Guard 非 Send，不能跨 await）
        loop {
            tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            let n = free_agent_gateway::drift::run_drift_round(&drift_state_state).await;
            if n > 0 {
                tracing::info!(probed = n, stage = "drift_round", "Catalog drift probe round complete");
            }
            let m = free_agent_gateway::drift::run_cooldown_probe_round(&drift_state_state).await;
            if m > 0 {
                tracing::debug!(probed = m, stage = "cooldown_probe", "Cooldown probe round complete");
            }
        }
    });
}

// Retry local checkpoint reads independently of upstream health checks.
    // One blocking maintenance round at a time; no disk work on async workers.
    {
        let recovery_hub = keyhub.clone();
        let recovery_config = live_config.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(15)).await;
                let hub = recovery_hub.clone();
                let runtime = recovery_config.runtime_read().await;
                match tokio::task::spawn_blocking(move || {
                    let _runtime = runtime;
                    hub.retry_pending_quota_restores()
                }).await {
                    Ok(n) if n > 0 => tracing::info!(recovered=n, "Local quota recovery completed"),
                    Ok(_) => {},
                    Err(error) => tracing::warn!(%error, "Local quota maintenance failed"),
                }
            }
        });
    }

    // ─── Hot reload: start polling (created earlier, before AppState) ─────
    hot_reloader.clone().spawn();

    // ─── Optional initial model discovery on startup ────────────────
    if config.watcher.startup_check {
        tracing::info!("Running initial model discovery...");
        watcher.check_all().await;
        tracing::info!("Initial model discovery complete");
    } else {
        tracing::info!("Initial model discovery skipped by watcher.startup_check=false");
    }

    // The synchronous startup check owns the first scan when enabled.
    let initial_checked = config.watcher.startup_check;
    tokio::spawn(async move {
        watcher_task.run_after_startup(initial_checked).await;
    });

    // ─── Spawn periodic persisted-state sync task ────────────────────
    let save_config = config.clone();
    // R54（2026-11-20）：周期落盘与 admin 手动落盘共用 persist_state 单实现。
    // 旧版这里逐字段自建列表，漏抄 model_fallbacks——UI「策略-兜底模型规则」
    // PUT 落盘成功后 30 秒内即被周期线程抹回空表（实弹证据：PUT 后 2s 盘上
    // 3 条，35s 后 0 条），重启读回=空 → 用户视角「保存重启后丢失」。
    let save_app = state.clone();
    tokio::spawn(async move {
        let interval = std::time::Duration::from_secs(save_config.state.save_interval_seconds.max(1));
        loop {
            tokio::time::sleep(interval).await;
            let snapshot = save_app.clone();
            let runtime = snapshot.config.runtime_read().await;
            match tokio::task::spawn_blocking(move || {
                let _runtime = runtime;
                free_agent_gateway::api::admin::state::persist_state(&snapshot)
            }).await
            {
                Ok(Ok(())) => {}
                Ok(Err(error)) => tracing::warn!(%error, "Periodic persisted-state save failed"),
                Err(error) => tracing::warn!(%error, "Periodic persisted-state worker failed"),
            }
        }
    });

    // ─── Build HTTP routes ─────────────────────────────────────────
    // ─── 全局降级评估器：健康渠道比例 → 状态机；状态迁移即 SSE + 日志如实报告 ───
    // 口径：配置启用且配有 key 的渠道中，存在「可用且未限流」key 的比例。
    {
        let eval_degradation = state.degradation.clone();
        let eval_keyhub = keyhub.clone();
        let eval_live = live_config.clone();
        let eval_sse = state.sse_tx.clone();
        let eval_interval = std::time::Duration::from_secs(if config.degradation.interval_secs == 0 {
            60
        } else {
            config.degradation.interval_secs
        });
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(eval_interval).await;
                let _runtime = eval_live.runtime_read().await;
                let live = eval_live.load();
                let now_secs = chrono::Utc::now().timestamp() as u64;
                let key_snapshots: std::collections::HashMap<String, Vec<free_agent_gateway::models::KeyState>> =
                    eval_keyhub.snapshot().into_iter().collect();
                let mut considered = 0usize;
                let mut healthy = 0usize;
                for (name, pcfg) in &live.providers {
                    if !pcfg.enabled {
                        continue;
                    }
                    let keys = match key_snapshots.get(name) {
                        Some(k) => k,
                        None => continue,
                    };
                    if keys.is_empty() {
                        continue;
                    }
                    considered += 1;
                    if keys.iter().any(|k| {
                        k.status == free_agent_gateway::models::KeyStatus::Available
                            && !k.is_rate_limited(now_secs)
                    }) {
                        healthy += 1;
                    }
                }
                let ratio = if considered == 0 {
                    1.0
                } else {
                    healthy as f64 / considered as f64
                };
                if let Some(entered) = eval_degradation.evaluate(ratio) {
                    let msg = serde_json::json!({
                        "type": "degradation",
                        "degraded": entered,
                        "healthy_ratio": ratio,
                    });
                    let _ = eval_sse.send(msg.to_string());
                    if entered {
                        tracing::warn!(ratio, "Global DEGRADED mode entered: healthy provider ratio below threshold; relaxed key probing suspended");
                    } else {
                        tracing::info!(ratio, "Global degraded mode cleared: healthy ratio recovered");
                    }
                }
            }
        });
    }

    // ─── 评分快照刷新任务（⑬）：metadata 统计 + keyhub rpd 余量 → 内存快照；热路径零 SQL ───
    {
        let refresh_engine = state.scoring.clone();
        let refresh_meta = model_meta.clone();
        let refresh_keyhub = keyhub.clone();
        let refresh_live = live_config.clone();
        tokio::spawn(async move {
            loop {
                // 每轮先读最新配置（热加载生效）；周期为 0 时按 60s 兜底
                let base_cfg = refresh_live.load().routing.scoring.clone();
                let interval = std::time::Duration::from_secs(if base_cfg.refresh_secs == 0 {
                    60
                } else {
                    base_cfg.refresh_secs
                });
                tokio::time::sleep(interval).await;
                // 生效评分配置 = config 缺省 + UI 覆盖（单一控制点：UI 改动即生效）
                let _runtime = refresh_live.runtime_read().await;
                let cfg = refresh_engine.effective_scoring(&refresh_live.load().routing.scoring);
                if !cfg.enabled {
                    continue;
                }
                let Some(meta) = refresh_meta.as_ref() else {
                    continue;
                };
                let days = cfg.stats_days.max(1);
                let perf_days = meta.get_model_performance_summary(days).unwrap_or_default();
                let perf_today = meta.get_model_performance_summary(1).unwrap_or_default();
                let errors_24h = meta.get_error_summary(1).unwrap_or_default();
                // 池级 rpd 余量：按 key 合计 (今日已用, 限额)；无限额 key 不进分母
                let now_day = chrono::Utc::now().timestamp() as u64 / 86400;
                let mut pool_used: std::collections::HashMap<String, (f64, f64)> =
                    std::collections::HashMap::new();
                for (name, keys) in refresh_keyhub.snapshot() {
                    let mut used = 0.0f64;
                    let mut limit = 0.0f64;
                    for k in keys {
                        if let Some(l) = k.rpd_limit {
                            // 仅计入当前日窗的用量（旧窗口计数视为已过期=0）
                            if k.rpd_window_start == now_day {
                                used += k.rpd_count as f64;
                            }
                            limit += l as f64;
                        }
                    }
                    pool_used.insert(name, (used, limit));
                }
                refresh_engine.refresh(&perf_days, &perf_today, &errors_24h, &pool_used, &cfg);
            }
        });
    }

    // ⑳ 旧全局 enabled_models → provider_gates 一次性迁移（用户裁定：
    // 放行只留一个配置段）。等目录首次发现完成后执行：把每个旧启用模型
    // 并入「目录里有它的每个渠道」的名单；目录里已消失的模型告警丢弃
    // （不迁移=不放行已不存在的模型）。完成后清空 enabled_models 并持久。
    {
        let st = state.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(10)).await;
                let pending: Vec<String> = st
                    .enabled_models
                    .read()
                    .iter()
                    .cloned()
                    .collect();
                if pending.is_empty() {
                    continue; // 无遗留（或已迁完）
                }
                let snapshot = st.keyhub.snapshot();
                let mut found_any = false;
                {
                    let mut gates = st.provider_gates.write();
                    for m in &pending {
                        let owners: Vec<String> = snapshot
                            .iter()
                            .filter(|(_, keys)| {
                                keys.iter().any(|k| k.models.contains(m))
                            })
                            .map(|(p, _)| p.clone())
                            .collect();
                        if owners.is_empty() {
                            tracing::warn!(model = %m, "migrating enabled_models: model not in any directory; dropping (fail-closed)");
                            continue;
                        }
                        found_any = true;
                        for p in owners {
                            let list = gates.entry(p).or_default();
                            if !list.iter().any(|x| x == m) {
                                list.push(m.clone());
                            }
                        }
                    }
                }
                if found_any || !pending.is_empty() {
                    // 目录就绪过一次才清（found_any=false 且目录仍空则再等）
                    let dir_ready = !snapshot.is_empty();
                    if dir_ready {
                        st.enabled_models.write().clear();
                        if let Err(e) = free_agent_gateway::api::admin::state::persist_state(&st) {
                            tracing::warn!(error = %e, "failed to persist after enabled_models migration");
                        } else {
                            tracing::info!(migrated = pending.len(), "enabled_models merged into provider_gates; legacy field retired");
                        }
                        break;
                    }
                }
            }
        });
    }

    let shutdown_state = state.clone();
    let owned_gate = (cfg!(windows) && std::env::var("HARBOR_LOCAL_DRAIN_PROTOTYPE").as_deref() == Ok("1"))
        .then(api::routes::owned_drain::Gate::new);
    let app = api::routes::build_with_owned_drain(state, &config, owned_gate.clone());


    // ─── Start server ─────────────────────────────────────────────
    // Never expose an unauthenticated surface beyond loopback: refuse to start
    // rather than silently serving management and inference routes to the LAN.
    if !free_agent_gateway::config::is_loopback_host(&config.server.host)
        && config.auth.management().is_none()
    {
        return Err(free_agent_gateway::error::GatewayError::Config(format!(
            "server.host is '{}' (not loopback) but auth.management_token is unset; \
             set auth.management_token (for example \"${{GATEWAY_MANAGEMENT_TOKEN}}\") \
             or bind to 127.0.0.1",
            config.server.host
        ))
        .into());
    }

    let addr = format!("{}:{}", config.server.host, config.server.port);
    let listener = tokio::net::TcpListener::bind(&addr).await?;

    tracing::info!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");
    tracing::info!("🌐 Agent Harbor listening on http://{}", addr);
    if config.auth.management().is_some() {
        tracing::info!(
            "🔐 Auth: tokens configured (loopback exemption = {})",
            config.auth.allow_loopback_anonymous
        );
    } else if free_agent_gateway::config::is_loopback_host(&config.server.host) {
        tracing::warn!(
            "🔓 Auth: no management token set — loopback-only development mode"
        );
    }
    tracing::info!("📋 OpenAI-compatible API:  http://{}/v1", addr);
    tracing::info!("🔧 Management API:          http://{}/health", addr);
    tracing::info!("📊 Metrics:                 http://{}/metrics", addr);
    tracing::info!("📋 Admin Dashboard:         http://{}/admin", addr);
    tracing::info!("🛑 Press Ctrl+C to stop the gateway gracefully",);
    tracing::info!("━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━━");

    let owner_stop = owned_gate.map(spawn_owned_drain_prototype);
    // Connect info is required by the auth guard to recognise loopback callers.
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
    )
    .with_graceful_shutdown(async {
        let owned = async {
            if let Some(rx) = owner_stop {
                if rx.await.is_ok() { return; }
            }
            std::future::pending::<()>().await;
        };
        tokio::select! { _ = shutdown_signal() => {}, _ = owned => {} }
    })
        .await?;

    shutdown_state.router.shutdown_tinybrain_shadow().await;
    if let Some(meta) = shutdown_state.model_meta.clone() {
        match tokio::task::spawn_blocking(move || meta.flush_telemetry()).await {
            Ok(Ok(())) => {},
            Ok(Err(error)) => tracing::warn!(%error, "Telemetry shutdown flush failed"),
            Err(error) => tracing::warn!(%error, "Telemetry shutdown worker failed"),
        }
    }
    let quota_keys = shutdown_state.keyhub.clone();
    match tokio::task::spawn_blocking(move || quota_keys.retry_idle_dirty_settlements()).await {
        Ok(repaired) if repaired > 0 => tracing::info!(repaired, "Idle quota settlements reconciled before shutdown"),
        Ok(_) => {},
        Err(error) => tracing::warn!(%error, "Quota shutdown reconciliation worker failed"),
    }
    free_agent_gateway::api::admin::state::persist_state(&shutdown_state).map_err(anyhow::Error::msg)?;
    tracing::info!("Gateway shutdown complete");
    Ok(())
}

/// Initialize the tracing subscriber.
fn init_tracing(
    level: &str,
    logging: &LoggingConfig,
    ring: std::sync::Arc<free_agent_gateway::log_ring::LogRing>,
) -> Option<tracing_appender::non_blocking::WorkerGuard> {
    use tracing_subscriber::{layer::SubscriberExt, util::SubscriberInitExt};

    let ring_layer = free_agent_gateway::log_ring::RingLayer::new(ring);

    let env_filter = tracing_subscriber::EnvFilter::builder()
        .with_default_directive(
            level
                .to_lowercase()
                .parse()
                .unwrap_or_else(|_| tracing::Level::INFO.into()),
        )
        .from_env_lossy();

    let console_layer = tracing_subscriber::fmt::layer()
        .with_target(false)
        .with_thread_ids(false)
        .with_file(false)
        .compact();

    if !logging.file_enabled {
        tracing_subscriber::registry()
            .with(env_filter)
            .with(console_layer)
            .with(ring_layer.clone())
            .init();
        return None;
    }

    if let Err(error) = std::fs::create_dir_all(&logging.directory) {
        eprintln!(
            "failed to create log directory '{}': {error}; file logging disabled",
            logging.directory
        );
        tracing_subscriber::registry()
            .with(env_filter)
            .with(console_layer)
            .with(ring_layer.clone())
            .init();
        return None;
    }

    let file_appender = tracing_appender::rolling::daily(&logging.directory, &logging.file_prefix);
    let (file_writer, guard) = tracing_appender::non_blocking(file_appender);
    let file_layer = tracing_subscriber::fmt::layer()
        .with_writer(file_writer)
        .with_ansi(false)
        .with_target(false)
        .with_thread_ids(false)
        .with_file(false)
        .compact();

    tracing_subscriber::registry()
        .with(env_filter)
        .with(console_layer)
        .with(file_layer)
        .with(ring_layer)
        .init();

    Some(guard)
}

fn start_log_cleanup_task(logging: LoggingConfig) {
    if !logging.file_enabled || (logging.retention_days == 0 && logging.max_total_mb == 0) {
        return;
    }

    cleanup_log_files(&logging);
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_secs(6 * 60 * 60));
        loop {
            interval.tick().await;
            cleanup_log_files(&logging);
        }
    });
}

fn cleanup_log_files(logging: &LoggingConfig) {
    if let Err(error) = cleanup_log_files_inner(logging) {
        tracing::warn!(error = %error, "Failed to clean up old log files");
    }
}

fn cleanup_log_files_inner(logging: &LoggingConfig) -> std::io::Result<()> {
    let dir = Path::new(&logging.directory);
    if !dir.exists() {
        return Ok(());
    }

    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let path = entry.path();
        if !path.is_file() || !is_gateway_log_file(&path, &logging.file_prefix) {
            continue;
        }

        let metadata = entry.metadata()?;
        files.push(LogFile {
            path,
            len: metadata.len(),
            modified: metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH),
        });
    }

    if logging.retention_days > 0 {
        let cutoff = SystemTime::now()
            .checked_sub(Duration::from_secs(logging.retention_days * 24 * 60 * 60))
            .unwrap_or(SystemTime::UNIX_EPOCH);
        files.retain(|file| {
            if file.modified < cutoff {
                let _ = std::fs::remove_file(&file.path);
                false
            } else {
                true
            }
        });
    }

    if logging.max_total_mb > 0 {
        let max_total_bytes = logging.max_total_mb.saturating_mul(1024 * 1024);
        files.sort_by_key(|file| std::cmp::Reverse(file.modified));
        let mut total = 0u64;
        for file in files {
            total = total.saturating_add(file.len);
            if total > max_total_bytes {
                let _ = std::fs::remove_file(file.path);
            }
        }
    }

    Ok(())
}

fn is_gateway_log_file(path: &Path, file_prefix: &str) -> bool {
    path.file_name()
        .and_then(|name| name.to_str())
        .map(|name| name == file_prefix || name.starts_with(&format!("{file_prefix}.")))
        .unwrap_or(false)
}

struct LogFile {
    path: PathBuf,
    len: u64,
    modified: SystemTime,
}

/// Graceful shutdown signal handler.
///
/// Listens for:
/// - `SIGTERM` on Unix (systemd `kill`/`service stop`)
/// - `Ctrl+C` on all platforms (console interrupt)
async fn shutdown_signal() {
    let ctrl_c = tokio::signal::ctrl_c();

    #[cfg(unix)]
    let sigterm = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("Failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    let sigterm = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {
            tracing::info!("Ctrl+C received, shutting down gracefully...");
        }
        _ = sigterm => {
            tracing::info!("SIGTERM received, shutting down gracefully...");
        }
    }
}

// Experimental fixture: caller owns the child and its private stdin. No HTTP entry.
fn spawn_owned_drain_prototype(gate: std::sync::Arc<api::routes::owned_drain::Gate>) -> tokio::sync::oneshot::Receiver<()> {
    use api::routes::owned_drain::Finish;
    use std::{io::{BufRead, Read}, time::{Duration, Instant}};
    let (stop, rx) = tokio::sync::oneshot::channel();
    let prefix = match std::env::var("HARBOR_OWNED_DRAIN_NONCE") {
        Ok(nonce) if nonce.len() == 32 && nonce.bytes().all(|b| b.is_ascii_hexdigit()) => format!("OWNED_DRAIN {nonce}"),
        Err(std::env::VarError::NotPresent) => "OWNED_DRAIN".into(),
        _ => return rx,
    };
    std::thread::spawn(move || {
        let stdin = std::io::stdin();
        let mut input = stdin.lock();
        let mut pending = None;
        eprintln!("{prefix} ready {}", std::process::id());
        loop {
            let mut line = Vec::new();
            let Ok(count) = input.by_ref().take(65).read_until(b'\n', &mut line) else { break };
            if count == 0 || count > 64 || line.last() != Some(&b'\n') { break; }
            let Ok(line) = std::str::from_utf8(&line) else { break };
            let mut words = line.split_ascii_whitespace();
            let cmd = words.next();
            let id = words.next();
            if words.next().is_some() { eprintln!("{prefix} unknown"); continue; }
            let now = Instant::now();
            match (cmd,id) {
                (Some("prepare"),None) => {
                    if let Some(epoch) = gate.prepare(now, Duration::from_secs(30)) {
                        pending = Some(epoch);
                        eprintln!("{prefix} prepared {epoch}");
                    } else { eprintln!("{prefix} rejected"); }
                }
                (Some("cancel"),Some(id)) => match id.parse::<u64>() {
                    Ok(epoch) if gate.cancel(epoch, now) => {
                        pending = None;
                        eprintln!("{prefix} cancelled {epoch}");
                    }
                    _ => eprintln!("{prefix} stale"),
                },
                (Some("commit"),Some(id)) => match id.parse::<u64>().ok().map(|epoch| gate.commit(epoch, now)) {
                    Some(Finish::Committed) => {
                        eprintln!("{prefix} committed");
                        let _ = stop.send(());
                        return;
                    }
                    Some(Finish::Busy) => eprintln!("{prefix} busy"),
                    _ => eprintln!("{prefix} stale"),
                },
                _ => eprintln!("{prefix} unknown"),
            }
        }
        if let Some(epoch) = pending { gate.cancel(epoch, Instant::now()); }
    });
    rx
}
