# 模块地图（AI 导航 · 2026-11-23 拆分后）

> 目标：AI/人按「要改什么功能」直接定位文件。职责一行、路径精确、
> 与实际树同步（拆分方案：docs/04-实施/超大模块拆分方案-2026-11-23.md）。

## 一条请求的完整路径（数据流主线）

```
POST /v1/chat/completions
  → src/api/chat.rs（HTTP 处理 + ⑩镜像钩子）
  → src/router/chat.rs（主流程）+ stream.rs（开流/候选类型）+ bookkeeping.rs（失败记账）
  → src/router/resolution.rs（路由解析）+ core.rs / discovery.rs（渠道发现）
  → src/keyhub/hub.rs → pool.rs（取 key）+ selection.rs（打分选 key）
  → src/providers/*（上游调用，traits.rs = trait 定义）
  → src/metadata/usage.rs + sync_attempts.rs（账本落库）
```

## 按功能定位

| 要改什么 | 文件 |
|---|---|
| HTTP 端点 / 路由表 | `src/api/routes.rs`（表）、`chat.rs`/`models.rs`/`status.rs`（各端点）、`admin_html.rs`（管理页） |
| 渠道接入 / 上游协议 | `src/providers/`（nvidia/openrouter/cloudflare/github_models/ollama/openai_compatible；新渠道实现 traits.rs） |
| key 轮换 / 冷却 / 恢复 | `src/keyhub/pool.rs`；全渠道入口 `hub.rs`；打分选 key `selection.rs`；常量与类型 `types.rs` |
| 路由策略 / 评分 | `src/scoring.rs`（⑬ 评分引擎）、`src/router/resolution.rs`、`src/route_learning.rs` |
| 模型级熔断 | `src/circuit_breaker.rs`（含 per-kind 参数表）+ `src/config/routing.rs`（CircuitBreakerConfig） |
| 兜底模型规则 / 回退链 | `src/router/chat.rs`（构建回退链）+ `src/api/adaptive.rs`（读写 API）+ `src/lib.rs`（AppState 字段） |
| 放行名单 / 启用闸 | `src/lib.rs`（provider_gates/enabled_models）、`src/model_allowlist.rs`、`src/router/discovery.rs` |
| 错误分类 / 重试决策 | `src/error_classifier.rs`（ErrorKind/归型）、`src/error.rs`（GatewayError/HTTP 映射） |
| 降级状态机 | `src/degradation.rs` |
| 漂移防御 | `src/drift.rs`（⑭） |
| 限速语法 / 配额 | `src/rate_spec.rs`（⑪ 语法）、`src/rate_rules.rs`、`src/limit_policy.rs` |
| 元数据库（自学习） | `src/metadata/store.rs`（SQLite 连接/迁移）、`model_meta.rs`（目录 CRUD）、`usage.rs`（用量）、`rate_limit.rs`（429 学习）、`errors.rs`（错误分布）、`sync_attempts.rs`（尝试账本）、`rows.rs`（行类型）、`learner.rs`/`sync.rs`（学习/同步） |
| 状态持久化 | `src/state/mod.rs`（state.json 读写）、`src/config/state.rs`（路径/间隔配置） |
| 配置装载 / 热替换 | `src/config/loading.rs`（env 展开）、`src/config/live.rs`（LiveConfig）、`src/hot_reload.rs`（config.yaml 热载） |
| 上游巡检 | `src/watcher/mod.rs`、`src/health/mod.rs` |
| 输出质量闸 | `src/adaptive/quality.rs`；auto 选择 `adaptive/selection.rs`；流包装 `adaptive/stream.rs` |
| 共享状态 AppState | `src/lib.rs`（30+ 字段，**编号裁定注释 ⑩⑭⑰⑱ 原位保留**，头部有字段地图） |
| 错误码 / HTTP 状态 | `src/error.rs` into_response + Retry-After 头逻辑 |

## config.yaml → config/ 映射

| yaml 键 | 文件 |
|---|---|
| server | `config/server.rs` |
| logging | `config/logging.rs` |
| context_compression | `config/compression.rs` |
| routing（strategy/retry/circuit_breaker/mirror/quality_guard/drift/probe） | `config/routing.rs` |
| adaptive_routing / model_routing / groups | `config/adaptive.rs` |
| agents / models | `config/agents.rs` |
| providers | `config/provider.rs` |
| watcher / state / cors / auth | `config/{watcher,state,cors,auth}.rs` |

## 构建与验证（快速构建）

- 增量构建只重编译改动模块所在 crate——单文件改动 `cargo check` 秒级反馈
- `cargo check --all-targets` = 编译闸（含 tests）；`cargo test` = 全量验收（约 373 项）
- 线上实例在 `G:\ai\FreeModels\fag-release`（构建不停网关；部署才需要停）
- `cargo build --release` 与运行实例互不加锁（线上 exe 在 fag-release、产物在 target/）
- 多任务并行时用 `CARGO_TARGET_DIR=target-split` 隔离验证，避开 cargo 全局锁

## 约定（新代码请遵守）

- 模块职责单一：新功能优先新建子文件而非扩大 mod.rs
- 顶层 doc 注释 `//!` 一行说明职责（MODULES.md 的数据源，必须保持）
- 可见性最小化：跨子模块用 `pub(super)`/`pub(in crate::x)`，不轻易 pub(crate) 到全仓
- 编号裁定注释（⑩⑭⑰⑱…）是决策脉络，移动代码时**原样携带**
