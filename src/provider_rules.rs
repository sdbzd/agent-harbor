//! 渠道规则库（provider-rules.db）——规则迁出代码的统一落点（2026-11-17）。
//!
//! 用户裁定：同步间隔、同步端点、限额数字、恢复策略这类「会随上游政策变化的
//! 规则」不得固化在 Rust 源码里（改一次规则发一次版不可接受），必须预制在
//! 数据库里，由用户经管理 API/UI 修改，代码只实现机制。
//!
//! 存储与缓存：SQLite 单表 + 启动全量载入内存（RwLock），读走缓存、写穿
//! （DB + 缓存同更新），热路径零查询开销。
//!
//! 锚定设计（用户质询「渠道名是我自己起的，改名/复名怎么办」的修正）：
//! 内置规则锚定**平台域名**（base_url host 后缀匹配）——渠道改名规则不丢、
//! 名字复用到别的平台不会误绑；名字级规则只作为显式覆盖层，优先于平台层。
//! （keys.yaml 的 providers 是 map，同一 config 内重名本就不存在。）
//!
//! 预制纪律：内置默认行用 INSERT OR IGNORE——用户改过的值永不被预制冲掉。
//! 数字纪律：documented 层数字必须带官方 URL 与核对日期（沿用规则档案 R 系）。

use std::collections::HashMap;
use std::sync::RwLock;

use rusqlite::Connection;

use crate::error::GatewayResult;

#[derive(Debug, Clone, PartialEq)]
pub struct RuleRow {
    /// 名字级行的渠道名；平台级行为空。
    pub provider: Option<String>,
    /// 平台级行的域名锚；名字级行为空。
    pub platform: Option<String>,
    pub rule_key: String,
    pub rule_value: String,
    pub source: String,
    pub url: Option<String>,
    pub verified_at: Option<String>,
    pub updated_at: i64,
}

pub struct ProviderRuleStore {
    /// rusqlite 的 Connection 不实现 Sync；tokio::spawn 的 future 要求 Send，
    /// 故与 metadata 库同模式用 Mutex 包裹（写少读多，锁竞争可忽略）。
    conn: std::sync::Mutex<Connection>,
    cache: RwLock<HashMap<(String, String), RuleRow>>,
}

/// 从 base_url 提取平台域名（去 scheme/port/path）。
/// `https://openrouter.ai/api/v1` → `openrouter.ai`。
fn platform_host(base_url: &str) -> Option<String> {
    let rest = base_url.split_once("://").map(|(_, r)| r).unwrap_or(base_url);
    let host = rest.split('/').next().unwrap_or(rest);
    let host = host.split(':').next().unwrap_or(host);
    let host = host.trim().to_ascii_lowercase();
    if host.is_empty() {
        None
    } else {
        Some(host)
    }
}

/// host 是否命中平台域名（等于或为其子域）。
fn host_matches(host: &str, platform: &str) -> bool {
    host == platform || host.ends_with(&format!(".{platform}"))
}

struct BuiltinRule {
    /// 平台域名锚（Some = 平台级行）；None = 名字级行（用 provider 锚）。
    platform: Option<&'static str>,
    /// 名字级行的渠道名（platform 为 None 时使用）。
    provider: &'static str,
    rule_key: &'static str,
    rule_value: &'static str,
    source: &'static str,
    url: &'static str,
}

/// 内置预制行。值与出处来自规则档案
/// `2026-11-16_渠道限流规则档案-固定网址与榨干机会.md`（官方 URL + 核对日期），
/// 以及原 rate_rules.rs 硬编码常量（迁出留痕）。仅首次建库时写入。
fn builtin_rows() -> Vec<BuiltinRule> {
    let openrouter_faq = "https://openrouter.ai/docs/faq#how-are-rate-limits-calculated";
    vec![
        // ── 同步机制（原代码常量迁出：SYNC_INTERVAL_SECONDS / 端点 URL）──
        BuiltinRule { platform: Some("openrouter.ai"), provider: "openrouter", rule_key: "sync_enabled", rule_value: "1", source: "builtin", url: "" },
        BuiltinRule { platform: Some("openrouter.ai"), provider: "openrouter", rule_key: "sync_interval_seconds", rule_value: "21600", source: "builtin", url: "" },
        BuiltinRule { platform: Some("openrouter.ai"), provider: "openrouter", rule_key: "sync_url", rule_value: "https://openrouter.ai/api/v1/key", source: "official_api", url: "https://openrouter.ai/docs/api_reference/limits" },
        // ── OpenRouter 免费层规则（官方 FAQ）──
        BuiltinRule { platform: Some("openrouter.ai"), provider: "openrouter", rule_key: "free_model_rpm", rule_value: "20", source: "documented", url: openrouter_faq },
        BuiltinRule { platform: Some("openrouter.ai"), provider: "openrouter", rule_key: "free_tier_rpd", rule_value: "50", source: "documented", url: openrouter_faq },
        BuiltinRule { platform: Some("openrouter.ai"), provider: "openrouter", rule_key: "topped_up_rpd", rule_value: "1000", source: "documented", url: openrouter_faq },
        // ── Cloudflare 同步（原代码被注释禁用；预制 0 保持现状，用户经 API 打开）──
        BuiltinRule { platform: Some("api.cloudflare.com"), provider: "cloudflare", rule_key: "sync_enabled", rule_value: "0", source: "builtin", url: "" },
        BuiltinRule { platform: Some("api.cloudflare.com"), provider: "cloudflare", rule_key: "sync_interval_seconds", rule_value: "3600", source: "builtin", url: "" },
        BuiltinRule { platform: Some("api.cloudflare.com"), provider: "cloudflare", rule_key: "limits_url_template", rule_value: "https://api.cloudflare.com/client/v4/accounts/{account_id}/ai/limits/running-month", source: "official_api", url: "https://developers.cloudflare.com/workers-ai/platform/pricing/" },
        // ── NVIDIA NIM（官方 FAQ + product payload，2026-11-16 核实）──
        BuiltinRule { platform: Some("integrate.api.nvidia.com"), provider: "nvidia", rule_key: "rpd_limit", rule_value: "10000", source: "documented", url: "https://docs.api.nvidia.com/nim/docs/product" },
        BuiltinRule { platform: Some("integrate.api.nvidia.com"), provider: "nvidia", rule_key: "rpm_limit", rule_value: "40", source: "documented", url: "https://build.nvidia.com/faq" },
        // ── ModelScope（控制台额度口径；单模型日额为账本观测值）──
        BuiltinRule { platform: Some("modelscope.cn"), provider: "modelscope", rule_key: "rpd_total", rule_value: "2000", source: "documented", url: "https://modelscope.cn/docs/model-service/API-Inference/intro" },
        BuiltinRule { platform: Some("modelscope.cn"), provider: "modelscope", rule_key: "per_model_daily_softcap", rule_value: "180", source: "observed", url: "" },
        // ── 恢复策略（429 分类后的差异化处理载体；数字=当前生效值迁出）。
        // 平台域名取自线上 config.yaml 的 base_url（2026-11-18 用户确认）：
        // agnes=apihub.agnes-ai.com，amd=developer.amd.com.cn（.com.cn，非 .com）。
        BuiltinRule { platform: Some("apihub.agnes-ai.com"), provider: "agnes_ai", rule_key: "recovery_mode", rule_value: "key_cooldown", source: "builtin", url: "" },
        BuiltinRule { platform: Some("apihub.agnes-ai.com"), provider: "agnes_ai", rule_key: "cooldown_seconds", rule_value: "600", source: "builtin", url: "" },
        BuiltinRule { platform: Some("developer.amd.com.cn"), provider: "amd_api", rule_key: "recovery_mode", rule_value: "model_pool", source: "builtin", url: "" },
        BuiltinRule { platform: Some("developer.amd.com.cn"), provider: "amd_api", rule_key: "cooldown_seconds", rule_value: "15", source: "observed", url: "" },
    ]
}

impl ProviderRuleStore {
    /// 打开（或创建）规则库并载入缓存。预制行仅在缺行时补写。
    pub fn open(path: &std::path::Path) -> GatewayResult<Self> {
        let conn = Connection::open(path)?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS provider_rules (
                match_kind  TEXT NOT NULL,
                match_value TEXT NOT NULL,
                rule_key    TEXT NOT NULL,
                rule_value  TEXT NOT NULL,
                source      TEXT NOT NULL DEFAULT 'manual',
                url         TEXT,
                verified_at TEXT,
                updated_at  INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY (match_kind, match_value, rule_key)
            );",
        )?;
        let store = Self {
            conn: std::sync::Mutex::new(conn),
            cache: RwLock::new(HashMap::new()),
        };
        store.seed_builtin_rows()?;
        store.reload_cache()?;
        Ok(store)
    }

    /// 补写预制行：只插缺的行，绝不覆盖已有值（用户修改优先）。
    fn seed_builtin_rows(&self) -> GatewayResult<()> {
        let now = chrono::Utc::now().timestamp();
        let conn = self.conn.lock().expect("rules db poisoned");
        for rule in builtin_rows() {
            let (kind, value): (&str, String) = match rule.platform {
                Some(domain) => ("platform", domain.to_string()),
                None => ("name", rule.provider.to_string()),
            };
            conn.execute(
                "INSERT OR IGNORE INTO provider_rules
                    (match_kind, match_value, rule_key, rule_value, source, url, verified_at, updated_at)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                rusqlite::params![
                    kind,
                    value,
                    rule.rule_key,
                    rule.rule_value,
                    rule.source,
                    if rule.url.is_empty() { None } else { Some(rule.url) },
                    if rule.url.is_empty() { None } else { Some("2026-11-16") },
                    now,
                ],
            )?;
        }
        Ok(())
    }

    fn reload_cache(&self) -> GatewayResult<()> {
        let conn = self.conn.lock().expect("rules db poisoned");
        let mut stmt = conn.prepare(
            "SELECT match_kind, match_value, rule_key, rule_value, source, url, verified_at, updated_at
             FROM provider_rules",
        )?;
        let rows = stmt.query_map([], |row| {
            let kind: String = row.get(0)?;
            let value: String = row.get(1)?;
            Ok(RuleRow {
                provider: if kind == "name" { Some(value.clone()) } else { None },
                platform: if kind == "platform" { Some(value.clone()) } else { None },
                rule_key: row.get(2)?,
                rule_value: row.get(3)?,
                source: row.get(4)?,
                url: row.get(5)?,
                verified_at: row.get(6)?,
                updated_at: row.get(7)?,
            })
        })?;
        let mut cache = self.cache.write().expect("rules cache poisoned");
        cache.clear();
        for row in rows {
            let row = row?;
            let anchor = row
                .provider
                .clone()
                .or_else(|| row.platform.clone())
                .unwrap_or_default();
            cache.insert((anchor, row.rule_key.clone()), row);
        }
        Ok(())
    }

    /// 读单条规则：名字级显式行优先，缺省回退平台域名行。
    /// `base_url` 取渠道配置的 base_url——改名不丢规则、复名不误绑。
    pub fn lookup(&self, provider: &str, base_url: &str, rule_key: &str) -> Option<RuleRow> {
        let cache = self.cache.read().expect("rules cache poisoned");
        if let Some(row) = cache.get(&(provider.to_string(), rule_key.to_string())) {
            return Some(row.clone());
        }
        let host = platform_host(base_url)?;
        cache
            .values()
            .find(|row| {
                row.platform
                    .as_deref()
                    .is_some_and(|p| host_matches(&host, p))
                    && row.rule_key == rule_key
            })
            .cloned()
    }

    /// 读数字规则（规则值应为非负整数；解析失败按缺行处理并告警）。
    /// 返回 (主值, 备用值)——备用值恒 None，占位以便将来「主备双规则」。
    pub fn lookup_u64(
        &self,
        provider: &str,
        base_url: &str,
        rule_key: &str,
    ) -> (Option<u64>, Option<u64>) {
        let Some(row) = self.lookup(provider, base_url, rule_key) else {
            return (None, None);
        };
        match row.rule_value.trim().parse::<u64>() {
            Ok(v) => (Some(v), None),
            Err(_) => {
                tracing::warn!(
                    provider,
                    rule_key,
                    value = %row.rule_value,
                    "provider rule is not a number; ignoring"
                );
                (None, None)
            }
        }
    }

    /// 读布尔规则（"1"/"true" 为真；名字级优先、平台级回退）。
    pub fn lookup_bool(&self, provider: &str, base_url: &str, rule_key: &str) -> bool {
        matches!(
            self.lookup(provider, base_url, rule_key)
                .map(|r| r.rule_value),
            Some(ref v) if v == "1" || v.eq_ignore_ascii_case("true")
        )
    }

    /// 写名字级显式规则（写穿：DB + 缓存同更新）。source 建议用 manual。
    pub fn set(
        &self,
        provider: &str,
        rule_key: &str,
        rule_value: &str,
        source: &str,
    ) -> GatewayResult<()> {
        let now = chrono::Utc::now().timestamp();
        // 保留原行的 url/verified_at 出处（数字改了出处不变，核对日期另管）
        let (url, verified_at): (Option<String>, Option<String>) = {
            let cache = self.cache.read().expect("rules cache poisoned");
            cache
                .get(&(provider.to_string(), rule_key.to_string()))
                .map(|r| (r.url.clone(), r.verified_at.clone()))
                .unwrap_or((None, None))
        };
        let conn = self.conn.lock().expect("rules db poisoned");
        conn.execute(
            "INSERT INTO provider_rules
                (match_kind, match_value, rule_key, rule_value, source, url, verified_at, updated_at)
             VALUES ('name', ?1, ?2, ?3, ?4, ?5, ?6, ?7)
             ON CONFLICT(match_kind, match_value, rule_key) DO UPDATE SET
                rule_value = excluded.rule_value,
                source = excluded.source,
                updated_at = excluded.updated_at",
            rusqlite::params![provider, rule_key, rule_value, source, url, verified_at, now],
        )?;
        let mut cache = self.cache.write().expect("rules cache poisoned");
        cache.insert(
            (provider.to_string(), rule_key.to_string()),
            RuleRow {
                provider: Some(provider.to_string()),
                platform: None,
                rule_key: rule_key.to_string(),
                rule_value: rule_value.to_string(),
                source: source.to_string(),
                url,
                verified_at,
                updated_at: now,
            },
        );
        Ok(())
    }

    /// 列出某渠道名字级的显式规则行（admin API 用；平台级行另列）。
    pub fn all_for_provider(&self, provider: &str) -> Vec<RuleRow> {
        let mut rows: Vec<RuleRow> = self
            .cache
            .read()
            .expect("rules cache poisoned")
            .values()
            .filter(|r| r.provider.as_deref() == Some(provider))
            .cloned()
            .collect();
        rows.sort_by(|a, b| a.rule_key.cmp(&b.rule_key));
        rows
    }

    /// 列出全部平台级预制行（admin API 展示内置规则用）。
    pub fn all_platform_rules(&self) -> Vec<RuleRow> {
        let mut rows: Vec<RuleRow> = self
            .cache
            .read()
            .expect("rules cache poisoned")
            .values()
            .filter(|r| r.platform.is_some())
            .cloned()
            .collect();
        rows.sort_by(|a, b| {
            a.platform
                .cmp(&b.platform)
                .then(a.rule_key.cmp(&b.rule_key))
        });
        rows
    }
}
