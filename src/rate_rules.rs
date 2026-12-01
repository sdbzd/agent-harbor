use std::sync::Arc;

use crate::keyhub::{KeyHub, key_fingerprint};
use crate::provider_rules::ProviderRuleStore;

const OPENROUTER_PROVIDER: &str = "openrouter";
const CLOUDFLARE_PROVIDER: &str = "cloudflare";

// 规则缺行时的兜底值（规则库应永远有预制行；这里只防手工删库后 panic 级失效）。
// 真值一律以 provider-rules.db 为准——改规则=改库，不改代码。
const OPENROUTER_DEFAULT_SYNC_INTERVAL: u64 = 6 * 60 * 60;
const OPENROUTER_DEFAULT_KEY_URL: &str = "https://openrouter.ai/api/v1/key";
const OPENROUTER_DEFAULT_FREE_MODEL_RPM: u64 = 20;
const OPENROUTER_DEFAULT_FREE_TIER_RPD: u64 = 50;
const OPENROUTER_DEFAULT_TOPPED_UP_RPD: u64 = 1000;
const CLOUDFLARE_DEFAULT_SYNC_INTERVAL: u64 = 3600;
const CLOUDFLARE_DEFAULT_LIMITS_URL: &str =
    "https://api.cloudflare.com/client/v4/accounts/{account_id}/ai/limits/running-month";

/// 读同步计划：(enabled, interval)。规则库可随时改，下一周期即生效。
fn sync_schedule(
    rules: &ProviderRuleStore,
    provider: &str,
    base_url: &str,
    default_interval: u64,
) -> (bool, u64) {
    let (interval, _) = rules.lookup_u64(provider, base_url, "sync_interval_seconds");
    (
        rules.lookup_bool(provider, base_url, "sync_enabled"),
        interval.unwrap_or(default_interval),
    )
}

/// Periodically sync OpenRouter key rate limits from the official API.
///
/// 同步节奏/开关/端点全部读 provider-rules.db（规则迁出代码，2026-11-17）：
/// 改库即生效，无需重启。开关关闭时低速轮询开关位（60s）。
pub fn start_openrouter_key_rule_sync(
    keyhub: Arc<KeyHub>,
    client: reqwest::Client,
    rules: Arc<ProviderRuleStore>,
    base_url: String,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let (enabled, interval) =
                sync_schedule(&rules, OPENROUTER_PROVIDER, &base_url, OPENROUTER_DEFAULT_SYNC_INTERVAL);
            if enabled {
                sync_openrouter_key_rules_once(keyhub.clone(), &client, &rules, &base_url).await;
                tokio::time::sleep(std::time::Duration::from_secs(interval)).await;
            } else {
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            }
        }
    })
}

/// Periodically sync Cloudflare Workers AI rate limits from the official API.
///
/// 同上：节奏/开关/limits URL 模板全部读 provider-rules.db。
/// 预制 sync_enabled=0（原代码此同步被注释禁用：/ai/limits 旧端点 400）；
/// 在规则库里把 sync_enabled 改 1 并使用 running-month 模板后即启用。
pub fn start_cloudflare_key_rule_sync(
    keyhub: Arc<KeyHub>,
    client: reqwest::Client,
    rules: Arc<ProviderRuleStore>,
    base_url: String,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            let (enabled, interval) =
                sync_schedule(&rules, CLOUDFLARE_PROVIDER, &base_url, CLOUDFLARE_DEFAULT_SYNC_INTERVAL);
            if enabled {
                sync_cloudflare_key_rules_once(keyhub.clone(), &client, &rules, &base_url).await;
                tokio::time::sleep(std::time::Duration::from_secs(interval)).await;
            } else {
                tokio::time::sleep(std::time::Duration::from_secs(60)).await;
            }
        }
    })
}

/// Sync Cloudflare key limits: query /ai/limits for each key.
///
/// limits URL 从 provider-rules.db 的 `limits_url_template` 读（`{account_id}`
/// 占位替换），模板缺行时兜底 running-month 端点（档案核实的权威 URL）。
pub async fn sync_cloudflare_key_rules_once(
    keyhub: Arc<KeyHub>,
    client: &reqwest::Client,
    rules: &ProviderRuleStore,
    base_url: &str,
) {
    let keys = keyhub.provider_key_accounts(CLOUDFLARE_PROVIDER);
    if keys.is_empty() {
        return;
    }
    let template = rules
        .lookup(CLOUDFLARE_PROVIDER, base_url, "limits_url_template")
        .map(|r| r.rule_value)
        .unwrap_or_else(|| CLOUDFLARE_DEFAULT_LIMITS_URL.to_string());

    for (key, account_id) in keys {
        let Some(account_id) = account_id.filter(|value| !value.trim().is_empty()) else {
            tracing::warn!(
                provider = CLOUDFLARE_PROVIDER,
                key_id = %key_fingerprint(&key),
                stage = "rate_rule_sync",
                "Cloudflare key has no account_id; skipping per-key limit sync"
            );
            continue;
        };
        let limits_url = template.replace("{account_id}", &account_id);
        match fetch_cloudflare_limits(client, &limits_url, &key).await {
            Ok(limits) => {
                // DERIVED, NOT OFFICIAL. The endpoint reports a *monthly*
                // remaining allowance expressed in tokens; dividing by 30 is a
                // convenience proxy for a daily share. Cloudflare's actual daily
                // constraint is the Neuron allocation (free tier: 10,000
                // Neurons/day, reset 00:00 UTC) and Neurons are not tokens, so
                // this number is an approximation in the right direction, not the
                // provider's own limit. It is installed with source
                // "official_api" below only because the sync signature carries a
                // single source for all four limits; a per-limit source would let
                // it be marked as derived so that observed 429s could correct it.
                let tpd_limit = limits.remaining_tokens.map(|r| {
                    // Monthly remaining → daily budget estimate (÷30)
                    (r / 30).min(u32::MAX as u64) as u32
                });
                let tpm_limit = limits.rpm;

                if keyhub.apply_all_limits(
                    CLOUDFLARE_PROVIDER,
                    &key,
                    tpm_limit,
                    None,      // RPD from headers/429 learning, not from monthly quota
                    tpm_limit, // TPM ≈ RPM for token-based rate limiting
                    tpd_limit,
                    "official_api",
                ) {
                    tracing::info!(
                        provider = CLOUDFLARE_PROVIDER,
                        key_id = %key_fingerprint(&key),
                        tpm_limit = ?tpm_limit,
                        tpd_limit = ?tpd_limit,
                        monthly_remaining = ?limits.remaining_tokens,
                        stage = "rate_rule_sync",
                        "Cloudflare key limits synced"
                    );
                }
            }
            Err(error) => {
                tracing::warn!(
                    provider = CLOUDFLARE_PROVIDER,
                    key_id = %key_fingerprint(&key),
                    stage = "rate_rule_sync",
                    error = %error,
                    "Failed to sync Cloudflare key limits"
                );
            }
        }
    }
}

/// Fetch Cloudflare rate limits from the AI limits endpoint.
async fn fetch_cloudflare_limits(
    client: &reqwest::Client,
    limits_url: &str,
    api_key: &str,
) -> anyhow::Result<CloudflareLimits> {
    let response = client.get(limits_url).bearer_auth(api_key).send().await?;
    let status = response.status();
    if !status.is_success() {
        anyhow::bail!("Cloudflare limits endpoint returned {status}");
    }

    let body: serde_json::Value = response.json().await?;
    let result = body
        .get("result")
        .ok_or_else(|| anyhow::anyhow!("No result in Cloudflare limits response"))?;

    let monthly_remaining = result.get("monthly_remaining").and_then(|v| v.as_u64());
    let requests_per_minute = result.get("requests_per_minute").and_then(|v| v.as_u64());

    Ok(CloudflareLimits {
        remaining_tokens: monthly_remaining,
        rpm: requests_per_minute.map(|r| r as u32),
    })
}

/// Parsed Cloudflare rate limits.
struct CloudflareLimits {
    remaining_tokens: Option<u64>,
    rpm: Option<u32>,
}

/// Sync OpenRouter key rate limits.
///
/// 限额数字（free_model_rpm / free_tier_rpd / topped_up_rpd）与 key 端点 URL
/// 全部从 provider-rules.db 读——上游改规则时改库即可，无需改代码。
pub async fn sync_openrouter_key_rules_once(
    keyhub: Arc<KeyHub>,
    client: &reqwest::Client,
    rules: &ProviderRuleStore,
    base_url: &str,
) {
    let keys = keyhub.provider_keys(OPENROUTER_PROVIDER);
    if keys.is_empty() {
        return;
    }
    let key_url = rules
        .lookup(OPENROUTER_PROVIDER, base_url, "sync_url")
        .map(|r| r.rule_value)
        .unwrap_or_else(|| OPENROUTER_DEFAULT_KEY_URL.to_string());
    let free_rpm = rules
        .lookup_u64(OPENROUTER_PROVIDER, base_url, "free_model_rpm")
        .0
        .unwrap_or(OPENROUTER_DEFAULT_FREE_MODEL_RPM) as u32;
    let free_tier_rpd = rules
        .lookup_u64(OPENROUTER_PROVIDER, base_url, "free_tier_rpd")
        .0
        .unwrap_or(OPENROUTER_DEFAULT_FREE_TIER_RPD) as u32;
    let topped_up_rpd = rules
        .lookup_u64(OPENROUTER_PROVIDER, base_url, "topped_up_rpd")
        .0
        .unwrap_or(OPENROUTER_DEFAULT_TOPPED_UP_RPD) as u32;

    for key in keys {
        match fetch_openrouter_key_rule(client, &key_url, &key).await {
            Ok(rule) => {
                let rpd_limit = if rule.is_free_tier {
                    free_tier_rpd
                } else {
                    topped_up_rpd
                };
                if keyhub.apply_request_limits(
                    OPENROUTER_PROVIDER,
                    &key,
                    Some(free_rpm),
                    Some(rpd_limit),
                    "official_api",
                ) {
                    // The provider also reports how much of today's free-model
                    // allowance this key has already spent, so a spent key can
                    // leave rotation before it earns a 429 rather than after.
                    keyhub.adopt_provider_daily_usage(
                        OPENROUTER_PROVIDER,
                        &key,
                        rule.daily_used,
                        rule.daily_limit,
                    );
                    tracing::info!(
                        provider = OPENROUTER_PROVIDER,
                        key_id = %key_fingerprint(&key),
                        is_free_tier = rule.is_free_tier,
                        rpm_limit = free_rpm,
                        rpd_limit,
                        daily_used = ?rule.daily_used,
                        daily_limit = ?rule.daily_limit,
                        stage = "rate_rule_sync",
                        "OpenRouter key rule synced"
                    );
                }
            }
            Err(error) => {
                tracing::warn!(
                    provider = OPENROUTER_PROVIDER,
                    key_id = %key_fingerprint(&key),
                    stage = "rate_rule_sync",
                    error = %error,
                    "Failed to sync OpenRouter key rule"
                );
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct OpenRouterKeyRule {
    is_free_tier: bool,
    /// The provider's own record of how many free-model requests this key has
    /// made in the current UTC day, and the cap it counts against.
    ///
    /// Authoritative: the gateway counts only the requests it sent itself, so
    /// its local counter drifts from what the provider actually charged.
    /// Adopting these lets a spent key leave rotation before it earns a 429.
    daily_used: Option<u32>,
    daily_limit: Option<u32>,
}

async fn fetch_openrouter_key_rule(
    client: &reqwest::Client,
    key_url: &str,
    key: &str,
) -> anyhow::Result<OpenRouterKeyRule> {
    let response = client
        .get(key_url)
        .bearer_auth(key)
        .send()
        .await?;
    let status = response.status();
    if !status.is_success() {
        anyhow::bail!("OpenRouter key endpoint returned {status}");
    }

    let body: serde_json::Value = response.json().await?;
    let data = body.get("data").unwrap_or(&body);
    let is_free_tier = data
        .get("is_free_tier")
        .and_then(|value| value.as_bool())
        .unwrap_or(true);

    // `free_model_daily_requests` carries the provider's own used/limit for the
    // current UTC day. Absent on older accounts, so both stay optional.
    let daily = data.get("free_model_daily_requests");
    let read_u32 = |field: &str| {
        daily
            .and_then(|value| value.get(field))
            .and_then(|value| value.as_u64())
            .and_then(|value| u32::try_from(value).ok())
    };

    Ok(OpenRouterKeyRule {
        is_free_tier,
        daily_used: read_u32("used"),
        daily_limit: read_u32("limit"),
    })
}
