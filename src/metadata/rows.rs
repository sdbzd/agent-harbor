//! 行类型与汇总结构（原分节「Row types」；2026-11-23 拆分）

// ─── Row types ─────────────────────────────────────────────────────

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ModelMetaRow {
    pub id: i64,
    pub provider: String,
    pub model_id: String,
    pub display_name: Option<String>,
    pub context_window: Option<i64>,
    pub max_completion_tokens: Option<i64>,
    pub supports_vision: Option<bool>,
    pub supports_tools: Option<bool>,
    pub supports_reasoning: Option<bool>,
    pub pricing_prompt: Option<f64>,
    pub pricing_completion: Option<f64>,
    pub architecture_modality: Option<String>,
    pub rpm_limit: Option<i64>,
    pub rpd_limit: Option<i64>,
    pub tpm_limit: Option<i64>,
    pub tpd_limit: Option<i64>,
    pub first_seen_at: i64,
    pub last_updated_at: i64,
    pub update_count: i64,
    pub source: String,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct UsageSummaryRow {
    pub provider: String,
    pub model_id: String,
    pub total_requests: i64,
    pub total_prompt_tokens: i64,
    pub total_completion_tokens: i64,
    pub reported_prompt_tokens: i64,
    pub reported_completion_tokens: i64,
    pub estimated_prompt_tokens: i64,
    pub estimated_completion_tokens: i64,
    pub total_success: i64,
    pub total_errors: i64,
    pub token_reported_requests: i64,
    pub last_used_at: Option<i64>,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct UsageDailyRow {
    pub date: String,
    pub total_requests: i64,
    pub total_prompt_tokens: i64,
    pub total_completion_tokens: i64,
    pub reported_prompt_tokens: i64,
    pub reported_completion_tokens: i64,
    pub estimated_prompt_tokens: i64,
    pub estimated_completion_tokens: i64,
    pub total_success: i64,
    pub total_errors: i64,
    pub token_reported_requests: i64,
    pub token_reporting_coverage: Option<f64>,
}

/// A persisted usage row for the actual provider/model on a gateway-local date.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct UsageModelDailyRow {
    pub provider: String,
    pub model_id: String,
    #[serde(flatten)]
    pub usage: UsageDailyRow,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct UsageHourlyRow {
    pub hour: String,
    pub total_requests: i64,
    pub total_prompt_tokens: i64,
    pub total_completion_tokens: i64,
    pub reported_prompt_tokens: i64,
    pub reported_completion_tokens: i64,
    pub estimated_prompt_tokens: i64,
    pub estimated_completion_tokens: i64,
    pub total_success: i64,
    pub total_errors: i64,
    pub token_reported_requests: i64,
    pub token_reporting_coverage: Option<f64>,
}

#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
pub struct UsageLifetimeRow {
    pub total_requests: i64,
    pub total_prompt_tokens: i64,
    pub total_completion_tokens: i64,
    pub reported_prompt_tokens: i64,
    pub reported_completion_tokens: i64,
    pub estimated_prompt_tokens: i64,
    pub estimated_completion_tokens: i64,
    pub total_success: i64,
    pub total_errors: i64,
    pub token_reported_requests: i64,
    pub token_reporting_coverage: Option<f64>,
    pub first_used_at: Option<i64>,
    pub last_used_at: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct TaskStatsRow {
    pub provider: String,
    pub model_id: String,
    pub agent: Option<String>,
    pub task_kind: String,
    pub request_count: i64,
    pub success_count: i64,
    pub error_count: i64,
    pub total_latency_ms: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub last_used_at: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ModelPerformanceRow {
    pub provider: String,
    pub model_id: String,
    pub request_count: i64,
    pub success_count: i64,
    pub total_latency_ms: i64,
    pub completion_tokens: i64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CapabilityObservationRow {
    pub provider: String,
    pub model_id: String,
    pub capability: String,
    pub outcome: String,
    pub count: i64,
    pub last_observed_at: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RequestAttemptRow {
    pub id: i64,
    pub request_id: String,
    pub attempt_index: i64,
    pub provider: String,
    pub model_id: String,
    pub key_id: String,
    pub success: bool,
    pub error_category: Option<String>,
    pub http_status: Option<i64>,
    pub error_message: Option<String>,
    pub cooldown_seconds: Option<i64>,
    pub fallback: bool,
    pub created_at: i64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct DeploymentStateRow {
    pub provider: String,
    pub model_id: String,
    pub key_id: String,
    pub success_count: i64,
    pub error_count: i64,
    pub consecutive_failures: i64,
    pub last_success_at: Option<i64>,
    pub last_error_at: Option<i64>,
    pub last_error_category: Option<String>,
    pub last_http_status: Option<i64>,
    pub cooldown_until: Option<i64>,
    pub updated_at: i64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct SyncStatusRow {
    pub source_name: String,
    pub last_sync_at: i64,
    pub items_found: i64,
    pub items_updated: i64,
    pub error_message: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ErrorDistRow {
    pub category: String,
    pub total: i64,
    pub last_error_at: Option<i64>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ErrorSummaryRow {
    pub provider: String,
    pub model_id: String,
    pub category: String,
    pub total: i64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MetaStats {
    pub total_models: i64,
    pub with_context_window: i64,
    pub with_vision: i64,
    pub with_pricing: i64,
    pub synced_sources: i64,
    pub usage_records: i64,
    pub learned_rate_limits: i64,
}
