//! Harbor Radar: read-only resource discovery foundation.
//! Public catalog metadata is never a source of trusted routing configuration.
//! No network requests, credential access beyond counts, or automatic enablement.
use axum::{Json, extract::State, http::StatusCode};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use crate::{AppState, config::ProviderConfig};

#[derive(Debug, Deserialize, Serialize)]
struct Catalog {
    schema_version: u32,
    source: String,
    resources: Vec<Resource>,
}

#[derive(Debug, Deserialize, Serialize)]
struct Resource {
    id: String,
    name: String,
    hosts: Vec<String>,
    official_portal: String,
    official_docs: String,
    adapter_hint: String,
    policy_status: String,
    quota: Option<serde_json::Value>,
}

#[derive(Debug, Serialize)]
struct ConfiguredChannel {
    name: String,
    enabled: bool,
    configured_key_count: usize,
}

#[derive(Debug, Serialize)]
struct ResourceView {
    #[serde(flatten)]
    resource: Resource,
    connection_status: &'static str,
    configured_channels: Vec<ConfiguredChannel>,
}

fn host_matches(base_url: &str, domains: &[String]) -> bool {
    let Ok(url) = url::Url::parse(base_url) else { return false; };
    if !matches!(url.scheme(), "http" | "https") { return false; }
    let Some(host) = url.host_str() else { return false; };
    let host = host.trim_end_matches('.').to_ascii_lowercase();
    domains.iter().any(|domain| {
        let domain = domain.to_ascii_lowercase();
        host == domain || host.strip_suffix(&domain).is_some_and(|prefix| prefix.ends_with('.'))
    })
}

fn resource_view(resource: Resource, providers: &HashMap<String, ProviderConfig>) -> ResourceView {
    let mut configured_channels: Vec<_> = providers.iter()
        .filter(|(_, config)| host_matches(&config.base_url, &resource.hosts))
        .map(|(name, config)| ConfiguredChannel {
            name: name.clone(),
            enabled: config.enabled,
            configured_key_count: config.keys.iter().filter(|key| !key.value().trim().is_empty()).count(),
        })
        .collect();
    configured_channels.sort_by(|a, b| a.name.cmp(&b.name));
    let connection_status = if configured_channels.iter().any(|c| c.configured_key_count > 0) {
        "configured_with_key"
    } else if !configured_channels.is_empty() {
        "configured_without_key"
    } else {
        "not_detected"
    };
    ResourceView { resource, connection_status, configured_channels }
}

/// GET /admin/radar/resources — informational catalog plus local config comparison.
/// A configured key is not evidence of a working connection or free entitlement.
pub async fn resources(State(state): State<AppState>) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let catalog: Catalog = serde_json::from_str(include_str!("../../resources/radar/catalog.json"))
        .map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, Json(serde_json::json!({"error":"invalid bundled radar catalog"}))))?;
    let cfg = state.config.load();
    let resources: Vec<_> = catalog.resources.into_iter().map(|r| resource_view(r, &cfg.providers)).collect();
    Ok(Json(serde_json::json!({
        "schema_version": catalog.schema_version,
        "source": catalog.source,
        "live_sync": false,
        "resources": resources
    })))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn bundled_catalog_is_unique_and_unverified() {
        let c: Catalog = serde_json::from_str(include_str!("../../resources/radar/catalog.json")).unwrap();
        let mut ids = std::collections::HashSet::new();
        assert_eq!(c.schema_version, 1);
        for r in c.resources {
            assert!(ids.insert(r.id));
            assert!(!r.hosts.is_empty());
            assert_eq!(r.policy_status, "unverified");
            assert!(r.quota.is_none());
            assert!(r.official_portal.starts_with("https://"));
            assert!(r.official_docs.starts_with("https://"));
        }
    }

    #[test]
    fn matches_host_not_path_or_similar_domain() {
        let domains = vec!["openrouter.ai".to_string()];
        assert!(host_matches("https://openrouter.ai/api/v1", &domains));
        assert!(host_matches("https://api.openrouter.ai/v1", &domains));
        assert!(!host_matches("https://notopenrouter.ai/v1", &domains));
        assert!(!host_matches("https://openrouter.ai.example.org/v1", &domains));
        assert!(!host_matches("https://example.org/openrouter.ai", &domains));
        assert!(!host_matches("https://openrouter.ai@example.org/", &domains));
    }

    #[test]
    fn absent_channel_does_not_imply_account_absence() {
        let c: Catalog = serde_json::from_str(include_str!("../../resources/radar/catalog.json")).unwrap();
        let r = resource_view(c.resources.into_iter().next().unwrap(), &HashMap::new());
        assert_eq!(r.connection_status, "not_detected");
        assert!(r.configured_channels.is_empty());
    }
}
