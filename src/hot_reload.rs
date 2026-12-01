/// Hot reload: watches config.yaml for changes and applies provider/key updates
/// without restarting the gateway.
///
/// Scope:
/// - Detects config.yaml mtime changes (poll-based, works on Windows).
/// - Swaps the live config, so routing strategy, model aliases, auth, adaptive
///   routing and watcher thresholds take effect on the next request.
/// - Diffs the provider map: adds new providers, removes deleted providers,
///   replaces providers whose connection settings changed, and re-registers
///   providers whose keys changed.
/// - Does NOT re-bind the listener: `server.host` / `server.port` only take
///   effect after a restart, because the socket is already bound.
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use dashmap::DashMap;

use crate::config::{Config, LiveConfig, ProviderConfig};
use crate::health::HealthRegistry;
use crate::keyhub::KeyHub;
use crate::providers::{BoxedProvider, create_provider};

/// How often to poll config.yaml for changes.
const POLL_INTERVAL: Duration = Duration::from_secs(10);

type FileStamp = (Option<std::time::SystemTime>, Option<std::time::SystemTime>);

pub struct HotReloader {
    config_path: String,
    /// The live config every request reads. Swapped on each successful reload.
    config: LiveConfig,
    providers: Arc<DashMap<String, BoxedProvider>>,
    keyhub: Arc<KeyHub>,
    health: Arc<HealthRegistry>,
    provider_rules: Option<Arc<crate::provider_rules::ProviderRuleStore>>,
    /// Current provider configs applied at startup; updated on each reload.
    applied: parking_lot::Mutex<HashMap<String, ProviderConfig>>,
    /// Last observed mtime of config.yaml.
    last_mtime: parking_lot::Mutex<Option<std::time::SystemTime>>,
    /// 连接文件（keys.yaml）的绝对路径，随 config.keys_file 解析；None = 不合并。
    keys_path: parking_lot::Mutex<Option<String>>,
    /// Last observed mtime of the keys file.
    last_keys_mtime: parking_lot::Mutex<Option<std::time::SystemTime>>,
    /// A changed config and keys file stamp must recur on the next poll.
    pending_change: parking_lot::Mutex<Option<FileStamp>>,
    /// Counts of applied reloads (exposed via admin API).
    pub reload_count: Arc<std::sync::atomic::AtomicU64>,
}

impl HotReloader {
    pub fn new(
        config_path: impl Into<String>,
        config: LiveConfig,
        providers: Arc<DashMap<String, BoxedProvider>>,
        keyhub: Arc<KeyHub>,
        health: Arc<HealthRegistry>,
    ) -> Self {
        let config_path: String = config_path.into();
        let applied = config.load().providers.clone();
        let keys_path = resolve_keys_path(&config_path, &config.load().keys_file);
        let last_keys_mtime = keys_path.as_deref().and_then(current_mtime);
        Self {
            config_path: config_path.clone(),
            config,
            providers,
            keyhub,
            health,
            provider_rules: None,
            applied: parking_lot::Mutex::new(applied),
            last_mtime: parking_lot::Mutex::new(current_mtime(&config_path)),
            keys_path: parking_lot::Mutex::new(keys_path),
            last_keys_mtime: parking_lot::Mutex::new(last_keys_mtime),
            pending_change: parking_lot::Mutex::new(None),
            reload_count: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
    }

    pub fn with_provider_rules(mut self, rules: Arc<crate::provider_rules::ProviderRuleStore>) -> Self {
        self.provider_rules = Some(rules);
        self
    }

    /// Spawn the background polling loop.
    pub fn spawn(self: Arc<Self>) {
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(POLL_INTERVAL).await;
                self.poll_once().await;
            }
        });
    }

    fn file_stamp(&self) -> FileStamp {
        (current_mtime(&self.config_path), self.keys_path.lock().as_deref().and_then(current_mtime))
    }

    fn applied_stamp(&self) -> FileStamp {
        (*self.last_mtime.lock(), *self.last_keys_mtime.lock())
    }

    /// Wait for consecutive observations of the same changed file stamps.
    pub async fn poll_once(&self) {
        let stamp = self.file_stamp();
        {
            let mut pending = self.pending_change.lock();
            if stamp == self.applied_stamp() {
                *pending = None;
                return;
            }
            if *pending != Some(stamp) {
                *pending = Some(stamp);
                return;
            }
        }
        let _runtime = match self.config.runtime_write().await {
            Ok(guard) => guard,
            Err(error) => {
                tracing::info!(%error, "Hot reload pending");
                return;
            }
        };
        if stamp != self.file_stamp() || stamp == self.applied_stamp() {
            return;
        }
        if let Err(error) = self.reload_now_locked() {
            tracing::warn!(%error, "Hot reload rejected; keeping previous runtime");
        }
    }

    pub async fn reload_now(&self) -> Result<(), String> {
        let _runtime = self.config.runtime_write().await?;
        self.reload_now_locked()
    }

    /// HTTP management already holds the runtime write lease through authentication.
    pub(crate) fn reload_now_locked(&self) -> Result<(), String> {
        let before = self.file_stamp();
        let config = Config::load(&self.config_path).map_err(|e| e.to_string())?;
        if before != self.file_stamp() {
            return Err("Configuration files changed while being read; retry reload".into());
        }
        self.apply_config_inner(&config)?;
        *self.last_mtime.lock() = before.0;
        *self.last_keys_mtime.lock() = self.keys_path.lock().as_deref().and_then(current_mtime);
        *self.pending_change.lock() = None;
        Ok(())
    }

    pub async fn apply_config(&self, new_config: &Config) -> Result<(), String> {
        let _runtime = self.config.runtime_write().await?;
        self.apply_config_inner(new_config)
    }

    fn apply_config_inner(&self, new_config: &Config) -> Result<(), String> {
        let old = self.config.load();
        if old.server.host != new_config.server.host || old.server.port != new_config.server.port
            || old.server.max_concurrent_requests != new_config.server.max_concurrent_requests
            || old.server.max_request_body_bytes != new_config.server.max_request_body_bytes
            || old.state.state_file != new_config.state.state_file
            || old.state.models_cache_file != new_config.state.models_cache_file
            || old.state.save_interval_seconds != new_config.state.save_interval_seconds
            || old.cors.allowed_origins != new_config.cors.allowed_origins
            || old.cors.allowed_methods != new_config.cors.allowed_methods
            || old.cors.allowed_headers != new_config.cors.allowed_headers {
            return Err("listener, middleware or state settings require a restart".into());
        }
        if (old.auth.management().is_some() && new_config.auth.management().is_none())
            || (old.auth.inference().is_some() && new_config.auth.inference().is_none())
            || (!crate::config::is_loopback_host(&old.server.host) && new_config.auth.management().is_none()) {
            return Err("removing active authentication requires a restart".into());
        }
        if old.routing.circuit_breaker != new_config.routing.circuit_breaker {
            return Err("circuit breaker settings require a restart".into());
        }
        for (name, pc) in &new_config.providers {
            if let Some(previous) = old.providers.get(name) {
                for key in &pc.keys {
                    if previous.keys.iter().any(|k| k.value() == key.value() && k.daily_reset_utc_offset_secs() != key.daily_reset_utc_offset_secs()) {
                        return Err("daily reset offset changes require a restart and quota reconciliation".into());
                    }
                }
            }
        }
        let file_config = new_config;
        let mut effective = file_config.clone();
        // Console-disabled keys may be persisted in state.json rather than
        // config.yaml. Preserve those switches when reconciling key lists.
        // A change to a YAML-owned switch remains controlled by the YAML.
        {
            let applied = self.applied.lock();
            for (name, keys) in self.keyhub.snapshot() {
                let Some(next) = effective.providers.get_mut(&name) else { continue; };
                for key in keys {
                    let was_disabled_by_file = applied.get(&name).is_some_and(|provider| {
                        provider.keys.iter().any(|entry| entry.disabled()
                            && crate::keyhub::key_fingerprint(entry.value()) == key.key_id)
                    });
                    if key.availability_reason.as_deref() == Some("operator_disabled")
                        && !was_disabled_by_file && !next.disabled_keys.contains(&key.key_id)
                    {
                        next.disabled_keys.push(key.key_id);
                    }
                }
            }
        }
        effective.apply_disabled_keys();
        let new_config = &effective;
        let changes = self.diff(file_config);
        // Prepare every adapter before any mutation. The caller holds the runtime
        // write lease until config, channel adapters and keys have all been published.
        let mut prepared = HashMap::new();
        for change in &changes {
            if let ReloadChange::Added(name) | ReloadChange::ProviderChanged(name) = change {
                let pc = &new_config.providers[name];
                let adapter = create_provider(name, pc).map_err(|_| format!("cannot build provider '{name}'"))?;
                prepared.insert(name.clone(), adapter);
            }
        }
        self.keyhub.update_routing(&new_config.routing);
        for change in &changes {
            match change {
                ReloadChange::Added(name) => {
                    let pc = &new_config.providers[name];
                    self.keyhub.register_provider(name, pc.keys.clone());
                    if let Some(rules) = &self.provider_rules {
                        self.keyhub.set_provider_rules(name, rules.clone(), pc.base_url.clone());
                    }
                    self.health.register(name, pc);
                    self.providers.insert(name.clone(), prepared.remove(name).expect("preflight adapter"));
                }
                ReloadChange::Removed(name) => {
                    self.providers.remove(name);
                    self.keyhub.remove_provider(name);
                    self.health.remove(name);
                }
                ReloadChange::ProviderChanged(name) => {
                    let pc = &new_config.providers[name];
                    self.keyhub.update_provider_keys(name, pc.keys.clone());
                    if let Some(rules) = &self.provider_rules {
                        self.keyhub.set_provider_rules(name, rules.clone(), pc.base_url.clone());
                    }
                    self.health.register(name, pc);
                    self.providers.insert(name.clone(), prepared.remove(name).expect("preflight adapter"));
                }
                ReloadChange::KeysChanged(name) => {
                    self.keyhub.update_provider_keys(name, new_config.providers[name].keys.clone());
                }
            }
        }
        let new_keys_path = resolve_keys_path(&self.config_path, &new_config.keys_file);
        if new_keys_path != *self.keys_path.lock() {
            *self.keys_path.lock() = new_keys_path.clone();
            *self.last_keys_mtime.lock() = new_keys_path.as_deref().and_then(current_mtime);
        }
        *self.applied.lock() = file_config.providers.clone();
        self.config.store(Arc::new(new_config.clone()));
        self.reload_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }

    /// Compute the diff between applied and new provider configs.
    fn diff(&self, new_config: &Config) -> Vec<ReloadChange> {
        let applied = self.applied.lock();
        let mut changes = Vec::new();

        // Detect adds and key changes.
        for (name, new_pc) in &new_config.providers {
            match applied.get(name) {
                None => {
                    if new_pc.enabled {
                        changes.push(ReloadChange::Added(name.clone()));
                    }
                }
                Some(old_pc) => {
                    if new_pc.enabled != old_pc.enabled {
                        if new_pc.enabled {
                            changes.push(ReloadChange::Added(name.clone()));
                        } else {
                            changes.push(ReloadChange::Removed(name.clone()));
                        }
                    } else if new_pc.enabled {
                        if provider_settings_changed(old_pc, new_pc) {
                            changes.push(ReloadChange::ProviderChanged(name.clone()));
                        } else if provider_keys_changed(old_pc, new_pc) {
                            changes.push(ReloadChange::KeysChanged(name.clone()));
                        }
                    }
                }
            }
        }

        // Detect removals.
        for name in applied.keys() {
            if !new_config.providers.contains_key(name) {
                changes.push(ReloadChange::Removed(name.clone()));
            }
        }

        changes
    }
}

enum ReloadChange {
    Added(String),
    Removed(String),
    /// Connection settings changed; the provider instance must be rebuilt.
    ProviderChanged(String),
    /// Only the key list changed; keys can be swapped in place.
    KeysChanged(String),
}

/// Whether a provider's connection settings differ between two configs.
///
/// Only the fields the adapter bakes into itself at construction are compared.
/// `enabled` is handled separately (it maps to add/remove), and `keys` is
/// handled separately because keys can be swapped in place without losing
/// per-key state — a whole instance rebuild would throw that away.
fn provider_settings_changed(old: &ProviderConfig, new: &ProviderConfig) -> bool {
    old.provider_type != new.provider_type
        || old.base_url != new.base_url
        || old.proxy_url != new.proxy_url
        || old.health_check_model != new.health_check_model
        || old.timeout_seconds != new.timeout_seconds
        || old.auth_header != new.auth_header
        || old.priority != new.priority
        || old.strip_reasoning_content != new.strip_reasoning_content
        || old.request_stream_usage != new.request_stream_usage
}

/// Whether a provider's key list differs between two configs.
///
/// Compares the `(value, disabled)` pair, not just the value: flipping
/// `disabled_keys` in config.yaml changes no key value, but it must still
/// reach the keyhub — otherwise the operator's off switch silently does nothing.
fn provider_keys_changed(old: &ProviderConfig, new: &ProviderConfig) -> bool {
    old.keys != new.keys
}

/// 解析连接文件（keys.yaml）的绝对路径：相对 config.yaml 所在目录。
/// 空指针 = 不合并 keys 文件。
fn resolve_keys_path(config_path: &str, keys_file: &str) -> Option<String> {
    let keys_file = keys_file.trim();
    if keys_file.is_empty() {
        return None;
    }
    let path = Path::new(config_path)
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(keys_file);
    Some(path.to_string_lossy().into_owned())
}

fn current_mtime(path: &str) -> Option<std::time::SystemTime> {
    std::fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .or_else(|| Path::new(path).exists().then(std::time::SystemTime::now))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{LiveConfig, RoutingStrategy};

    /// `server: {}` and `providers: {}` are the only mandatory keys: every
    /// `ServerConfig` field carries a serde default, so this parses without
    /// touching the filesystem.
    fn minimal_config() -> Config {
        serde_yaml::from_str("server: {}\nproviders: {}\n").expect("minimal config must parse")
    }

    fn reloader(config: LiveConfig) -> HotReloader {
        let providers = Arc::new(DashMap::<String, BoxedProvider>::new());
        let keyhub = Arc::new(KeyHub::new(config.load().routing.clone()));
        let health = Arc::new(HealthRegistry::new());
        HotReloader::new("does-not-exist.yaml", config, providers, keyhub, health)
    }

    #[tokio::test]
    async fn reload_swaps_the_config_even_when_no_provider_changed() {
        // The provider diff is empty here, so the early return is exercised.
        // Without the swap happening before the diff, routing strategy and
        // model aliases would stay frozen at their startup values.
        let live = LiveConfig::new(Arc::new(minimal_config()));
        let reloader = reloader(live.clone());

        let mut next = minimal_config();
        next.routing.strategy = RoutingStrategy::RoundRobin;
        next.server.request_timeout = 42;

        reloader.apply_config(&next).await.unwrap();

        let loaded = live.load();
        assert_eq!(loaded.routing.strategy, RoutingStrategy::RoundRobin);
        assert_eq!(loaded.server.request_timeout, 42);
    }

    /// One provider named `alpha`, with an explicit base URL and key list.
    ///
    /// `keys` must not be empty: a bare `keys:` parses as `null`, which
    /// `Vec<KeyConfig>` rejects.
    fn provider_config(base_url: &str, keys: &[&str]) -> Config {
        let mut yaml = String::from(
            "server: {}\nproviders:\n  alpha:\n    type: openai_compatible\n    base_url: ",
        );
        yaml.push_str(base_url);
        yaml.push_str("\n    keys:\n");
        for key in keys {
            yaml.push_str("      - ");
            yaml.push_str(key);
            yaml.push('\n');
        }
        serde_yaml::from_str(&yaml).expect("provider config must parse")
    }

    /// Heap address of the adapter behind a `BoxedProvider`.
    ///
    /// `Box<dyn Provider>` is not `Clone`, so there is no way to hold two
    /// handles to the same instance. The address is stable while the map owns
    /// the box, and a replacement is allocated before the old one is dropped,
    /// so the two addresses cannot collide.
    fn provider_addr(provider: &BoxedProvider) -> *const () {
        &**provider as *const dyn crate::providers::traits::Provider as *const ()
    }

    /// A provider's `base_url` is baked into the adapter at construction, so
    /// changing it must replace the instance. Without the rebuild the old
    /// adapter keeps serving the old endpoint: the config says one thing and
    /// the traffic goes to another.
    #[tokio::test]
    async fn provider_endpoint_change_rebuilds_the_instance() {
        let live = LiveConfig::new(Arc::new(minimal_config()));
        let reloader = reloader(live.clone());

        // First apply registers the provider (`Added`).
        reloader
            .apply_config(&provider_config("https://old.example.com", &["k-1"]))
            .await.unwrap();
        let before = reloader.providers.get("alpha").expect("registered by the first apply");
        let before_addr = provider_addr(&before);
        assert_eq!(before.base_url(), "https://old.example.com");
        drop(before);

        reloader
            .apply_config(&provider_config("https://new.example.com", &["k-1"]))
            .await.unwrap();

        let after = reloader.providers.get("alpha").expect("still registered");
        assert_eq!(after.base_url(), "https://new.example.com");
        assert_ne!(
            provider_addr(&after),
            before_addr,
            "the adapter must be rebuilt, not reused: base_url is baked in at construction"
        );
    }

    /// A key-only change must not rebuild the adapter: the adapter is
    /// stateless, and throwing it away would drop nothing but the keys are
    /// swapped in place by `update_provider_keys`.
    #[tokio::test]
    async fn key_only_change_keeps_the_provider_instance() {
        let live = LiveConfig::new(Arc::new(minimal_config()));
        let reloader = reloader(live.clone());

        reloader
            .apply_config(&provider_config("https://old.example.com", &["k-1"]))
            .await.unwrap();
        let before = reloader.providers.get("alpha").expect("registered by the first apply");
        let before_addr = provider_addr(&before);
        drop(before);

        reloader
            .apply_config(&provider_config("https://old.example.com", &["k-1", "k-2"]))
            .await.unwrap();

        let after = reloader.providers.get("alpha").expect("still registered");
        assert_eq!(
            provider_addr(&after),
            before_addr,
            "a key-only change must not rebuild the adapter"
        );
    }
    #[tokio::test]
    async fn invalid_replacement_does_not_publish_other_provider_changes() {
        let live = LiveConfig::new(Arc::new(minimal_config()));
        let reloader = reloader(live.clone());
        let initial = provider_config("https://old.example.com", &["k-1"]);
        reloader.apply_config(&initial).await.unwrap();
        let mut next = provider_config("https://new.example.com", &["k-2"]);
        let mut invalid = next.providers["alpha"].clone();
        invalid.provider_type = crate::config::ProviderType::Anthropic;
        invalid.base_url = "https://openrouter.ai/api/v1".into();
        next.providers.insert("openrouter".into(), invalid);

        assert!(reloader.apply_config(&next).await.is_err());
        assert_eq!(live.load().providers["alpha"].base_url, "https://old.example.com");
        assert_eq!(reloader.providers.get("alpha").unwrap().base_url(), "https://old.example.com");
        assert_eq!(reloader.keyhub.provider_keys("alpha"), vec!["k-1"]);
        assert!(!reloader.providers.contains_key("openrouter"));
    }

    #[tokio::test]
    async fn file_reload_does_not_reenable_a_console_disabled_key() {
        let live = LiveConfig::new(Arc::new(minimal_config()));
        let reloader = reloader(live.clone());
        reloader.apply_config(&provider_config("https://old.example.com", &["k-1"])).await.unwrap();
        let id = crate::keyhub::key_fingerprint("k-1");
        assert!(reloader.keyhub.set_key_disabled("alpha", &id, true).is_some());
        reloader.apply_config(&provider_config("https://new.example.com", &["k-1", "k-2"])).await.unwrap();
        assert_eq!(reloader.keyhub.key_status("alpha", "k-1"), Some(crate::models::KeyStatus::Disabled));
        assert!(live.load().providers["alpha"].disabled_keys.contains(&id));
    }

    #[tokio::test]
    async fn in_flight_requests_keep_the_old_config() {
        let live = LiveConfig::new(Arc::new(minimal_config()));
        let reloader = reloader(live.clone());

        // A request that already loaded the config holds this Arc.
        let before = live.load();

        let mut next = minimal_config();
        next.server.request_timeout = 7;
        reloader.apply_config(&next).await.unwrap();

        assert_eq!(before.server.request_timeout, 120, "the old Arc must not be mutated");
        assert_eq!(live.load().server.request_timeout, 7);
    }
}

#[cfg(test)]
mod release_regressions {
    use super::*;
    #[tokio::test]
    async fn auth_downgrade_and_listener_change_keep_previous_revision() {
        let cfg: Config = serde_yaml::from_str("server: {}\nproviders: {}\nauth: {management_token: old-token}\n").unwrap();
        let live = LiveConfig::new(Arc::new(cfg.clone()));
        let r = HotReloader::new("missing.yaml", live.clone(), Arc::new(DashMap::new()), Arc::new(KeyHub::new(cfg.routing.clone())), Arc::new(HealthRegistry::new()));
        let mut next = cfg.clone();
        next.auth.management_token = None;
        assert!(r.apply_config(&next).await.is_err());
        assert_eq!(live.load().auth.management(), Some("old-token"));
        next = cfg;
        next.server.port = 9999;
        assert!(r.apply_config(&next).await.is_err());
        assert_eq!(live.load().server.port, 9000);
        assert_eq!(r.reload_count.load(std::sync::atomic::Ordering::Relaxed), 0);
    }
}
