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
/// Debounce window: require the mtime to be stable across two polls before
/// reloading (editors often write in multiple steps).
const DEBOUNCE_POLLS: u32 = 2;

pub struct HotReloader {
    config_path: String,
    reload_lock: tokio::sync::Mutex<()>,
    /// The live config every request reads. Swapped on each successful reload.
    config: LiveConfig,
    providers: Arc<DashMap<String, BoxedProvider>>,
    keyhub: Arc<KeyHub>,
    health: Arc<HealthRegistry>,
    /// Current provider configs applied at startup; updated on each reload.
    applied: parking_lot::Mutex<HashMap<String, ProviderConfig>>,
    /// Last observed mtime of config.yaml.
    last_mtime: parking_lot::Mutex<Option<std::time::SystemTime>>,
    /// 连接文件（keys.yaml）的绝对路径，随 config.keys_file 解析；None = 不合并。
    keys_path: parking_lot::Mutex<Option<String>>,
    /// Last observed mtime of the keys file.
    last_keys_mtime: parking_lot::Mutex<Option<std::time::SystemTime>>,
    /// How many consecutive polls the mtime has differed from last_mtime.
    pending_changes: parking_lot::Mutex<u32>,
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
            reload_lock: tokio::sync::Mutex::new(()),
            config,
            providers,
            keyhub,
            health,
            applied: parking_lot::Mutex::new(applied),
            last_mtime: parking_lot::Mutex::new(current_mtime(&config_path)),
            keys_path: parking_lot::Mutex::new(keys_path),
            last_keys_mtime: parking_lot::Mutex::new(last_keys_mtime),
            pending_changes: parking_lot::Mutex::new(0),
            reload_count: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        }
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

    /// Single poll step: detect mtime change, debounce, then reload.
    pub async fn poll_once(&self) {
        let _lock = self.reload_lock.lock().await;
        let mtime = current_mtime(&self.config_path);
        let keys_mtime = self
            .keys_path
            .lock()
            .as_deref()
            .and_then(current_mtime);
        let changed = mtime != *self.last_mtime.lock()
            || keys_mtime != *self.last_keys_mtime.lock();
        if !changed {
            *self.pending_changes.lock() = 0;
            return;
        }

        let pending = {
            let mut pending = self.pending_changes.lock();
            *pending = (*pending).saturating_add(1);
            *pending
        };
        if pending < DEBOUNCE_POLLS {
            // Wait for the file to settle before parsing.
            return;
        }

        // Stable change observed: reload.
        *self.last_mtime.lock() = mtime;
        *self.last_keys_mtime.lock() = keys_mtime;
        *self.pending_changes.lock() = 0;

        match Config::load(&self.config_path) {
            Ok(new_config) => {
                // Re-apply provider/key definitions; keep existing state where
                // possible so cooldowns and rate-limit windows survive.
                if let Err(error) = self.apply_config_inner(&new_config) {
                    tracing::warn!(%error, "Hot reload rejected; keeping previous config");
                }
            }
            Err(error) => {
                tracing::warn!(
                    path = %self.config_path,
                    error = %error,
                    "Hot reload: config.yaml changed but failed to parse; keeping previous config"
                );
            }
        }
    }

    /// Force a validated reload, bypassing debounce. Return the actual outcome.
    pub async fn reload_now(&self) -> Result<(), String> {
        let _lock = self.reload_lock.lock().await;
        let config = Config::load(&self.config_path).map_err(|e| e.to_string())?;
        self.apply_config_inner(&config)?;
        *self.last_mtime.lock() = current_mtime(&self.config_path);
        *self.last_keys_mtime.lock() = self.keys_path.lock().as_deref().and_then(current_mtime);
        *self.pending_changes.lock() = 0;
        Ok(())
    }

    pub async fn apply_config(&self, new_config: &Config) -> Result<(), String> {
        let _lock = self.reload_lock.lock().await;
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
        for (name, pc) in &new_config.providers {
            if let Some(previous) = old.providers.get(name) {
                for key in &pc.keys {
                    if previous.keys.iter().any(|k| k.value() == key.value() && k.daily_reset_utc_offset_secs() != key.daily_reset_utc_offset_secs()) {
                        return Err("daily reset offset changes require a restart and quota reconciliation".into());
                    }
                }
            }
        }
        let changes = self.diff(new_config);
        // Construct all new adapters before touching live state. This is a
        // preflight, not an atomic snapshot across in-flight requests.
        let mut prepared = HashMap::new();
        for change in &changes {
            if let ReloadChange::Added(name) | ReloadChange::ProviderChanged(name) = change {
                let pc = &new_config.providers[name];
                let adapter = create_provider(name, pc).map_err(|_| format!("cannot build provider '{name}'"))?;
                prepared.insert(name.clone(), adapter);
            }
        }
        for change in &changes {
            match change {
                ReloadChange::Added(name) => {
                    let pc = &new_config.providers[name];
                    self.keyhub.register_provider(name, pc.keys.clone());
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
        *self.applied.lock() = new_config.providers.clone();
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
