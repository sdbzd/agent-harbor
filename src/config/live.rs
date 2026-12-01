//! 热替换 LiveConfig（2026-11-23 拆分）
use super::*;

// ─── Hot-swappable config ───────────────────────────────────────────

/// A shared handle to the *current* config.
///
/// `AppState` and `Router` are cloned per request, so a bare `Arc<Config>`
/// freezes the snapshot taken at startup: every request keeps reading stale
/// values after config.yaml changes, even though hot reload has already
/// rebuilt the providers and keys.
///
/// `load()` returns an owned `Arc<Config>`, so a reader never holds a lock
/// across an `.await`, and a swap never invalidates a reference an in-flight
/// request already holds.
#[derive(Clone)]
pub struct LiveConfig {
    config: std::sync::Arc<parking_lot::RwLock<std::sync::Arc<Config>>>,
    runtime: std::sync::Arc<tokio::sync::RwLock<()>>,
}

const RUNTIME_WRITE_WAIT: std::time::Duration = std::time::Duration::from_secs(5);

impl LiveConfig {
    pub fn new(config: std::sync::Arc<Config>) -> Self {
        Self {
            config: std::sync::Arc::new(parking_lot::RwLock::new(config)),
            runtime: std::sync::Arc::new(tokio::sync::RwLock::new(())),
        }
    }

    /// The current config. Cheap: one `Arc` clone.
    pub fn load(&self) -> std::sync::Arc<Config> {
        self.config.read().clone()
    }

    /// Hold while reading or using runtime provider adapters and key pools.
    pub async fn runtime_read(&self) -> tokio::sync::OwnedRwLockReadGuard<()> {
        self.runtime.clone().read_owned().await
    }

    /// A queued writer excludes new readers until active work drains or the wait expires.
    pub async fn runtime_write(&self) -> Result<tokio::sync::OwnedRwLockWriteGuard<()>, &'static str> {
        tokio::time::timeout(RUNTIME_WRITE_WAIT, self.runtime.clone().write_owned())
            .await.map_err(|_| "Runtime update deferred while requests or probes are active")
    }

    /// Replace the current config. In-flight requests keep the old `Arc`.
    pub fn store(&self, config: std::sync::Arc<Config>) {
        *self.config.write() = config;
    }
}
