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
pub struct LiveConfig(std::sync::Arc<parking_lot::RwLock<std::sync::Arc<Config>>>);

impl LiveConfig {
    pub fn new(config: std::sync::Arc<Config>) -> Self {
        Self(std::sync::Arc::new(parking_lot::RwLock::new(config)))
    }

    /// The current config. Cheap: one `Arc` clone.
    pub fn load(&self) -> std::sync::Arc<Config> {
        self.0.read().clone()
    }

    /// Replace the current config. In-flight requests keep the old `Arc`.
    pub fn store(&self, config: std::sync::Arc<Config>) {
        *self.0.write() = config;
    }
}
