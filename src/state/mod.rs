/// State persistence: saves and loads gateway state to/from `state.json`.
///
/// No database — just a JSON file.
use std::fs;
use std::collections::HashMap;
use std::path::Path;
use std::io::Write;
static SAVE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

use serde::{Deserialize, Serialize};

use crate::error::{GatewayError, GatewayResult};
use crate::models::KeyState;

/// Hold an OS-owned exclusive lock for the lifetime of the gateway process.
/// The sidecar is intentionally never removed: unlinking a locked file can
/// allow another process to lock a different inode at the same path.
pub struct StateProcessLock {
    _file: fs::File,
}

impl StateProcessLock {
    pub fn acquire(db_path: impl AsRef<Path>) -> GatewayResult<Self> {
        let db_path = db_path.as_ref();
        let parent = db_path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or_else(|| Path::new("."));
        let parent = parent.canonicalize().map_err(|e| GatewayError::StateError(format!("State directory unavailable: {e}")))?;
        let name = db_path.file_name().ok_or_else(|| GatewayError::StateError("Missing database filename".into()))?;
        // Resolve an existing database symlink so ordinary aliases share the lock.
        let resolved = if db_path.exists() { db_path.canonicalize().map_err(|e| GatewayError::StateError(format!("State database path unavailable: {e}")))? } else { parent.join(name) };
        let mut lock_name = resolved.into_os_string();
        lock_name.push("-instance.lock");
        let file = fs::OpenOptions::new().read(true).write(true).create(true).truncate(false)
            .open(lock_name).map_err(|e| GatewayError::StateError(format!("Cannot open gateway instance lock: {e}")))?;
        file.try_lock().map_err(|e| GatewayError::StateError(format!("State database already in use or instance lock unavailable: {e}")))?;
        Ok(Self { _file: file })
    }
}

/// Persistable state for all keys across providers.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct PersistedState {
    pub version: u32,
    pub providers: std::collections::HashMap<String, ProviderKeyState>,
    /// Per-provider set of disabled model IDs — kept in memory, deliberately **not persisted**.
    ///
    /// This was the pre-allowlist availability control. It no longer controls anything: the
    /// release list (`model-allowlist.yaml`) decides what is served, and nothing reads this
    /// set on a routing path. Persisting it wrote ~800 stale entries into `state.json` on
    /// every run, which read like a switched-off catalogue and sent the operator looking for
    /// a control that no longer exists. It stays in memory as a record of this process's
    /// session only, so a restart starts from a clean slate instead of an inherited one.
    #[serde(skip)]
    pub disabled_models: std::collections::HashMap<String, Vec<String>>,
    /// Route-learning evidence and timestamps, persisted for restart recovery.
    #[serde(default)]
    pub route_learning:
        std::collections::HashMap<String, crate::route_learning::RouteLearningEvidence>,
    /// 统一启用闸：操作者在 UI 启用的模型 id。唯一的模型服务闸——
    /// /v1/models 公布、chat 准入、回退链过滤全读它；空集 = 未裁决，放行所有
    /// （与旧放行清单缺失时的 fail-open 语义一致）。持久化以跨重启保留。
    #[serde(default)]
    pub enabled_models: Vec<String>,
    /// ⑰ 渠道级放行名单（用户裁定 2026-11-02，**唯一事实源**）：
    /// 渠道 → 该渠道放行的模型列表。准入/公布/路由判定=渠道 enabled ∧ 名单含模型。
    /// **没有全局 fail-open**：名单缺失/空=该渠道不对外提供模型（渠道开着也一样）。
    /// 白名单语义：没放行的模型根本不落盘。
    #[serde(default)]
    pub provider_gates: std::collections::HashMap<String, Vec<String>>,
    /// ㉑ 控制台禁用的 key 指纹（provider → fingerprints）；空=全部启用
    #[serde(default)]
    pub disabled_keys: std::collections::HashMap<String, Vec<String>>,
    /// ④ 命名回退链（auto:<name>）：链名 → 成员模型顺序表（主模型在首位）。
    /// 成员受统一启用闸逐一过滤，未放行成员不可经链绕过（铁律）。配置态，
    /// UI 经 /admin/routing/chains 修改后立即落盘。
    #[serde(default)]
    pub fallback_chains: HashMap<String, Vec<String>>,
    /// 兜底模型链（配置态规则；UI 可视化编辑，落地 state.json，热生效）。
    /// 触发模型 → 备选顺序表，每个候选为 provider+model 形态（与 config.yaml
    /// model_fallbacks 同构；初始值来自 config.yaml，本表持久化后优先）。
    /// 链上成员全部经放行闸过滤——兜底不会绕过白名单转到收费模型。
    #[serde(default)]
    pub model_fallbacks: HashMap<String, Vec<crate::config::ModelAlias>>,
    /// UI 策略覆盖（⑬：策略变体+评分参数；config.yaml 只是无覆盖时的缺省）
    #[serde(default)]
    pub routing: Option<crate::scoring::RoutingOverride>,
    /// Circuit breaker states (open/half-open or failing entries), persisted
    /// so a restart does not re-probe known-bad provider/key/model combos.
    #[serde(default)]
    pub circuit_breakers: Vec<crate::circuit_breaker::CircuitBreakerSnapshot>,
    pub updated_at: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct ProviderKeyState {
    pub keys: Vec<KeyState>,
}

impl PersistedState {
    /// Create a new empty persisted state.
    pub fn new() -> Self {
        Self {
            version: 1,
            providers: std::collections::HashMap::new(),
            disabled_models: std::collections::HashMap::new(),
            route_learning: std::collections::HashMap::new(),
            enabled_models: Vec::new(),
            provider_gates: std::collections::HashMap::new(),
            disabled_keys: std::collections::HashMap::new(),
            fallback_chains: HashMap::new(),
            model_fallbacks: HashMap::new(),
            routing: None,
            circuit_breakers: Vec::new(),
            updated_at: chrono::Utc::now().timestamp(),
        }
    }

    /// Save state to a JSON file.
    pub fn save(&self, path: &str) -> GatewayResult<()> {
        let _guard = SAVE_LOCK.lock().map_err(|_| GatewayError::StateError("state save lock poisoned".into()))?;
        let json = serde_json::to_vec_pretty(self)
            .map_err(|e| GatewayError::StateError(format!("Serialize error: {e}")))?;
        if let Ok(previous) = fs::read(path) {
            if serde_json::from_slice::<Self>(&previous).is_ok() {
                // Preserve the previous valid state using the same atomic-write path.
                atomic_write(&format!("{path}.bak"), &previous)?;
            }
        }
        atomic_write(path, &json)?;
        tracing::debug!(path = %path, "State saved");
        Ok(())
    }

    /// Recover a valid backup if the primary is missing or corrupt. Fail closed
    /// if both existing files are invalid, rather than resetting quota state.
    pub fn load(path: &str) -> GatewayResult<Self> {
        let backup = format!("{path}.bak");
        match read_state(path) {
            Ok(state) => Ok(state),
            Err(primary) => match read_state(&backup) {
                Ok(state) => {
                    tracing::warn!(path = %path, error = %primary, "Recovering valid state backup");
                    Ok(state)
                }
                Err(backup_error) => {
                    if !Path::new(path).exists() && !Path::new(&backup).exists()
                        && fs::metadata(path).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
                        && fs::metadata(&backup).is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound) {
                        Ok(Self::new())
                    } else {
                        Err(GatewayError::StateError(format!("Primary and backup unavailable: {primary}; {backup_error}")))
                    }
                }
            }
        }
    }

}

fn read_state(path: &str) -> GatewayResult<PersistedState> {
    let data = fs::read(path).map_err(|e| GatewayError::StateError(format!("Read {path}: {e}")))?;
    serde_json::from_slice(&data).map_err(|e| GatewayError::StateError(format!("Parse {path}: {e}")))
}

fn atomic_write(path: &str, bytes: &[u8]) -> GatewayResult<()> {
    let temporary = format!("{path}.{}.tmp", uuid::Uuid::new_v4());
    let result = (|| -> std::io::Result<()> {
        let mut file = fs::OpenOptions::new().write(true).create_new(true).open(&temporary)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, path)?;
        Ok(())
    })();
    if let Err(error) = result {
        let _ = fs::remove_file(&temporary);
        return Err(GatewayError::StateError(format!("Atomic state write failed: {error}")));
    }
    Ok(())
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    #[test]
    fn restores_backup_and_preserves_it_on_next_save() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let path = path.to_str().unwrap();
        let mut state = PersistedState::new();
        state.enabled_models.push("first".into());
        state.save(path).unwrap();
        state.enabled_models.push("second".into());
        state.save(path).unwrap();
        fs::write(path, b"broken").unwrap();
        let recovered = PersistedState::load(path).unwrap();
        assert_eq!(recovered.enabled_models, vec!["first"]);
        recovered.save(path).unwrap();
        assert!(read_state(&format!("{path}.bak")).is_ok());
    }
    #[test]
    fn corrupt_primary_and_backup_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.json");
        let path = path.to_str().unwrap();
        fs::write(path, b"broken").unwrap();
        fs::write(format!("{path}.bak"), b"broken").unwrap();
        assert!(PersistedState::load(path).is_err());
    }
}
