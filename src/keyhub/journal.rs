//! Durable per-key quota checkpoint; no raw credentials or request contents.
//! Pending estimates recovered after a crash are conservative holds, not billing.
use crate::error::{GatewayError, GatewayResult};
use crate::models::KeyState;
use parking_lot::Mutex;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::time::Duration;

pub(crate) const QUOTA_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS quota_checkpoints (
    provider TEXT NOT NULL,
    key_id TEXT NOT NULL,
    checkpoint_json TEXT NOT NULL,
    PRIMARY KEY(provider,key_id)
);";

#[derive(Debug, Serialize, Deserialize)]
struct Checkpoint {
    minute: u64,
    day: u64,
    offset: i64,
    rpm: u32,
    rpd: u32,
    minute_prompt: u32,
    minute_completion: u32,
    day_prompt: u32,
    day_completion: u32,
    minute_hold: u32,
    day_hold: u32,
    pending: u64,
}

pub struct QuotaJournal {
    db: Mutex<Connection>,
}

impl QuotaJournal {
    pub fn open(path: impl AsRef<Path>) -> GatewayResult<Self> {
        let db = Connection::open(path)?;
        db.busy_timeout(Duration::from_millis(100))?;
        db.pragma_update(None, "journal_mode", "WAL")?;
        // Quota admission is durable; diagnostic writes may use NORMAL on
        // their separate connection.
        db.pragma_update(None, "synchronous", "FULL")?;
        db.execute_batch(QUOTA_SCHEMA)?;
        Ok(Self { db: Mutex::new(db) })
    }

    fn lock(&self) -> GatewayResult<parking_lot::MutexGuard<'_, Connection>> {
        self.db.try_lock_for(Duration::from_millis(50))
            .ok_or_else(|| GatewayError::StateError("quota checkpoint lock busy".into()))
    }

    pub(super) fn save(&self, provider: &str, k: &KeyState, pending: u64, admitting: bool) -> GatewayResult<()> {
        let cp = Checkpoint {
            minute: k.rpm_window_start, day: k.rpd_window_start, offset: k.daily_reset_offset_secs,
            rpm: k.rpm_count.saturating_add(u32::from(admitting)),
            rpd: k.rpd_count.saturating_add(u32::from(admitting)),
            minute_prompt: k.tpm_prompt_count, minute_completion: k.tpm_completion_count,
            day_prompt: k.tpd_prompt_count, day_completion: k.tpd_completion_count,
            minute_hold: k.recovered_tpm_hold, day_hold: k.recovered_tpd_hold, pending,
        };
        let json = serde_json::to_string(&cp).map_err(|e| GatewayError::StateError(e.to_string()))?;
        self.lock()?.execute(
            "INSERT INTO quota_checkpoints(provider,key_id,checkpoint_json) VALUES(?1,?2,?3)
             ON CONFLICT(provider,key_id) DO UPDATE SET checkpoint_json=excluded.checkpoint_json",
            params![provider, super::key_fingerprint(&k.key), json],
        )?;
        Ok(())
    }

    pub(super) fn restore(&self, provider: &str, k: &mut KeyState, now: u64) -> GatewayResult<()> {
        let key_id = super::key_fingerprint(&k.key);
        let json: Option<String> = self.lock()?.query_row(
            "SELECT checkpoint_json FROM quota_checkpoints WHERE provider=?1 AND key_id=?2",
            params![provider, key_id], |row| row.get(0),
        ).optional()?;
        let Some(json) = json else { return Ok(()); };
        let cp: Checkpoint = serde_json::from_str(&json)
            .map_err(|e| GatewayError::StateError(format!("Invalid quota checkpoint: {e}")))?;
        k.reset_rate_windows(now);
        let pending = cp.pending.min(u64::from(u32::MAX)) as u32;
        if k.rpm_window_start == cp.minute {
            k.rpm_count = k.rpm_count.max(cp.rpm);
            k.tpm_prompt_count = k.tpm_prompt_count.max(cp.minute_prompt);
            k.tpm_completion_count = k.tpm_completion_count.max(cp.minute_completion);
            k.recovered_tpm_hold = k.recovered_tpm_hold.max(cp.minute_hold.saturating_add(pending));
        }
        if k.rpd_window_start == cp.day && k.daily_reset_offset_secs == cp.offset {
            k.rpd_count = k.rpd_count.max(cp.rpd);
            k.tpd_prompt_count = k.tpd_prompt_count.max(cp.day_prompt);
            k.tpd_completion_count = k.tpd_completion_count.max(cp.day_completion);
            k.recovered_tpd_hold = k.recovered_tpd_hold.max(cp.day_hold.saturating_add(pending));
        }
        tracing::info!(provider, key_id, stage = "quota_checkpoint_restore",
            recovered_tpm_hold = k.recovered_tpm_hold, recovered_tpd_hold = k.recovered_tpd_hold,
            rpm_count = k.rpm_count, rpd_count = k.rpd_count,
            "Recovered local quota accounting; holds are uncertain estimates, not billed tokens");
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn incomplete_admission_recovers_once_and_expires_by_window() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        let now = 1_800_000_000u64;
        let mut k = KeyState::new("test-key".into());
        k.reset_rate_windows(now);
        k.tpm_prompt_count = 5;
        k.tpd_prompt_count = 10;
        QuotaJournal::open(&path).unwrap().save("p", &k, 30, true).unwrap();
        let journal = QuotaJournal::open(&path).unwrap();
        let mut recovered = KeyState::new("test-key".into());
        journal.restore("p", &mut recovered, now).unwrap();
        assert_eq!(recovered.rpd_count, 1);
        assert_eq!(recovered.tpd_prompt_count, 10);
        assert_eq!(recovered.recovered_tpd_hold, 30);
        journal.restore("p", &mut recovered, now).unwrap();
        assert_eq!(recovered.recovered_tpd_hold, 30);
        journal.restore("p", &mut recovered, now + 60).unwrap();
        assert_eq!(recovered.recovered_tpm_hold, 0);
        assert_eq!(recovered.recovered_tpd_hold, 30);
        journal.restore("p", &mut recovered, now + 86400).unwrap();
        assert_eq!(recovered.recovered_tpd_hold, 0);
    }
}
