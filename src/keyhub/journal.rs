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
        let db=self.lock()?;
        let result=db.execute(
            "INSERT INTO quota_checkpoints(provider,key_id,checkpoint_json) VALUES(?1,?2,?3)
             ON CONFLICT(provider,key_id) DO UPDATE SET checkpoint_json=excluded.checkpoint_json
             WHERE quota_checkpoints.checkpoint_json <> excluded.checkpoint_json",
            params![provider, super::key_fingerprint(&k.key), json],
        );
        // The checkpoint is an absolute snapshot, not an increment. Retry
        // only explicit SQLite BUSY/LOCKED; keep admission fail-closed.
        match result {
            Err(rusqlite::Error::SqliteFailure(ref e,_)) if matches!(e.code,rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked) => {
                db.execute("INSERT INTO quota_checkpoints(provider,key_id,checkpoint_json) VALUES(?1,?2,?3) ON CONFLICT(provider,key_id) DO UPDATE SET checkpoint_json=excluded.checkpoint_json WHERE quota_checkpoints.checkpoint_json <> excluded.checkpoint_json",params![provider,super::key_fingerprint(&k.key),json])?;
            }
            other => { other?; }
        }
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
    // Run only when spawned by the parent test. A live reservation remains
    // in memory until the parent force-terminates this test process.
    #[test]
    fn crash_child() {
        let Some(dir) = std::env::var_os("AGENT_HARBOR_CRASH_TEST_DIR") else { return; };
        let dir = std::path::PathBuf::from(dir);
        let path = dir.join("state.db");
        let _lock = crate::state::StateProcessLock::acquire(&path).unwrap();
        let hub = super::super::KeyHub::with_quota_journal(crate::config::RoutingConfig::default(), QuotaJournal::open(&path).unwrap());
        hub.register_provider("p", vec![crate::config::KeyConfig::from("test-key")]);
        let lease = hub.reserve_key_with_tokens("p", "test-key", 30).unwrap();
        std::fs::write(dir.join("ready"), b"ready").unwrap();
        loop {
            std::hint::black_box(&lease);
            std::thread::park_timeout(Duration::from_secs(1));
        }
    }

    #[test]
    fn forced_process_exit_recovers_reservation_and_releases_instance_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .arg("--exact").arg("keyhub::journal::tests::crash_child")
            .env("AGENT_HARBOR_CRASH_TEST_DIR", dir.path())
            .stdout(std::process::Stdio::null()).stderr(std::process::Stdio::null())
            .spawn().unwrap();
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        let mut ready = false;
        while std::time::Instant::now() < deadline {
            if dir.path().join("ready").is_file() { ready = true; break; }
            if child.try_wait().unwrap().is_some() { break; }
            std::thread::sleep(Duration::from_millis(25));
        }
        let second_lock_blocked = ready && crate::state::StateProcessLock::acquire(&path).is_err();
        // Always stop the child before asserting, including on failure.
        let _ = child.kill();
        let status = child.wait().unwrap();
        assert!(ready, "child did not persist admission");
        assert!(second_lock_blocked, "second process acquired active database lock");
        assert!(!status.success());
        let _lock = crate::state::StateProcessLock::acquire(&path).unwrap();
        let journal = QuotaJournal::open(&path).unwrap();
        let json: String = journal.lock().unwrap().query_row(
            "SELECT checkpoint_json FROM quota_checkpoints WHERE provider='p'", [], |r| r.get(0)
        ).unwrap();
        let cp: Checkpoint = serde_json::from_str(&json).unwrap();
        let mut k = KeyState::new("test-key".into());
        // Use the admission minute to keep this assertion deterministic even
        // when the actual test crosses a minute or UTC day boundary.
        journal.restore("p", &mut k, cp.minute * 60).unwrap();
        assert_eq!(k.rpd_count, 1);
        assert_eq!(k.recovered_tpd_hold, 30);
        assert_eq!(k.tpd_prompt_count, 0);
    }

    #[test]
    fn interrupted_dispatch_converts_pending_to_one_durable_hold() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        let hub = super::super::KeyHub::with_quota_journal(
            crate::config::RoutingConfig::default(), QuotaJournal::open(&path).unwrap(),
        );
        let config = serde_yaml::from_str("value: test-key\ntpd_limit: 50\n").unwrap();
        hub.register_provider("p", vec![config]);
        let mut lease = hub.reserve_key_with_tokens("p", "test-key", 30).unwrap();
        lease.mark_dispatched();
        drop(lease);
        assert!(hub.reserve_key_with_tokens("p", "test-key", 21).is_none());
        assert_eq!(hub.pending_tokens_for_key_id("p", &super::super::key_fingerprint("test-key")), 0);

        let journal = QuotaJournal::open(&path).unwrap();
        let json: String = journal.lock().unwrap().query_row(
            "SELECT checkpoint_json FROM quota_checkpoints WHERE provider='p'", [], |r| r.get(0)
        ).unwrap();
        let cp: Checkpoint = serde_json::from_str(&json).unwrap();
        assert_eq!(cp.pending, 0);
        let mut key = KeyState::new("test-key".into());
        journal.restore("p", &mut key, cp.minute * 60).unwrap();
        assert_eq!(key.recovered_tpd_hold, 30);
        assert_eq!(key.tpd_prompt_count, 0);
    }

    #[test]
    fn locked_journal_refuses_admission_for_a_configured_cap() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        let hub = super::super::KeyHub::with_quota_journal(
            crate::config::RoutingConfig::default(), QuotaJournal::open(&path).unwrap(),
        );
        let config = serde_yaml::from_str("value: test-key\ntpd_limit: 50\n").unwrap();
        hub.register_provider("p", vec![config]);
        let contention = Connection::open(&path).unwrap();
        contention.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert!(hub.reserve_key_with_tokens("p", "test-key", 30).is_none());
        assert_eq!(hub.snapshot()[0].1[0].rpd_count, 0);
        contention.execute_batch("ROLLBACK").unwrap();
        assert!(hub.reserve_key_with_tokens("p", "test-key", 30).is_some());
    }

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
    #[test]
    fn concurrent_reservations_and_settlement_do_not_oversubscribe_daily_cap() {
        use std::sync::{Arc, Barrier};
        use std::sync::atomic::{AtomicUsize, Ordering};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        let hub = Arc::new(super::super::KeyHub::with_quota_journal(
            crate::config::RoutingConfig::default(), QuotaJournal::open(&path).unwrap(),
        ));
        let config = serde_yaml::from_str("value: test-key\ntpd_limit: 50\n").unwrap();
        hub.register_provider("p", vec![config]);
        let workers = 16;
        let start = Arc::new(Barrier::new(workers));
        let admitted = Arc::new(Barrier::new(workers));
        let count = Arc::new(AtomicUsize::new(0));
        std::thread::scope(|scope| {
            for _ in 0..workers {
                let (hub, start, admitted, count) = (hub.clone(), start.clone(), admitted.clone(), count.clone());
                scope.spawn(move || {
                    start.wait();
                    let lease = hub.reserve_key_with_tokens("p", "test-key", 30);
                    if lease.is_some() { count.fetch_add(1, Ordering::SeqCst); }
                    // All workers hold their reservation (if any) until every
                    // competing admission has finished.
                    admitted.wait();
                    if let Some(mut lease) = lease {
                        lease.mark_dispatched();
                        hub.add_stream_token_usage("p", "test-key", Some(10), Some(20));
                        lease.mark_accounted();
                    }
                });
            }
        });
        assert_eq!(count.load(Ordering::SeqCst), 1);
        let snapshot = hub.snapshot();
        let key = &snapshot[0].1[0];
        assert_eq!(key.tpd_prompt_count, 10);
        assert_eq!(key.tpd_completion_count, 20);
        assert_eq!(key.recovered_tpd_hold, 0);
        assert_eq!(hub.pending_tokens_for_key_id("p", &super::super::key_fingerprint("test-key")), 0);
        assert!(hub.reserve_key_with_tokens("p", "test-key", 21).is_none());
        assert!(hub.reserve_key_with_tokens("p", "test-key", 20).is_some());
    }

}
