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
        let _lock = crate::state::StateProcessLock::acquire(&path).expect("child state lock");
        let journal = QuotaJournal::open(&path).expect("child quota journal open");
        let hub = super::super::KeyHub::with_quota_journal(crate::config::RoutingConfig::default(), journal);
        // A capped key cannot admit if the checkpoint write failed. Never
        // signal readiness from the uncapped key's fail-open path.
        let key = serde_yaml::from_str("value: test-key\nrpd_limit: 2\n").unwrap();
        hub.register_provider("p", vec![key]);
        let lease = hub.reserve_key_with_tokens("p", "test-key", 30).expect("child checkpointed admission");
        std::fs::write(dir.join("ready"), b"ready").expect("child readiness marker");
        loop {
            std::hint::black_box(&lease);
            std::thread::park_timeout(Duration::from_secs(1));
        }
    }

    #[test]
    fn forced_process_exit_recovers_reservation_and_releases_instance_lock() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("state.db");
        // A file (not pipes) avoids blocking the child on a full output buffer
        // while the parent independently waits for durable admission.
        let log_path = dir.path().join("child.log");
        let log = std::fs::File::create(&log_path).unwrap();
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "keyhub::journal::tests::crash_child", "--nocapture"])
            .env("AGENT_HARBOR_CRASH_TEST_DIR", dir.path())
            .stdout(log.try_clone().unwrap()).stderr(log)
            .spawn().expect("spawn quota crash child");
        let deadline = std::time::Instant::now() + Duration::from_secs(15);
        let waited = loop {
            match child.try_wait() {
                Ok(Some(status)) => break Err(format!("child exited before force-kill: {status}")),
                Err(error) => break Err(format!("cannot poll child: {error}")),
                Ok(None) => {}
            }
            match std::fs::read(dir.path().join("ready")) {
                Ok(bytes) if bytes == b"ready" => break Ok(()),
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => break Err(format!("cannot inspect child readiness: {error}")),
            }
            if std::time::Instant::now() >= deadline {
                break Err("15s deadline expired before child readiness".into());
            }
            std::thread::sleep(Duration::from_millis(25));
        };
        let second_lock_blocked = waited.is_ok() && crate::state::StateProcessLock::acquire(&path).is_err();
        // Always reap the child before checking assertions, including on failure.
        let killed = child.kill();
        let status = child.wait().unwrap();
        assert!(waited.is_ok(), "child did not persist admission: {}; final status: {status}; child log:\n{}",
            waited.unwrap_err(), std::fs::read_to_string(log_path).unwrap_or_else(|error| error.to_string()));
        assert!(second_lock_blocked, "second process acquired active database lock");
        killed.expect("force-kill a live quota crash child");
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

#[cfg(test)]
mod hot_add_recovery_fixture {
    use super::*;
    use crate::config::{KeyConfig, RoutingConfig};
    use crate::keyhub::KeyPool;
    use std::sync::Arc;

    fn config(key: &str) -> KeyConfig {
        serde_yaml::from_str(&format!("value: {key}\ntpd_limit: 60\n")).unwrap()
    }
    fn pool(p: &str, keys: &[&str], journal: Arc<QuotaJournal>) -> KeyPool {
        let mut pool = KeyPool::new(p, keys.iter().map(|key| config(key)).collect(), RoutingConfig::default());
        pool.attach_quota_journal(Some(journal));
        pool
    }
    fn settle(pool: &KeyPool, key: &str, tokens: u32) {
        let mut lease = pool.reserve_key_with_tokens(key, u64::from(tokens)).expect("control admitted");
        lease.mark_dispatched();
        pool.report_reserved_success(key, Some(tokens), Some(0));
        lease.mark_accounted();
        drop(lease);
    }

    #[test]
    fn healthy_sibling_hot_add_recovery_candidate_fixture() {
        for mode in ["healthy-control", "invalid-row", "transient-reader"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("local-test.db");
            let journal = Arc::new(QuotaJournal::open(&path).unwrap());
            {
                let seed = pool("same-pool", &["fake-a", "fake-b"], journal.clone());
                settle(&seed, "fake-a", 40);
                settle(&seed, "fake-b", 7);
            }
            let live = pool("same-pool", &["fake-b"], journal.clone());
            let isolated = pool("other-pool", &["fake-c"], journal.clone());
            settle(&live, "fake-b", 3);
            let exact_row = |j: &QuotaJournal, key: &str| -> String {
                j.db.lock().query_row(
                    "SELECT checkpoint_json FROM quota_checkpoints WHERE provider='same-pool' AND key_id=?1",
                    [super::super::key_fingerprint(key)], |r| r.get(0),
                ).unwrap()
            };
            let replace_a = |json: &str| {
                journal.db.lock().execute(
                    "UPDATE quota_checkpoints SET checkpoint_json=?1 WHERE provider='same-pool' AND key_id=?2",
                    params![json, super::super::key_fingerprint("fake-a")],
                ).unwrap();
            };
            let same_a = exact_row(&journal,"fake-a");
            let same_b = exact_row(&journal,"fake-b");
            if mode=="invalid-row" { replace_a("{}"); }
            {
                // This is the journal's real *in-process* mutex; external WAL writer contention would not be an equivalent fixture.
                let _held = (mode=="transient-reader").then(|| journal.db.lock());
                live.update_keys(vec![config("fake-a"),config("fake-b")]);
            }
            let b_after_add=live.reserve_key_with_tokens("fake-b",50).is_some();
            let a_after_add=live.reserve_key_with_tokens("fake-a",20).is_some();
            let c_after_add=isolated.reserve_key_with_tokens("fake-c",20).is_some();
            if mode!="healthy-control" {
                assert_ne!(exact_row(&journal,"fake-b"),same_b);
                if mode=="invalid-row" { replace_a(&same_a); }
            }
            // In-place reload keeps the already-created Key object; verify it is not cold-restored.
            live.update_keys(vec![config("fake-a"),config("fake-b")]);
            assert!(live.reserve_key_with_tokens("fake-a",21).is_none());
            let b_after_reloading=live.reserve_key_with_tokens("fake-b",50).is_some();
            let a_after_reloading=live.reserve_key_with_tokens("fake-a",20).is_some();
            let live_a=live.snapshot().into_iter().find(|k| k.key_id == super::super::key_fingerprint("fake-a")).unwrap().tpd_prompt_count;
            println!("fixture={mode} admit_B={b_after_add} admit_A={a_after_add} isolated_C={c_after_add} reload_B={b_after_reloading} reload_A={a_after_reloading} live_A_used={live_a}");
            assert!(c_after_add);
            if mode=="healthy-control" {
                assert!(b_after_add && a_after_add && b_after_reloading && a_after_reloading);
                assert_eq!(live_a,40);
            } else {
                assert!(b_after_add && !a_after_add && b_after_reloading && a_after_reloading);
                assert_eq!(live_a,40);
            }
            drop(live);
            let reopened = pool("same-pool", &["fake-a","fake-b"], journal.clone());
            let twenty_one_denied=reopened.reserve_key_with_tokens("fake-a",21).is_none();
            let twenty_allowed=reopened.reserve_key_with_tokens("fake-a",20).is_some();
            let b_reopened=reopened.reserve_key_with_tokens("fake-b",50).is_some();
            println!("fixture={mode} recreated_A21_denied={twenty_one_denied} recreated_A20_admitted={twenty_allowed} recreated_B={b_reopened}");
            assert!(twenty_one_denied && twenty_allowed && b_reopened);
        }
    }
}

#[cfg(test)]
mod isolated_recovery_invariants {
    use super::*;
    use crate::config::{KeyConfig, RoutingConfig};
    use crate::keyhub::KeyHub;

    #[test]
    fn pending_recovery_keeps_operator_disable_and_live_sibling_headroom() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("local-test.db");
        let cfg = |key: &str| -> KeyConfig {
            serde_yaml::from_str(&format!("value: {key}\ntpd_limit: 60\n")).unwrap()
        };
        let make = || KeyHub::with_quota_journal(RoutingConfig::default(),QuotaJournal::open(&path).unwrap());
        let a=super::super::key_fingerprint("fake-a");
        let b=super::super::key_fingerprint("fake-b");
        let seed=make();
        seed.register_provider("p",vec![cfg("fake-a"),cfg("fake-b")]);
        for (key,used) in [("fake-a",40),("fake-b",10)] {
            let mut slot=seed.reserve_key_with_tokens("p",key,used).unwrap();
            slot.mark_dispatched();
            seed.report_reserved_success("p",key,Some(used as u32),Some(0));
            slot.mark_accounted();
            drop(slot);
        }
        drop(seed);
        let disk=Connection::open(&path).unwrap();
        let select=|key_id:&str|->String { disk.query_row("SELECT checkpoint_json FROM quota_checkpoints WHERE provider='p' AND key_id=?1",[key_id], |r|r.get(0)).unwrap() };
        let a_history=select(&a);
        let replace=|json:&str| { disk.execute("UPDATE quota_checkpoints SET checkpoint_json=?1 WHERE provider='p' AND key_id=?2",params![json,a]).unwrap(); };
        let hub=make();
        hub.register_provider("p",vec![cfg("fake-b")]);
        let b_live=hub.reserve_key_with_tokens("p","fake-b",11).unwrap();
        replace("{}");
        // Start uncapped too. An unread row must never be silently overwritten.
        hub.update_provider_keys("p",vec![KeyConfig::from("fake-a"),cfg("fake-b")]);
        assert!(hub.reserve_key_with_tokens("p","fake-a",1).is_none());
        assert_eq!(select(&a),"{}");
        hub.set_key_disabled("p",&a,true).unwrap();
        replace(&a_history);
        hub.update_provider_keys("p",vec![cfg("fake-a"),cfg("fake-b")]);
        assert!(hub.reserve_key_with_tokens("p","fake-a",20).is_none());
        hub.set_key_disabled("p",&a,false).unwrap();
        // Enable does not bypass unread accounting; the controlled reload will read it.
        assert!(hub.reserve_key_with_tokens("p","fake-a",20).is_none());
        assert_eq!(hub.retry_pending_quota_restores(),1);
        assert_eq!(hub.retry_pending_quota_restores(),0);
        assert!(hub.reserve_key_with_tokens("p","fake-a",21).is_none());
        assert!(hub.reserve_key_with_tokens("p","fake-a",20).is_some());
        // B's live remaining budget: 60 - 10 actual - 11 still reserved = 39.
        assert_eq!(hub.pending_tokens_for_key_id("p",&b),11);
        assert!(hub.reserve_key_with_tokens("p","fake-b",40).is_none());
        assert!(hub.reserve_key_with_tokens("p","fake-b",39).is_some());
        let st=hub.snapshot().into_iter().flat_map(|(_,ks)|ks).find(|k|k.key_id==b).unwrap();
        assert_eq!(st.recovered_tpd_hold,0,"no cold re-import of sibling live pending");
        drop(b_live);
        assert_eq!(hub.pending_tokens_for_key_id("p",&b),0);
    }
}
