//! Regressions for gated retry of a known idle quota settlement.
use super::*;
use std::{sync::{Arc, Barrier}, time::{Duration, Instant}};

fn pool(path: &std::path::Path, keys: Vec<KeyConfig>) -> KeyPool {
    let mut p = KeyPool::new("p", keys, RoutingConfig { max_key_concurrency: 1, ..Default::default() });
    p.attach_quota_journal(Some(Arc::new(super::super::QuotaJournal::open(path).unwrap())));
    p
}

fn stored(db: &rusqlite::Connection, name: &str) -> String {
    db.query_row("SELECT checkpoint_json FROM quota_checkpoints WHERE provider='p' AND key_id=?1",
        [key_fingerprint(name)], |row| row.get(0)).unwrap()
}

fn deadline() -> Instant { Instant::now() + Duration::from_secs(3) }

#[test]
fn dirty_repair_and_new_admission_preserve_uncertainty_and_live_pending() {
    let t = tempfile::tempdir().unwrap();
    let file = t.path().join("ledger.db");
    let p = pool(&file, vec![KeyConfig::from("dummy")]);
    let db = rusqlite::Connection::open(&file).unwrap();
    let mut combined = p.reserve_key_with_tokens("dummy", 19).unwrap();
    combined.mark_dispatched();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    drop(combined);
    assert_eq!(p.retry_idle_dirty_settlements(deadline()), 0);
    db.execute_batch("ROLLBACK").unwrap();

    let barrier = Barrier::new(2);
    let live = std::thread::scope(|scope| {
        let repair = scope.spawn(|| {
            barrier.wait();
            p.retry_idle_dirty_settlements(deadline())
        });
        barrier.wait();
        let live = p.reserve_key_with_tokens("dummy", 7).unwrap();
        assert!(repair.join().unwrap() <= 1);
        live
    });
    let cp: serde_json::Value = serde_json::from_str(&stored(&db, "dummy")).unwrap();
    assert_eq!((cp["pending"].as_u64(), cp["day_hold"].as_u64(), cp["rpd"].as_u64()), (Some(7), Some(19), Some(2)));
    assert_eq!(p.retry_idle_dirty_settlements(deadline()), 0);
    assert_eq!(p.pending_tokens_for_key_id(&key_fingerprint("dummy")), 7);
    drop(live);
    let reopened = pool(&file, vec![KeyConfig::from("dummy")]);
    assert_eq!(reopened.snapshot()[0].recovered_tpd_hold, 19);
}

#[test]
fn reload_does_not_rebase_a_dirty_hold_to_a_new_window_or_bypass_new_cap() {
    fn config(offset: i64, cap: bool) -> KeyConfig {
        let cap = if cap { "rpd_limit: 5\n" } else { "" };
        serde_yaml::from_str(&format!("value: dummy\ntier: free\ndaily_reset_utc_offset_secs: {offset}\n{cap}")).unwrap()
    }
    let t = tempfile::tempdir().unwrap();
    let file = t.path().join("ledger.db");
    let now = chrono::Utc::now().timestamp();
    let original = 43_200 - now.rem_euclid(86_400);
    let updated = original + 1800;
    let p = pool(&file, vec![config(original, false)]);
    let db = rusqlite::Connection::open(&file).unwrap();
    let mut live = p.reserve_key_with_tokens("dummy", 13).unwrap();
    live.mark_dispatched();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    drop(live);
    db.execute_batch("ROLLBACK").unwrap();

    let disk = stored(&db, "dummy");
    p.update_keys(vec![config(updated, true)]);
    assert_eq!(p.retry_idle_dirty_settlements(deadline()), 0);
    assert_eq!(stored(&db, "dummy"), disk);
    let live_key = &p.snapshot()[0];
    assert_eq!(live_key.recovered_tpd_hold, 13);
    assert_eq!(live_key.daily_reset_offset_secs, original);
    p.update_keys(vec![config(updated, false)]);
    assert_eq!(p.retry_idle_dirty_settlements(deadline()), 1);
    let stored: serde_json::Value = serde_json::from_str(&stored(&db, "dummy")).unwrap();
    assert_eq!(stored["offset"].as_i64(), Some(original));
    assert_eq!(stored["day_hold"].as_u64(), Some(13));
    assert_eq!(stored["pending"].as_u64(), Some(0));
    assert_eq!(stored["day"].as_u64(), Some(live_key.rpd_window_start));
    let preserved = pool(&file, vec![config(original, false)]);
    assert_eq!(preserved.snapshot()[0].recovered_tpd_hold, 13);
}

#[test]
fn budget_bounds_twenty_dirty_keys_and_stale_generation_cannot_overwrite() {
    let t = tempfile::tempdir().unwrap();
    let file = t.path().join("ledger.db");
    let key = |n| format!("synthetic-{n}");
    let p = pool(&file, (0..21).map(|n| KeyConfig::from(key(n))).collect());
    for n in 0..21 { drop(p.reserve_key_with_tokens(&key(n), 1).unwrap()); }
    let obsolete = Arc::new(std::sync::atomic::AtomicU32::new(0));
    {
        let mut keys = p.keys.write();
        let mut dirty = p.dirty_settlements.lock();
        for (n, k) in keys.iter_mut().take(20).enumerate() {
            dirty.insert(k.key_id.clone(), Arc::downgrade(if n == 19 { &obsolete } else { &k.in_flight }));
            k.rpd_count = 2; // trusted fault fixture, not production accounting
        }
    }
    let db = rusqlite::Connection::open(&file).unwrap();
    let before: Vec<_> = (0..21).map(|n| stored(&db, &key(n))).collect();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    let begin = Instant::now();
    assert_eq!(p.retry_idle_dirty_settlements(begin + Duration::from_millis(750)), 0);
    let elapsed = begin.elapsed();
    assert!(elapsed < Duration::from_secs(2), "{elapsed:?}");
    eprintln!("shutdown_retry_dirty=20 blocked_elapsed_ms={}", elapsed.as_millis());
    assert_eq!((0..21).map(|n| stored(&db, &key(n))).collect::<Vec<_>>(), before);
    db.execute_batch("ROLLBACK").unwrap();
    // A bounded pass can stop before all unlocked SQLite writes finish.
    // This is permitted by the deadline, not evidence of losing dirty keys.
    assert_eq!(p.retry_idle_dirty_settlements(Instant::now()), 0);
    let mut repaired = 0;
    for _ in 0..4 {
        repaired += p.retry_idle_dirty_settlements(deadline());
        assert!(repaired <= 19, "repaired {repaired} keys, expected at most 19");
        if repaired == 19 { break; }
    }
    assert_eq!(repaired, 19);
    assert_eq!(p.retry_idle_dirty_settlements(deadline()), 0);
    for n in 0..19 {
        let cp: serde_json::Value = serde_json::from_str(&stored(&db, &key(n))).unwrap();
        assert_eq!(cp["rpd"].as_u64(), Some(2));
    }
    assert_eq!(stored(&db, &key(19)), before[19]);
    assert_eq!(stored(&db, &key(20)), before[20]);
}
