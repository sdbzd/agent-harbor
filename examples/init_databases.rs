//! Build schema-only SQLite templates from the same migrations used at runtime.
//! Refuses to overwrite any existing database.
use anyhow::{Context, ensure};
use free_agent_gateway::{metadata::ModelMetaStore, provider_rules::ProviderRuleStore};
use rusqlite::Connection;
use std::path::Path;

fn validate_empty(path: &Path) -> anyhow::Result<()> {
    let db = Connection::open(path)?;
    let integrity: String = db.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
    ensure!(integrity == "ok", "database integrity check failed");
    let mut stmt = db.prepare("SELECT name FROM sqlite_schema WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name")?;
    let tables = stmt.query_map([], |r| r.get::<_, String>(0))?.collect::<Result<Vec<_>, _>>()?;
    ensure!(!tables.is_empty(), "database has no schema");
    for table in tables {
        let quoted = table.replace('"', "\"\"");
        let count: i64 = db.query_row(&format!("SELECT count(*) FROM \"{quoted}\""), [], |r| r.get(0))?;
        ensure!(count == 0, "template table {table} contains data");
    }
    Ok(())
}

fn generate(dir: &Path) -> anyhow::Result<()> {
    std::fs::create_dir_all(dir)?;
    let state = dir.join("state.db");
    let rules = dir.join("provider-rules.db");
    ensure!(!state.exists() && !rules.exists(), "refusing to overwrite existing databases");
    // These constructors run real schema migrations. No gateway startup, config,
    // API keys, provider calls or runtime state are involved.
    drop(ModelMetaStore::open(&state)?);
    drop(ProviderRuleStore::open(&rules)?);
    for (path, is_rules) in [(&state, false), (&rules, true)] {
        let db = Connection::open(path)?;
        if is_rules {
            // Public seed rules are reinserted on first normal runtime open.
            db.execute("DELETE FROM provider_rules", [])?;
        }
        db.execute_batch("PRAGMA wal_checkpoint(TRUNCATE); PRAGMA journal_mode=DELETE; VACUUM;")?;
        drop(db);
        validate_empty(path)?;
        println!("Validated schema-only template: {}", path.display());
    }
    Ok(())
}

fn main() -> anyhow::Result<()> {
    let path = std::env::args_os().nth(1).context("usage: cargo run --locked --example init_databases -- NEW_DIRECTORY")?;
    generate(Path::new(&path))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn generated_templates_are_empty_and_existing_databases_are_never_overwritten() {
        let dir = tempfile::tempdir().unwrap();
        generate(dir.path()).unwrap();
        let state = dir.path().join("state.db");
        let rules = dir.path().join("provider-rules.db");
        validate_empty(&state).unwrap();
        validate_empty(&rules).unwrap();
        assert!(generate(dir.path()).is_err());
        // Opening a rules template in the normal runtime seeds public defaults.
        drop(ProviderRuleStore::open(&rules).unwrap());
        let db = Connection::open(rules).unwrap();
        let count: i64 = db.query_row("SELECT count(*) FROM provider_rules", [], |r| r.get(0)).unwrap();
        assert!(count > 0);
    }
}
