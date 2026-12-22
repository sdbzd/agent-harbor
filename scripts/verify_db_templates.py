#!/usr/bin/env python3
"""Read-only verification of checked-in SQLite templates; never open live state."""
from contextlib import closing
import pathlib
import sqlite3
import sys

NAMES = ("state.db", "provider-rules.db")

def inspect(path):
    if not path.is_file() or path.is_symlink():
        raise ValueError(f"missing or non-regular template: {path}")
    for suffix in ("-wal", "-shm", "-journal"):
        if pathlib.Path(str(path) + suffix).exists():
            raise ValueError(f"unexpected runtime sidecar: {path}{suffix}")
    # A sqlite3 connection context only manages the transaction. Close the
    # read-only file explicitly so a verified archive can be removed on Windows.
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        if db.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
            raise ValueError(f"integrity check failed: {path}")
        schema = db.execute(
            "SELECT type,name,tbl_name,sql FROM sqlite_schema "
            "WHERE name NOT LIKE 'sqlite_%' ORDER BY type,name"
        ).fetchall()
        tables = [name for kind, name, _, _ in schema if kind == "table"]
        if not tables:
            raise ValueError(f"no application tables: {path}")
        for table in tables:
            quoted = '"' + table.replace('"', '""') + '"'
            if db.execute("SELECT count(*) FROM " + quoted).fetchone()[0]:
                raise ValueError(f"nonempty template table: {path.name}/{table}")
        return schema

def main():
    root = pathlib.Path(__file__).resolve().parents[1]
    templates = root / "db" / "templates"
    fresh = pathlib.Path(sys.argv[1]) if len(sys.argv) > 1 else None
    for name in NAMES:
        schema = inspect(templates / name)
        if fresh is not None and schema != inspect(fresh / name):
            raise ValueError(f"template schema differs from current Rust migrations: {name}")
        print(f"Verified empty read-only template: {name}")

if __name__ == "__main__":
    main()
