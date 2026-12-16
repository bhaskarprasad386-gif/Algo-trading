"""Crash-safe, isolated Roster V2 staging ledger; never mutates source roster.

Staging is evidence-only and does not authorize file retirement.
"""
import json
import sqlite3
from contextlib import closing
from pathlib import Path

from .drive_archive_roster_v2 import (
    build_roster_v2_snapshot, verify_roster_v2_snapshot,
)


def stage_roster_v2(ledger, catalog, stream, staging_database):
    """Persist a verified snapshot in a separate SQLite database, fail closed."""
    first = build_roster_v2_snapshot(ledger, catalog, stream)
    verify_roster_v2_snapshot(ledger, catalog, stream, first["snapshot"])
    payload = json.dumps(first["snapshot"], sort_keys=True, separators=(",", ":"))
    path = Path(staging_database)
    if not path.parent.is_dir() or path.is_symlink():
        raise ValueError("invalid staging database location")
    with closing(sqlite3.connect(path, timeout=5, isolation_level=None)) as db:
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA journal_mode=DELETE")
        db.execute("BEGIN IMMEDIATE")
        try:
            db.execute("""CREATE TABLE IF NOT EXISTS roster_v2_staging(
                stream TEXT PRIMARY KEY, snapshot TEXT NOT NULL,
                sha256 TEXT NOT NULL, state TEXT NOT NULL
                CHECK(state='STAGED_READ_ONLY'))""")
            old = db.execute(
                "SELECT snapshot, sha256 FROM roster_v2_staging WHERE stream=?", (stream,)
            ).fetchone()
            if old is not None and old != (payload, first["snapshot_sha256"]):
                raise ValueError("staged roster conflicts with current snapshot")
            if old is None:
                db.execute("INSERT INTO roster_v2_staging VALUES(?,?,?,?)",
                           (stream, payload, first["snapshot_sha256"], "STAGED_READ_ONLY"))
            db.execute("COMMIT")
        except BaseException:
            db.execute("ROLLBACK")
            raise
    return {"state": "STAGED_READ_ONLY", "snapshot_sha256": first["snapshot_sha256"],
            "deletion_allowed": False}


def inspect_staged_roster_v2(ledger, catalog, stream, staging_database):
    """After restart, revalidate staged evidence against the live legacy roster."""
    path = Path(staging_database)
    if not path.is_file() or path.is_symlink():
        return {"state": "STAGING_MISSING", "deletion_allowed": False}
    try:
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=2)) as db:
            row = db.execute(
                "SELECT snapshot, sha256, state FROM roster_v2_staging WHERE stream=?",
                (stream,)
            ).fetchone()
        if row is None or row[2] != "STAGED_READ_ONLY":
            return {"state": "STAGING_INVALID", "deletion_allowed": False}
        snapshot = json.loads(row[0])
        verified = verify_roster_v2_snapshot(ledger, catalog, stream, snapshot)
        if verified["snapshot_sha256"] != row[1]:
            return {"state": "STAGING_STALE", "deletion_allowed": False}
    except (sqlite3.Error, ValueError, TypeError, KeyError):
        return {"state": "STAGING_STALE_OR_UNREADABLE", "deletion_allowed": False}
    return {"state": "STAGING_REVALIDATED_READ_ONLY", "snapshot_sha256": row[1],
            "deletion_allowed": False}
