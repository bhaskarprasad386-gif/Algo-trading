"""Durable archive retirement preflight state machine, with no deletion capability.

State transitions are persisted in an isolated SQLite database. The terminal
state is READY_FOR_MANUAL_REVIEW, never an authorization to unlink a file.
"""
import sqlite3
from contextlib import closing
from pathlib import Path

from .drive_archive_evidence_v2 import inspect_qualification
from .drive_archive_roster_v2_staging import inspect_staged_roster_v2

STATES = ("PENDING", "EVIDENCE_VERIFIED", "READY_FOR_MANUAL_REVIEW", "BLOCKED")
NEXT = {
    "PENDING": {"EVIDENCE_VERIFIED", "BLOCKED"},
    "EVIDENCE_VERIFIED": {"READY_FOR_MANUAL_REVIEW", "BLOCKED"},
    "READY_FOR_MANUAL_REVIEW": {"BLOCKED"},
    "BLOCKED": set(),
}


def transition(database, stream, shard, target):
    if target not in STATES:
        raise ValueError("invalid state")
    path = Path(database)
    if not path.parent.is_dir() or path.is_symlink():
        raise ValueError("invalid journal location")
    with closing(sqlite3.connect(path, timeout=5, isolation_level=None)) as db:
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA journal_mode=DELETE")
        db.execute("BEGIN IMMEDIATE")
        try:
            db.execute("""CREATE TABLE IF NOT EXISTS retirement_preflight(
                stream TEXT NOT NULL, shard TEXT NOT NULL,
                state TEXT NOT NULL CHECK(state IN
                ('PENDING','EVIDENCE_VERIFIED','READY_FOR_MANUAL_REVIEW','BLOCKED')),
                PRIMARY KEY(stream,shard))""")
            old = db.execute("SELECT state FROM retirement_preflight WHERE stream=? AND shard=?",
                             (stream, shard)).fetchone()
            previous = old[0] if old else "PENDING"
            if target != previous and target not in NEXT[previous]:
                raise ValueError("unsafe retirement transition")
            db.execute("""INSERT INTO retirement_preflight(stream,shard,state) VALUES(?,?,?)
                ON CONFLICT(stream,shard) DO UPDATE SET state=excluded.state""",
                (stream, shard, target))
            db.execute("COMMIT")
        except BaseException:
            db.execute("ROLLBACK")
            raise
    return {"state": target, "deletion_allowed": False}


def preflight(ledger, catalog, remote, stream, shard, qualification_db,
              staging_db, journal_db):
    """Revalidate cloud and roster evidence before advancing manual review."""
    cloud = inspect_qualification(ledger, catalog, remote, stream, shard, qualification_db)
    roster = inspect_staged_roster_v2(ledger, catalog, stream, staging_db)
    if (cloud["state"] != "EVIDENCE_MATCHED_READ_ONLY" or
            roster["state"] != "STAGING_REVALIDATED_READ_ONLY"):
        return transition(journal_db, stream, shard, "BLOCKED")
    try:
        transition(journal_db, stream, shard, "EVIDENCE_VERIFIED")
    except ValueError as exc:
        if str(exc) != "unsafe retirement transition":
            raise
        # A completed preflight remains manual-only; BLOCKED never reopens.
        with closing(sqlite3.connect(Path(journal_db).resolve().as_uri() + "?mode=ro", uri=True)) as db:
            current = db.execute("SELECT state FROM retirement_preflight WHERE stream=? AND shard=?",
                                 (stream, shard)).fetchone()
        if current != ("READY_FOR_MANUAL_REVIEW",):
            raise
    return transition(journal_db, stream, shard, "READY_FOR_MANUAL_REVIEW")
