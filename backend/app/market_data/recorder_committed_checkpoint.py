"""Transaction-scoped committed checkpoint primitives for future recorder migration.

A checkpoint is authoritative only when written in the SAME SQLite transaction
as the event rows it describes. This module does not bootstrap or migrate a
populated live shard; provisioning must happen offline.
"""
from __future__ import annotations

from dataclasses import dataclass
import sqlite3
from time import time_ns

CHECKPOINT_SCHEMA_VERSION = 1

CHECKPOINT_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS recorder_committed_checkpoints (
    source TEXT NOT NULL,
    timeframe TEXT NOT NULL,
    committed_sequence INTEGER NOT NULL CHECK(committed_sequence >= 0),
    receive_identity_ns INTEGER NOT NULL CHECK(receive_identity_ns >= 0),
    stream_identity TEXT NOT NULL DEFAULT '',
    schema_version INTEGER NOT NULL DEFAULT 1,
    shard_identity TEXT NOT NULL DEFAULT '',
    updated_at_ns INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY(source, timeframe)
)
"""


@dataclass(frozen=True)
class CommittedCheckpoint:
    committed_sequence: int
    receive_identity_ns: int
    stream_identity: str = ""
    schema_version: int = 0
    shard_identity: str = ""
    updated_at_ns: int = 0


def _table_columns(db: sqlite3.Connection) -> set[str]:
    return {
        str(row[1])
        for row in db.execute("PRAGMA table_info(recorder_committed_checkpoints)").fetchall()
    }


def ensure_committed_checkpoint_table(db: sqlite3.Connection) -> None:
    """Create or upgrade checkpoint schema only when explicitly safe (empty or offline)."""
    db.execute(CHECKPOINT_TABLE_SQL)
    columns = _table_columns(db)
    if "stream_identity" not in columns:
        db.execute(
            "ALTER TABLE recorder_committed_checkpoints "
            "ADD COLUMN stream_identity TEXT NOT NULL DEFAULT ''"
        )
    if "schema_version" not in columns:
        db.execute(
            "ALTER TABLE recorder_committed_checkpoints "
            "ADD COLUMN schema_version INTEGER NOT NULL DEFAULT 1"
        )
    if "shard_identity" not in columns:
        db.execute(
            "ALTER TABLE recorder_committed_checkpoints "
            "ADD COLUMN shard_identity TEXT NOT NULL DEFAULT ''"
        )
    if "updated_at_ns" not in columns:
        db.execute(
            "ALTER TABLE recorder_committed_checkpoints "
            "ADD COLUMN updated_at_ns INTEGER NOT NULL DEFAULT 0"
        )


def advance_committed_checkpoint(
    db: sqlite3.Connection, *, source: str, timeframe: str,
    committed_sequence: int, receive_identity_ns: int,
    stream_identity: str = "", schema_version: int = CHECKPOINT_SCHEMA_VERSION,
    shard_identity: str = "", updated_at_ns: int | None = None,
) -> None:
    """Advance both durable floors inside caller-owned event transaction.

    Never commit here: a failed event insert must roll back its checkpoint too.
    A missing table fails closed rather than creating schema during live writes.
    """
    if not source or not source.strip() or not timeframe or not timeframe.strip():
        raise ValueError("source and timeframe are required")
    if type(committed_sequence) is not int or committed_sequence < 0:
        raise ValueError("committed_sequence must be nonnegative")
    if type(receive_identity_ns) is not int or receive_identity_ns < 0:
        raise ValueError("receive_identity_ns must be nonnegative")
    if type(schema_version) is not int or schema_version < 1:
        raise ValueError("schema_version must be a positive integer")
    if not db.in_transaction:
        raise RuntimeError("checkpoint requires an active event transaction")
    columns = _table_columns(db)
    if "stream_identity" in columns and "shard_identity" in columns and "schema_version" in columns:
        stamp = time_ns() if updated_at_ns is None else int(updated_at_ns)
        db.execute(
            """INSERT INTO recorder_committed_checkpoints
               (source,timeframe,committed_sequence,receive_identity_ns,
                stream_identity,schema_version,shard_identity,updated_at_ns)
               VALUES (?,?,?,?,?,?,?,?)
               ON CONFLICT(source,timeframe) DO UPDATE SET
               committed_sequence=MAX(committed_sequence,excluded.committed_sequence),
               receive_identity_ns=MAX(receive_identity_ns,excluded.receive_identity_ns),
               stream_identity=CASE WHEN excluded.stream_identity != '' THEN excluded.stream_identity ELSE stream_identity END,
               schema_version=excluded.schema_version,
               shard_identity=CASE WHEN excluded.shard_identity != '' THEN excluded.shard_identity ELSE shard_identity END,
               updated_at_ns=MAX(updated_at_ns,excluded.updated_at_ns)""",
            (
                source, timeframe, committed_sequence, receive_identity_ns,
                str(stream_identity or ""), schema_version, str(shard_identity or ""), stamp,
            ),
        )
    else:
        db.execute(
            """INSERT INTO recorder_committed_checkpoints
               (source,timeframe,committed_sequence,receive_identity_ns)
               VALUES (?,?,?,?)
               ON CONFLICT(source,timeframe) DO UPDATE SET
               committed_sequence=MAX(committed_sequence,excluded.committed_sequence),
               receive_identity_ns=MAX(receive_identity_ns,excluded.receive_identity_ns)""",
            (source, timeframe, committed_sequence, receive_identity_ns),
        )


def read_committed_checkpoint_record(
    db: sqlite3.Connection, *, source: str, timeframe: str,
) -> CommittedCheckpoint | None:
    """Return full checkpoint record, or None if unprovisioned/uninitialized."""
    if not source.strip() or not timeframe.strip():
        raise ValueError("source and timeframe are required")
    exists = db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' "
        "AND name='recorder_committed_checkpoints'"
    ).fetchone()
    if not exists:
        return None
    columns = _table_columns(db)
    has_meta = {"stream_identity", "schema_version", "shard_identity", "updated_at_ns"} <= columns
    if has_meta:
        row = db.execute(
            "SELECT committed_sequence,receive_identity_ns,"
            "stream_identity,schema_version,shard_identity,updated_at_ns "
            "FROM recorder_committed_checkpoints WHERE source=? AND timeframe=?",
            (source, timeframe),
        ).fetchone()
        if row is None:
            return None
        seq, recv, stream_id, schema_ver, shard_id, updated_at = row
        if type(seq) is not int or seq < 0 or type(recv) is not int or recv < 0:
            raise ValueError("invalid committed checkpoint")
        if type(schema_ver) is not int or schema_ver < 0:
            raise ValueError("invalid committed checkpoint schema_version")
        return CommittedCheckpoint(
            committed_sequence=seq,
            receive_identity_ns=recv,
            stream_identity=str(stream_id or ""),
            schema_version=schema_ver,
            shard_identity=str(shard_id or ""),
            updated_at_ns=int(updated_at or 0),
        )
    row = db.execute(
        "SELECT committed_sequence,receive_identity_ns "
        "FROM recorder_committed_checkpoints WHERE source=? AND timeframe=?",
        (source, timeframe),
    ).fetchone()
    if row is None:
        return None
    if any(type(value) is not int or value < 0 for value in row):
        raise ValueError("invalid committed checkpoint")
    return CommittedCheckpoint(committed_sequence=row[0], receive_identity_ns=row[1])


def read_committed_checkpoint(
    db: sqlite3.Connection, *, source: str, timeframe: str,
) -> tuple[int, int] | None:
    """Return checkpoint, or None if unprovisioned/uninitialized; never infer one."""
    record = read_committed_checkpoint_record(db, source=source, timeframe=timeframe)
    if record is None:
        return None
    return record.committed_sequence, record.receive_identity_ns
