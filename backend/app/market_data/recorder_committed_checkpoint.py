"""Transaction-scoped committed checkpoint primitives for future recorder migration.

A checkpoint is authoritative only when written in the SAME SQLite transaction
as the event rows it describes. This module does not bootstrap or migrate a
populated live shard; provisioning must happen offline.
"""
from __future__ import annotations

import sqlite3

CHECKPOINT_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS recorder_committed_checkpoints (
    source TEXT NOT NULL,
    timeframe TEXT NOT NULL,
    committed_sequence INTEGER NOT NULL CHECK(committed_sequence >= 0),
    receive_identity_ns INTEGER NOT NULL CHECK(receive_identity_ns >= 0),
    PRIMARY KEY(source, timeframe)
)
"""


def advance_committed_checkpoint(
    db: sqlite3.Connection, *, source: str, timeframe: str,
    committed_sequence: int, receive_identity_ns: int,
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
    if not db.in_transaction:
        raise RuntimeError("checkpoint requires an active event transaction")
    db.execute(
        """INSERT INTO recorder_committed_checkpoints
           (source,timeframe,committed_sequence,receive_identity_ns)
           VALUES (?,?,?,?)
           ON CONFLICT(source,timeframe) DO UPDATE SET
           committed_sequence=MAX(committed_sequence,excluded.committed_sequence),
           receive_identity_ns=MAX(receive_identity_ns,excluded.receive_identity_ns)""",
        (source, timeframe, committed_sequence, receive_identity_ns),
    )


def read_committed_checkpoint(
    db: sqlite3.Connection, *, source: str, timeframe: str,
) -> tuple[int, int] | None:
    """Return checkpoint, or None if unprovisioned/uninitialized; never infer one."""
    if not source.strip() or not timeframe.strip():
        raise ValueError("source and timeframe are required")
    exists = db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' "
        "AND name='recorder_committed_checkpoints'"
    ).fetchone()
    if not exists:
        return None
    row = db.execute(
        "SELECT committed_sequence,receive_identity_ns "
        "FROM recorder_committed_checkpoints WHERE source=? AND timeframe=?",
        (source, timeframe),
    ).fetchone()
    if row is None:
        return None
    if any(type(value) is not int or value < 0 for value in row):
        raise ValueError("invalid committed checkpoint")
    return row[0], row[1]
