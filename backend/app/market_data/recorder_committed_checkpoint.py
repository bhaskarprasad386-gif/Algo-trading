"""Transaction-scoped committed checkpoint primitives for future recorder migration.

A checkpoint is authoritative only when written in the SAME SQLite transaction
as the event rows it describes. This module does not bootstrap or migrate a
populated live shard; provisioning must happen offline.
"""
from __future__ import annotations

from dataclasses import dataclass
import sqlite3
from time import time_ns

CHECKPOINT_SCHEMA_VERSION = 2

CHECKPOINT_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS recorder_committed_checkpoints (
    source TEXT NOT NULL,
    timeframe TEXT NOT NULL,
    committed_sequence INTEGER NOT NULL CHECK(committed_sequence >= 0),
    receive_identity_ns INTEGER NOT NULL CHECK(receive_identity_ns >= 0),
    stream_identity TEXT NOT NULL DEFAULT '',
    schema_version INTEGER NOT NULL DEFAULT 2,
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
               stream_identity=CASE WHEN stream_identity = '' THEN excluded.stream_identity ELSE stream_identity END,
               schema_version=MIN(schema_version,excluded.schema_version),
               shard_identity=CASE WHEN shard_identity = '' THEN excluded.shard_identity ELSE shard_identity END,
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


# Independent exact-max witness. Unlike the checkpoint, these small rows are
# maintained by SQLite itself on *every* INSERT, including an older binary or
# direct SQL writer. They are not a second journal or a prefix guarantee.
# UPDATE/DELETE are exceptional maintenance and invalidate the witness rather
# than doing an unbounded MAX scan inside the writer transaction.
_WITNESS_STATE = "recorder_checkpoint_witness_state"
_WITNESS_SEQUENCES = "recorder_checkpoint_witness_sequences"
_WITNESS_TRIGGERS = {
    "recorder_witness_event_insert": """CREATE TRIGGER recorder_witness_event_insert
        AFTER INSERT ON data_catalog BEGIN
        INSERT INTO recorder_checkpoint_witness_sequences(source,timeframe,sequence)
        SELECT NEW.source,NEW.timeframe,COALESCE(NEW.sequence,0)
        WHERE EXISTS(SELECT 1 FROM recorder_checkpoint_witness_state
                     WHERE singleton=1 AND valid=1 AND all_streams=1)
           OR EXISTS(SELECT 1 FROM recorder_checkpoint_witness_sequences
                     WHERE source=NEW.source AND timeframe=NEW.timeframe)
        ON CONFLICT(source,timeframe) DO UPDATE SET
            sequence=excluded.sequence WHERE excluded.sequence > sequence;
        END""",
    "recorder_witness_identity_insert": """CREATE TRIGGER recorder_witness_identity_insert
        AFTER INSERT ON callback_observation_identity BEGIN
        UPDATE recorder_checkpoint_witness_state
        SET receive_identity_ns=NEW.receive_identity_ns
        WHERE singleton=1 AND valid=1 AND receive_identity_ns < NEW.receive_identity_ns;
        END""",
}
for _table, _kind in (("data_catalog", "event"), ("callback_observation_identity", "identity")):
    for _operation in ("UPDATE", "DELETE"):
        _name = f"recorder_witness_{_kind}_{_operation.lower()}"
        _WITNESS_TRIGGERS[_name] = f"""CREATE TRIGGER {_name}
            AFTER {_operation} ON {_table} BEGIN
            UPDATE recorder_checkpoint_witness_state SET valid=0 WHERE singleton=1;
            END"""


def _normalized_sql(value: str) -> str:
    return " ".join(value.split()).lower().rstrip(";")


def _witness_schema_valid(db: sqlite3.Connection) -> bool:
    rows = dict(db.execute(
        "SELECT name,sql FROM sqlite_master WHERE type='trigger' AND name LIKE 'recorder_witness_%'"
    ))
    return all(name in rows and _normalized_sql(rows[name] or "") == _normalized_sql(sql)
               for name, sql in _WITNESS_TRIGGERS.items())


def read_checkpoint_witness(db: sqlite3.Connection, *, source: str, timeframe: str) -> tuple[int, int] | None:
    """Read independently maintained exact maxima in the caller's WAL snapshot.

    No event/identity rows are queried. Missing metadata, changed triggers or
    a destructive mutation require exact offline/isolated verification.
    """
    if not _witness_schema_valid(db):
        return None
    try:
        state = db.execute(
            f"SELECT schema_version, valid, all_streams, receive_identity_ns FROM {_WITNESS_STATE} WHERE singleton=1"
        ).fetchone()
        if (state is None or state[0] != CHECKPOINT_SCHEMA_VERSION or state[1] != 1
                or state[2] not in (0, 1) or type(state[3]) is not int or state[3] < 0):
            return None
        row = db.execute(
            f"SELECT sequence FROM {_WITNESS_SEQUENCES} WHERE source=? AND timeframe=?",
            (source, timeframe),
        ).fetchone()
        # For migrated populated shards only explicitly seeded streams qualify.
        if row is None:
            return None
        if type(row[0]) is not int or row[0] < 0:
            return None
        return row[0], state[3]
    except sqlite3.Error:
        return None


def initialize_checkpoint_witness(
    db: sqlite3.Connection, *, empty: bool = False, source: str = "", timeframe: str = "",
    sequence: int = 0, receive_identity_ns: int = 0,
) -> None:
    """Install a v2 witness only under a writer transaction on empty/offline shards.

    Offline caller must obtain exact floors under the SAME BEGIN IMMEDIATE.
    Existing v1 metadata is never sufficient to initialize the witness.
    """
    if not db.in_transaction:
        raise RuntimeError("checkpoint witness requires a writer transaction")
    if empty:
        if (db.execute("SELECT 1 FROM data_catalog LIMIT 1").fetchone() is not None
                or db.execute("SELECT 1 FROM callback_observation_identity LIMIT 1").fetchone() is not None):
            raise ValueError("cannot initialize empty witness on populated shard")
    elif not source or not timeframe:
        raise ValueError("offline witness requires an exact stream floor")
    db.execute(f"""CREATE TABLE IF NOT EXISTS {_WITNESS_STATE} (
        singleton INTEGER PRIMARY KEY CHECK(singleton=1), schema_version INTEGER NOT NULL,
        valid INTEGER NOT NULL CHECK(valid IN (0,1)), all_streams INTEGER NOT NULL CHECK(all_streams IN (0,1)),
        receive_identity_ns INTEGER NOT NULL CHECK(receive_identity_ns>=0))""")
    db.execute(f"""CREATE TABLE IF NOT EXISTS {_WITNESS_SEQUENCES} (
        source TEXT NOT NULL, timeframe TEXT NOT NULL, sequence INTEGER NOT NULL CHECK(sequence>=0),
        PRIMARY KEY(source,timeframe))""")
    # Rebuild metadata only on explicitly safe maintenance, never on startup
    # of an already populated live file. No event rows or spool are changed.
    for name, sql in _WITNESS_TRIGGERS.items():
        db.execute(f"DROP TRIGGER IF EXISTS {name}")
        db.execute(sql)
    db.execute(f"DELETE FROM {_WITNESS_SEQUENCES}")
    db.execute(f"DELETE FROM {_WITNESS_STATE}")
    db.execute(f"INSERT INTO {_WITNESS_STATE} VALUES(1,?,?,?,?)",
               (CHECKPOINT_SCHEMA_VERSION, 1, int(empty), receive_identity_ns))
    if not empty:
        db.execute(f"INSERT INTO {_WITNESS_SEQUENCES} VALUES(?,?,?)", (source, timeframe, sequence))


def checkpoint_receive_floor_for_write(db: sqlite3.Connection) -> int:
    """Global receive floor for already provisioned shards (cheap writer lookup)."""
    try:
        row = db.execute(f"SELECT receive_identity_ns FROM {_WITNESS_STATE} WHERE singleton=1 AND valid=1").fetchone()
        return int(row[0]) if row is not None else 0
    except sqlite3.OperationalError as exc:
        if "no such table" not in str(exc).lower():
            raise
        return 0
