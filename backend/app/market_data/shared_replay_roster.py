"""Durable independent shard inventory in the FULL-sync arrival ledger.

One intent per shard is committed BEFORE that shard can receive shared
observations. No per-tick or per-batch roster write for registered shards.
Missing/replaced known files poison the optional external replay permanently;
no automatic inventory rebuild can bless missing history.
"""
from __future__ import annotations

from pathlib import Path
import sqlite3
import stat

ROSTER_VERSION = 1
MAX_SHARDS = 366
META = "shared_replay_roster_state"
ROSTER = "shared_replay_shard_roster"


class ReplayRosterError(RuntimeError):
    pass


def identity(path: Path, floor: int | None) -> tuple[int, int, int]:
    info = path.lstat()
    if (not stat.S_ISREG(info.st_mode) or type(floor) is not int
            or floor < 0 or info.st_ino <= 0):
        raise ReplayRosterError("invalid shard identity or receipt coverage")
    return info.st_dev, info.st_ino, floor


def _schema(db):
    return {row[0] for row in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name IN (?,?)", (META, ROSTER),
    )}


def read_roster(db: sqlite3.Connection, stream: str):
    """Return (healthy, inventory), or None for genuine pre-roster ledgers."""
    names = _schema(db)
    if not names:
        return None
    if names != {META, ROSTER}:
        raise ReplayRosterError("incomplete durable replay roster")
    row = db.execute(f"SELECT version,stream_id,healthy FROM {META} WHERE singleton=1").fetchone()
    if row is None or row[:2] != (ROSTER_VERSION, stream) or row[2] not in (0, 1):
        raise ReplayRosterError("durable replay roster identity mismatch")
    rows = db.execute(
        f"SELECT name,device,inode,proof_floor FROM {ROSTER} LIMIT ?", (MAX_SHARDS + 1,),
    ).fetchall()
    if len(rows) > MAX_SHARDS:
        raise ReplayRosterError("durable replay roster capacity exceeded")
    result = {}
    for name, dev, ino, floor in rows:
        if (not isinstance(name, str) or not name or len(name) > 255 or
                Path(name).name != name or name in {".", ".."} or
                type(dev) is not int or dev < 0 or type(ino) is not int or ino <= 0 or
                type(floor) is not int or floor < 0 or name in result):
            raise ReplayRosterError("invalid replay roster entry")
        result[name] = (dev, ino, floor)
    return row[2] == 1, result


def poison(db: sqlite3.Connection):
    db.execute(f"UPDATE {META} SET healthy=0 WHERE singleton=1")


def initialize(db: sqlite3.Connection, stream: str, baseline: dict, *, valid: bool):
    """Only the very first activation can enroll pre-existing nonempty shards.

    baseline maps name -> (maximum, (device, inode, proof_floor)). Unknown empty
    shards can exist after a crash before intent registration; they are enrolled
    at their first write. Unknown nonempty shards fence replay on restart.
    """
    db.execute("BEGIN IMMEDIATE")
    existing = read_roster(db, stream)
    if existing is None:
        db.execute(f"""CREATE TABLE {META}(
            singleton INTEGER PRIMARY KEY CHECK(singleton=1), version INTEGER NOT NULL,
            stream_id TEXT NOT NULL, healthy INTEGER NOT NULL CHECK(healthy IN (0,1))
        )""")
        db.execute(f"""CREATE TABLE {ROSTER}(
            name TEXT PRIMARY KEY, device INTEGER NOT NULL, inode INTEGER NOT NULL,
            proof_floor INTEGER NOT NULL CHECK(proof_floor>=0)
        )""")
        valid = valid and len(baseline) <= MAX_SHARDS
        db.execute(f"INSERT INTO {META} VALUES(1,?,?,?)", (ROSTER_VERSION, stream, int(valid)))
        if valid:
            db.executemany(f"INSERT INTO {ROSTER} VALUES(?,?,?,?)",
                           ((name, *value) for name, (_, value) in baseline.items()))
        return valid, {name: value for name, (_, value) in baseline.items()} if valid else {}
    healthy, known = existing
    valid = valid and healthy
    if valid:
        valid = all(baseline.get(name, (None, None))[1] == value
                    for name, value in known.items())
        valid = valid and all(name in known or maximum == 0
                              for name, (maximum, _) in baseline.items())
    if not valid:
        poison(db)
    return valid, known


def register(db: sqlite3.Connection, stream: str, additions: dict):
    db.execute("BEGIN IMMEDIATE")
    current = read_roster(db, stream)
    if current is None or not current[0]:
        raise ReplayRosterError("durable replay roster unavailable")
    known = current[1]
    if len(known.keys() | additions.keys()) > MAX_SHARDS:
        poison(db)
        return False
    for name, value in additions.items():
        if name in known and known[name] != value:
            poison(db)
            return False
    db.executemany(f"INSERT OR IGNORE INTO {ROSTER} VALUES(?,?,?,?)",
                   ((name, *value) for name, value in additions.items()))
    return True

ARCHIVES = "shared_replay_verified_archives"
MAX_ARCHIVES = 4096


def record_verified_archive(db: sqlite3.Connection, stream: str, seal: dict, seal_hash: str):
    """Append a verified copy receipt, never a deletion/retirement grant.

    Called offline under the feed-owner lease only, after the file and seal
    have been durably published. A crash before this transaction is retried
    using the verified on-disk seal.
    """
    db.execute("BEGIN IMMEDIATE")
    current = read_roster(db, stream)
    name = seal["source"]
    expected = (seal["source_device"], seal["source_inode"], seal["report"]["proof_floor"])
    if current is None or not current[0] or current[1].get(name) != expected:
        raise ReplayRosterError("archive source no longer matches healthy roster")
    db.execute(f"""CREATE TABLE IF NOT EXISTS {ARCHIVES}(
        shard_name TEXT NOT NULL, seal_sha256 TEXT NOT NULL,
        artifact_sha256 TEXT NOT NULL, logical_sha256 TEXT NOT NULL,
        records INTEGER NOT NULL, max_sequence INTEGER NOT NULL,
        state TEXT NOT NULL CHECK(state='COPY_VERIFIED_SOURCE_RETAINED'),
        PRIMARY KEY(shard_name,seal_sha256)
    )""")
    values = (name, seal_hash, seal["sha256"], seal["report"]["logical_sha256"],
              seal["report"]["records"], seal["report"]["max_sequence"],
              "COPY_VERIFIED_SOURCE_RETAINED")
    row = db.execute(f"SELECT * FROM {ARCHIVES} WHERE shard_name=? AND seal_sha256=?",
                     (name, seal_hash)).fetchone()
    if row is not None:
        if row != values:
            raise ReplayRosterError("archive registry evidence differs")
        return
    if db.execute(f"SELECT COUNT(*) FROM {ARCHIVES}").fetchone()[0] >= MAX_ARCHIVES:
        raise ReplayRosterError("archive registration capacity exceeded")
    db.execute(f"INSERT INTO {ARCHIVES} VALUES(?,?,?,?,?,?,?)", values)
