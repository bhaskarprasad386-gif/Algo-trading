"""Bounded read-only audit of the shared replay ledger, shards and consumer cursor.

Does not open multi-GB shard contents, acquire writer leases, change the roster,
advance checkpoints, or authorize cleanup. Standalone stdlib CLI for VPS audits.
"""
from __future__ import annotations

import argparse
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import stat

MAX_SHARDS = 366
MAX_CONSUMERS = 1024


def _open_readonly(path: Path) -> sqlite3.Connection:
    if not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError("metadata path is not a regular file")
    db = sqlite3.connect(path.absolute().as_uri() + "?mode=ro", uri=True, timeout=2)
    try:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        return db
    except BaseException:
        db.close()
        raise


def _table(db, name):
    return db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
    ).fetchone() is not None


def inspect_replay(journal_base: str | Path) -> dict:
    base = Path(journal_base).absolute()
    ledger = base.with_name(f"{base.stem}_arrival_sequence.sqlite3")
    checkpoint = Path(str(base) + ".consumer-checkpoints.sqlite3")
    report = {
        "status": "REVIEW_REQUIRED",
        "roster_state": "UNKNOWN",
        "shards": [],
        "unregistered_shards": [],
        "consumers": [],
        "reserved_sequence": None,
        "errors": [],
        "cleanup_authorized": False,
        "snapshot_atomic_across_stores": False,
    }
    known = set()
    consumer_names = set()
    try:
        with closing(_open_readonly(ledger)) as db:
            if _table(db, "arrival_sequence"):
                row = db.execute(
                    "SELECT last_sequence FROM arrival_sequence WHERE source=? AND timeframe=?",
                    ("shared-index-runner", "tick"),
                ).fetchone()
                if row:
                    report["reserved_sequence"] = row[0]
            meta = _table(db, "shared_replay_roster_state")
            roster = _table(db, "shared_replay_shard_roster")
            if not meta and not roster:
                report["roster_state"] = "NOT_ENROLLED"
            elif not meta or not roster:
                report["roster_state"] = "INVALID"
                report["errors"].append("INCOMPLETE_ROSTER")
            else:
                state = db.execute(
                    "SELECT version, stream_id, healthy FROM shared_replay_roster_state WHERE singleton=1"
                ).fetchone()
                stream = db.execute(
                    "SELECT stream_id FROM arrival_stream_identity WHERE singleton=1"
                ).fetchone() if _table(db, "arrival_stream_identity") else None
                rows = db.execute(
                    "SELECT name, device, inode, proof_floor FROM shared_replay_shard_roster "
                    "ORDER BY name LIMIT ?", (MAX_SHARDS + 1,),
                ).fetchall()
                if (state is None or stream is None or state[:2] != (1, stream[0])
                        or state[2] not in (0, 1) or len(rows) > MAX_SHARDS):
                    report["roster_state"] = "INVALID"
                    report["errors"].append("ROSTER_IDENTITY_OR_CAPACITY_INVALID")
                else:
                    report["roster_state"] = "HEALTHY" if state[2] else "POISONED"
                    for name, device, inode, floor in rows:
                        if (not isinstance(name, str) or not name or len(name) > 255
                                or Path(name).name != name or name in (".", "..")
                                or type(device) is not int or device < 0
                                or type(inode) is not int or inode <= 0
                                or type(floor) is not int or floor < 0 or name in known):
                            report["errors"].append("INVALID_ROSTER_ENTRY")
                            continue
                        known.add(name)
                        path = base.parent / name
                        item = {"name": name, "proof_floor": floor, "identity": "UNKNOWN",
                                "verified_copy_receipts": 0}
                        try:
                            info = path.lstat()
                            if not stat.S_ISREG(info.st_mode):
                                item["identity"] = "NOT_REGULAR"
                            elif (info.st_dev, info.st_ino) == (device, inode):
                                item["identity"] = "MATCH"
                            else:
                                item["identity"] = "REPLACED"
                        except FileNotFoundError:
                            item["identity"] = "MISSING"
                        except OSError:
                            item["identity"] = "UNREADABLE"
                        if _table(db, "shared_replay_verified_archives"):
                            item["verified_copy_receipts"] = db.execute(
                                "SELECT COUNT(*) FROM shared_replay_verified_archives "
                                "WHERE shard_name=? AND state='COPY_VERIFIED_SOURCE_RETAINED'",
                                (name,),
                            ).fetchone()[0]
                        report["shards"].append(item)
    except (OSError, sqlite3.Error, ValueError) as exc:
        report["errors"].append("LEDGER_" + type(exc).__name__)

    # Stat only; an unenrolled file may be a legitimate empty shard created
    # before intent registration. Do not label it corrupt or authorize deletion.
    paths = set(base.parent.glob(f"{base.stem}_????_??_??{base.suffix or '.sqlite3'}"))
    if base.exists() or base.is_symlink():
        paths.add(base)
    if len(paths) > MAX_SHARDS:
        report["errors"].append("SHARD_INVENTORY_CAPACITY_EXCEEDED")
    for path in paths:
        try:
            if not stat.S_ISREG(path.lstat().st_mode):
                report["errors"].append("NON_REGULAR_SHARD")
        except OSError:
            report["errors"].append("UNREADABLE_SHARD")
    report["unregistered_shards"] = sorted(p.name for p in paths if p.name not in known)

    try:
        with closing(_open_readonly(checkpoint)) as db:
            rows = db.execute(
                "SELECT consumer_name, sequence, updated_at_ns FROM shared_index_consumer_checkpoints "
                "ORDER BY consumer_name LIMIT ?", (MAX_CONSUMERS + 1,),
            ).fetchall()
            if len(rows) > MAX_CONSUMERS:
                report["errors"].append("CONSUMER_CAPACITY_EXCEEDED")
            for name, cursor, updated in rows[:MAX_CONSUMERS]:
                reserved = report["reserved_sequence"]
                if (not isinstance(name, str) or not name or name in consumer_names
                        or type(cursor) is not int or cursor < 0
                        or type(updated) is not int or updated < 0):
                    report["errors"].append("INVALID_CONSUMER_CHECKPOINT")
                if type(reserved) is int and type(cursor) is int and cursor > reserved:
                    report["errors"].append("CHECKPOINT_AHEAD_OF_RESERVED_SEQUENCE")
                consumer_names.add(name)
                report["consumers"].append({
                    "name": name, "checkpoint_sequence": cursor, "updated_at_ns": updated,
                    "reserved_sequence_lag": max(0, reserved - cursor)
                    if type(reserved) is int and type(cursor) is int else None,
                })
    except (OSError, sqlite3.Error, ValueError) as exc:
        report["errors"].append("CHECKPOINT_" + type(exc).__name__)

    if report["reserved_sequence"] is None:
        report["errors"].append("RESERVED_SEQUENCE_UNAVAILABLE")
    elif type(report["reserved_sequence"]) is not int or report["reserved_sequence"] < 0:
        report["errors"].append("INVALID_RESERVED_SEQUENCE")

    if (report["errors"] or report["roster_state"] in {"POISONED", "INVALID", "UNKNOWN"}
            or any(s["identity"] != "MATCH" for s in report["shards"])):
        report["status"] = "BLOCKED"
    elif report["roster_state"] == "HEALTHY" and not report["unregistered_shards"]:
        report["status"] = "INVENTORY_MATCH"
    return report


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--journal-base", required=True)
    args = parser.parse_args()
    report = inspect_replay(args.journal_base)
    print(json.dumps(report, sort_keys=True))
    return 0 if report["status"] == "INVENTORY_MATCH" else 1


if __name__ == "__main__":
    raise SystemExit(main())
