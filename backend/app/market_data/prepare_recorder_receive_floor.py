"""Manual offline provisioning of the recorder receive-identity floor index.

Default action is schema inventory only. No service lifecycle, replay, archive
or spool mutations. Applying requires the production broker-owner and recorder
spool leases to be free, and must be done in an approved maintenance window.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager, ExitStack, closing
import fcntl
import os
from pathlib import Path
import shutil
import sqlite3
from time import monotonic

from .feed_owner_lease import PRODUCTION_FEED_OWNER_LOCK
from .recorder_startup_watermarks import (
    RECEIVE_FLOOR_INDEX, RECEIVE_FLOOR_INDEX_SQL, has_receive_floor_index,
)


def _shards(base: Path) -> tuple[Path, ...]:
    candidates = ([base] if base.exists() else []) + sorted(
        base.parent.glob(f"{base.stem}_????_??_??{base.suffix or '.sqlite3'}")
    )
    if not candidates:
        raise RuntimeError("no journal shards found")
    for path in candidates:
        if path.is_symlink() or not path.is_file():
            raise RuntimeError(f"not a regular journal database: {path}")
    return tuple(candidates)


@contextmanager
def _offline_lease(path: Path):
    # Do not create, replace or unlink a lock inode. A missing lease is not
    # proof of offline ownership. Match the existing owner's flock protocol.
    fd = os.open(path, os.O_RDWR | os.O_CLOEXEC | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise RuntimeError(f"active owner; offline index provisioning refused: {path}") from exc
        yield
    finally:
        os.close(fd)


def _status(db: sqlite3.Connection) -> str:
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                  "AND name='callback_observation_identity'").fetchone() is None:
        return "NO_IDENTITY_TABLE"
    if has_receive_floor_index(db):
        return "INDEXED"
    if db.execute("SELECT 1 FROM sqlite_master WHERE type='index' AND name=?",
                  (RECEIVE_FLOOR_INDEX,)).fetchone():
        return "CONFLICTING_INDEX"
    return "NEEDS_INDEX"


def inventory(base: Path) -> list[tuple[str, str]]:
    results = []
    for path in _shards(base):
        with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True, timeout=0)) as db:
            db.execute("PRAGMA query_only=ON")
            results.append((str(path), _status(db)))
    return results


def _provision(path: Path) -> tuple[str, str]:
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=rw", uri=True, timeout=0)) as db:
        db.execute("PRAGMA synchronous=FULL")
        # Reserve a writer before inspecting/building; no wait behind an
        # unrelated SQLite writer. Transactional DDL either commits in full or
        # rolls back, including if interrupted or the disk is exhausted.
        db.execute("BEGIN IMMEDIATE")
        try:
            status = _status(db)
            if status == "CONFLICTING_INDEX":
                raise RuntimeError(f"conflicting receive-floor index: {path}; manual review required")
            if status == "NEEDS_INDEX":
                wal = Path(str(path) + "-wal")
                size = path.stat().st_size + (wal.stat().st_size if wal.exists() else 0)
                # Conservative guard, not an estimate of exact index size.
                # Allow room for index, SQLite sort temporaries and WAL pages.
                if shutil.disk_usage(path.parent).free < 2 * size + 1024**3:
                    raise RuntimeError(f"insufficient conservative free space for offline index: {path}")
                db.execute(RECEIVE_FLOOR_INDEX_SQL)
                if not has_receive_floor_index(db):
                    raise RuntimeError(f"created index failed schema verification: {path}")
                status = "CREATED"
            db.commit()
            return str(path), status
        except BaseException:
            db.rollback()
            raise


def provision_offline(base: Path, *, feed_owner_lock: Path) -> list[tuple[str, str]]:
    """Caller must supply the actual configured feed lock; CLI pins production."""
    with ExitStack() as locks:
        locks.enter_context(_offline_lease(feed_owner_lock))
        locks.enter_context(_offline_lease(Path(str(base) + ".spool.owner.lock")))
        # Discover only after holding both leases. No index writes if either
        # owner is active; retain both leases until every transaction ends.
        results = []
        for path in _shards(base):
            start = monotonic()
            result = _provision(path)
            print(f"{result[0]}: {result[1]} ({monotonic() - start:.3f}s)", flush=True)
            results.append(result)
        return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--journal", required=True, type=Path,
                        help="actual configured shared-index journal base path")
    parser.add_argument("--apply-offline", action="store_true",
                        help="explicit maintenance-window index writes; refuses active owners")
    args = parser.parse_args()
    if args.apply_offline:
        provision_offline(args.journal.absolute(), feed_owner_lock=Path(PRODUCTION_FEED_OWNER_LOCK))
    else:
        for path, status in inventory(args.journal.absolute()):
            print(f"{path}: {status}", flush=True)


if __name__ == "__main__":
    main()
