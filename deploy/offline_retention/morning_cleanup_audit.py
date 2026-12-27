"""Manual local shard audit; never grants deletion/retirement authority.

Does not contact Drive, schedule work, reopen a writer, reset a checkpoint,
or use the journal owner. An immutable SQLite read is merely provisional:
even an apparently stable shard needs a separately verified archive, roster,
consumer checkpoints and an exclusive owner lease before any retirement.
"""
import argparse
from contextlib import closing
from datetime import date, datetime
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import time
from zoneinfo import ZoneInfo

BASE = Path("/opt/Algo-Trading/backend")
PATTERN = re.compile(r"shared_index_observations_(\d{4})_(\d{2})_(\d{2})\.sqlite3")
IST = ZoneInfo("Asia/Kolkata")


def _stamp(path):
    st = path.lstat()
    if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:
        raise ValueError("UNSAFE_IDENTITY")
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


def _sidecar(path):
    return any(os.path.lexists(str(path) + suffix) for suffix in ("-wal", "-shm", "-journal"))


def _open_handle(stamp, deadline):
    try:
        for proc in Path("/proc").glob("[0-9]*"):
            if time.monotonic() >= deadline:
                return "AUDIT_BUDGET_EXHAUSTED"
            try:
                for fd in (proc / "fd").iterdir():
                    if time.monotonic() >= deadline:
                        return "AUDIT_BUDGET_EXHAUSTED"
                    try:
                        info = fd.stat()
                    except FileNotFoundError:
                        continue
                    if (info.st_dev, info.st_ino) == stamp[:2]:
                        return "DATABASE_OPEN_BY_PROCESS"
            except FileNotFoundError:
                continue
    except OSError:
        return "PROCESS_FD_SCAN_INCOMPLETE"
    return None


def audit(base=BASE, *, today=None, max_seconds=10):
    if type(max_seconds) is not int or not 1 <= max_seconds <= 60:
        raise ValueError("max_seconds must be between 1 and 60")
    base = Path(base)
    today = today or datetime.now(IST).date()
    deadline = time.monotonic() + max_seconds
    result = {"mode": "MANUAL_READ_ONLY", "deletion_authorized": False,
              "eligible": [], "blocked": [], "latest": None}
    if base.is_symlink() or not base.is_dir():
        result["blocked"].append({"reason": "INVALID_BASE"})
        return result
    shards = []
    for path in sorted(base.glob("shared_index_observations_*.sqlite3")):
        match = PATTERN.fullmatch(path.name)
        try:
            day = date(*(int(v) for v in match.groups())) if match else None
        except ValueError:
            day = None
        if day is None:
            result["blocked"].append({"file": path.name, "reason": "INVALID_DATE"})
        else:
            shards.append((day, path))
    shards.sort(reverse=True)
    if not shards:
        result["blocked"].append({"reason": "NO_SHARDS"})
        return result
    result["latest"] = shards[0][1].name
    for day, path in shards:
        info = {"file": path.name}
        reason = "RETIRE_PROVENANCE_NOT_VERIFIED"
        try:
            if day >= today or day == shards[0][0]:
                reason = "LATEST_OR_TODAY"
            elif time.monotonic() >= deadline:
                reason = "AUDIT_BUDGET_EXHAUSTED"
            else:
                stamp = _stamp(path)
                if _sidecar(path):
                    reason = "SQLITE_SIDECAR_PRESENT"
                elif (blocker := _open_handle(stamp, deadline)):
                    reason = blocker
                else:
                    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro&immutable=1",
                                                 uri=True, timeout=0.2)) as db:
                        db.execute("PRAGMA query_only=ON")
                        db.set_progress_handler(lambda: int(time.monotonic() >= deadline), 1000)
                        if db.execute("PRAGMA quick_check(1)").fetchone() != ("ok",):
                            reason = "DATABASE_UNVERIFIED"
                        else:
                            rows, high = db.execute("SELECT count(*),max(sequence) FROM data_catalog").fetchone()
                            if rows <= 0 or type(high) is not int or high <= 0:
                                reason = "DATABASE_UNVERIFIED"
                            else:
                                info.update(rows=rows, max_sequence=high)
                    if _sidecar(path) or _stamp(path) != stamp:
                        reason = "IDENTITY_CHANGED_OR_SIDECAR"
                    elif time.monotonic() >= deadline:
                        reason = "AUDIT_BUDGET_EXHAUSTED"
        except ValueError:
            reason = "UNSAFE_IDENTITY"
        except (OSError, sqlite3.Error):
            reason = "DATABASE_UNVERIFIED"
        result["blocked"].append({**info, "reason": reason})
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--max-seconds", type=int, default=10)
    args = parser.parse_args()
    print(json.dumps(audit(max_seconds=args.max_seconds), sort_keys=True))
