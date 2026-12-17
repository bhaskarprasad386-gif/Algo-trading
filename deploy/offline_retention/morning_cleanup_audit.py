#!/usr/bin/env python3
"""Fail-closed, read-only morning archive eligibility audit.

This is intentionally NOT a deletion worker. No SQLite checkpoint, restart,
unlink, or rclone mutation is performed. A future retire worker must independently
revalidate every condition under an exclusive lease.
"""
import argparse
import time
import datetime as dt
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import importlib.util

_PROOF_PATH = Path(__file__).with_name('morning_progress_proof.py')
_PROOF_SPEC = importlib.util.spec_from_file_location('morning_progress_proof', _PROOF_PATH)
_PROOF_MODULE = importlib.util.module_from_spec(_PROOF_SPEC)
_PROOF_SPEC.loader.exec_module(_PROOF_MODULE)
verify_progress = _PROOF_MODULE.verify_progress
_EVIDENCE_SPEC = importlib.util.spec_from_file_location(
    'morning_physical_evidence', Path(__file__).with_name('morning_physical_evidence.py'))
_EVIDENCE_MODULE = importlib.util.module_from_spec(_EVIDENCE_SPEC)
_EVIDENCE_SPEC.loader.exec_module(_EVIDENCE_MODULE)
verify_physical_evidence = _EVIDENCE_MODULE.verify_physical_evidence
from zoneinfo import ZoneInfo

BASE = Path("/opt/Algo-Trading/backend")
PREFIX = "shared_index_observations"
IST = ZoneInfo("Asia/Kolkata")
PATTERN = re.compile(r"shared_index_observations_(\d{4})_(\d{2})_(\d{2})\.sqlite3")

def open_handle_status(path):
    """Return a conservative reason if any process holds the same inode."""
    try:
        identity = path.stat()
        for proc in Path("/proc").glob("[0-9]*"):
            try:
                handles = list((proc / "fd").iterdir())
            except FileNotFoundError:
                continue
            except (PermissionError, OSError):
                return "PROCESS_FD_SCAN_INCOMPLETE"
            for fd in handles:
                try:
                    info = fd.stat()
                except FileNotFoundError:
                    continue
                except (PermissionError, OSError):
                    return "PROCESS_FD_SCAN_INCOMPLETE"
                if (info.st_dev, info.st_ino) == (identity.st_dev, identity.st_ino):
                    return "DATABASE_OPEN_BY_PROCESS"
    except OSError:
        return "PROCESS_FD_SCAN_INCOMPLETE"
    return None


def audit(now=None, base=BASE, *, verify_archive=False):
    now = now or dt.datetime.now(IST)
    result = {"time_ist": now.isoformat(), "mode": "READ_ONLY_NO_DELETION",
              "eligible": [], "blocked": [], "latest": None}
    if now.weekday() >= 5 or not (dt.time(5, 30) <= now.time() < dt.time(6, 30)):
        result["blocked"].append({"reason": "OUTSIDE_MORNING_WINDOW"})
        return result
    cutoff = now.replace(hour=6, minute=30, second=0, microsecond=0)
    deadline = time.monotonic() + (cutoff - now).total_seconds()
    shards = []
    for p in base.glob(PREFIX + "_*.sqlite3"):
        m = PATTERN.fullmatch(p.name)
        if not m:
            continue
        try:
            day = dt.date(*(int(v) for v in m.groups()))
            st = p.lstat()
            if day > now.date() or not stat.S_ISREG(st.st_mode) or st.st_nlink != 1:
                result["blocked"].append({"file": p.name, "reason": "UNSAFE_IDENTITY"})
                continue
            shards.append((day, p))
        except (ValueError, OSError):
            result["blocked"].append({"file": p.name, "reason": "UNREADABLE_IDENTITY"})
    shards.sort(reverse=True)
    if not shards:
        result["blocked"].append({"reason": "NO_SHARDS"})
        return result
    result["latest"] = shards[0][1].name
    for day, p in shards:
        if day == shards[0][0] or day >= now.date():
            result["blocked"].append({"file": p.name, "reason": "LATEST_OR_TODAY"})
            continue
        if any(os.path.lexists(str(p) + suffix) for suffix in ("-wal", "-shm", "-journal")):
            result["blocked"].append({"file": p.name, "reason": "SQLITE_SIDECAR_PRESENT"})
            continue
        handle_blocker = open_handle_status(p)
        if handle_blocker:
            result["blocked"].append({"file": p.name, "reason": handle_blocker})
            continue
        try:
            with sqlite3.connect(p.as_uri() + "?mode=ro&immutable=1", uri=True, timeout=0.2) as db:
                db.execute("pragma query_only=on")
                if db.execute("pragma integrity_check(1)").fetchone() != ("ok",):
                    raise ValueError("INTEGRITY_FAILURE")
                rows, high = db.execute("select count(*), max(sequence) from data_catalog").fetchone()
                if rows <= 0:
                    raise ValueError("EMPTY_SHARD")
        except (sqlite3.Error, ValueError, OSError) as exc:
            result["blocked"].append({"file": p.name, "reason": "DATABASE_UNVERIFIED", "detail": str(exc)})
            continue
        proof = verify_progress(base, high)
        if not proof["ok"]:
            result["blocked"].append({"file": p.name, "reason": "CONTROL_PROOF_FAILED",
                                      "detail": proof["reason"]})
            continue
        # Explicit opt-in: remote readback can be expensive and is capped by
        # the remaining pre-market window. No deletion is ever authorized here.
        if verify_archive:
            budget = min(900, int(deadline - time.monotonic()))
            if budget <= 0:
                result["blocked"].append({"file": p.name, "reason": "MORNING_WINDOW_EXHAUSTED"})
                continue
            archive = verify_physical_evidence(p, expected_rows=rows, timeout=budget)
            if not archive["ok"]:
                result["blocked"].append({"file": p.name, "reason": "PHYSICAL_EVIDENCE_FAILED",
                                          "detail": archive["reason"]})
                continue
            result["blocked"].append({"file": p.name, "reason": "ARCHIVE_VERIFIED_RETIRE_LEASE_REQUIRED",
                                      "rows": rows, "manifest": archive["manifest"]})
            continue
        result["blocked"].append({"file": p.name, "reason": "RETIRE_PROVENANCE_NOT_VERIFIED",
                                  "rows": rows})
    return result

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--verify-physical-evidence", action="store_true",
                        help="Read back exact matching archives for candidates passing local checks")
    args = parser.parse_args()
    print(json.dumps(audit(verify_archive=args.verify_physical_evidence), sort_keys=True))

