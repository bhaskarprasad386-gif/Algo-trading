"""Explicit research worker. No scheduling, order placement or live-service changes."""
import argparse
from collections import Counter
from contextlib import closing
from datetime import date, datetime
import hashlib
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import time

from app.backtesting.drive_catalog_refresh import RefreshDeferred
from app.backtesting.drive_parquet import publication_lock, VerificationError
from app.backtesting.journal_audit import IST, RESERVE
from app.backtesting.journal_daily import run_daily
from app.backtesting.journal_scratch import recover_scratch
from app.backtesting.systemd_backup_guard import SystemdBackupIdleGuard
from .archive_registry import discover, metadata
from .certification import run
from .data_gateway import BlockCache, DownloadLimitExceeded


def operational_alert(state, message, notifier, recipient):
    if not recipient or not notifier.configured:
        return "UNCONFIGURED"
    digest = hashlib.sha256((recipient+"\0"+message).encode()).hexdigest()
    folder = Path(state)/"history-alerts"
    folder.mkdir(mode=0o700, exist_ok=True)
    with publication_lock(folder), closing(sqlite3.connect(folder/"sent.db")) as db:
        db.execute("CREATE TABLE IF NOT EXISTS sent(id TEXT PRIMARY KEY)")
        if db.execute("SELECT 1 FROM sent WHERE id=?", (digest,)).fetchone():
            return "UNCHANGED"
        try:
            if notifier.send_text(recipient, message) is not True:
                return "FAILED"
        except Exception:
            return "FAILED"
        with db:
            db.execute("INSERT INTO sent VALUES (?)", (digest,))
    return "SENT"


def execute(args, guard):
    if args.action == "publish":
        report = run_daily(args.state, guard=guard, max_sessions=args.limit)
        gaps = [d for d, r in report["completed"].items()
                if (r.get("core_minutes") or {}).get("status") in ("GAPS", "ROSTER_REVIEW")]
        return report, dict(pending=len(report["pending"]), coverage_warnings=len(gaps),
                            recovered=len(report["recovered"]),
                            calendar_days_remaining=report["calendar_days_remaining"],
                            attempted=len(report["attempted"]), deferred=len(report["deferred"]),
                            review=len(report["review"]),
                            low_disk_sessions=len(report.get("storage", {})),
                            completed=len(report["completed"]), target=report["target"])
    if args.action == "inventory":
        report = discover(args.start, args.end, guard)
        quota = json.loads(metadata(["rclone", "about", "gdrive:", "--json"], guard, 65536))
        report["drive_bytes"] = {k:quota.get(k) for k in ("used","free","total")}
        return report, dict(missing=len(report["missing"]), unassigned=len(report["unassigned"]),
                            drive_free=quota.get("free"))
    options = json.loads(args.spec.read_bytes()) if args.spec else {}
    cache = BlockCache(args.state, max_download_bytes=args.max_download_bytes)
    try:
        report = run(args.state, start=args.start, end=args.end, guard=guard,
                     scopes=options.get("scopes", {}), pins=options.get("pins"),
                     max_sessions=args.limit, cache=cache)
        summary = dict(report["counts"])
        if report.get("download_blocked_day"):
            summary.update(error=report["download_blocked_reason"],
                           download_blocked_day=report["download_blocked_day"],
                           completed_this_run=report["processed"])
        # Only aggregate reason codes go to optional operational notifications.
        reasons = Counter()
        for item in report.get("days", {}).values():
            reasons.update(item.get("reasons", {}).keys())
            if item.get("reason"):
                reasons[item["reason"]] += 1
        if reasons:
            summary["days_by_reason"] = dict(reasons)
    except DownloadLimitExceeded:
        report = {}
        summary = dict(error="DOWNLOAD_LIMIT_EXCEEDED")
    summary.update(max_download_bytes=cache.max_download_bytes,
                   requested_bytes=cache.requested_bytes,
                   verified_download_bytes=cache.download_bytes, cache_hits=cache.hits)
    return report, summary


def backup_health(units):
    """Read only coarse state. Never reset a failure or interact with a running job."""
    states = {}
    for unit in units:
        try:
            proc = subprocess.run(["systemctl","show",unit,"-p","ActiveState","--value"],
                                  timeout=5, capture_output=True, text=True, check=True)
            status = proc.stdout.strip()
        except (OSError, subprocess.SubprocessError):
            status = "unknown"
        states[unit] = status if status in ("active","inactive","failed","activating",
                                          "deactivating") else "unknown"
    return states


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=["inventory", "publish", "certify"])
    parser.add_argument("--state", type=Path, required=True)
    parser.add_argument("--backup-unit", action="append", required=True)
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--spec", type=Path)
    parser.add_argument("--limit", type=int, default=10)
    parser.add_argument("--max-download-bytes", type=int,
                        help="certify only, zero allows verified cached ranges only")
    args = parser.parse_args()
    if not 1 <= args.limit <= 366:
        parser.error("--limit must be between 1 and 366")
    if args.max_download_bytes is not None and (
            args.action != "certify" or args.max_download_bytes < 0):
        parser.error("--max-download-bytes requires certify and a nonnegative limit")
    if args.action != "publish" and not (args.start and args.end):
        parser.error("start and end required")
    if args.action == "publish" and (args.start or args.end or args.spec):
        parser.error("publish processes only the existing queue and yesterday")
    if args.start and args.end:
        try:
            start_day = date.fromisoformat(args.start)
            end_day = date.fromisoformat(args.end)
        except ValueError:
            parser.error("--start and --end must be valid ISO calendar dates")
        if start_day.isoformat() != args.start or end_day.isoformat() != args.end:
            parser.error("--start and --end must use YYYY-MM-DD")
        if start_day > end_day:
            parser.error("--start must be on or before --end")
    if args.state.is_symlink():
        parser.error("use a private state directory")
    args.state.mkdir(mode=0o700, parents=True, exist_ok=True)
    if args.state.stat().st_mode & 0o077:
        parser.error("require private state directory")
    idle = SystemdBackupIdleGuard(tuple(args.backup_unit))
    probe = 0.0

    def guard():
        nonlocal probe
        if args.action == "publish" and datetime.now(IST).hour >= 8:
            return False
        if time.monotonic() >= probe:
            if not idle():
                return False
            probe = time.monotonic()+0.5
        return True

    day = datetime.now(IST).date().isoformat()
    code = 0
    try:
        if not guard():
            raise RefreshDeferred()
        removed = recover_scratch(args.state, guard) if args.action == "publish" else 0
        if shutil.disk_usage(args.state).free < RESERVE:
            report, summary, code = {}, dict(error="LOW_DISK_SPACE"), 75
        else:
            report, summary = execute(args, guard)
            if summary.get("error") in ("RANGE_INTEGRITY_FAILURE", "DRIVE_TRANSFER_FAILED"):
                code = 1
            elif summary.get("error") in ("DOWNLOAD_LIMIT_EXCEEDED", "DRIVE_TIMEOUT",
                                          "DRIVE_TEMPORARY_ERROR"):
                code = 75
            elif summary.get("error"):
                # New/unknown failure codes must never certify success.
                code = 1
            elif any(summary.get(k) for k in ("PARTIAL","UNAVAILABLE","REVIEW","missing","unassigned",
                                             "coverage_warnings","review","pending")):
                code = 2
            elif (summary.get("PENDING") or summary.get("deferred")
                  or summary.get("calendar_days_remaining")):
                code = 75
        if removed:
            summary["scratch_bytes_removed"] = removed
    except RefreshDeferred:
        report, summary, code = {}, dict(error="BACKUP_OR_TIME_GUARD"), 75
    except (VerificationError, ValueError, OSError, RuntimeError, sqlite3.Error,
            TypeError, KeyError) as exc:
        # Do not forward paths, payloads or remote credentials.
        report, summary, code = {}, dict(error=type(exc).__name__), 1
    if summary.get("error") == "BACKUP_OR_TIME_GUARD":
        statuses = backup_health(args.backup_unit)
        summary["failed_backup_units"] = [k for k, v in statuses.items() if v == "failed"]
        summary["unknown_units"] = [k for k, v in statuses.items() if v == "unknown"]
        if summary["failed_backup_units"]:
            code = 2
    if args.start or args.end:
        summary["range"] = [args.start, args.end]
    message = f"Historical archive • {day} • {args.action}\n"+json.dumps(summary, sort_keys=True)
    delivery = "DISABLED"
    if os.getenv("HISTORY_OPS_ENABLED") == "1":
        from app.notifications.telegram import TelegramConfig, TelegramNotifier
        notifier = TelegramNotifier(TelegramConfig(os.getenv("HISTORY_OPS_TOKEN",""), True))
        delivery = operational_alert(args.state, message, notifier, os.getenv("HISTORY_OPS_CHAT",""))
        if delivery in ("FAILED","UNCONFIGURED"):
            code = 3
    print(json.dumps(dict(report=report, summary=summary, delivery=delivery)))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
