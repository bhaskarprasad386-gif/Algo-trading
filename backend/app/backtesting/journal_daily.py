"""Opt-in off-market Parquet job. No changes to recorder or backup units."""
import argparse
from datetime import date, datetime, timedelta
import json
import os
import sqlite3
from pathlib import Path
import tempfile
import time

from .drive_catalog_refresh import RefreshDeferred, _idle, refresh_drive_catalog
from .drive_parquet import publication_lock
from .drive_stream_verify import SnapshotTie, VerificationError, resolve_journal_tie, verify_drive_sessions
from .journal_audit import IST
from .journal_schedule import schedule_hint
from .durable_archive_catalog import CatalogStoreError
from .journal_readiness import journal_readiness
from .journal_summary import deliver_summary, format_summary
from .systemd_backup_guard import SystemdBackupIdleGuard


def _checkpoint(folder, days):
    with tempfile.TemporaryDirectory(dir=folder) as tmp:
        path = Path(tmp) / "pending"
        with path.open("x") as out:
            json.dump(sorted(days), out)
            out.flush()
            os.fsync(out.fileno())
        os.replace(path, folder / "pending.json")
        fd = os.open(folder, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def run_daily(state_dir, *, guard, today=None):
    """Queue yesterday before checking guard. Resume incomplete sessions first."""
    today = today or datetime.now(IST).date()
    day = today - timedelta(days=1)
    state = Path(state_dir)
    jobs = state / "daily-v1"
    jobs.mkdir(parents=True, exist_ok=True, mode=0o700)
    report = dict(target=day.isoformat(), calendar=schedule_hint(day), completed={},
                  review={}, replay_qualified=False)
    with publication_lock(jobs):
        checkpoint = jobs / "pending.json"
        saved = json.loads(checkpoint.read_bytes()) if checkpoint.exists() else []
        if not isinstance(saved, list) or any(date.fromisoformat(d).isoformat() != d
                                             or date.fromisoformat(d) >= today for d in saved):
            raise ValueError("invalid publication queue")
        pending = set(saved)
        if report["calendar"] not in ("WEEKEND", "HOLIDAY"):
            pending.add(day.isoformat())
        _checkpoint(jobs, pending)
        ready = []
        for session in sorted(pending):
            kind = schedule_hint(date.fromisoformat(session))
            if kind in ("REGULAR", "SPECIAL_SESSION"):
                ready.append(session)
            else:
                report["review"][session] = kind
        if ready:
            _idle(guard)
            refresh_drive_catalog(state, guard=guard)
        for session in ready:
            _idle(guard)
            try:
                try:
                    item = verify_drive_sessions(state, sessions=[session], guard=guard,
                                                 publish_parquet=True)[session]
                except SnapshotTie:
                    resolve_journal_tie(state, session=session, guard=guard)
                    item = verify_drive_sessions(state, sessions=[session], guard=guard,
                                                 publish_parquet=True)[session]
            except (VerificationError, ValueError) as exc:
                report["review"][session] = str(exc)
                continue
            report["completed"][session] = dict(publication=item["publication"],
                                                sha256=item["parquet"]["sha256"])
            pending.remove(session)
            _checkpoint(jobs, pending)
        report["pending"] = sorted(pending)
    return report


def summarize_daily(state_dir, result):
    """Always provide a local summary. Delivery requires explicit configuration."""
    try:
        report = journal_readiness(state_dir, end=result["target"])
    except (CatalogStoreError, sqlite3.Error, OSError):
        report = None
    summary = dict(message=format_summary(result, report), delivery="DISABLED")
    if os.environ.get("JOURNAL_TELEGRAM_ENABLED") == "1":
        from app.notifications.telegram import TelegramConfig, TelegramNotifier
        notifier = TelegramNotifier(TelegramConfig(
            bot_token=os.environ.get("JOURNAL_TELEGRAM_TOKEN", ""), enabled=True))
        summary["delivery"] = deliver_summary(
            state_dir, result, report, notifier=notifier,
            chat_id=os.environ.get("JOURNAL_TELEGRAM_CHAT_ID", ""))
    return summary


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", required=True)
    parser.add_argument("--backup-unit", action="append", required=True)
    args = parser.parse_args()
    idle = SystemdBackupIdleGuard(tuple(args.backup_unit))
    next_probe = 0.0

    def guard():
        nonlocal next_probe
        if datetime.now(IST).hour >= 8:
            return False
        if time.monotonic() >= next_probe:
            if not idle():
                return False
            next_probe = time.monotonic() + 0.5
        return True

    try:
        result = run_daily(args.state_dir, guard=guard)
    except RefreshDeferred:
        print(json.dumps({"status": "DEFERRED", "reason": "backup guard or time window"}))
        return 75
    result["summary"] = summarize_daily(args.state_dir, result)
    print(json.dumps(result, sort_keys=True, ensure_ascii=False))
    if result["summary"]["delivery"] in ("UNCONFIGURED", "FAILED"):
        return 3
    return 2 if result["pending"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
