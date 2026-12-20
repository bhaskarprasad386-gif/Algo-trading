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
from .journal_audit import IST, ScratchSpaceError
from .journal_schedule import schedule_hint
from .journal_scratch import recover_scratch
from .durable_archive_catalog import CatalogStoreError
from .journal_readiness import journal_readiness
from .journal_summary import deliver_summary, format_summary
from .systemd_backup_guard import SystemdBackupIdleGuard


def _atomic_json(folder, name, value):
    with tempfile.TemporaryDirectory(dir=folder) as tmp:
        path = Path(tmp) / "pending"
        with path.open("x") as out:
            json.dump(value, out)
            out.flush()
            os.fsync(out.fileno())
        os.replace(path, folder / name)
        fd = os.open(folder, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def _checkpoint(folder, days):
    _atomic_json(folder, "pending.json", list(days))


def _queue_elapsed(jobs, pending, target):
    """Advance only after the queue is durable. Repeating a scan is idempotent."""
    marker = jobs / "queued-through.json"
    through = target
    if marker.exists():
        raw = json.loads(marker.read_bytes())
        if not isinstance(raw, str):
            raise ValueError("invalid publication cursor")
        through = date.fromisoformat(raw)
        if through.isoformat() != raw or through > target:
            raise ValueError("invalid or future publication cursor")
    gap = (target - through).days
    recovered = []
    # Bound calendar scanning independently of the publication attempt limit.
    for offset in range(1, min(gap, 367)):
        day = through + timedelta(days=offset)
        key = day.isoformat()
        if key not in pending and schedule_hint(day) not in ("WEEKEND", "HOLIDAY"):
            pending[key] = None
            recovered.append(key)
    if schedule_hint(target) not in ("WEEKEND", "HOLIDAY"):
        pending.setdefault(target.isoformat())
    _checkpoint(jobs, pending)
    last = through + timedelta(days=min(gap, 366))
    _atomic_json(jobs, marker.name, last.isoformat())
    return dict(recovered=recovered, queued_through=last.isoformat(),
                calendar_days_remaining=(target-last).days)


def queue_backfill(state_dir, *, start, end, today=None):
    """Explicitly enqueue historical dates for the next guarded off-market job."""
    today = today or datetime.now(IST).date()
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    n = (last - first).days + 1
    if (first.isoformat() != start or last.isoformat() != end
            or not 1 <= n <= 366 or last >= today):
        raise ValueError("expected 1 to 366 completed calendar dates")
    jobs = Path(state_dir) / "daily-v1"
    jobs.mkdir(parents=True, exist_ok=True, mode=0o700)
    with publication_lock(jobs):
        pending = _load_pending(jobs, today)
        queued, skipped = [], {}
        for offset in range(n):
            day = first + timedelta(days=offset)
            kind = schedule_hint(day)
            if kind in ("REGULAR", "SPECIAL_SESSION"):
                pending.setdefault(day.isoformat())
                queued.append(day.isoformat())
            else:
                skipped[day.isoformat()] = kind
        _checkpoint(jobs, pending)
    return dict(queued=queued, skipped=skipped, published=False)


def _load_pending(jobs, today):
    checkpoint = jobs / "pending.json"
    if not checkpoint.exists() and (jobs / "queued-through.json").exists():
        raise ValueError("publication queue missing behind existing cursor")
    saved = json.loads(checkpoint.read_bytes()) if checkpoint.exists() else []
    if not isinstance(saved, list) or any(date.fromisoformat(d).isoformat() != d
                                         or date.fromisoformat(d) >= today for d in saved):
        raise ValueError("invalid publication queue")
    return dict.fromkeys(saved)


def run_daily(state_dir, *, guard, today=None, max_sessions=10):
    """Queue yesterday before checking guard. Resume incomplete sessions first."""
    if type(max_sessions) is not int or not 1 <= max_sessions <= 366:
        raise ValueError("expected 1 to 366 publication attempts")
    today = today or datetime.now(IST).date()
    day = today - timedelta(days=1)
    state = Path(state_dir)
    jobs = state / "daily-v1"
    jobs.mkdir(parents=True, exist_ok=True, mode=0o700)
    report = dict(target=day.isoformat(), calendar=schedule_hint(day), completed={},
                  review={}, replay_qualified=False)
    with publication_lock(jobs):
        pending = _load_pending(jobs, today)
        report.update(_queue_elapsed(jobs, pending, day))
        ready = []
        for session in pending:
            kind = schedule_hint(date.fromisoformat(session))
            if kind in ("REGULAR", "SPECIAL_SESSION"):
                ready.append(session)
            else:
                report["review"][session] = kind
        # Keep one slot for yesterday without starving backfills at a limit of one.
        target = report["target"]
        if len(ready) > max_sessions > 1 and target in ready:
            ready.remove(target)
            ready.insert(0, target)
        report["deferred"] = ready[max_sessions:]
        report["attempted"] = []
        if ready or guard() is True:
            report["scratch_bytes_removed"] = recover_scratch(state, guard)
        if ready:
            _idle(guard)
            refresh_drive_catalog(state, guard=guard)
        for session in ready[:max_sessions]:
            _idle(guard)
            # Persist rotation before transfer. A crash keeps this date queued
            # while allowing another date to make progress on the next run.
            pending[session] = pending.pop(session)
            _checkpoint(jobs, pending)
            report["attempted"].append(session)
            try:
                try:
                    item = verify_drive_sessions(state, sessions=[session], guard=guard,
                                                 publish_parquet=True)[session]
                except SnapshotTie:
                    resolve_journal_tie(state, session=session, guard=guard)
                    item = verify_drive_sessions(state, sessions=[session], guard=guard,
                                                 publish_parquet=True)[session]
            except ScratchSpaceError as exc:
                report.setdefault("storage", {})[session] = exc.plan
                report["review"][session] = "LOW_DISK_SPACE"
                continue
            except (VerificationError, ValueError) as exc:
                report["review"][session] = str(exc)
                continue
            report["completed"][session] = dict(publication=item["publication"],
                                                sha256=item["parquet"]["sha256"],
                                                core_minutes=item["parquet"].get("core_minutes"))
            del pending[session]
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
    parser.add_argument("--limit", type=int, default=2,
                        help="maximum session attempts per publication run (1 to 366)")
    parser.add_argument("--backup-unit", action="append")
    parser.add_argument("--queue-backfill", nargs=2, metavar=("START", "END"))
    args = parser.parse_args()
    if not 1 <= args.limit <= 366:
        parser.error("--limit must be between 1 and 366")
    if args.queue_backfill:
        start, end = args.queue_backfill
        print(json.dumps(queue_backfill(args.state_dir, start=start, end=end)))
        return 0
    if not args.backup_unit:
        parser.error("daily publication requires --backup-unit")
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
        result = run_daily(args.state_dir, guard=guard, max_sessions=args.limit)
    except RefreshDeferred:
        print(json.dumps({"status": "DEFERRED", "reason": "backup guard or time window"}))
        return 75
    result["summary"] = summarize_daily(args.state_dir, result)
    print(json.dumps(result, sort_keys=True, ensure_ascii=False))
    if result["summary"]["delivery"] in ("UNCONFIGURED", "FAILED"):
        return 3
    if result["review"]:
        return 2
    return 75 if result["deferred"] or result["calendar_days_remaining"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
