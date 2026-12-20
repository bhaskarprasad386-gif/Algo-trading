"""Opt-in summary for the research publisher, separate from live trading alerts."""
from contextlib import closing
import hashlib
from pathlib import Path
import sqlite3

from .drive_parquet import publication_lock


def format_summary(report, readiness=None):
    day = report["target"]
    lines = [f"Historical journal • {day} IST", f"Calendar • {report['calendar']}"]
    if report.get("recovered"):
        lines.append(f"Missed dates added to queue • {len(report['recovered'])}")
    if report.get("calendar_days_remaining"):
        lines.append(f"Calendar days left to scan • {report['calendar_days_remaining']}")
    if report["calendar"] in ("WEEKEND", "HOLIDAY"):
        lines.append("Closed day • no regular session expected")
    if day in report["completed"]:
        lines.append("Target Parquet • remote checksum confirmed")
    elif day in report["pending"]:
        lines.append("Target publication pending")
    if report["completed"]:
        lines.append(f"Remote Parquet checks passed • {len(report['completed'])}")
    warnings = [(session, item) for session, item in report["completed"].items()
                if (item.get("core_minutes") or {}).get("status") in ("GAPS", "ROSTER_REVIEW")]
    warnings.sort(key=lambda pair: (pair[0] != day, pair[0]))
    if len(warnings) > 5:
        lines.append(f"Coverage warnings • {len(warnings)} sessions • showing 5")
    for session, item in warnings[:5]:
        core = item.get("core_minutes") or {}
        if core.get("status") == "ROSTER_REVIEW":
            lines.append(f"{session} • Check token roster " + ", ".join(core["roster_review"]))
        if core.get("gaps"):
            lines.append(f"{session} • Spot + futures {core['common_minutes']}/{core['expected_minutes']} min")
            for token, evidence in core["gaps"].items():
                if evidence["source_data_missing"]:
                    lines.append(f"{token} • SOURCE_DATA_MISSING (operator) " +
                                 ", ".join(evidence["source_data_missing"][:3]))
                if evidence["unexplained"]:
                    lines.append(f"{token} • Gap " + ", ".join(evidence["unexplained"][:3]))
    if report.get("deferred"):
        lines.append(f"Batch limit • {len(report['deferred'])} queued for later")
    storage = report.get("storage", {})
    if storage:
        day_blocked = max(storage, key=lambda d: storage[d]["shortfall_bytes"])
        shortfall = storage[day_blocked]["shortfall_bytes"]
        lines.append(f"Low disk • {len(storage)} deferred • {day_blocked} needs "
                     f"{(shortfall + 1048575)//1048576} MiB more (estimated)")
    pending = report["pending"]
    if pending:
        lines.append(f"Pending • {len(pending)} • " + ", ".join(pending[:5]))
    if readiness:
        if readiness["end"] != day:
            raise ValueError("report dates disagree")
        counts = readiness["counts"]
        target = readiness["sessions"][day]
        if target["snapshots"]:
            lines.append(f"Catalog • {target['snapshots']} snapshots for target date")
        lines.append(f"Target evidence • {target['status']}")
        lines.append(f"Local index • {readiness['calendar_days']} calendar days")
        lines.append(f"Matching receipts • {counts.get('RECEIPT_MATCH', 0)}"
                     f" of {readiness['expected_sessions']} expected sessions")
        lines.append(f"Missing physical snapshots • {counts.get('MISSING_PHYSICAL', 0)}"
                     f" • Calendar review {counts.get('CALENDAR_REVIEW', 0)}")
    else:
        lines.append("Local index unavailable")
    lines.append("Trading coverage unverified")
    return "\n".join(lines)


def deliver_summary(state_dir, report, readiness, *, notifier, chat_id):
    """Suppress unchanged summaries after successful delivery, retry rejected sends."""
    if not chat_id.strip() or not notifier.configured:
        return "UNCONFIGURED"
    message = format_summary(report, readiness)
    # A changed partition must be reported even when the counts did not change.
    evidence = sorted((day, item["sha256"]) for day, item in report["completed"].items())
    digest = hashlib.sha256((message + repr(evidence)).encode()).hexdigest()
    recipient = hashlib.sha256(chat_id.strip().encode()).hexdigest()
    folder = Path(state_dir) / "summary-v1"
    folder.mkdir(mode=0o700, parents=True, exist_ok=True)
    with publication_lock(folder), closing(sqlite3.connect(folder / "delivery.sqlite3")) as db:
        db.execute("CREATE TABLE IF NOT EXISTS sent(day TEXT, recipient TEXT, digest TEXT,"
                   " PRIMARY KEY(day, recipient))")
        key = (report["target"], recipient)
        if db.execute("SELECT digest FROM sent WHERE day=? AND recipient=?", key).fetchone() == (digest,):
            return "UNCHANGED"
        try:
            accepted = notifier.send_text(chat_id, message)
        except Exception:
            # Do not put token-bearing provider URLs into job output.
            return "FAILED"
        if accepted is not True:
            return "FAILED"
        with db:
            db.execute("INSERT OR REPLACE INTO sent VALUES(?,?,?)", (*key, digest))
    return "SENT"
