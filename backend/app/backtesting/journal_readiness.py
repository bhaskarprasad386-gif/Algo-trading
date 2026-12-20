"""Offline index of historical evidence. Never upgrades a receipt to session coverage."""
from collections import Counter
from datetime import date, timedelta
import argparse
import json
from pathlib import Path

from .drive_catalog_refresh import lookup_drive_sessions
from .drive_parquet import _receipt
from .drive_stream_verify import VerificationError
from .journal_rows import equivalent_choice
from .journal_schedule import schedule_hint


def _classify(state, day, kind, rows, pin):
    if kind in ("WEEKEND", "HOLIDAY"):
        return "CLOSED_WITH_ARCHIVE" if rows else "CLOSED"
    if kind not in ("REGULAR", "SPECIAL_SESSION"):
        return "CALENDAR_REVIEW"
    if not rows:
        return "MISSING_PHYSICAL"
    if any(r["metadata_status"] != "METADATA_VALID" or not r["manifest_sha256"]
           or type(r["declared_records"]) is not int for r in rows):
        return "METADATA_REVIEW"
    highest = max(r["declared_records"] for r in rows)
    if highest <= 1:
        return "SINGLE_RECORD"
    choices = [r for r in rows if r["declared_records"] == highest]
    if pin is not None:
        choices = [r for r in rows if r["snapshot_id"] == pin and r["declared_records"] > 1]
    elif len(choices) > 1:
        selected = equivalent_choice(state, day, choices)
        if selected:
            choices = [selected]
    if len(choices) != 1:
        return "SNAPSHOT_REVIEW"
    source = choices[0]
    folder = state / "parquet-receipts-v1" / day
    matched = []
    try:
        paths = list(folder.glob("*.json"))
        for path in paths:
            receipt = _receipt(state, day, path.stem)
            if receipt["manifest_sha256"] == source["manifest_sha256"]:
                if receipt["records"] != source["declared_records"]:
                    return "RECEIPT_INVALID"
                matched.append(receipt["sha256"])
    except (VerificationError, ValueError, KeyError, TypeError, OSError, RecursionError):
        return "RECEIPT_INVALID"
    if not paths:
        return "NO_RECEIPT"
    if not matched:
        return "STALE_RECEIPT"
    if len(paths) > 1:
        return "PARTITION_REVIEW"
    return "RECEIPT_MATCH"


def journal_readiness(state_dir, *, end, days=365, pins=None):
    """Report up to 366 calendar days with one pinned catalog query, no Drive calls."""
    last = date.fromisoformat(end)
    if last.isoformat() != end or type(days) is not int or not 1 <= days <= 366:
        raise ValueError("expected ISO end date and 1 to 366 calendar days")
    dates = [(last - timedelta(days=i)).isoformat() for i in reversed(range(days))]
    pins = {} if pins is None else pins
    if set(pins) - set(dates):
        raise ValueError("snapshot pin outside report")
    state = Path(state_dir)
    catalog = lookup_drive_sessions(state, sessions=dates)
    result = {}
    for day in dates:
        kind = schedule_hint(date.fromisoformat(day))
        rows = catalog["sessions"][day]
        status = _classify(state, day, kind, rows, pins.get(day))
        result[day] = dict(schedule=kind, status=status, snapshots=len(rows),
                           declared_records=[r["declared_records"] for r in rows])
    counts = Counter(row["status"] for row in result.values())
    expected = sum(row["schedule"] in ("REGULAR", "SPECIAL_SESSION") for row in result.values())
    return dict(start=dates[0], end=end, calendar_days=days, expected_sessions=expected,
                generation=catalog["generation"], counts=dict(counts), sessions=result,
                remote_checked_now=False, coverage_status="UNKNOWN", replay_qualified=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", required=True)
    parser.add_argument("--end", required=True)
    parser.add_argument("--days", type=int, default=365)
    args = parser.parse_args()
    print(json.dumps(journal_readiness(args.state_dir, end=args.end, days=args.days),
                     sort_keys=True))


if __name__ == "__main__":
    main()
