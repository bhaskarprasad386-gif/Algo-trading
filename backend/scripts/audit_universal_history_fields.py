"""Offline historical data completeness inventory (never touches a live database).

Run only on a CLOSED, detached SQLite snapshot.  This is a coverage report,
not a signal qualification or an assertion that unrecorded broker fields exist.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sqlite3

REQUIRED = {
    "iv_option_observations": ("underlying", "expiry", "token", "strike", "option_type",
        "source_timestamp_ns", "sampled_at_ns", "iv", "iv_source", "iv_timestamp_ns",
        "oi", "oi_timestamp_ns", "bid", "ask", "ltp", "volume"),
    "iv_spot_observations": ("underlying", "source_timestamp_ns", "price"),
    "iv_early_entry_alert_events": ("underlying", "observed_at_ns", "state",
        "direction", "delivery_status"),
    "data_catalog": ("source", "instrument", "timeframe", "timestamp_ns",
        "sequence", "payload_json", "payload_hash", "ingested_at_ns"),
}


def inventory(path: Path):
    path = path.absolute()
    if not path.is_file() or path.is_symlink():
        raise ValueError("closed SQLite file required")
    for suffix in ("-wal", "-shm", "-journal"):
        if Path(str(path) + suffix).exists():
            raise ValueError("active SQLite sidecar detected: refuse live database")
    uri = path.as_uri() + "?mode=ro&immutable=1"
    db = sqlite3.connect(uri, uri=True, timeout=2)
    try:
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA busy_timeout=2000")
        integrity = db.execute("PRAGMA quick_check").fetchone()[0]
        if integrity != "ok":
            raise ValueError("SQLite quick_check failed")
        tables = {row[0] for row in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        report = {"sqlite_quick_check": integrity, "tables": {}, "scope":
                  "OFFLINE_SCHEMA_AND_NULL_COVERAGE_NOT_LIVE_CAPTURE_PROOF"}
        for name, fields in REQUIRED.items():
            if name not in tables:
                report["tables"][name] = {"status": "MISSING_TABLE"}
                continue
            columns = {row[1] for row in db.execute(f"PRAGMA table_info({name})")}
            missing = sorted(set(fields) - columns)
            counts = {}
            # SQLite aggregation; do not materialize millions of records in Python.
            selected = [field for field in fields if field in columns]
            terms = ["COUNT(*)"] + [
                f'SUM(CASE WHEN "{field}" IS NOT NULL THEN 1 ELSE 0 END)'
                for field in selected
            ]
            result = db.execute(f'SELECT {",".join(terms)} FROM "{name}"').fetchone()
            for field, count in zip(selected, result[1:]):
                counts[field] = count or 0
            report["tables"][name] = {
                "status": "FIELDS_MISSING" if missing else "SCHEMA_PRESENT",
                "rows": result[0], "missing_columns": missing,
                "non_null_rows_by_field": counts,
            }
        return report
    finally:
        db.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--closed-sqlite", type=Path, required=True)
    args = parser.parse_args()
    print(json.dumps(inventory(args.closed_sqlite), sort_keys=True))


if __name__ == "__main__":
    main()
