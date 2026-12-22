"""Explicit one-session field audit on a CLOSED, detached journal SQLite copy.

No live access, broker, automatic strategy, or backtest. A verified Drive
Parquet partition can instead use audit_drive_coverage(include_fields=True).
"""
import argparse
from contextlib import closing
from datetime import date, datetime, time as dt_time
from hashlib import sha256
import json
from pathlib import Path
import sqlite3
from time import monotonic
from zoneinfo import ZoneInfo

from app.backtesting.journal_field_coverage import FieldCoverage

IST = ZoneInfo("Asia/Kolkata")
NS = 1_000_000_000
MINUTE = 60 * NS
MAX_ROWS = 4_000_000
MAX_PAYLOAD = 128 * 1024


def _minute(value):
    t = dt_time.fromisoformat(value)
    if len(value) != 5 or t.isoformat(timespec="minutes") != value:
        raise ValueError("HH:MM window required")
    return t.hour * 60 + t.minute


def audit(path, session, start="09:15", end="15:30", *, max_rows=MAX_ROWS, timeout=600):
    raw_path = Path(path)
    path = raw_path.resolve(strict=True)
    if raw_path.is_symlink() or not path.is_file() or path.stat().st_nlink != 1:
        raise ValueError("independent closed SQLite copy required")
    if any(path.is_relative_to(Path(root)) for root in ("/run", "/opt/Algo-Trading", "/var/lib/algo-trading")):
        raise ValueError("copy outside production runtime directories")
    if any(Path(str(path)+suffix).exists() for suffix in ("-wal","-shm","-journal")):
        raise ValueError("SQLite sidecars present; restore and close detached copy first")
    if not 1 <= max_rows <= MAX_ROWS or not 0 < timeout <= 600:
        raise ValueError("invalid audit resource limit")
    day = date.fromisoformat(session)
    if day.isoformat() != session:
        raise ValueError("ISO session required")
    a, b = _minute(start), _minute(end)
    if a >= b:
        raise ValueError("invalid audit window")
    base = int(datetime.combine(day, dt_time(), IST).timestamp()) * NS
    fields, rows, in_window = FieldCoverage(), 0, 0
    deadline = monotonic() + timeout
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro&immutable=1",uri=True)) as db:
        db.set_progress_handler(lambda: int(monotonic() >= deadline), 20000)
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA cache_size=-4096")
        if db.execute("PRAGMA quick_check(1)").fetchone() != ("ok",):
            raise ValueError("SQLite quick_check failed")
        for key, stamp, payload, digest in db.execute("""
            SELECT instrument,timestamp_ns,
                CASE WHEN length(CAST(payload_json AS BLOB))<=? THEN payload_json END,payload_hash
            FROM data_catalog WHERE source='shared-index-runner' AND timeframe='tick' LIMIT ?
            """, (MAX_PAYLOAD,max_rows+1)):
            rows += 1
            if rows > max_rows or monotonic() >= deadline:
                raise ValueError("audit row/time limit; incomplete report refused")
            if not isinstance(payload,str) or sha256(payload.encode()).hexdigest() != digest:
                raise ValueError("journal payload SHA256 mismatch or oversized row")
            data = json.loads(payload)
            minute = (stamp-base)//MINUTE if type(stamp) is int else -1
            if (not isinstance(data,dict) or not 0 <= minute < 1440
                    or data.get("timestamp_ns") != stamp
                    or not isinstance(key,str)
                    or ":".join(str(data.get(k)) for k in ("exchange","segment","token")) != key):
                raise ValueError("journal session or identity mismatch")
            if a <= minute < b:
                fields.observe(key, minute, data)
                in_window += 1
    return dict(session=session, rows=rows, in_window_rows=in_window, sqlite_quick_check="ok",
                row_payload_sha256_verified=True, source_archive_manifest_verified=False,
                **fields.finish(a,b,session))


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--closed-sqlite",type=Path,required=True)
    parser.add_argument("--session",required=True)
    parser.add_argument("--start",default="09:15")
    parser.add_argument("--end",default="15:30")
    args=parser.parse_args()
    print(json.dumps(audit(args.closed_sqlite,args.session,args.start,args.end),sort_keys=True,allow_nan=False))


if __name__ == "__main__":
    main()
