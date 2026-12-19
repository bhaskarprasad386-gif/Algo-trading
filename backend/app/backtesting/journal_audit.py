"""Detached, one-session SQLite inspection. No recorder, delivery or retention hooks."""
from contextlib import closing
from datetime import date, datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import shutil
import sqlite3
import tempfile
import time

from .drive_catalog_refresh import _idle

IST = timezone(timedelta(hours=5, minutes=30))
RESERVE = 5 * 1024**3


def _inspect(path, snapshot, guard, deadline):
    day = date.fromisoformat(snapshot.session)
    start = int(datetime.combine(day, datetime.min.time(), IST).timestamp())
    next_check = 0.0

    def progress():
        nonlocal next_check
        now = time.monotonic()
        if now >= deadline:
            return 1
        if now >= next_check:
            _idle(guard)
            next_check = time.monotonic() + 0.5
        return 0

    # mode=ro still reads the adjacent WAL. immutable=1 could silently skip it.
    with closing(sqlite3.connect(path.resolve().as_uri() + "?mode=ro", uri=True)) as db:
        db.set_progress_handler(progress, 20000)
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA cache_size=-8192")
        db.execute("BEGIN")
        if db.execute("PRAGMA quick_check(1)").fetchone() != ("ok",):
            raise ValueError("SQLite quick_check failed")
        if db.execute("SELECT type FROM sqlite_master WHERE name='data_catalog'").fetchone() != ("table",):
            raise ValueError("journal table missing")
        count = prior = same = unknown = later = 0
        unique = set()
        for instrument, raw in db.execute(
                "SELECT instrument,payload_json FROM data_catalog "
                "WHERE source='shared-index-runner' AND timeframe='tick'"):
            count += 1
            if count % 512 == 1 and progress():
                raise TimeoutError("journal inspection timeout")
            payload = json.loads(raw).get("payload")
            if not isinstance(payload, dict) or not payload:
                unknown += 1
                unique = None
                continue
            if unique is not None:
                key = json.dumps([instrument, payload], sort_keys=True, allow_nan=False)
                unique.add(hashlib.sha256(key.encode()).digest())
                if len(unique) > 10000:
                    unique = None
            stamp = payload.get("last_traded_timestamp")
            if type(stamp) is not int or not 0 < stamp < 10**10:
                unknown += 1
            elif stamp < start:
                prior += 1
            elif stamp < start + 86400:
                same += 1
            else:
                later += 1
        if count != snapshot.records:
            raise ValueError("restored journal count disagrees with manifest")
        if progress():
            raise TimeoutError("journal inspection timeout")
    return dict(sqlite_consistent=True, journal_rows=count, prior_trade_rows=prior,
                same_day_trade_rows=same, later_trade_rows=later, unknown_trade_rows=unknown,
                distinct_broker_payloads=None if unique is None else len(unique),
                trade_evidence="PRIOR_TRADES_ONLY" if prior == count else "REVIEW_REQUIRED",
                coverage_status="UNKNOWN", replay_qualified=False)


def audit_snapshot(state_dir, snapshot, guard, deadline, verify):
    total = sum(p.uncompressed_bytes for p in snapshot.components)
    if shutil.disk_usage(state_dir).free < RESERVE + total:
        raise OSError("insufficient scratch space for detached journal")
    with tempfile.TemporaryDirectory(dir=state_dir, prefix="journal-audit-") as tmp:
        folder = Path(tmp)
        for part in snapshot.components:
            with (folder / part.filename).open("xb") as output:
                checked_at = -1

                def write(chunk):
                    nonlocal checked_at
                    if output.tell() >= checked_at:
                        if shutil.disk_usage(folder).free < RESERVE + 8 * 1024**2:
                            raise OSError("scratch reserve reached")
                        checked_at = output.tell() + 8 * 1024**2
                    output.write(chunk)

                verify(part, guard, deadline, write=write)
        _idle(guard)
        return _inspect(folder / snapshot.database, snapshot, guard, deadline)


def format_journal_audit(day, result):
    """Separate byte integrity from trading activity for downstream alert adapters."""
    if result.get("payload_sha256_verified") is not True or result.get("sqlite_consistent") is not True:
        raise ValueError("verified journal audit required")
    return (f"Index journal • {day} • {result['journal_rows']} observations\n"
            f"Drive checksum and SQLite quick check passed\n"
            f"Prior trade date {result['prior_trade_rows']} • Same day {result['same_day_trade_rows']} "
            f"• Later {result['later_trade_rows']} • Unknown {result['unknown_trade_rows']}\n"
            "Session coverage unverified")
