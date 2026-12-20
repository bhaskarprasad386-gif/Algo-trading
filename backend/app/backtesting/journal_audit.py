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
from .journal_schedule import schedule_hint
from .journal_windows import CoreMinutes
from .journal_rows import COLUMNS, RowDigest, ordered_rows

IST = timezone(timedelta(hours=5, minutes=30))
RESERVE = 5 * 1024**3


class ScratchSpaceError(OSError):
    """A journal can be retried later without changing its source."""

    def __init__(self, plan):
        self.plan = plan
        super().__init__("insufficient scratch space for detached journal: "
                         f"short by {plan['shortfall_bytes']} bytes")


def scratch_plan(total, free, *, export):
    """Estimate one detached restore, including the WAL. No remote I/O."""
    if type(total) is not int or total <= 0 or type(free) is not int or free < 0:
        raise ValueError("invalid storage measurements")
    # Actual compression varies. Keep the live disk checks during conversion.
    output = (total + 9) // 10 if export else 0
    headroom = (64 if export else 8) * 1024**2
    required = total + RESERVE + output + headroom
    return dict(restore_bytes=total, output_estimate_bytes=output,
                reserve_bytes=RESERVE, write_headroom_bytes=headroom,
                required_bytes=required, free_bytes=free,
                shortfall_bytes=max(0, required-free))


def _inspect(path, snapshot, guard, deadline):
    day = date.fromisoformat(snapshot.session)
    start = int(datetime.combine(day, datetime.min.time(), IST).timestamp())
    core = CoreMinutes(snapshot.session, start * 10**9)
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
        columns = {row[1] for row in db.execute("PRAGMA table_info(data_catalog)")}
        fingerprint = RowDigest() if set(COLUMNS) <= columns else None
        cursor = ordered_rows(db) if fingerprint else db.execute(
            "SELECT instrument,payload_json FROM data_catalog "
            "WHERE source='shared-index-runner' AND timeframe='tick'")
        for row in cursor:
            if fingerprint:
                fingerprint.add(row)
                instrument, raw = row[1], row[5]
            else:
                instrument, raw = row
            count += 1
            if count % 512 == 1 and progress():
                raise TimeoutError("journal inspection timeout")
            data = json.loads(raw)
            if fingerprint:
                core.observe(instrument, row[3], data)
            payload = data.get("payload")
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
    schedule = schedule_hint(day)
    if schedule in ("WEEKEND", "HOLIDAY"):
        status = "CLOSED_PRIOR_ONLY" if count and prior == count else "CLOSED_REVIEW"
    elif schedule in ("UNKNOWN", "SEGMENT_REVIEW"):
        status = "CALENDAR_REVIEW"
    elif same == 0:
        status = "NO_SAME_DAY_TRADE_EVIDENCE"
    else:
        status = "COVERAGE_REVIEW"
    return dict(core_minutes=core.finish(),
                journal_rows_sha256=fingerprint.finish(count) if fingerprint else None,
                session=snapshot.session, schedule=schedule, audit_status=status,
                repeated_payload_rows=None if unique is None else count - len(unique),
                payload_set_sha256=(None if unique is None else
                                    hashlib.sha256(b"".join(sorted(unique))).hexdigest()),
                sqlite_consistent=True, journal_rows=count, prior_trade_rows=prior,
                same_day_trade_rows=same, later_trade_rows=later, unknown_trade_rows=unknown,
                distinct_broker_payloads=None if unique is None else len(unique),
                trade_evidence="PRIOR_TRADES_ONLY" if prior == count else "REVIEW_REQUIRED",
                coverage_status="UNKNOWN", replay_qualified=False)


def audit_snapshot(state_dir, snapshot, guard, deadline, verify, *, export_hash=None, publish=False):
    total = sum(p.uncompressed_bytes for p in snapshot.components)
    plan = scratch_plan(total, shutil.disk_usage(state_dir).free, export=export_hash is not None)
    if plan["shortfall_bytes"]:
        raise ScratchSpaceError(plan)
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
        path = folder / snapshot.database
        details = _inspect(path, snapshot, guard, deadline)
        if export_hash is not None:
            from .journal_parquet import export_detached
            receipt = export_detached(path, snapshot, details, export_hash, guard, deadline,
                                      transient=publish)
            receipt["core_minutes"] = details["core_minutes"]
            if publish:
                from .drive_parquet import publish_partition
                receipt = publish_partition(state_dir, receipt, guard, deadline)
                # The block index stays on disk, not in the multi-session result.
                receipt.pop("blocks")
            details["parquet"] = receipt
        return details


def format_journal_audit(day, result):
    """Separate byte integrity from trading activity for downstream alert adapters."""
    if result.get("payload_sha256_verified") is not True or result.get("sqlite_consistent") is not True:
        raise ValueError("verified journal audit required")
    if result.get("session") != day:
        raise ValueError("journal date mismatch")
    distinct = result["distinct_broker_payloads"]
    repeats = ("Distinct payload count unavailable" if distinct is None else
               f"{distinct} distinct broker payloads • {result['repeated_payload_rows']} repeats")
    return (f"Index journal • {day} • {result['journal_rows']} observations\n"
            f"{result['schedule']} • {result['audit_status']}\n"
            f"{repeats}\n"
            f"Drive checksum and SQLite quick check passed\n"
            f"Prior trade date {result['prior_trade_rows']} • Same day {result['same_day_trade_rows']} "
            f"• Later {result['later_trade_rows']} • Unknown {result['unknown_trade_rows']}\n"
            "Session coverage unverified")
