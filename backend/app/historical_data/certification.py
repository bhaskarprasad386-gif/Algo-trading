"""Checkpointed, scope-specific coverage evidence. Never invokes a strategy."""
from collections import Counter, defaultdict
from contextlib import closing
import hashlib
import json
from pathlib import Path
import sqlite3

from app.backtesting.drive_catalog_refresh import _idle
from app.backtesting.drive_parquet import _receipt, VerificationError, RangeIntegrityError, TransferFailed, DriveTimeout
from app.backtesting.journal_coverage import instrument_coverage, _midnight, _window
from app.backtesting.journal_parquet import _select
from app.backtesting.journal_windows import MINUTE, _ranges
from .archive_registry import calendar
from .quality_report import describe
from .data_gateway import BlockCache, CachedRanges, DownloadLimitExceeded


from .field_mapping import resolve_field

POLICY = "journal-quality-v3"


def _trade_day(obj, midnight):
    payload = obj.get("payload")
    stamp = payload.get("last_traded_timestamp") if isinstance(payload, dict) else None
    if type(stamp) is not int or not 0 < stamp < 10**10:
        return "unknown"
    if stamp < midnight:
        return "prior"
    return "same" if stamp < midnight + 86400 else "later"


def certify(batches, day, specification, guard):
    """READY describes only explicitly requested tokens, minutes and fields."""
    start, end = specification.get("window", ("09:15", "15:30"))
    expected = specification.get("expected", {})
    fields = specification.get("fields", ["ltp"])
    if not isinstance(fields, (list, tuple)) or not fields or not all(
            isinstance(k, str) and k for k in fields):
        raise ValueError("require explicit field names")
    base = _midnight(day)
    windows = {token: [_window(*w) for w in intervals] for token, intervals in expected.items()}
    missing, duplicate, observed = Counter(), Counter(), Counter()
    limits = specification.get("max_gap_seconds")
    if limits is not None and (type(limits) is not int or limits <= 0):
        raise ValueError("gap limit must be positive seconds")
    gaps = Counter()
    trades = defaultdict(Counter)
    derivatives, same_day = defaultdict(set), defaultdict(set)
    midnight = base // 10**9

    def checked():
        prev = None
        last = {}
        for batch in batches:
            _idle(guard)
            for t, key, seq, raw in zip(*(batch.column(k).to_pylist() for k in
                                        ("timestamp_ns", "instrument", "sequence", "payload_json"))):
                order = (t, key, seq is not None, seq)
                if prev is not None and order < prev:
                    raise ValueError("invalid event order")
                minute = (t-base)//MINUTE
                if key in windows:
                    for a, b in windows[key]:
                        if a <= minute < b:
                            observed[key] += 1
                            if order == prev:
                                duplicate[key] += 1
                            obj = json.loads(raw)
                            if key.startswith("NFO:") or obj.get("instrument_type") in ("future", "option"):
                                category = _trade_day(obj, midnight)
                                trades[key][category] += 1
                                derivatives[key].add(minute)
                                if category == "same":
                                    same_day[key].add(minute)
                            for field in fields:
                                if resolve_field(obj, field)[0] is None:
                                    missing[key+"/"+field] += 1
                            ref = (key, a, b)
                            gaps[key] = max(gaps[key], t-last.get(ref, base+a*MINUTE))
                            last[ref] = t
                            break
                prev = order
            yield batch
        for (key, _, b), stamp in last.items():
            gaps[key] = max(gaps[key], base+b*MINUTE-stamp)

    report = instrument_coverage(checked(), session=day, start=start, end=end,
                                 guard=guard, expected=expected)
    excessive = [k for k, ns in gaps.items() if limits and ns > limits*10**9]
    unconfirmed = {k: _ranges(minutes - same_day[k]) for k, minutes in derivatives.items()
                   if minutes - same_day[k]}
    later = sorted(k for k, counts in trades.items() if counts["later"])
    ready = (report["coverage_status"] == "MINUTES_OBSERVED"
             and not missing and not duplicate and not excessive and not unconfirmed and not later)
    status = "READY" if ready else "PARTIAL"
    if not report["rows"] or (expected and not observed):
        status = "UNAVAILABLE"
    report.update(policy=POLICY, trade_day_counts={k: dict(v) for k, v in trades.items()},
                  unconfirmed_trade_minutes=unconfirmed, later_trade_tokens=later,
                  status=status, missing_fields=dict(missing), duplicate_keys=dict(duplicate),
                  excessive_gaps=excessive, scoped_max_gap_ns=dict(gaps), scope=specification)
    return report


def run(state, *, start, end, scopes, guard, pins=None, max_sessions=10, cache=None):
    """Restart from the last committed day. Consume one research partition at a time."""
    schedule = dict(calendar(start, end))
    if (set(scopes)-schedule.keys() or set(pins or {})-schedule.keys()
            or type(max_sessions) is not int or not 1 <= max_sessions <= 366):
        raise ValueError("invalid plan")
    _idle(guard)
    disk = cache if cache is not None else BlockCache(state)
    report, processed = {}, 0
    blocked_day = blocked_reason = None
    with closing(sqlite3.connect(Path(state)/"quality-v1.sqlite3")) as db:
        db.execute("CREATE TABLE IF NOT EXISTS evidence(id TEXT PRIMARY KEY, report TEXT NOT NULL)")
        for day, kind in schedule.items():
            _idle(guard)
            if kind != "REGULAR" and day not in scopes:
                report[day] = dict(status="CLOSED" if kind in ("WEEKEND","HOLIDAY") else "REVIEW")
                continue
            spec = scopes.get(day, {})
            if kind != "REGULAR" and "window" not in spec:
                report[day] = dict(status="REVIEW")
                continue
            try:
                r = _receipt(state, day, (pins or {}).get(day))
            except (VerificationError, ValueError, KeyError, TypeError, OSError):
                report[day] = dict(status="UNAVAILABLE", reason="RECEIPT_MISSING_OR_INVALID")
                continue
            identity = json.dumps([POLICY, day, r["sha256"], r["manifest_sha256"], spec], sort_keys=True)
            key = hashlib.sha256(identity.encode()).hexdigest()
            row = db.execute("SELECT report FROM evidence WHERE id=?", (key,)).fetchone()
            if row:
                report[day] = describe(json.loads(row[0]), key, reused=True)
                continue
            if blocked_day is not None:
                reason = ("WAITING_FOR_DOWNLOAD_BUDGET" if blocked_reason == "DOWNLOAD_LIMIT_EXCEEDED"
                          else "WAITING_FOR_DRIVE_RECHECK")
                report[day] = dict(status="PENDING", reason=reason)
                continue
            if processed >= max_sessions:
                report[day] = dict(status="PENDING")
                continue
            base = _midnight(day)
            try:
                with CachedRanges(r, guard, disk) as reader:
                    batches = _select(reader, r, guard, base, base+1440*MINUTE, None,
                                      ["instrument", "timestamp_ns", "sequence", "payload_json"])
                    evidence = certify(batches, day, spec, guard)
            except (DownloadLimitExceeded, TransferFailed, DriveTimeout, RangeIntegrityError) as exc:
                # Keep committed days visible. Never store a partial day's evidence.
                blocked_day = day
                status = "PENDING"
                if isinstance(exc, DownloadLimitExceeded):
                    blocked_reason = "DOWNLOAD_LIMIT_EXCEEDED"
                elif isinstance(exc, RangeIntegrityError):
                    status, blocked_reason = "UNAVAILABLE", "RANGE_INTEGRITY_FAILURE"
                elif isinstance(exc, DriveTimeout):
                    blocked_reason = "DRIVE_TIMEOUT"
                elif exc.code == 5:
                    blocked_reason = "DRIVE_TEMPORARY_ERROR"
                else:
                    status, blocked_reason = "UNAVAILABLE", "DRIVE_TRANSFER_FAILED"
                report[day] = dict(status=status, reason=blocked_reason)
                continue
            if evidence["rows"] != r["records"]:
                raise VerificationError("incomplete session")
            evidence["sha256"] = r["sha256"]
            _idle(guard)
            with db:
                db.execute("INSERT OR IGNORE INTO evidence VALUES (?,?)",
                           (key, json.dumps(evidence, allow_nan=False)))
            processed += 1
            report[day] = describe(evidence, key, reused=False)
    return dict(days=report, counts=dict(Counter(i["status"] for i in report.values())),
                processed=processed, download_blocked_day=blocked_day,
                download_blocked_reason=blocked_reason, replay_qualified=False)
