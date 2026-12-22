"""Read-only per-instrument minute evidence from verified historical partitions."""
from datetime import date, datetime
from collections.abc import Mapping
import json

from .drive_catalog_refresh import _idle
from .journal_audit import IST
from .journal_parquet import read_journal_batches

from .journal_windows import MINUTE, _ranges, gap_evidence, reported_outages

IDENTITY = ("symbol", "underlying", "instrument_type", "expiry", "strike", "option_type")
COLUMNS = ("instrument", "timestamp_ns", "payload_json")


def _minute(text):
    h, m = map(int, text.split(":"))
    if not (0 <= h <= 24 and 0 <= m < 60 and (h < 24 or m == 0)
            and text == f"{h:02}:{m:02}"):
        raise ValueError("expected HH:MM in IST")
    return h * 60 + m


def _window(start, end):
    a, b = _minute(start), _minute(end)
    if b <= a:
        raise ValueError("invalid intraday window")
    return a, b


def _midnight(session):
    day = date.fromisoformat(session)
    if day.isoformat() != session:
        raise ValueError("expected ISO date")
    return int(datetime.combine(day, datetime.min.time(), IST).timestamp()) * 10**9


def instrument_coverage(batches, *, session, start, end, guard, expected=None, include_fields=False):
    """Half-open IST windows. Optional expected maps exact keys to active intervals.

    Example: {"NFO:NFO:123": [("09:15", "10:20"), ("11:00", "12:00")]}.
    A minute without an observation is not proof of a broker outage.
    """
    _idle(guard)
    base = _midnight(session)
    a, b = _window(start, end)
    if expected is not None and not isinstance(expected, Mapping):
        raise ValueError("expected must map instruments to active intervals")
    outages = reported_outages(session)
    required = {}
    for key, windows in (expected or {}).items():
        minutes = set()
        for left, right in windows:
            x, y = _window(left, right)
            if x < a or y > b:
                raise ValueError("active interval outside audit window")
            minutes.update(range(x, y))
        if not isinstance(key, str) or not key or not minutes:
            raise ValueError("invalid expected instrument")
        required[key] = minutes
    fields = None
    if include_fields:
        from .journal_field_coverage import FieldCoverage
        fields = FieldCoverage()
    seen, rows = {}, 0
    previous = None
    for batch in batches:
        _idle(guard)
        for key, stamp, raw in zip(*(batch.column(k).to_pylist() for k in COLUMNS)):
            if not isinstance(key, str) or not key or type(stamp) is not int:
                raise ValueError("invalid observation")
            minute = (stamp - base) // MINUTE
            if not 0 <= minute < 1440 or (previous is not None and stamp < previous):
                raise ValueError("wrong session or unordered observation")
            previous = stamp
            payload = json.loads(raw)
            if payload.get("exchange_timestamp_ns", stamp) != stamp:
                raise ValueError(f"exchange timestamp mismatch for {key}")
            identity = tuple(payload.get(k) for k in IDENTITY)
            if key not in seen:
                seen[key] = dict(identity=identity, minutes=set(), first=None, last=None,
                                 gap=None, ticks=0, total=0)
            s = seen[key]
            if s["identity"] != identity or str(payload.get("token")) != key.rsplit(":", 1)[-1]:
                raise ValueError(f"conflicting instrument identity for {key}")
            rows += 1
            s["total"] += 1
            if not a <= minute < b:
                continue
            if fields is not None:
                fields.observe(key, minute, payload)
            s["minutes"].add(minute)
            if s["last"] is None:
                s["first"] = stamp
            else:
                s["gap"] = max(s["gap"] or 0, stamp - s["last"])
            s["last"] = stamp
            s["ticks"] += 1
    _idle(guard)
    result = {}
    missing_any = set()
    scheduled = set()
    for key in sorted(seen.keys() | required.keys()):
        s = seen.get(key, {})
        minutes = s.get("minutes", set())
        missing = required.get(key, set()) - minutes
        missing_any.update(missing)
        scheduled.update(required.get(key, set()))
        status = "UNSPECIFIED"
        if key in required:
            status = "MISSING" if not minutes else ("GAPS" if missing else "OBSERVED")
        internal = set(range(min(minutes), max(minutes)+1)) - minutes if minutes else set()
        result[key] = dict(zip(IDENTITY, s.get("identity", (None,)*len(IDENTITY))))
        result[key]["gap_evidence"] = gap_evidence(missing, outages.get(key, set())) if key in required else None
        result[key].update(window_empty_ranges=_ranges(set(range(a, b)) - minutes),
                           day_rows=s.get("total", 0), window_rows=s.get("ticks", 0),
                           first_ns=s.get("first"), last_ns=s.get("last"), max_gap_ns=s.get("gap"),
                           observed_minutes=len(minutes), internal_empty_minutes=len(internal),
                           internal_empty_ranges=_ranges(internal), expectation=status,
                           expected_minutes=len(required[key]) if key in required else None,
                           missing_expected_ranges=_ranges(missing) if key in required else None)
    report = dict(session=session, start_ist=start, end_ist_exclusive=end, window_minutes=b-a,
                rows=rows, instruments=result, replay_qualified=False,
                required_minutes=len(scheduled), all_required_observed_minutes=len(scheduled-missing_any),
                missing_any_required_ranges=_ranges(missing_any),
                coverage_status=("UNSPECIFIED" if not required else
                                 "GAPS" if missing_any else "MINUTES_OBSERVED"))
    if fields is not None:
        report["scanner_fields"] = fields.finish(a, b, session)
    return report


def audit_journal_coverage(receipt, *, start, end, guard, expected=None, include_fields=False):
    """Verify local file and read the full day to distinguish out-of-window tokens."""
    session = receipt["session"]
    base = _midnight(session)
    batches = read_journal_batches(receipt, guard=guard, start_ns=base,
                                   end_ns=base+1440*MINUTE, columns=COLUMNS)
    result = instrument_coverage(batches, session=session, start=start, end=end,
                                 guard=guard, expected=expected, include_fields=include_fields)
    if result["rows"] != receipt["records"]:
        raise ValueError("incomplete partition or cross-session rows")
    result["sha256"] = receipt["sha256"]
    return result


def audit_drive_coverage(state_dir, *, session, start, end, guard, expected=None, pin=None, include_fields=False):
    """Read one receipt-pinned Drive partition without downloading to local disk."""
    from .drive_parquet import _receipt, read_drive_batches
    _idle(guard)
    base = _midnight(session)
    receipt = _receipt(state_dir, session, pin)
    batches = read_drive_batches(state_dir, sessions=[session], guard=guard, start_ns=base,
                                 end_ns=base+1440*MINUTE, columns=COLUMNS,
                                 pins={session:receipt["sha256"]})
    result = instrument_coverage(batches, session=session, start=start, end=end,
                                 guard=guard, expected=expected, include_fields=include_fields)
    if result["rows"] != receipt["records"]:
        raise ValueError("incomplete Drive partition or cross-session rows")
    result["sha256"] = receipt["sha256"]
    return result

