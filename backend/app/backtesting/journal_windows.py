"""Coverage evidence for historical data selection. No signal or execution logic."""
from datetime import date
from collections.abc import Sequence
import json
from pathlib import Path

from .journal_schedule import schedule_hint

MINUTE = 60_000_000_000


def _label(m):
    return f"{m//60:02}:{m%60:02}"


def _ranges(minutes):
    result = []
    for m in sorted(minutes):
        if result and result[-1][1] == m:
            result[-1][1] += 1
        else:
            result.append([m, m+1])
    return [f"{_label(a)}-{_label(b)}" for a, b in result]


def reported_outages(session):
    """Operator-reported live fetch incidents, independent of observed gaps."""
    raw = json.loads(Path(__file__).with_name("source_incidents.json").read_bytes())
    result = {}
    for token, windows in raw.get(session, {}).items():
        for start, end in windows:
            a, b = [int(t[:2])*60 + int(t[3:]) for t in (start, end)]
            if not 0 <= a < b <= 1440 or (_label(a), _label(b)) != (start, end):
                raise ValueError("invalid source incident interval")
            result.setdefault(token, set()).update(range(a, b))
    return result


def gap_evidence(missing, incidents):
    confirmed = missing & incidents
    return dict(source_data_missing=_ranges(confirmed),
                attribution="OPERATOR_REPORTED" if confirmed else None,
                unexplained=_ranges(missing - confirmed))


class CoreMinutes:
    """Diagnostic only. Track both index spots and each observed front future."""
    def __init__(self, session, midnight_ns):
        self.session = session
        self.midnight = midnight_ns
        self.groups = {(name, kind): {} for name in ("NIFTY", "BANKNIFTY")
                       for kind in ("index", "future")}

    def observe(self, instrument, stamp, data):
        group = (data.get("underlying"), data.get("instrument_type"))
        if group not in self.groups:
            return
        if group[1] == "future":
            expiry = data.get("expiry")
            if not isinstance(expiry, str) or expiry[:7] != self.session[:7] or expiry < self.session:
                return
        if str(data.get("token")) != instrument.rsplit(":", 1)[-1]:
            return
        minute = (stamp - self.midnight) // MINUTE
        if 555 <= minute < 930:
            self.groups[group].setdefault(instrument, set()).add(minute)

    def finish(self):
        if schedule_hint(date.fromisoformat(self.session)) != "REGULAR":
            return {"status":"CALENDAR_REVIEW"}
        incidents = reported_outages(self.session)
        expected = set(range(555, 930))
        common = expected.copy()
        gaps, review = {}, []
        for (name, kind), tokens in self.groups.items():
            if len(tokens) != 1:
                review.append(f"{name} {kind}")
                common.clear()
                continue
            key, minutes = next(iter(tokens.items()))
            common.intersection_update(minutes)
            if minutes != expected:
                gaps[key] = gap_evidence(expected-minutes, incidents.get(key, set()))
        return dict(status="ROSTER_REVIEW" if review else "GAPS" if gaps else "MINUTES_OBSERVED",
                    expected_minutes=len(expected), common_minutes=len(common),
                    common_ranges=_ranges(common), gaps=gaps, roster_review=review)


def common_windows(report, instruments):
    """Select minutes with actual observations from every requested exact token."""
    if (not isinstance(instruments, Sequence) or isinstance(instruments, str) or not instruments
            or not all(isinstance(k, str) and k for k in instruments)
            or len(set(instruments)) != len(instruments)):
        raise ValueError("explicit distinct instruments required")
    from .journal_coverage import _midnight, _window
    base = _midnight(report["session"])
    start, end = _window(report["start_ist"], report["end_ist_exclusive"])
    common = set(range(start, end))
    first = base + start * MINUTE
    for key in instruments:
        row = report["instruments"].get(key)
        if not row or not row["window_rows"]:
            return []
        first = max(first, row["first_ns"])
        for interval in row["window_empty_ranges"]:
            a, b = _window(*interval.split("-"))
            common.difference_update(range(a, b))
    windows = []
    for interval in _ranges(common):
        a, b = _window(*interval.split("-"))
        windows.append(dict(start_ns=max(first, base + a*MINUTE), end_ns=base+b*MINUTE,
                            minutes=b-a, minute_range_ist=interval))
    return windows


def read_common_batches(report, *, instruments, guard, receipt=None, state_dir=None, columns=None):
    """Yield (window, batch) so separate intervals never silently become one session."""
    from .drive_catalog_refresh import _idle
    from .journal_parquet import read_journal_batches
    from .drive_parquet import read_drive_batches
    _idle(guard)
    if (receipt is None) == (state_dir is None):
        raise ValueError("choose one partition source")
    if receipt is not None and (receipt["sha256"] != report["sha256"]
                                or receipt["session"] != report["session"]):
        raise ValueError("coverage belongs to another partition")
    if not report.get("sha256"):
        raise ValueError("verified partition digest required")
    windows = common_windows(report, instruments)
    if not windows:
        raise ValueError("no common observation window")
    for window in windows:
        args = dict(start_ns=window["start_ns"], end_ns=window["end_ns"],
                    instruments=instruments, guard=guard)
        if columns is not None:
            args["columns"] = columns
        if receipt is not None:
            batches = read_journal_batches(receipt, **args)
        else:
            day = report["session"]
            batches = read_drive_batches(state_dir, sessions=[day], pins={day:report["sha256"]}, **args)
        for batch in batches:
            yield window, batch
