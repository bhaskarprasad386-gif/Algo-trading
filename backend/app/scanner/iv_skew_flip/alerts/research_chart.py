"""Offline, point-in-time daily/weekly spot chart features for IV research.

The supplied manifest declares an authorized source and verified trading dates.
Internal consistency is checked here; external authenticity is not certified.
No broker, database, live scanner, or network dependency.
"""
from datetime import datetime, time, timedelta
from math import isfinite
from pathlib import Path
from zoneinfo import ZoneInfo
import json

from app.scanner.vptx_daily_context import day, validate

IST = ZoneInfo("Asia/Kolkata")
NS = 10**9
MAX_BYTES = 256 * 1024
MAX_DAYS = 120
SYMBOLS = ("NIFTY", "BANKNIFTY")
FEATURE_NAMES = (
    "daily_high_distance_bps", "daily_low_distance_bps", "daily_close_distance_bps",
    "daily_range_position", "daily_5_session_return_bps",
    "weekly_high_distance_bps", "weekly_low_distance_bps", "weekly_close_distance_bps",
    "weekly_range_position", "weekly_close_return_bps",
    "swing_high_distance_bps", "swing_low_distance_bps",
    "nearest_support_distance_bps", "nearest_resistance_distance_bps",
)


def _stamp(date, clock=time(0)):
    return int(datetime.combine(date, clock, IST).timestamp()) * NS


def _positive(value):
    return type(value) in (int, float) and isfinite(value) and value > 0


def load_chart_history(path):
    def reject(value):
        raise ValueError("nonfinite chart JSON: "+value)
    with Path(path).open("rb") as source:
        raw = source.read(MAX_BYTES+1)
    if len(raw) > MAX_BYTES:
        raise ValueError("chart history byte limit")
    return json.loads(raw, parse_constant=reject)


class ChartHistory:
    """Build constant-size daily/weekly context once per replay session."""
    def __init__(self, manifest, *, session_date, first_frame_ns):
        if (not isinstance(manifest, dict) or manifest.get("contract") != "iv-eod-chart-history-v1"
                or manifest.get("source") != "NSE_AUTHORIZED_EOD"):
            raise ValueError("invalid chart history contract/source")
        target = day(session_date)
        if day(manifest.get("for_session")) != target:
            raise ValueError("chart target session mismatch")
        start = day(manifest.get("coverage_start"))
        if not target-timedelta(days=MAX_DAYS) <= start < target:
            raise ValueError("chart calendar coverage out of bounds")
        cutoff = manifest.get("as_of_ns")
        if (type(cutoff) is not int or not 0 < cutoff <= first_frame_ns
                or cutoff > _stamp(target, time(9,15))):
            raise ValueError("chart snapshot not available before replay/open")
        expected_raw = manifest.get("expected_sessions")
        if not isinstance(expected_raw,list) or not 1 <= len(expected_raw) <= MAX_DAYS:
            raise ValueError("invalid chart session manifest")
        expected = [day(value) for value in expected_raw]
        if expected != sorted(set(expected)) or any(not start <= x < target for x in expected):
            raise ValueError("future, duplicate or out-of-range chart session")
        raw_rows = manifest.get("rows")
        if not isinstance(raw_rows,dict) or not set(raw_rows) <= set(expected_raw):
            raise ValueError("unexpected chart session row")
        rows = {}
        for stamp, raw in raw_rows.items():
            source_day = day(stamp)
            if not isinstance(raw,dict):
                raise ValueError("invalid chart row")
            available = raw.get("available_at_ns")
            # Require a declared completed EOD row, not a partial same-day
            # candle. Availability is source evidence, never inferred from OHLC.
            if (type(available) is not int or not _stamp(source_day,time(15,30)) <= available <= cutoff):
                raise ValueError("chart row availability violates point-in-time cutoff")
            clean = validate({"version":1,"source":"NSE_AUTHORIZED_EOD",
                "for_session":session_date,"previous_session":stamp,
                "indices":raw.get("indices")},target)
            rows[source_day] = clean["indices"]
        self.session_date = session_date
        self.cutoff = cutoff
        self.baselines = {}
        current_monday = target-timedelta(days=target.weekday())

        def complete_days(dates):
            return bool(dates) and all(x in rows for x in dates)

        def week(first):
            last = first+timedelta(days=7)
            dates = [x for x in expected if first <= x < last]
            return dates if start <= first and last <= target and complete_days(dates) else []

        previous_week = week(current_monday-timedelta(days=7))
        earlier_week = week(current_monday-timedelta(days=14))
        last_five = expected[-5:] if len(expected)>=5 and complete_days(expected[-5:]) else []
        last_ten = expected[-10:] if len(expected)>=10 and complete_days(expected[-10:]) else []
        self.coverage = {
            "calendar_start":start.isoformat(), "expected_sessions":len(expected),
            "available_sessions":len(rows), "previous_session":expected[-1].isoformat(),
            "previous_session_available":expected[-1] in rows,
            "previous_week_complete_in_manifest":bool(previous_week),
            "earlier_week_complete_in_manifest":bool(earlier_week),
            "daily_5_session_complete":bool(last_five),
            "daily_10_session_complete":bool(last_ten),
            "previous_week_sessions":[x.isoformat() for x in previous_week],
            "calendar_authenticity_certified":False,
        }
        for symbol in SYMBOLS:
            daily = rows[expected[-1]][symbol] if expected[-1] in rows else None
            weekly = self._aggregate([rows[x][symbol] for x in previous_week])
            earlier = self._aggregate([rows[x][symbol] for x in earlier_week])
            five = [rows[x][symbol] for x in last_five]
            ten = [rows[x][symbol] for x in last_ten]
            highs, lows = [], []
            # Two completed neighbours on either side; no future candle
            # beyond this pre-session snapshot can confirm a pivot.
            for i in range(2,len(ten)-2):
                neighbours = ten[i-2:i]+ten[i+1:i+3]
                if all(ten[i]["high"]>x["high"] for x in neighbours):
                    highs.append(ten[i]["high"])
                if all(ten[i]["low"]<x["low"] for x in neighbours):
                    lows.append(ten[i]["low"])
            self.baselines[symbol] = (daily,weekly,earlier,five,
                                     highs[-1] if highs else None,lows[-1] if lows else None)

    @staticmethod
    def _aggregate(rows):
        if not rows:
            return None
        return {"open":rows[0]["open"],"high":max(x["high"] for x in rows),
                "low":min(x["low"] for x in rows),"close":rows[-1]["close"]}

    def features(self, symbol, spot, *, decision_ns):
        out = dict.fromkeys(FEATURE_NAMES)
        if type(decision_ns) is not int or decision_ns < self.cutoff:
            raise ValueError("chart features precede snapshot availability")
        if symbol not in self.baselines:
            raise ValueError("invalid chart symbol")
        if not _positive(spot):
            return out
        daily,weekly,earlier,five,swing_high,swing_low = self.baselines[symbol]
        def distance(level):
            return (level-spot)/spot*10000
        levels = []
        for label,bar in (("daily",daily),("weekly",weekly)):
            if bar:
                for field in ("high","low","close"):
                    out[label+"_"+field+"_distance_bps"] = distance(bar[field])
                out[label+"_range_position"] = (spot-bar["low"])/(bar["high"]-bar["low"])
                levels.extend((bar["high"],bar["low"]))
        if five:
            out["daily_5_session_return_bps"] = (five[-1]["close"]/five[0]["close"]-1)*10000
        if weekly and earlier:
            out["weekly_close_return_bps"] = (weekly["close"]/earlier["close"]-1)*10000
        for name,level in (("swing_high",swing_high),("swing_low",swing_low)):
            if level is not None:
                out[name+"_distance_bps"] = distance(level)
                levels.append(level)
        below = [x for x in levels if x <= spot]
        above = [x for x in levels if x >= spot]
        if below:
            out["nearest_support_distance_bps"] = -distance(max(below))
        if above:
            out["nearest_resistance_distance_bps"] = distance(min(above))
        return out
