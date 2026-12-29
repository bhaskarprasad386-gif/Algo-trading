"""Authoritative NSE F&O trading-session calendar for Angel One native IV."""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
import json
import os
from pathlib import Path
from typing import Mapping
from zoneinfo import ZoneInfo

from app.backtesting.nse_2026_holidays import NSE_FNO_TRADING_HOLIDAYS_2026
from app.backtesting.nse_2027_holidays import NSE_FNO_TRADING_HOLIDAYS_2027

IST = ZoneInfo("Asia/Kolkata")
DEFAULT_OPEN = time(9, 15)
DEFAULT_CLOSE = time(15, 30)
CALENDAR_ENV_VAR = "ALGO_NSE_FNO_CALENDAR_PATH"


@dataclass(frozen=True)
class SessionDecision:
    is_open: bool
    calendar_verified: bool
    reason: str
    session_date: date | None
    next_open_ns: int | None = None


def same_ist_session(ts_a_ns: int, ts_b_ns: int) -> bool:
    """Return True only when two nanosecond timestamps fall on the same IST date."""
    if (type(ts_a_ns) is not int or type(ts_b_ns) is not int
            or ts_a_ns <= 0 or ts_b_ns <= 0):
        return False
    day_a = datetime.fromtimestamp(ts_a_ns / 1_000_000_000, IST).date()
    day_b = datetime.fromtimestamp(ts_b_ns / 1_000_000_000, IST).date()
    return day_a == day_b


def _load_external_calendar(path_str: str | None) -> tuple[dict[int, frozenset[date]], dict[date, tuple[time, time]]]:
    if not path_str:
        return {}, {}
    path = Path(path_str)
    if not path.is_file():
        return {}, {}
    payload = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(payload, dict):
        raise ValueError("invalid NSE F&O calendar JSON")
    holidays_by_year: dict[int, frozenset[date]] = {}
    raw_years = payload.get("holidays_by_year") or {}
    for year_str, dates in raw_years.items():
        year = int(year_str)
        holidays_by_year[year] = frozenset(date.fromisoformat(d) for d in dates)
    special: dict[date, tuple[time, time]] = {}
    raw_special = payload.get("special_sessions") or {}
    for day_str, bounds in raw_special.items():
        day = date.fromisoformat(day_str)
        open_t = time.fromisoformat(bounds["open"])
        close_t = time.fromisoformat(bounds["close"])
        if open_t >= close_t:
            raise ValueError(f"invalid special session bounds for {day_str}")
        special[day] = (open_t, close_t)
    return holidays_by_year, special


class NSEFnoSessionPolicy:
    """Explicit, injectable NSE F&O trading-session gate.

    Never invents holiday calendars for unverified future years. When the
    calendar for a year is unavailable, live signal authorization and routine
    REST polling fail closed with CALENDAR_UNVERIFIED_YEAR.
    """

    def __init__(
        self,
        *,
        holidays_by_year: Mapping[int, frozenset[date]] | None = None,
        special_sessions: Mapping[date, tuple[time, time]] | None = None,
        open_time: time = DEFAULT_OPEN,
        close_time: time = DEFAULT_CLOSE,
        calendar_path: str | None = None,
    ) -> None:
        if open_time >= close_time:
            raise ValueError("open_time must precede close_time")
        self.open_time = open_time
        self.close_time = close_time

        merged_years: dict[int, frozenset[date]] = {
            2026: NSE_FNO_TRADING_HOLIDAYS_2026,
            2027: NSE_FNO_TRADING_HOLIDAYS_2027,
        }
        merged_special: dict[date, tuple[time, time]] = {}

        ext_path = calendar_path if calendar_path is not None else os.environ.get(CALENDAR_ENV_VAR)
        self._calendar_error: str | None = None
        try:
            ext_years, ext_special = _load_external_calendar(ext_path)
            merged_years.update(ext_years)
            merged_special.update(ext_special)
        except Exception as exc:
            self._calendar_error = type(exc).__name__

        if holidays_by_year is not None:
            for year, days in holidays_by_year.items():
                merged_years[int(year)] = frozenset(days)
        if special_sessions is not None:
            for day, bounds in special_sessions.items():
                if bounds[0] >= bounds[1]:
                    raise ValueError(f"invalid special session bounds for {day}")
                merged_special[day] = (bounds[0], bounds[1])

        self.holidays_by_year = merged_years
        self.verified_years = frozenset(merged_years.keys())
        self.special_sessions = merged_special

    def _session_bounds_for_day(self, day: date) -> tuple[time, time] | None:
        if day.year not in self.verified_years:
            return None
        if day in self.special_sessions:
            return self.special_sessions[day]
        if day.weekday() >= 5:
            return None
        if day in self.holidays_by_year[day.year]:
            return None
        return (self.open_time, self.close_time)

    def session_window_ns(self, day: date) -> tuple[str, int, int] | None:
        """Return only an explicitly verified session's exact IST bounds."""
        if self._calendar_error is not None:
            return None
        bounds = self._session_bounds_for_day(day)
        if bounds is None:
            return None
        return (day.isoformat(),
                int(datetime.combine(day, bounds[0], IST).timestamp()) * 1_000_000_000,
                int(datetime.combine(day, bounds[1], IST).timestamp()) * 1_000_000_000)

    def previous_session_date(self, day: date) -> str | None:
        """Previous calendar-verified F&O trading date; never guess a missing year."""
        if self._calendar_error is not None or day.year not in self.verified_years:
            return None
        for offset in range(1, 32):
            candidate = day - timedelta(days=offset)
            if candidate.year not in self.verified_years:
                return None
            if self._session_bounds_for_day(candidate) is not None:
                return candidate.isoformat()
        return None

    def _next_open_ns(self, current: datetime) -> int | None:
        day = current.date()
        for offset in range(0, 15):
            candidate = day + timedelta(days=offset)
            bounds = self._session_bounds_for_day(candidate)
            if bounds is None:
                continue
            open_dt = datetime.combine(candidate, bounds[0], IST)
            if open_dt > current:
                return int(open_dt.timestamp()) * 1_000_000_000
        return None

    def evaluate(self, now_ns: int) -> SessionDecision:
        if type(now_ns) is not int or now_ns <= 0:
            return SessionDecision(False, False, "INVALID_TIMESTAMP", None, None)
        if self._calendar_error is not None:
            day = datetime.fromtimestamp(now_ns / 1_000_000_000, IST).date()
            return SessionDecision(False, False, "CALENDAR_LOAD_ERROR", day, None)
        current = datetime.fromtimestamp(now_ns / 1_000_000_000, IST)
        day = current.date()
        if day.year not in self.verified_years:
            return SessionDecision(False, False, "CALENDAR_UNVERIFIED_YEAR", day, None)

        if day in self.special_sessions:
            open_t, close_t = self.special_sessions[day]
            if open_t <= current.time() < close_t:
                return SessionDecision(True, True, "IN_SPECIAL_SESSION", day, None)
            return SessionDecision(
                False, True, "OUTSIDE_SPECIAL_SESSION", day, self._next_open_ns(current),
            )

        if day.weekday() >= 5:
            return SessionDecision(False, True, "WEEKEND", day, self._next_open_ns(current))

        if day in self.holidays_by_year[day.year]:
            return SessionDecision(False, True, "EXCHANGE_HOLIDAY", day, self._next_open_ns(current))

        if self.open_time <= current.time() < self.close_time:
            return SessionDecision(True, True, "IN_SESSION", day, None)

        return SessionDecision(
            False, True, "OUTSIDE_MARKET_HOURS", day, self._next_open_ns(current),
        )
