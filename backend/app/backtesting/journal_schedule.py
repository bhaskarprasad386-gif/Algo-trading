"""Offline calendar hints for index journals, never a live-market switch."""
from datetime import date, timedelta

from .drive_catalog_refresh import lookup_drive_sessions
from .nse_2025_holidays import (
    NSE_EQUITY_TRADING_HOLIDAYS_2025, NSE_FNO_TRADING_HOLIDAYS_2025,
    NSE_MUHURAT_TRADING_DATES_2025,
)
from .nse_2026_holidays import (
    NSE_EQUITY_TRADING_HOLIDAYS_2026, NSE_FNO_TRADING_HOLIDAYS_2026,
    NSE_MUHURAT_TRADING_DATES_2026,
)

_CALENDARS = {
    2025: (NSE_EQUITY_TRADING_HOLIDAYS_2025, NSE_FNO_TRADING_HOLIDAYS_2025,
           NSE_MUHURAT_TRADING_DATES_2025),
    2026: (NSE_EQUITY_TRADING_HOLIDAYS_2026, NSE_FNO_TRADING_HOLIDAYS_2026,
           NSE_MUHURAT_TRADING_DATES_2026),
}


def schedule_hint(day):
    if day.year not in _CALENDARS:
        return "UNKNOWN"
    equity, derivatives, special = _CALENDARS[day.year]
    if day in special:
        return "SPECIAL_SESSION"
    if day.weekday() >= 5:
        return "WEEKEND"
    if day in equity and day in derivatives:
        return "HOLIDAY"
    if day in equity or day in derivatives:
        return "SEGMENT_REVIEW"
    return "REGULAR"


def plan_journal_range(state_dir, *, start, end, special_sessions=()):
    """One offline query. Keep possible exceptions visible, without fetching payloads."""
    first, last = date.fromisoformat(start), date.fromisoformat(end)
    days = (last - first).days + 1
    if first.isoformat() != start or last.isoformat() != end or not 1 <= days <= 366:
        raise ValueError("expected an inclusive ISO range of 1 to 366 days")
    dates = [first + timedelta(days=i) for i in range(days)]
    schedule = {day.isoformat(): schedule_hint(day) for day in dates}
    for day in special_sessions:
        if day not in schedule:
            raise ValueError("special session outside requested range")
        schedule[day] = "SPECIAL_SESSION"
    catalog = lookup_drive_sessions(state_dir, sessions=list(schedule))
    expected, closed, review = [], [], []
    for day, kind in schedule.items():
        if kind in ("REGULAR", "SPECIAL_SESSION"):
            expected.append(day)
        elif kind in ("WEEKEND", "HOLIDAY"):
            closed.append(day)
        else:
            review.append(day)
    rows = catalog["sessions"]
    return dict(generation=catalog["generation"], schedule=schedule,
                candidates=[d for d in expected if rows[d]],
                missing_expected=[d for d in expected if not rows[d]],
                closed_with_archives=[d for d in closed if rows[d]],
                closed_without_archives=[d for d in closed if not rows[d]],
                calendar_review=review, multiple=catalog["multiple"],
                coverage_status="UNKNOWN", replay_qualified=False)
