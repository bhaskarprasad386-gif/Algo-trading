"""Exchange-aware weekly/monthly expiry classification for shared index market data."""
from datetime import date
from typing import Iterable

from .shared_index_option_selection import _parse_expiry

# NSE's weekly index option is NIFTY; BSE's is SENSEX. Other supported
# indices are monthly-only. This is shared market-data metadata, not strategy logic.
WEEKLY_EXPIRY_INDEX_SYMBOLS = frozenset({"NIFTY", "SENSEX"})


def classify_index_expiry_dates(symbol: str, dates: Iterable[date]) -> dict[date, str]:
    """Classify listed expiries without inventing weekly cycles for monthly-only indices."""
    normalized_symbol = str(symbol or "").strip().upper()
    unique_dates = sorted(set(dates))
    if normalized_symbol not in WEEKLY_EXPIRY_INDEX_SYMBOLS:
        return {expiry: "MONTHLY" for expiry in unique_dates}

    monthly_dates = {
        max(
            (expiry for expiry in unique_dates if expiry.year == year and expiry.month == month),
            default=None,
        )
        for year, month in {(expiry.year, expiry.month) for expiry in unique_dates}
    }
    monthly_dates.discard(None)
    return {
        expiry: "MONTHLY" if expiry in monthly_dates else "WEEKLY"
        for expiry in unique_dates
    }


def locked_option_expiry_type_allowed(underlying: str, expiry_type: str | None) -> bool:
    """NIFTY front expiry may be weekly or monthly; BANKNIFTY remains monthly."""
    return isinstance(expiry_type, str) and expiry_type in ({"WEEKLY", "MONTHLY"} if underlying == "NIFTY"
                           else {"MONTHLY"} if underlying == "BANKNIFTY" else set())


def listed_index_option_expiries(rows: Iterable[dict], underlying: str) -> list[date]:
    # An option master repeats each expiry once per strike and option side.
    # Collect distinct source strings first so a spot-triggered rotation parses
    # only the small expiry set, never every contract row.
    expiry_values = set()
    for row in rows:
        if (str(row.get("exch_seg", "")).strip().upper() != "NFO"
                or str(row.get("name", "")).strip().upper() != underlying
                or str(row.get("instrumenttype", "")).strip().upper() != "OPTIDX"):
            continue
        value = str(row.get("expiry") or "").strip().upper()
        if value:
            expiry_values.add(value)

    dates = set()
    for value in expiry_values:
        try:
            dates.add(_parse_expiry(value))
        except (ValueError, TypeError):
            continue
    return sorted(dates)

