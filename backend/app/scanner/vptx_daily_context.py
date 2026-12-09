"""Small, read-only previous-session spot context. No network or broker code."""
import json
from datetime import date
from math import isfinite
from pathlib import Path

CACHE_PATH = Path("/var/lib/algo-vptx-eod/previous_session.json")
MAX_CACHE_BYTES = 4096
SYMBOLS = ("NIFTY", "BANKNIFTY")


def day(value):
    if not isinstance(value, str):
        raise ValueError("invalid session date")
    parsed = date.fromisoformat(value)
    if parsed.isoformat() != value:
        raise ValueError("noncanonical session date")
    return parsed


def validate(payload, trading_day):
    """Reject wrong target session, bad geometry and partial symbol sets."""
    if not isinstance(payload, dict) or payload.get("version") != 1:
        raise ValueError("invalid daily context schema")
    if payload.get("source") != "NSE_AUTHORIZED_EOD":
        raise ValueError("invalid source")
    if day(payload.get("for_session")) != trading_day:
        raise ValueError("wrong target session")
    if day(payload.get("previous_session")) >= trading_day:
        raise ValueError("not a completed prior session")
    rows = payload.get("indices")
    if not isinstance(rows, dict) or set(rows) != set(SYMBOLS):
        raise ValueError("incomplete index context")
    clean = {}
    for symbol, row in rows.items():
        if not isinstance(row, dict) or set(row) != {"open","high","low","close"}:
            raise ValueError("invalid OHLC fields")
        if any(type(v) not in (float,int) or not isfinite(v) or v <= 0 for v in row.values()):
            raise ValueError("nonfinite or nonpositive OHLC")
        if not row["low"] <= min(row["open"],row["close"]) <= max(row["open"],row["close"]) <= row["high"]:
            raise ValueError("inconsistent OHLC")
        if row["high"] <= row["low"]:
            raise ValueError("empty daily range")
        clean[symbol] = dict(row)
    return {**payload, "indices":clean}


def load_cache(path, trading_day):
    try:
        with Path(path).open("rb") as stream:
            raw = stream.read(MAX_CACHE_BYTES+1)
        if len(raw)>MAX_CACHE_BYTES:
            raise ValueError("oversized cache")
        return validate(json.loads(raw),trading_day)
    except (OSError,ValueError,TypeError,OverflowError,RecursionError):
        return None


def context(snapshot, symbol, spot_price):
    """Pure constant-size projection. NSE index OHLC vs live SPOT only."""
    if snapshot is None or symbol not in snapshot["indices"]:
        return {"quality":"UNAVAILABLE"}
    if type(spot_price) not in (float,int) or not isfinite(spot_price) or spot_price<=0:
        return {"quality":"SPOT_UNAVAILABLE"}
    row=snapshot["indices"][symbol]
    high,low,close=row["high"],row["low"],row["close"]
    return {"quality":"PREVIOUS_SESSION_SPOT_CONTEXT",
            "previous_session":snapshot["previous_session"],
            "previous_open":row["open"],"previous_high":high,"previous_low":low,"previous_close":close,
            "distance_to_high":high-spot_price,"distance_from_low":spot_price-low,
            "previous_range":high-low,"previous_midpoint":(high+low)/2,
            "close_deviation":spot_price-close,
            "range_position":(spot_price-low)/(high-low)}
