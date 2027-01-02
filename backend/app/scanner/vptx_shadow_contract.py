"""Strict bounded snapshot contract for opt-in VPT-X shadow IPC.

Validation is performed by the non-live publisher. Never call this on an
Angel One socket callback, durable recorder ACK, or scanner entry path.
"""
import json
from math import isfinite

MAX_PAYLOAD_BYTES = 48 * 1024
MAX_CANDIDATES = 12
MAX_FUTURES_ROWS = 256
MAX_1M_BARS = 60
MAX_5M_BARS = 36


def _number(value):
    return type(value) in (int, float) and isfinite(value)


def validate_shadow_payload(snapshot, candidates, futures_rows, asof_ms):
    if type(snapshot) is not dict or type(candidates) is not list:
        return "INVALID_SHAPE"
    one, five = snapshot.get("one_minute"), snapshot.get("five_minute")
    if type(one) is not list or type(five) is not list:
        return "INVALID_CANDLES"
    if len(one) > MAX_1M_BARS or len(five) > MAX_5M_BARS:
        return "OVERSIZED_HISTORY"
    if len(candidates) > MAX_CANDIDATES:
        return "OVERSIZED_CANDIDATES"
    if futures_rows is not None and (type(futures_rows) is not list or
                                     len(futures_rows) > MAX_FUTURES_ROWS):
        return "OVERSIZED_FUTURES"
    if asof_ms is not None and (type(asof_ms) is not int or asof_ms < 0):
        return "INVALID_ASOF"
    for bars in (one, five):
        for bar in bars:
            if type(bar) is not dict or type(bar.get("start_ms")) is not int:
                return "INVALID_CANDLES"
            if not all(_number(bar.get(k)) for k in ("open", "high", "low", "close")):
                return "INVALID_CANDLES"
    for candidate in candidates:
        if type(candidate) is not dict or candidate.get("pattern") not in (
                "V_REVERSAL", "COMPRESSION_REVERSAL", "SWING_EXHAUSTION"):
            return "INVALID_CANDIDATES"
        if candidate.get("direction") not in ("BUY", "SELL"):
            return "INVALID_CANDIDATES"
    if futures_rows is not None:
        for row in futures_rows:
            if type(row) is not dict or type(row.get("timestamp_ms")) is not int or not _number(row.get("price")):
                return "INVALID_FUTURES"
            if any(key in row and not _number(row[key]) for key in ("oi", "volume")):
                return "INVALID_FUTURES"
    try:
        size = len(json.dumps((snapshot, candidates, futures_rows, asof_ms),
                              allow_nan=False, separators=(",", ":")).encode("utf-8"))
    except (TypeError, ValueError, OverflowError):
        return "INVALID_ENCODING"
    if size > MAX_PAYLOAD_BYTES:
        return "OVERSIZED_BYTES"
    return None
