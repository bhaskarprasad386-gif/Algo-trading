"""Pure futures confirmation evidence for VPT-X shadow comparison.

Accepts already-admitted futures observations only. Never owns sockets, reads
recorder files, waits for I/O, or authorizes a trade/Telegram alert.
"""
from math import isfinite

MAX_OBSERVATIONS = 256
MAX_WINDOW_MS = 5 * 60_000
MAX_LATEST_AGE_MS = 15_000


def _number(value):
    return type(value) in (int, float) and isfinite(value)


def futures_confirmation(observations, direction, *, asof_ms=None):
    if direction not in ("BUY", "SELL"):
        raise ValueError("invalid direction")
    rows = observations[-MAX_OBSERVATIONS:]
    if len(rows) < 3:
        return {"status": "INSUFFICIENT_DATA", "verdict": "UNKNOWN"}
    for row in rows:
        if not (_number(row.get("price")) and row["price"] > 0 and
                type(row.get("timestamp_ms")) is int):
            return {"status": "INVALID_DATA", "verdict": "UNKNOWN"}
    if any(a["timestamp_ms"] >= b["timestamp_ms"] for a, b in zip(rows, rows[1:])):
        return {"status": "NON_MONOTONIC", "verdict": "UNKNOWN"}
    if asof_ms is not None:
        if type(asof_ms) is not int or asof_ms < rows[-1]["timestamp_ms"]:
            return {"status": "INVALID_ASOF", "verdict": "UNKNOWN"}
        if asof_ms - rows[-1]["timestamp_ms"] > MAX_LATEST_AGE_MS:
            return {"status": "STALE_FUTURES", "verdict": "UNKNOWN"}
    latest_ms = rows[-1]["timestamp_ms"]
    rows = [row for row in rows if latest_ms - row["timestamp_ms"] <= MAX_WINDOW_MS]
    if len(rows) < 3:
        return {"status": "INSUFFICIENT_WINDOW", "verdict": "UNKNOWN"}
    # Compare first/last only when both carry actual OI and cumulative volume.
    first, last = rows[0], rows[-1]
    oi_known = all(_number(row.get("oi")) and row["oi"] >= 0 for row in (first, last))
    vol_known = all(_number(row.get("volume")) and row["volume"] >= 0 for row in (first, last))
    oi_delta = last["oi"] - first["oi"] if oi_known else None
    volume_delta = last["volume"] - first["volume"] if vol_known and last["volume"] >= first["volume"] else None
    change = last["price"] - first["price"]
    favorable = change > 0 if direction == "BUY" else change < 0
    adverse = change < 0 if direction == "BUY" else change > 0
    if not oi_known or volume_delta is None:
        verdict = "UNKNOWN"
    elif favorable and volume_delta > 0:
        verdict = "FAVORABLE_PARTICIPATION"
    elif adverse and volume_delta > 0:
        verdict = "OPPOSING_PARTICIPATION"
    else:
        verdict = "INCONCLUSIVE"
    if change > 0 and oi_delta is not None:
        positioning = "LONG_BUILDUP" if oi_delta > 0 else "SHORT_COVERING" if oi_delta < 0 else "OI_FLAT"
    elif change < 0 and oi_delta is not None:
        positioning = "SHORT_BUILDUP" if oi_delta > 0 else "LONG_UNWINDING" if oi_delta < 0 else "OI_FLAT"
    else:
        positioning = "UNAVAILABLE" if oi_delta is None else "PRICE_FLAT"
    return {"status": "READY", "verdict": verdict, "positioning_proxy": positioning,
            "price_change": change, "oi_change": oi_delta,
            "volume_change": volume_delta, "quality": "FUTURES_PRICE_OI_VOLUME_PROXY",
            "shadow_only": True}
