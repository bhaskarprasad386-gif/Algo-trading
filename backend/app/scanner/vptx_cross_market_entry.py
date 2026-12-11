"""Causal entry-time spot/future alignment diagnostics; no age gate or I/O."""
from app.scanner.vptx_early_entry import FAST_TICKS

DAY_NS = 86_400_000_000_000
IST_NS = 19_800_000_000_000


def _day(ns):
    return (ns + IST_NS) // DAY_NS


def _provider(row):
    return str(row.get("session") or "").rsplit(":", 3)[0]


def aligned_entry_context(futures, spot):
    """Use observed spot as-of endpoints of the futures micro window.

    Source timestamps need not be in canonical tape order. Only received
    rows are available to the caller; no future spot source observation is
    used. Missing evidence is not a veto. The bounded scan runs on entry only.
    """
    if len(futures) <= FAST_TICKS:
        return {"quality": "FUTURES_WINDOW_UNAVAILABLE"}
    first, last = futures[-FAST_TICKS-1], futures[-1]
    start, end = first["timestamp_ns"], last["timestamp_ns"]
    provider = _provider(last)
    if start >= end or _day(start) != _day(end):
        return {"quality": "FUTURES_SOURCE_WINDOW_UNAVAILABLE"}
    if not spot:
        return {"quality": "SPOT_UNAVAILABLE"}
    if not provider or _provider(spot[-1]) != provider:
        return {"quality": "PROVIDER_EPOCH_MISMATCH"}
    left = right = None
    for row in spot:
        stamp = row["timestamp_ns"]
        if (_provider(row) != provider or _day(stamp) != _day(end)
                or row.get("session") != spot[-1].get("session")
                or row.get("key") != spot[-1].get("key")):
            continue
        if stamp <= start and (left is None or stamp >= left["timestamp_ns"]):
            left = row
        if stamp <= end and (right is None or stamp >= right["timestamp_ns"]):
            right = row
    if left is None or right is None or right["timestamp_ns"] <= start:
        return {"quality": "SPOT_WINDOW_UNAVAILABLE"}
    fut_delta = last["price"] - first["price"]
    spot_delta = right["price"] - left["price"]
    return {"quality": "CAUSAL_ASOF", "futures_change": fut_delta,
            "spot_change": spot_delta, "basis_change": fut_delta - spot_delta,
            "futures_start_ns": start, "futures_end_ns": end,
            "spot_start_ns": left["timestamp_ns"], "spot_end_ns": right["timestamp_ns"]}


def directional_entry_context(context, direction, unit):
    """Compare direction against existing calibrated noise unit, not time."""
    result = dict(context)
    result["noise_unit"] = unit
    result["classification"] = "UNAVAILABLE"
    if context["quality"] != "CAUSAL_ASOF":
        return result
    side = 1 if direction == "BUY" else -1
    fut, spot = side * context["futures_change"], side * context["spot_change"]
    if fut <= 0:
        classification = "FUTURES_NOT_ALIGNED"
    elif spot <= -unit:
        classification = "DIRECTIONAL_CONFLICT"
    elif spot >= unit:
        classification = "DIRECTIONAL_AGREEMENT"
    else:
        classification = "SPOT_NEUTRAL"
    result["classification"] = classification
    return result
