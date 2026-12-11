"""Small pure OI evidence contract shared by this scanner and its sender."""
from math import isfinite


def _signed(value):
    try:
        return type(value) in (int, float) and isfinite(value) and 0 < abs(value) <= 1e15
    except (OverflowError, ValueError):
        return False


def confirmation(oi, label, arm_ns, entry_ns):
    """Validate an observed price/OI quadrant and freeze its provenance.

    Source chronology is not an elapsed-time limit. Same-timestamp distinct
    accepted observations are permitted; no wall clock is consulted.
    """
    if not isinstance(oi, dict):
        return None
    price, delta = oi.get("price_delta"), oi.get("delta")
    source, start = oi.get("source_ns"), oi.get("interval_start_ns")
    if not _signed(price) or not _signed(delta):
        return None
    if not all(type(n) is int and 0 < n < 10**19 for n in (start, source, arm_ns, entry_ns)):
        return None
    if not (start <= source and arm_ns <= source <= entry_ns):
        return None
    observed = ("LONG_BUILD_UP" if delta > 0 else "SHORT_COVERING") if price > 0 else (
        "SHORT_BUILD_UP" if delta > 0 else "LONG_UNWINDING")
    if observed != label or oi.get("classification") != label:
        return None
    return {"classification": observed, "delta": delta, "price_delta": price,
            "source_ns": source, "interval_start_ns": start}
