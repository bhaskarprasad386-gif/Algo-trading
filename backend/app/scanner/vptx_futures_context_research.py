"""Read-only futures OI/basis comparison for confirmed swing research.

No inferred missing OI, no wall-clock freshness rejection, no signals.
Caller supplies source-ordered, same-contract, same-session observations.
"""
from __future__ import annotations

from math import isfinite


def _number(value):
    try:
        n = float(value)
        return n if isfinite(n) else None
    except (TypeError, ValueError, OverflowError):
        return None


def compare_futures_context(observations, *, max_observations=1200):
    """Compare first and last valid source observations, without interpolation.

    Required per row: source_timestamp_ns, futures_price, spot_price,
    futures_oi, contract_id, session_date. OI must be broker-observed.
    A repeated OI is valid but does not prove new positioning.
    """
    if not isinstance(max_observations, int) or max_observations < 2:
        raise ValueError("max_observations must be >= 2")
    from collections import deque
    rows = list(deque(observations, maxlen=max_observations))
    base = {"status": "INSUFFICIENT_DATA", "actionable": False,
            "observations": len(rows), "source": "BROKER_OBSERVED_FUTURES_ONLY"}
    if len(rows) < 2:
        return {**base, "reason": "TWO_OBSERVATIONS_REQUIRED"}
    required = ("source_timestamp_ns", "futures_price", "spot_price",
                "futures_oi", "contract_id", "session_date")
    if any(any(key not in row or row[key] is None for key in required)
           for row in rows):
        return {**base, "reason": "REQUIRED_FIELDS_MISSING"}
    identity = (rows[0]["contract_id"], rows[0]["session_date"])
    if any((r["contract_id"], r["session_date"]) != identity for r in rows):
        return {**base, "reason": "MIXED_CONTRACT_OR_SESSION"}
    # Never convert epoch nanoseconds to float: distinct ticks can collapse
    # above 2**53 and corrupt causality/coverage checks.
    timestamps = [r["source_timestamp_ns"] for r in rows]
    if (any(type(t) is not int or t <= 0 for t in timestamps)
            or any(b <= a for a, b in zip(timestamps, timestamps[1:]))):
        return {**base, "reason": "NON_MONOTONIC_SOURCE_TIMESTAMPS"}
    for row in rows:
        values = [_number(row[k]) for k in ("futures_price", "spot_price", "futures_oi")]
        if any(v is None for v in values) or values[0] <= 0 or values[1] <= 0 or values[2] < 0:
            return {**base, "reason": "INVALID_FUTURES_VALUES"}
    first, last = rows[0], rows[-1]
    price_change = float(last["futures_price"]) - float(first["futures_price"])
    oi_change = float(last["futures_oi"]) - float(first["futures_oi"])
    initial_basis = float(first["futures_price"]) - float(first["spot_price"])
    final_basis = float(last["futures_price"]) - float(last["spot_price"])
    return {**base, "status": "OBSERVED", "reason": None,
            "contract_id": identity[0], "session_date": identity[1],
            "source_start_ns": int(timestamps[0]), "source_end_ns": int(timestamps[-1]),
            "futures_price_change": price_change, "futures_oi_change": oi_change,
            "basis_start_points": initial_basis, "basis_end_points": final_basis,
            "basis_change_points": final_basis - initial_basis,
            "oi_unchanged": oi_change == 0,
            "interpretation": "DESCRIPTIVE_ONLY_NOT_POSITIONING_PROOF"}
