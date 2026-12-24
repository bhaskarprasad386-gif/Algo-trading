"""Causal, read-only alignment of confirmed swing legs and futures quotes.

No interpolation, no automatic backtest, no live signal changes.
Both inputs must be source-ordered and share an explicit session.
"""
from __future__ import annotations

from collections import deque

from app.scanner.vptx_swing_pressure_research import analyze_swing_geometry, leg_time_coverage
from app.scanner.vptx_futures_context_research import compare_futures_context


def _timestamp(row):
    try:
        value = row["source_timestamp_ns"]
        if type(value) is not int or value <= 0:
            return None
        return value
    except (KeyError, TypeError, ValueError, OverflowError):
        return None


def align_swing_futures(spot_ticks, futures_ticks, *, session_date,
                        max_observations=1200, pivot_radius=3,
                        min_span_fraction=0.5, max_gap_fraction=0.5):
    """Align futures observations inside each confirmed swing leg.

    No nearest-neighbor forward-fill. A leg needs >=2 distinct broker
    observations inside its inclusive timestamp bounds. Missing coverage
    is explicitly reported, not silently interpreted as flat OI.
    """
    if not isinstance(pivot_radius, int) or pivot_radius < 2:
        raise ValueError("pivot_radius must be >= 2")
    if not isinstance(max_observations, int) or max_observations < 2*pivot_radius+5:
        raise ValueError("max_observations too small")
    if not (type(min_span_fraction) in (int, float) and 0 <= min_span_fraction <= 1 and type(max_gap_fraction) in (int, float) and 0 < max_gap_fraction <= 1):
        raise ValueError("invalid coverage thresholds")
    spot = tuple(deque(spot_ticks, maxlen=max_observations))
    futures = tuple(deque(futures_ticks, maxlen=max_observations))
    base = {"status": "INSUFFICIENT_DATA", "actionable": False,
            "source": "READ_ONLY_CAUSAL_SWING_FUTURES_ALIGNMENT"}
    if not session_date or not spot or not futures:
        return {**base, "reason": "EMPTY_INPUT_OR_SESSION"}
    for tape in (spot, futures):
        times = [_timestamp(row) for row in tape]
        if (any(t is None for t in times)
                or any(b <= a for a, b in zip(times, times[1:]))):
            return {**base, "reason": "INVALID_OR_NONMONOTONIC_TIMESTAMPS"}
        if any(row.get("session_date") != session_date for row in tape):
            return {**base, "reason": "SESSION_MISMATCH"}
    if _timestamp(futures[-1]) > _timestamp(spot[-1]):
        return {**base, "reason": "FUTURES_AHEAD_OF_SPOT_FRONTIER"}
    # All records must be from one underlying; cross-index joins are invalid.
    # Explicit instrument identity is mandatory rather than guessing by price.
    if any(not row.get("underlying") for row in (*spot, *futures)):
        return {**base, "reason": "UNDERLYING_IDENTITY_MISSING"}
    underlyings = {row["underlying"] for row in (*spot, *futures)}
    if len(underlyings) != 1:
        return {**base, "reason": "CROSS_UNDERLYING_DATA"}
    contract = futures[0].get("contract_id")
    if not isinstance(contract, str) or not contract.strip():
        return {**base, "reason": "FUTURES_CONTRACT_ID_MISSING"}
    if any(row.get("contract_id") != contract for row in futures):
        return {**base, "reason": "MIXED_FUTURES_CONTRACTS"}
    pair = analyze_swing_geometry(spot, pivot_radius=pivot_radius,
                                 max_observations=max_observations)
    result = {}
    for kind in ("high", "low"):
        swing = pair[kind]
        if swing["status"] != "OBSERVED":
            result[kind] = {"status": "INSUFFICIENT_DATA",
                            "reason": "SWING_NOT_QUALIFIED"}
            continue
        legs = {}
        for label in ("previous", "current"):
            leg = swing[label]
            start = _timestamp(spot[leg["start_index"]])
            end = _timestamp(spot[leg["end_index"]])
            matching = [row for row in futures if start <= _timestamp(row) <= end]
            coverage = leg_time_coverage([_timestamp(row) for row in matching], start, end)
            if len(matching) < 2 or coverage["span_fraction"] < min_span_fraction or coverage["max_gap_fraction"] > max_gap_fraction:
                legs[label] = {"status": "INSUFFICIENT_DATA",
                               "reason": "FUTURES_LEG_COVERAGE_MISSING"}
            else:
                legs[label] = compare_futures_context(
                    matching, max_observations=max_observations)
            legs[label]["time_coverage"] = coverage
        result[kind] = {"status": "OBSERVED" if all(
            leg["status"] == "OBSERVED" for leg in legs.values())
            else "PARTIAL_OR_INSUFFICIENT", "legs": legs,
            "swing_efficiency_ratio": None, "geometry_source": "SPOT_PRICE_ONLY"}
    return {**base, "status": "OBSERVED" if all(
        r["status"] == "OBSERVED" for r in result.values())
        else "PARTIAL_OR_INSUFFICIENT",
        "reason": None, "session_date": session_date,
        "underlying": next(iter(underlyings)),
        "spot_frontier_ns": _timestamp(spot[-1]),
        "high": result["high"], "low": result["low"]}

