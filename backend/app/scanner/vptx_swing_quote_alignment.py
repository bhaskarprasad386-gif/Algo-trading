"""Detached previous/current swing quote comparison; no trade inference.

Consumes explicitly timestamped same-session spot ticks and top-of-book quotes.
Only uses quotes within confirmed swing leg bounds; never forward fills.
"""
from __future__ import annotations
from app.scanner.vptx_swing_pressure_research import analyze_swing_geometry, leg_time_coverage
from app.scanner.vptx_quote_pressure_research import analyze_quote_pressure


def align_swing_quotes(spot_ticks, quotes, *, pivot_radius=3,
                       max_observations=1200,
                       min_quote_span_fraction=0.5, max_quote_gap_fraction=0.5):
    if (isinstance(min_quote_span_fraction, bool) or
            not isinstance(min_quote_span_fraction, (int, float)) or
            not 0 <= min_quote_span_fraction <= 1):
        raise ValueError("invalid quote span threshold")
    if type(max_quote_gap_fraction) not in (int, float) or not 0 < max_quote_gap_fraction <= 1:
        raise ValueError("invalid quote gap threshold")
    if not isinstance(spot_ticks, (list, tuple)) or not isinstance(quotes, (list, tuple)):
        raise ValueError("bounded list/tuple required")
    if len(spot_ticks) > max_observations or len(quotes) > max_observations:
        raise ValueError("oversized input; select a bounded window first")
    base = {"status": "INSUFFICIENT_DATA", "actionable": False, "signal": None,
            "backtest_executed": False, "aggressor_side_verified": False,
            "divergence_required": False}
    if not spot_ticks or not quotes:
        return {**base, "reason": "EMPTY_TAPE"}
    for tape in (spot_ticks, quotes):
        if any(not isinstance(r, dict) or type(r.get("source_timestamp_ns")) is not int
               or r["source_timestamp_ns"] <= 0 for r in tape):
            return {**base, "reason": "INVALID_EXACT_TIMESTAMPS"}
        times = [r["source_timestamp_ns"] for r in tape]
        if any(b <= a for a, b in zip(times, times[1:])):
            return {**base, "reason": "NON_MONOTONIC_TIMESTAMPS"}
    identity = (spot_ticks[0].get("underlying"), spot_ticks[0].get("session_date"))
    if not all(identity) or any(
        (r.get("underlying"), r.get("session_date")) != identity
        for r in (*spot_ticks, *quotes)
    ):
        return {**base, "reason": "INSTRUMENT_OR_SESSION_MISMATCH"}
    if quotes[-1]["source_timestamp_ns"] > spot_ticks[-1]["source_timestamp_ns"]:
        return {**base, "reason": "QUOTES_AHEAD_OF_SPOT_FRONTIER"}
    contract = quotes[0].get("contract_id")
    if not isinstance(contract, str) or not contract.strip():
        return {**base, "reason": "QUOTE_CONTRACT_ID_MISSING"}
    if any(q.get("contract_id") != contract for q in quotes):
        return {**base, "reason": "MIXED_QUOTE_CONTRACTS"}
    swing = analyze_swing_geometry(spot_ticks, pivot_radius=pivot_radius,
                                   max_observations=max_observations)
    results = {}
    for side in ("high", "low"):
        item = swing[side]
        if item["status"] != "OBSERVED":
            results[side] = {"status": "INSUFFICIENT_DATA",
                             "reason": item.get("reason", "SWING_UNAVAILABLE")}
            continue
        legs = {}
        for label in ("previous", "current"):
            leg = item[label]
            start = spot_ticks[leg["start_index"]]["source_timestamp_ns"]
            end = spot_ticks[leg["end_index"]]["source_timestamp_ns"]
            matched = [q for q in quotes if start <= q["source_timestamp_ns"] <= end]
            # Two quotes at one end of a long swing are not representative.
            # Coverage is observed time-span, not inferred depth/trades.
            coverage = leg_time_coverage([q["source_timestamp_ns"] for q in matched], start, end)
            span_fraction = coverage["span_fraction"]
            audit = analyze_quote_pressure(matched, max_observations=max_observations)
            if audit["status"] == "OBSERVED" and span_fraction < min_quote_span_fraction:
                audit = {**audit, "status": "INSUFFICIENT_DATA",
                         "reason": "QUOTE_TIME_SPAN_COVERAGE_LOW"}
            if audit["status"] == "OBSERVED" and coverage["max_gap_fraction"] > max_quote_gap_fraction:
                audit = {**audit, "status": "INSUFFICIENT_DATA", "reason": "QUOTE_INTERNAL_OR_EDGE_GAP_TOO_LARGE"}
            legs[label] = {**audit, "matched_quotes": len(matched),
                           "max_quote_gap_fraction": round(coverage["max_gap_fraction"], 4),
                           "quote_span_fraction": round(span_fraction, 4),
                           "quote_span_threshold": min_quote_span_fraction}
        previous, current = legs["previous"], legs["current"]
        complete = previous["status"] == current["status"] == "OBSERVED"
        results[side] = {"status": "OBSERVED" if complete else "PARTIAL_OR_INSUFFICIENT",
                         "legs": legs,
                         "visible_imbalance_mean_change": (
                             current["visible_imbalance_mean"] -
                             previous["visible_imbalance_mean"]) if complete else None,
                         "spread_last_change_between_legs": (
                             current["spread_last"] - previous["spread_last"])
                             if complete else None,
                         "interpretation": "QUOTE_ONLY_NOT_HIDDEN_ORDER_PROOF"}
    return {**base, "status": "OBSERVED" if all(
                r["status"] == "OBSERVED" for r in results.values())
                else "PARTIAL_OR_INSUFFICIENT",
            "underlying": identity[0], "session_date": identity[1],
            "high": results["high"], "low": results["low"]}

