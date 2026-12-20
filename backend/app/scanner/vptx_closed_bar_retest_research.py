"""Offline closed-bar swing retest observations; never imported by live scanner."""
from __future__ import annotations
from math import isfinite
from app.scanner.vptx_rsi_bb_research import _closed_bars, _confirmed_pivots


def analyze_closed_bar_retest(rows, *, timeframe, pivot_radius=3,
                              max_retest_bars=24, tolerance_bps=8.0):
    if type(pivot_radius) is not int or pivot_radius < 2:
        raise ValueError("invalid pivot radius")
    if type(max_retest_bars) is not int or not 2 <= max_retest_bars <= 240:
        raise ValueError("invalid retest window")
    if type(tolerance_bps) not in (int, float) or not isfinite(tolerance_bps) or not 0 <= tolerance_bps <= 100:
        raise ValueError("invalid tolerance")
    bars = _closed_bars(rows, timeframe)
    base = {"timeframe": timeframe, "actionable": False, "signal": None,
            "backtest_executed": False, "divergence_required": False}
    if len(bars) < 2*pivot_radius + 3:
        return {**base, "status": "INSUFFICIENT_DATA", "reason": "NO_CONFIRMED_PIVOT"}
    pivots = _confirmed_pivots(bars, pivot_radius)
    result = {}
    for kind in ("HIGH", "LOW"):
        candidates = [(i, p) for i, side, p in pivots if side == kind
                      and i + pivot_radius < len(bars) - 1]
        match = None
        for i, price in reversed(candidates):
            confirm = i + pivot_radius
            start = confirm + 1
            stop = min(len(bars), start + max_retest_bars)
            tolerance = price * tolerance_bps / 10000
            for j in range(start, stop):
                ts, high, low, close = bars[j]
                touched = high >= price - tolerance and low <= price + tolerance
                if not touched:
                    continue
                breached = high > price + tolerance if kind == "HIGH" else low < price - tolerance
                back_inside = close < price if kind == "HIGH" else close > price
                match = {"status": "OBSERVED", "reference_pivot_index": i,
                         "reference_confirmed_index": confirm,
                         "retest_index": j, "retest_timestamp_ns": ts,
                         "bars_since_retest": len(bars)-1-j,
                         "retest_on_latest_closed_bar": j == len(bars)-1,
                         "reference_price": price, "retest_close": close,
                         "breached_beyond_tolerance": breached,
                         "closed_back_inside": back_inside,
                         "failed_break_observed": breached and back_inside,
                         "rejection_observed": back_inside,
                         "classification": "DESCRIPTIVE_ONLY"}
                break
            if match:
                break
        result[kind.lower()] = match or {"status": "NO_RETEST_IN_WINDOW"}
    return {**base, "status": "OBSERVED", "high_retest": result["high"],
            "low_retest": result["low"]}

