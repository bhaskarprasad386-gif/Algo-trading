"""Offline-only RSI/BB and futures-context research join.

Caller provides verified closed bars and broker-observed futures records.
Never converts divergence or OI movement into entry/positioning certainty.
"""
from __future__ import annotations
from app.scanner.vptx_rsi_bb_research import analyze_rsi_bb_bars
from app.scanner.vptx_futures_context_research import compare_futures_context
from app.scanner.vptx_swing_pressure_research import leg_time_coverage


def compare_rsi_futures(bars, futures, *, timeframe, min_span_fraction=0.5, max_gap_fraction=0.5):
    if not (type(min_span_fraction) in (int, float) and 0 <= min_span_fraction <= 1 and type(max_gap_fraction) in (int, float) and 0 < max_gap_fraction <= 1):
        raise ValueError("invalid coverage thresholds")
    rsi = analyze_rsi_bb_bars(bars, timeframe=timeframe)
    base = {"timeframe": timeframe, "rsi": rsi, "actionable": False,
            "signal": None, "backtest_executed": False,
            "divergence_required": False}
    if rsi["status"] != "OBSERVED" or not bars:
        return {**base, "status": "INSUFFICIENT_DATA",
                "reason": "RSI_BARS_NOT_QUALIFIED"}
    if not isinstance(futures, (list, tuple)) or len(futures) < 2:
        return {**base, "status": "INSUFFICIENT_DATA",
                "reason": "FUTURES_COVERAGE_MISSING"}
    close_ns = bars[-1]["start_timestamp_ns"] + (
        60_000_000_000 if timeframe == "1m" else 300_000_000_000)
    start_ns = bars[0]["start_timestamp_ns"]
    underlying, session = bars[-1]["underlying"], bars[-1]["session_date"]
    if any(row.get("underlying") != underlying or row.get("session_date") != session
           for row in futures):
        return {**base, "status": "INSUFFICIENT_DATA",
                "reason": "FUTURES_INSTRUMENT_OR_SESSION_MISMATCH"}
    if any(type(row.get("source_timestamp_ns")) is not int for row in futures):
        return {**base, "status": "INSUFFICIENT_DATA",
                "reason": "FUTURES_TIMESTAMP_INVALID"}
    if any(not start_ns <= row["source_timestamp_ns"] <= close_ns for row in futures):
        return {**base, "status": "INSUFFICIENT_DATA",
                "reason": "FUTURES_OUTSIDE_BAR_FRONTIER"}
    # Entire warmup history is not confirmation of the latest turn. Compare
    # only broker observations inside the latest completed candle interval.
    context_start = bars[-1]["start_timestamp_ns"]
    latest = [row for row in futures if context_start <= row["source_timestamp_ns"] < close_ns]
    times = [row["source_timestamp_ns"] for row in latest]
    all_times = [row["source_timestamp_ns"] for row in futures]
    if any(b <= a for a, b in zip(all_times, all_times[1:])):
        return {**base, "status": "INSUFFICIENT_DATA", "reason": "NONMONOTONIC_FUTURES_TIMESTAMPS"}
    coverage = leg_time_coverage(times, context_start, close_ns)
    base["latest_bar_futures_coverage"] = coverage
    if len(latest) < 2 or coverage["span_fraction"] < min_span_fraction or coverage["max_gap_fraction"] > max_gap_fraction:
        return {**base, "status": "INSUFFICIENT_DATA", "reason": "LATEST_BAR_FUTURES_COVERAGE_INSUFFICIENT"}
    context = compare_futures_context(latest, max_observations=len(latest))
    if context["status"] != "OBSERVED":
        return {**base, "status": "INSUFFICIENT_DATA",
                "reason": context.get("reason"), "futures": context}
    return {**base, "status": "OBSERVED", "reason": None,
            "futures": context,
            "interpretation": "RSI_AND_FUTURES_OBSERVED_NO_ENTRY_INFERENCE"}

