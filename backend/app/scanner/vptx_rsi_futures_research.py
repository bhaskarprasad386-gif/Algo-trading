"""Offline-only RSI/BB and futures-context research join.

Caller provides verified closed bars and broker-observed futures records.
Never converts divergence or OI movement into entry/positioning certainty.
"""
from __future__ import annotations
from app.scanner.vptx_rsi_bb_research import analyze_rsi_bb_bars
from app.scanner.vptx_futures_context_research import compare_futures_context


def compare_rsi_futures(bars, futures, *, timeframe):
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
    context = compare_futures_context(futures, max_observations=len(futures))
    if context["status"] != "OBSERVED":
        return {**base, "status": "INSUFFICIENT_DATA",
                "reason": context.get("reason"), "futures": context}
    return {**base, "status": "OBSERVED", "reason": None,
            "futures": context,
            "interpretation": "RSI_AND_FUTURES_OBSERVED_NO_ENTRY_INFERENCE"}
