"""Pure, read-only 1m vs 5m RSI research comparison.

Accepts separately verified closed-bar series. No implicit 1m->5m conversion,
no strategy score, automatic backtest, live feed or alert integration.
"""
from __future__ import annotations

from app.scanner.vptx_rsi_bb_research import analyze_rsi_bb_bars


def compare_timeframes(one_minute_bars, five_minute_bars, *,
                       pivot_radius=3, rsi_period=14, bb_period=20,
                       squeeze_lookback=20, one_rsi_seed=None, five_rsi_seed=None):
    one = analyze_rsi_bb_bars(one_minute_bars, timeframe="1m",
                             pivot_radius=pivot_radius, rsi_period=rsi_period,
                             bb_period=bb_period, squeeze_lookback=squeeze_lookback, rsi_seed=one_rsi_seed)
    five = analyze_rsi_bb_bars(five_minute_bars, timeframe="5m",
                              pivot_radius=pivot_radius, rsi_period=rsi_period,
                              bb_period=bb_period, squeeze_lookback=squeeze_lookback, rsi_seed=five_rsi_seed)
    # Compare at a shared observation frontier, not a future 5m candle.
    if one_minute_bars and five_minute_bars:
        first, second = one_minute_bars[-1], five_minute_bars[-1]
        if (first.get("underlying"), first.get("session_date")) != (
                second.get("underlying"), second.get("session_date")):
            raise ValueError("1m and 5m instrument/session mismatch")
        end_1m = first["start_timestamp_ns"] + 60_000_000_000
        end_5m = second["start_timestamp_ns"] + 300_000_000_000
        if end_5m > end_1m:
            raise ValueError("5m bar closes after 1m observation frontier")
        if end_1m - end_5m >= 300_000_000_000:
            raise ValueError("stale 5m bar at 1m observation frontier")
    return {"status": ("OBSERVED" if one["status"] == five["status"] == "OBSERVED"
                       else "PARTIAL_OR_INSUFFICIENT"),
            "one_minute": one, "five_minute": five,
            "timeframe_agreement": {
                "overbought_both": (one["rsi_overbought_70"] and five["rsi_overbought_70"])
                    if one["status"] == five["status"] == "OBSERVED" else None,
                "oversold_both": (one["rsi_oversold_30"] and five["rsi_oversold_30"])
                    if one["status"] == five["status"] == "OBSERVED" else None},
            "actionable": False, "signal": None, "backtest_executed": False}

