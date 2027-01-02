"""Pure, conservative VPT-X trend/exhaustion/pullback shadow classifier.

No broker access, I/O, orders, alert decisions or mutable shared state.
Insufficient/gapped data yields UNKNOWN rather than a fabricated reversal.
"""
from math import isfinite
from app.scanner.vptx_rsi_divergence import detect_divergence

STEP_1M = 60_000
STEP_5M = 300_000


def _continuous(bars, step):
    return all(b["start_ms"] + step == bars[i + 1]["start_ms"]
               for i, b in enumerate(bars[:-1]))


def classify_context(snapshot):
    """Return explainable *evidence*, not an entry permission or forecast.

    Regular divergence indicates exhaustion risk, hidden divergence supports
    continuation. A structural breach is necessary for REVERSAL_ARMED;
    a pullback is only classified while prior structure is intact.
    """
    one = snapshot.get("one_minute", [])
    five = snapshot.get("five_minute", [])
    unknown = {"state": "UNKNOWN", "trend": "UNKNOWN",
               "exhaustion": False, "reversal_armed": False,
               "reason": "INSUFFICIENT_HISTORY", "divergences": []}
    if len(one) < 29 or len(five) < 4:
        return unknown
    if not _continuous(one, STEP_1M) or not _continuous(five, STEP_5M):
        return dict(unknown, reason="GAPPED_HISTORY")
    for bar in one + five:
        if not all(isinstance(bar.get(k), (int, float)) and
                   isfinite(bar[k]) for k in ("open", "high", "low", "close")):
            return dict(unknown, reason="INVALID_CANDLE")
        if not (bar["low"] > 0 and bar["low"] <= min(bar["open"], bar["close"])
                and bar["high"] >= max(bar["open"], bar["close"])):
            return dict(unknown, reason="INVALID_CANDLE")

    older, newer = five[-4:-2], five[-2:]
    old_high = max(b["high"] for b in older)
    old_low = min(b["low"] for b in older)
    new_high = max(b["high"] for b in newer)
    new_low = min(b["low"] for b in newer)
    if new_high > old_high and new_low > old_low:
        trend = "UPTREND"
    elif new_high < old_high and new_low < old_low:
        trend = "DOWNTREND"
    else:
        trend = "MIXED"

    signals = []
    for bars, timeframe in ((one, "1m"), (five, "5m")):
        evidence = detect_divergence(bars, timeframe=timeframe)
        if evidence["status"] == "READY":
            signals.extend(evidence["signals"])
    # A confirmed pivot remains relevant only for a short, bounded period.
    latest_ms = one[-1]["start_ms"] + STEP_1M
    signals = [s for s in signals if 0 <= latest_ms - s["confirmed_at_ms"] <= 15 * STEP_1M]
    regular_buy = any(s["kind"] == "REGULAR" and s["direction"] == "BUY" for s in signals)
    regular_sell = any(s["kind"] == "REGULAR" and s["direction"] == "SELL" for s in signals)
    hidden_buy = any(s["kind"] == "HIDDEN" and s["direction"] == "BUY" for s in signals)
    hidden_sell = any(s["kind"] == "HIDDEN" and s["direction"] == "SELL" for s in signals)

    recent_close = one[-1]["close"]
    # Confirmed 1m structural reference excludes the latest three candles.
    ref = one[-13:-3]
    if len(ref) < 10:
        return unknown
    break_down = recent_close < min(b["low"] for b in ref)
    break_up = recent_close > max(b["high"] for b in ref)

    if trend == "UPTREND":
        exhausted = regular_sell
        if break_down:
            state, reason = "REVERSAL_ARMED", "UPTREND_1M_SUPPORT_BROKEN"
        elif exhausted:
            state, reason = "TREND_EXHAUSTING", "BEARISH_RSI_DIVERGENCE"
        elif recent_close < one[-4]["close"]:
            state, reason = "PULLBACK", "UPTREND_STRUCTURE_INTACT"
        else:
            state, reason = "TREND_HEALTHY", ("HIDDEN_BULLISH_DIVERGENCE"
                                             if hidden_buy else "UPTREND_INTACT")
    elif trend == "DOWNTREND":
        exhausted = regular_buy
        if break_up:
            state, reason = "REVERSAL_ARMED", "DOWNTREND_1M_RESISTANCE_BROKEN"
        elif exhausted:
            state, reason = "TREND_EXHAUSTING", "BULLISH_RSI_DIVERGENCE"
        elif recent_close > one[-4]["close"]:
            state, reason = "PULLBACK", "DOWNTREND_STRUCTURE_INTACT"
        else:
            state, reason = "TREND_HEALTHY", ("HIDDEN_BEARISH_DIVERGENCE"
                                             if hidden_sell else "DOWNTREND_INTACT")
    else:
        exhausted = regular_buy or regular_sell
        state, reason = "MIXED", "NO_DOMINANT_5M_TREND"
    return {"state": state, "trend": trend, "exhaustion": exhausted,
            "reversal_armed": state == "REVERSAL_ARMED", "reason": reason,
            "divergences": signals}
