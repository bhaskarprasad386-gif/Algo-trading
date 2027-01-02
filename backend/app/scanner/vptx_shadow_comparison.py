"""Side-effect-free VPT-X shadow comparison against existing candidates.

This module does not authorize, suppress, mutate or emit production alerts.
Call only from a separately budgeted offline/shadow evaluator; never from
the Angel One socket callback or recorder's durable-ACK path.
"""
from app.scanner.vptx_market_classifier import classify_context
from app.scanner.vptx_shadow_futures import futures_confirmation

PATTERNS = frozenset(("V_REVERSAL", "COMPRESSION_REVERSAL", "SWING_EXHAUSTION"))


def shadow_compare(snapshot, candidates, futures_rows=None, *, asof_ms=None):
    context = classify_context(snapshot)
    output = []
    for candidate in candidates:
        pattern = candidate.get("pattern")
        direction = candidate.get("direction")
        if pattern not in PATTERNS or direction not in ("BUY", "SELL"):
            continue
        trend = context["trend"]
        state = context["state"]
        opposite = ((trend == "UPTREND" and direction == "SELL") or
                    (trend == "DOWNTREND" and direction == "BUY"))
        aligned = ((trend == "UPTREND" and direction == "BUY") or
                   (trend == "DOWNTREND" and direction == "SELL"))
        divergence = [d for d in context["divergences"] if d["direction"] == direction]
        regular = any(d["kind"] == "REGULAR" for d in divergence)
        hidden = any(d["kind"] == "HIDDEN" for d in divergence)
        if state == "UNKNOWN":
            assessment = "INSUFFICIENT_CONTEXT"
        elif opposite and state == "REVERSAL_ARMED":
            assessment = "REVERSAL_STRUCTURE_SUPPORT"
        elif opposite and state == "TREND_EXHAUSTING" and regular:
            assessment = "EXHAUSTION_WATCH"
        elif opposite and state in ("TREND_HEALTHY", "PULLBACK"):
            assessment = "COUNTERTREND_UNCONFIRMED"
        elif aligned and hidden:
            assessment = "CONTINUATION_SUPPORT"
        else:
            assessment = "NEUTRAL_CONTEXT"
        future = (futures_confirmation(futures_rows, direction, asof_ms=asof_ms)
                  if futures_rows is not None else {"status": "NOT_PROVIDED", "verdict": "UNKNOWN"})
        output.append({"pattern": pattern, "direction": direction,
                       "futures_evidence": future,
                       "assessment": assessment, "trend": trend,
                       "market_state": state, "context_reason": context["reason"],
                       "regular_divergence": regular, "hidden_divergence": hidden,
                       "shadow_only": True})
    return {"context": context, "comparisons": output,
            "production_decision_changed": False}
