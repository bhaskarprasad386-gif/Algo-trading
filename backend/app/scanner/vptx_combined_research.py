"""Predeclared combined research policy, independent of production services."""
from app.scanner.vptx_adaptive_geometry import calibrate_geometry
from app.scanner.vptx_early_entry import early_candidates, FAST_TICKS
from app.scanner.vpt_x_reversal_engine import PATTERNS
from app.scanner.vptx_adaptive_research import (adaptive_micro_count, gradual_exhaustion,
    independent_geometry, LONG_SLOW, LONG_FAST, LONG_CONTEXT)
from app.scanner.vptx_corridor_research import annotate as corridor
from app.scanner.vptx_quote_research import quote_anticipation, quote_armed_entry_reason
from app.scanner.vptx_spot_led_research import armed_entry_reason as spot_entry_reason
from app.scanner.vptx_retest_research import RetestScanner

POLICY = "combined_reversal"


def bounded_calibration(slow, price):
    """Mirror #943's 2x price-noise spread cap, holding other inputs fixed."""
    c = calibrate_geometry(slow, price)
    price_unit = max(.05, c["typical_move"], price*.000005)
    spread = min(c["typical_spread"], 2*price_unit)
    unit = max(price_unit, spread)
    scale = unit / c["unit"]
    return {**c, "unit":unit, "pivot_margin":c["pivot_margin"]*scale,
            "invalidation_buffer":c["invalidation_buffer"]*scale,
            "price_noise_unit":price_unit, "effective_geometry_spread":spread,
            "spread_geometry_capped":c["typical_spread"]>spread}



def combined_candidates(ticks, *, selective=True):
    """Fixed pipeline, never choose the best detector after seeing outcomes.

    selective=False retains the prior full-pattern materialization as a
    detached semantic/performance reference. No cross-observation cache.
    """
    long_ready=len(ticks)>=LONG_SLOW+LONG_FAST
    micro=adaptive_micro_count(ticks)
    narrow=early_candidates(ticks,micro_ticks=micro,calibrator=bounded_calibration,
        patterns=PATTERNS[1:] if selective and long_ready else None)
    if long_ready:
        wide=early_candidates(ticks,context_ticks=LONG_CONTEXT,slow_ticks=LONG_SLOW,
            fast_ticks=LONG_FAST,micro_ticks=micro if selective else adaptive_micro_count(ticks,maximum=FAST_TICKS),
            swing_geometry=gradual_exhaustion,calibrator=bounded_calibration,
            patterns=PATTERNS[:1] if selective else None)
        if selective:
            chosen={(c["direction"],c["pattern"]):c for c in narrow}
            chosen.update({(c["direction"],c["pattern"]):c for c in wide})
            narrow=[chosen[direction,pattern] for direction in ("BUY","SELL") for pattern in PATTERNS]
        else:
            swing={c["direction"]:c for c in wide if c["pattern"]=="SWING_EXHAUSTION"}
            narrow=[swing[c["direction"]] if c["pattern"]=="SWING_EXHAUSTION" else c for c in narrow]
    # Independent geometry may move the extreme used by the corridor cap.
    # Rebase the impulse to that same extreme, preserving the prior peak.
    adjusted=[]
    for c in narrow:
        x=independent_geometry(c)
        side=1 if c["direction"]=="BUY" else -1
        impulse=c["impulse"]+side*(c["extreme_price"]-x["extreme_price"])
        adjusted.append({**x,"impulse":max(0.0,impulse)})
    rows=corridor(adjusted,ticks)
    views={}
    for c in rows:
        side=1 if c["direction"]=="BUY" else -1
        k=(side,c["unit"])
        if k not in views:
            views[k]=quote_anticipation(ticks,*k)
        c["quote_anticipation"]=views[k]
        c["research_policy"]=POLICY
    return rows


def combined_entry_reason(candidate,anchor,current,side):
    """One route, fixed precedence; retest requires original trade transfer.

    Alternate evidence evaluated at current scale is never allowed to relax
    frozen-scale thresholds. Conservatively require equal scales for the
    alternate routes in this combined study; baseline transfer stays intact.
    """
    pivot=side*anchor["micro_pivot"]+anchor.get("pivot_margin",.25*anchor["unit"])
    if candidate["control_shift"] and current>pivot:
        return "BASELINE_ARMED"
    if ((anchor.get("calibration") or {}).get("retest_research") or
            abs(candidate["unit"]-anchor["unit"])>1e-9):
        return None
    if (candidate.get("pressure") or {}).get("state")=="ADVERSE_PRESSURE":
        return None
    return (spot_entry_reason(candidate,anchor,current,side) or
            quote_armed_entry_reason(candidate,anchor,current,side))


class CombinedScanner(RetestScanner):
    """Futures-only journal comparison; spot evidence unavailable by design."""
    def _entry_candidates(self,ticks):
        return combined_candidates(ticks)

    def _armed_entry_reason(self,candidate,anchor,current,side):
        return combined_entry_reason(candidate,anchor,current,side)
