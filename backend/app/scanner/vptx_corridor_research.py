"""Detached pre-arm displacement calibration; never moves a frozen anchor."""
from math import ceil
from app.scanner.vptx_entry_evidence import finite

POLICY = "adaptive_corridor"
PRIOR_COUNT = 60
MIN_MOVES = 12


def prior_displacement(ticks):
    """Exclude the current observation; no future or time-age assumptions."""
    prior = list(ticks)[-PRIOR_COUNT-1:-1]
    if len(prior)<MIN_MOVES+1:
        return None
    prices = [t.get("price") for t in prior]
    if any(not finite(p) or p<=0 for p in prices):
        return None
    steps = sorted(abs(b-a) for a,b in zip(prices,prices[1:]) if abs(b-a)>1e-9)
    if len(steps)<MIN_MOVES:
        return None
    # Nearest-rank 90th percentile of nonzero displacements, not max jump.
    return {"samples":len(steps),"p90":steps[ceil(.9*len(steps))-1]}


def adapt_corridor(candidate, displacement, latest):
    """Study a bounded extra price allowance at arm, not a late chase.

    No non-budget blocker is relaxed; stop, pivot and all trade-pressure
    predicates remain unchanged. Thresholds are research hypotheses, not
    estimates of optimal execution or slippage.
    """
    c = candidate
    side = 1 if c["direction"]=="BUY" else -1
    unit = c["unit"]
    floor,pivot,limit,stop,current = (side*c[k] for k in
        ("extreme_price","micro_pivot","entry_limit","invalidation_price","price"))
    trigger = pivot+c["pivot_margin"]
    old_risk = limit-stop
    meta = {"status":"UNCHANGED","baseline_limit":c["entry_limit"],
            "original_entry_room":limit-trigger,"prior_displacement":displacement,
            "extension_points":0.0,"risk_at_original_limit":old_risk}
    def result(status, **extra):
        return {**c,"calibration":{**c["calibration"],
            "corridor_research":{**meta,"status":status,**extra}}}
    if displacement is None or not finite(unit) or unit<=0 or old_risk<=0:
        return result("INSUFFICIENT_CONTEXT")
    if any(b!="ENTRY_BUDGET" for b in c["arm_blockers"]):
        return result("NON_BUDGET_BLOCKER")
    if not stop<current<=limit or not stop<floor<=pivot:
        return result("ORIGINAL_GEOMETRY_UNAVAILABLE")
    bid,ask=latest.get("bid"),latest.get("ask")
    if not (finite(bid) and finite(ask) and 0<bid<ask and ask-bid<=2*unit):
        return result("QUOTE_FRICTION_TOO_HIGH")
    # Require recurring displacement evidence, not a single extreme print.
    p90=displacement["p90"]
    if p90<=unit:
        return result("ORDINARY_DISPLACEMENT")
    reserve=min(2*unit,p90)
    # Independent hard caps: prior impulse fraction, structural displacement,
    # and max 25% increase in stop-to-limit distance, not account-level risk.
    ceiling=min(floor+.35*c["impulse"],floor+6*unit,stop+1.25*old_risk)
    proposed=min(ceiling,max(limit,trigger+reserve))
    if proposed<=limit+1e-9 or proposed<=trigger or proposed-current<ask-bid:
        return result("CAP_OR_ENTRY_ROOM_CONSTRAINED")
    blockers=[b for b in c["arm_blockers"] if b!="ENTRY_BUDGET"]
    evidence=[e for e in c["evidence"] if e!="NO_QUALIFIED_PRE_ARM"]
    evidence.append("BOUNDED_PREARM_CORRIDOR")
    out=result("EXTENDED_PREARM",extension_points=proposed-limit,
               adjusted_entry_room=proposed-trigger,risk_at_adjusted_limit=proposed-stop,
               max_risk_distance=1.25*old_risk,adjusted_limit=side*proposed,
               reserve_points=reserve)
    diagnostic=c.get("entry_geometry")
    diagnostic=({**diagnostic,"available_room_points":proposed-trigger,
                 "no_chase_boundary":side*proposed,"feasible":True}
                if diagnostic is not None else None)
    return {**out,**({"entry_geometry":diagnostic} if diagnostic is not None else {}),
            "entry_limit":side*proposed,"arm_blockers":blockers,
            "setup_ready":not blockers,"evidence":evidence}


def annotate(candidates,ticks):
    displacement=prior_displacement(ticks)
    return [adapt_corridor(c,displacement,ticks[-1]) for c in candidates]
