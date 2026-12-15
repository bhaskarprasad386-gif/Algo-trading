"""Causal, count-bounded trap and transition quality.

No elapsed-time limits, probabilities, new feeds or independent score inflation.
All values describe observed price/quote proxies; no participant-intent claim.
"""
from .live_engine import clip


def trap_at(prices, level, side, unit, source):
    """Most recent level excursion, then actual return and acceptance.

    Positive signed distance is the inside/reclaimed side. A crossing alone
    cannot count as reclaim. A later failed return is not an active trap.
    """
    out={"state":"NONE","level":level,"source":source,"quality":0.,
         "penetration_units":0.,"reclaim_units":0.,"inside_observations":0,
         "outside_observations":0}
    if level is None or len(prices)<3 or unit<=0:
        return out
    distances=[side*(p-level)/unit for p in prices]
    if min(distances)>=-.5 or max(distances)<0:
        return out
    # A shallow first step can develop into a meaningful penetration on
    # a later observation. Do not require the entire excursion in one tick.
    crossings=[i for i in range(1,len(distances)) if distances[i-1]>=0 and distances[i]<0]
    meaningful=[i for i in crossings if min(distances[i:])<-.5]
    if not meaningful:
        return out
    cross=meaningful[-1]
    after=distances[cross:]
    extreme=min(after)
    out["penetration_units"]=round(-extreme,3)
    out["outside_observations"]=sum(x<0 for x in after)
    recovered=next((i for i,x in enumerate(after) if x>0),None)
    if recovered is None:
        prior_reclaim=any(i<cross and min(distances[i:cross])<-.5 and
                          max(distances[i:cross])>0 for i in crossings)
        out["state"]=("ACCEPTED_OUTSIDE" if out["outside_observations"]>=3 else
                      "FAILED_RECLAIM" if prior_reclaim else "EXCURSION")
        return out
    if after[-1]<=0:
        out["state"]="FAILED_RECLAIM"
        return out
    inside=0
    for x in reversed(after):
        if x<=0:break
        inside+=1
    out["state"]="RECLAIMED"
    out["inside_observations"]=inside
    out["reclaim_units"]=round(after[-1],3)
    # Penetration alone is not reward: an oversized excursion suggests
    # acceptance/trend instead of a compact liquidity sweep.
    compact=clip((-extreme)/1.5)*(1-.5*clip((-extreme-5)/5))
    rebound=clip(after[-1]/1.0)
    persistence=clip(inside/2)
    out["quality"]=round(.4*compact+.35*rebound+.25*persistence,3)
    return out


def enrich_traps(rows,m):
    prices=[float(r["price"]) for r in rows[-6:]]
    for side,prefix,local in ((1,"bull","low"),(-1,"bear","high")):
        probe=trap_at(prices,m[local],side,m["unit"],"LOCAL_"+local.upper())
        session=m.get("session_"+prefix+"_reclaim")
        if session:
            other=trap_at(prices,m.get("session_"+prefix+"_level"),side,m["unit"],session)
            # Session observations are partial: same group, half cap.
            other["quality"]=round(.5*other["quality"],3)
            if other["quality"]>probe["quality"]:
                probe=other
        m[prefix+"_trap"]=probe


def quality(m,scores,side,*,pivot=None,arm_unit=None,include_direct=True):
    """Explainable transition readiness, not a second directional score.

    Only directionally observed evidence can contradict an entry.
    Deferred optional options/spot/flow evidence is never a freshness veto.
    """
    s,opp=scores[side],scores[-side]
    unit=arm_unit or m["unit"]
    price=m["price"]
    target=m["high"] if side==1 else m["low"]
    if pivot is not None:target=pivot
    distance=side*(target-price)/unit
    margin=s["score"]-opp["score"]
    groups=s.get("groups",{})
    # Price and its derived VWAP alone are not separate confirming channels.
    corroboration=max(groups.get("quote_flow") or 0.,groups.get("futures_lead") or 0.,
                      groups.get("liquidity") or 0.)
    flow=m.get("flow")
    lead=m.get("basis_change")
    flow_conflict=flow is not None and side*flow<=-.65 and m.get("flow_coverage",0)>=.55
    lead_conflict=lead is not None and side*lead<=-unit
    options_conflict=(opp.get("options_support") or 0.)>=.65
    observed_conflict=flow_conflict and (lead_conflict or options_conflict)
    arm=[]
    trigger=[]
    if margin<12:arm.append("WEAK_DIRECTIONAL_MARGIN")
    if margin<10:trigger.append("WEAK_DIRECTIONAL_MARGIN")
    if side*m.get("fast",0.)<=0:
        arm.append("NO_DIRECTIONAL_DISPLACEMENT");trigger.append("NO_DIRECTIONAL_DISPLACEMENT")
    if corroboration<.25:
        arm.append("PRICE_ONLY_PRESSURE");trigger.append("PRICE_ONLY_PRESSURE")
    if observed_conflict:
        arm.append("OBSERVED_FLOW_CONFLICT");trigger.append("OBSERVED_FLOW_CONFLICT")
    if m.get("regime")=="CHAOTIC_EVENT":
        arm.append("CHAOTIC_STRUCTURE");trigger.append("CHAOTIC_STRUCTURE")
    if s["score"]<48 or s["coverage"]<.60 or s["supporting_groups"]<2:
        arm.append("INSUFFICIENT_EVIDENCE")
    if s["score"]<48 or s["coverage"]<.60:
        trigger.append("INSUFFICIENT_EVIDENCE")
    if min(s["score"],opp["score"])>=35:
        arm.append("DIRECTIONAL_CONFLICT");trigger.append("DIRECTIONAL_CONFLICT")
    if distance<=0:arm.append("STRUCTURE_ALREADY_CROSSED")
    # No early alert several arbitrary ranges away. Scale to the observed
    # local structure, limited to a bounded 12 adaptive movement units.
    max_gap=max(4.,min(12.,(m["high"]-m["low"])/unit))
    if distance>max_gap:arm.append("STRUCTURE_TOO_DISTANT")
    if not m.get("quote_quality"):trigger.append("QUOTE_UNAVAILABLE_OR_WIDE")
    if distance>-max(.05/unit,.15):trigger.append("MINIMUM_BREAK_NOT_OBSERVED")
    # Outer transition logic needs only the existing arm/trigger gates.
    # Qualified OI-confirmed armed setups and projection request micro evidence.
    out={"arm_ready":not arm,"trigger_ready":not trigger,
            "arm_reasons":arm,"trigger_reasons":trigger,
            "directional_margin":round(margin,2),"pivot_distance_units":round(distance,3),
            "observed_conflict":observed_conflict,"corroboration":round(corroboration,3)}
    if not include_direct:
        return out
    # Independent diagnostic for a first observed control transfer that
    # crosses the prior micro pivot before the outer structure is reclaimed.
    # Does not authorize entry by itself: Setup additionally requires a prior
    # arm, confirmed futures OI, frozen geometry and forward actionability.
    micro=m.get("micro_high" if side==1 else "micro_low")
    favorable=m.get("latest_buy_volume" if side==1 else "latest_sell_volume",0.)
    adverse=m.get("latest_sell_volume" if side==1 else "latest_buy_volume",0.)
    micro_gap=side*(price-micro) if micro is not None else None
    direct_blockers=[]
    if micro_gap is None or micro_gap<max(.05,.15*unit):direct_blockers.append("NO_PRIOR_MICRO_BREAK")
    if micro_gap is not None and micro_gap>2*unit:direct_blockers.append("MICRO_NO_CHASE")
    if favorable<=adverse or favorable<=0 or side*m.get("latest_move",0.)<=0:direct_blockers.append("NO_NEW_FAVORABLE_TRADE_PROXY")
    if flow is None or side*flow<.25 or m.get("flow_coverage",0)<.55:direct_blockers.append("UNQUALIFIED_FLOW")
    if not m.get("quote_quality"):direct_blockers.append("QUOTE_UNAVAILABLE_OR_WIDE")
    direct_blockers.extend(reason for reason in trigger if reason not in {"MINIMUM_BREAK_NOT_OBSERVED","QUOTE_UNAVAILABLE_OR_WIDE"})
    out.update(direct_entry_ready=not direct_blockers,direct_entry_blockers=direct_blockers,
               direct_pivot=micro)
    return out
