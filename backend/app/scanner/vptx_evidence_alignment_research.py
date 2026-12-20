"""Event-aligned descriptive evidence; no voting, score, filter or entry decision.

Every feature remains independent. Missing/unconfirmed/misaligned evidence is
UNKNOWN, never treated as a negative observation or proof of non-divergence.
"""
from __future__ import annotations

SECOND=1_000_000_000
MINUTE=60*SECOND


def _state(value):
    return "OBSERVED" if value is True else "NOT_OBSERVED" if value is False else "UNKNOWN"


def _direction_state(own,opposite):
    if own is True and opposite is True:
        return "CONFLICTING"
    if own is True:return "ALIGNED"
    if opposite is True:return "OPPOSED"
    if own is False and opposite is False:return "NEITHER_OBSERVED"
    return "UNKNOWN"


def _rsi_at_anchor(indicator,kind,anchor_i,previous_i=None):
    data=indicator.get("non_divergence_research",{})
    prefix="low" if kind=="LOW" else "high"
    pair=indicator.get(prefix+"_swing",{})
    divergence="UNKNOWN"
    # Pivot and recent turn index must point to the exact same bar as geometry.
    if pair.get("status")=="OBSERVED" and pair.get("current_index")==anchor_i and (previous_i is None or pair.get("previous_index")==previous_i):
        divergence=_state(pair.get("regular_divergence"))
    # A recent-extreme RSI observation can exist even before pivot confirmation.
    near=data.get("rsi_near_recent_"+prefix) if data.get("recent_"+prefix+"_index")==anchor_i else None
    return {"divergence":divergence,"rsi_near_anchor":near,
            "rsi_30_or_70_extreme":_state(near<=30 if kind=="LOW" else near>=70) if near is not None else "UNKNOWN",
            "divergence_required":False}


def _swing_pressure(swings,kind,anchor,previous_anchor,step,frontier):
    if step!=MINUTE:
        return {"status":"UNKNOWN","reason":"FUTURES_LEGS_DEFINED_ON_1M_ONLY"}
    swing=swings.get(kind,{})
    a,b=swing.get("previous",{}),swing.get("current",{})
    comp=swing.get("comparison")
    if (not comp or a.get("end_ns")!=previous_anchor+step or b.get("end_ns")!=anchor+step
            or type(a.get("confirmed_at_ns")) is not int or type(b.get("confirmed_at_ns")) is not int
            or max(a["confirmed_at_ns"],b["confirmed_at_ns"])>frontier):
        return {"status":"UNKNOWN","reason":"NO_MATCHING_CONFIRMED_FUTURES_LEGS"}
    v=comp.get("signed_progress_per_total_volume_change")
    return {"status":"OBSERVED","directional_progress_change":comp.get("directional_price_progress_change"),
            "effort_response_change":v,"efficiency_declined":_state(v<0) if v is not None else "UNKNOWN",
            "oi_change_difference":comp.get("oi_change_difference"),
            "visible_imbalance_mean_change":comp.get("visible_imbalance_mean_change"),
            "interpretation":"TOTAL_VOLUME_PROXY_NOT_AGGRESSOR_SIDE"}


def _pressure(transfer,direction,anchor,step,frontier):
    other="bearish" if direction=="bullish" else "bullish"
    result={}
    for seconds,window in transfer.get("windows",{}).items():
        current=window.get("current",{})
        previous=window.get("previous",{})
        # Prior/current receipt-window boundary must lie inside the anchor
        # bar. This is interval alignment, not tick-exact reversal onset.
        if (window.get("status")!="OBSERVED" or current.get("end_ns")!=frontier
                or transfer.get("frontier_ns")!=frontier or type(current.get("start_ns")) is not int
                or previous.get("end_ns")!=current["start_ns"]
                or type(seconds) is not int or type(previous.get("start_ns")) is not int
                or frontier-current["start_ns"]!=seconds*SECOND
                or current["start_ns"]-previous["start_ns"]!=seconds*SECOND
                or not anchor<=current["start_ns"]<min(anchor+step,frontier)):
            result[seconds]={"status":"UNKNOWN","reason":"UNAVAILABLE_OR_NONALIGNED_WINDOW"}
            continue
        a=window.get("comparison",{}).get(direction,{})
        b=window.get("comparison",{}).get(other,{})
        result[seconds]={"status":"OBSERVED","price_flip":_direction_state(a.get("price_direction_flip"),b.get("price_direction_flip")),
                         "visible_book_flip":_direction_state(a.get("visible_book_direction_flip"),b.get("visible_book_direction_flip")),
                         "absorption_like_effort_response":_state(a.get("absorption_like_effort_response")),
                         "aggressor_side_verified":False}
    return result


def describe_aligned_evidence(rows, *, timeframe, indicators, structure, regime,
                              retests, swings, transfer):
    """One sealed-bar snapshot; all sides and horizons stay separate.

    Caller is the verified causal context builder. Geometry is not a trade
    candidate. No counts, weighted score, selected direction or rule gates.
    """
    if timeframe not in ("1m","5m"):
        raise ValueError("invalid timeframe")
    step=MINUTE*(1 if timeframe=="1m" else 5)
    base={"timeframe":timeframe,"actionable":False,"signal":None,
          "backtest_executed":False,"interpretation":"INDEPENDENT_EVENT_ALIGNED_EVIDENCE"}
    if not rows:
        return {**base,"status":"NO_CURRENT_CLOSED_BAR","windows":{}}
    frontier=rows[-1]["available_at_ns"]
    last_i=len(rows)-1
    result={}
    for horizon,window in structure.get("windows",{}).items():
        if window.get("status")!="OBSERVED":
            result[horizon]={"status":"UNKNOWN","reason":"INSUFFICIENT_GEOMETRY_WINDOW"}
            continue
        r={"status":"OBSERVED","regime_context":regime.get("windows",{}).get(horizon,{}).get("regime_geometry","UNKNOWN")}
        for direction,kind in (("bullish","LOW"),("bearish","HIGH")):
            patterns={}
            for pattern,geometry in window.get(direction,{}).items():
                if geometry.get("status")!="OBSERVED":
                    patterns[pattern]={"status":"UNKNOWN","reason":"GEOMETRY_NOT_OBSERVED"};continue
                previous_i=None
                if pattern=="V_REVERSAL":
                    anchor_i=last_i-geometry["extreme_bars_ago"]
                elif pattern=="SWING_EXHAUSTION":
                    anchor_i=last_i-geometry["current_extreme_age_minutes"]//(step//MINUTE)
                    previous_i=anchor_i-geometry["minutes_between_extremes"]//(step//MINUTE)
                else:
                    anchor_i=last_i
                if not 0<=anchor_i<=last_i or previous_i is not None and not 0<=previous_i<anchor_i:
                    raise ValueError("pattern anchor outside verified bars")
                anchor=rows[anchor_i]["start_timestamp_ns"]
                item={"status":"OBSERVED","anchor_bar_start_ns":anchor,
                      "anchor_resolution_ns":step,"observation_frontier_ns":frontier,
                      "rsi":_rsi_at_anchor(indicators,kind,anchor_i,previous_i)}
                if pattern=="COMPRESSION_REVERSAL":
                    # BB sequence is only an immediate latest-bar comparison,
                    # not proof that compression and RSI extreme co-occurred.
                    item["bb_squeeze_then_expansion"]=_state(indicators.get("bb_squeeze_then_expansion"))
                    item["price_close_outside_compression"]=_state(geometry.get("close_outside_range"))
                    item["price_failed_breakout"]=_state(geometry.get("failed_breakout"))
                    recent=indicators.get("non_divergence_research",{})
                    prefix="low" if kind=="LOW" else "high"
                    i=recent.get("recent_"+prefix+"_index")
                    value=recent.get("rsi_near_recent_"+prefix)
                    item["rsi_extreme_in_pre_expansion_range"]=(
                        _state(value<=30 if kind=="LOW" else value>=70)
                        if type(i) is int and anchor_i-geometry["compression_bars"]<=i<anchor_i
                        and value is not None else "UNKNOWN")
                else:
                    retest=retests.get(kind.lower()+"_retest",{})
                    item["same_anchor_retest_rejection"]=_state(retest.get("rejection_observed")) if (
                        retest.get("status")=="OBSERVED" and retest.get("reference_pivot_index")==anchor_i
                        and retest.get("retest_on_latest_closed_bar") is True) else "UNKNOWN"
                if previous_i is not None:
                    item["previous_current_swing_pressure"]=_swing_pressure(
                        swings,kind,anchor,rows[previous_i]["start_timestamp_ns"],step,frontier)
                item["futures_pressure"]=_pressure(transfer,direction,anchor,step,frontier)
                patterns[pattern]=item
            r[direction]=patterns
        result[horizon]=r
    return {**base,"status":"OBSERVED","frontier_ns":frontier,"windows":result}


def compare_timeframe_context(indicators,regimes,aligned):
    """Report agreement/opposition only; closed 5m may lag closed 1m."""
    a,b=aligned["1m"].get("frontier_ns"),aligned["5m"].get("frontier_ns")
    base={"one_minute_frontier_ns":a,"five_minute_frontier_ns":b,
          "actionable":False,"signal":None}
    if type(a) is not int or type(b) is not int or not 0<=a-b<5*MINUTE:
        return {**base,"status":"UNKNOWN_NONALIGNED_TIMEFRAMES"}
    def turn(key):
        r=indicators.get(key,{}).get("non_divergence_research",{})
        x,y=r.get("direct_rebound_observed"),r.get("direct_rejection_observed")
        if type(x) is not bool or type(y) is not bool:return "UNKNOWN"
        return "MIXED" if x and y else "REBOUND" if x else "REJECTION" if y else "NEITHER"
    t1,t5=turn("one_minute"),turn("five_minute")
    def relation(x,y,directions):
        if "UNKNOWN" in (x,y):return "UNKNOWN"
        if x in directions and y in directions:return "SAME_DIRECTION" if x==y else "OPPOSITE_DIRECTION"
        return "MIXED_OR_NON_DIRECTIONAL"
    trend={}
    for h in (15,30,60):
        x,y=(regimes[tf]["windows"].get(h,{}).get("regime_geometry","UNKNOWN") for tf in ("1m","5m"))
        trend[h]={"one_minute":x,"five_minute":y,"relation":relation(x,y,("UPTREND_GEOMETRY","DOWNTREND_GEOMETRY"))}
    return {**base,"status":"OBSERVED","frontier_lag_ns":a-b,
            "rsi_turn":{"one_minute":t1,"five_minute":t5,"relation":relation(t1,t5,("REBOUND","REJECTION"))},
            "market_regime":trend,"interpretation":"CONTEXT_AGREEMENT_NOT_ENTRY_CONFIRMATION"}
