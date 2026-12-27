"""Event-aligned descriptive evidence; no voting, score, filter or entry decision.

Features remain separate; correlated observations are not independent votes. Missing/unconfirmed/misaligned evidence is
UNKNOWN, never treated as a negative observation or proof of non-divergence.
"""
from __future__ import annotations

from math import isfinite
from app.scanner.vptx_market_context_research import describe_market_regime

SECOND=1_000_000_000
MINUTE=60*SECOND


def _state(value):
    return "OBSERVED" if value is True else "NOT_OBSERVED" if value is False else "UNKNOWN"


def _direction_state(own,opposite):
    if own is True and opposite is True:
        return "CONFLICTING"
    if own is True and opposite is False:return "ALIGNED"
    if opposite is True and own is False:return "OPPOSED"
    if own is False and opposite is False:return "NEITHER_OBSERVED"
    return "UNKNOWN"


def _number(value):
    return type(value) in (int,float) and isfinite(value)


def _signed_state(value,side):
    if not _number(value):return "UNKNOWN"
    return "ALIGNED" if side*value>0 else "OPPOSED" if side*value<0 else "NEUTRAL"


def _current_book(current,side):
    """Require observed depth dominance for a majority of the *whole* window.

    Dwell and weighted imbalance are two views of the same visible book,
    not independent evidence. Unobserved time is not assumed neutral.
    """
    span=current.get("observed_receipt_span_fraction")
    depth=current.get("depth_valid_duration_fraction")
    bid=current.get("visible_bid_dominance_duration_share")
    ask=current.get("visible_ask_dominance_duration_share")
    imbalance=current.get("visible_imbalance_time_weighted")
    if (not all(_number(x) and 0<=x<=1 for x in (span,depth,bid,ask))
            or bid+ask>1+1e-12 or not _number(imbalance) or abs(imbalance)>1
            or span*depth<=0.5):
        return "UNKNOWN"
    own,other=(bid,ask) if side==1 else (ask,bid)
    weighted=_signed_state(imbalance,side)
    if own*span*depth>0.5:
        return "ALIGNED" if weighted=="ALIGNED" else "CONFLICTING"
    if other*span*depth>0.5:
        return "OPPOSED" if weighted=="OPPOSED" else "CONFLICTING"
    # No proven full-window majority. Do not claim an opposing book.
    return "NO_PROVEN_MAJORITY"


def _joint_current(price,book):
    if book=="CONFLICTING" or {price,book}=={"ALIGNED","OPPOSED"}:
        return "CONFLICTING"
    if "UNKNOWN" in (price,book):return "INCOMPLETE"
    if price==book=="ALIGNED":return "ALIGNED"
    if price==book=="OPPOSED":return "CONTINUATION_PRESSURE"
    return "MIXED_OR_UNCONFIRMED"


def _confirmation_profile(pattern,geometry,item):
    """Describe corroboration and limitations, never a probability or gate."""
    states={h:v.get("joint_current_pressure","INCOMPLETE")
            for h,v in item["futures_pressure"].items()}
    observed=set(states.values())
    if "CONFLICTING" in observed or {"ALIGNED","CONTINUATION_PRESSURE"}<=observed:
        relation="CONFLICTING"
    elif not observed or observed=={"INCOMPLETE"}:
        relation="UNAVAILABLE"
    elif observed=={"ALIGNED"}:
        relation="ALIGNED_ON_AVAILABLE_WINDOWS"
    elif observed=={"CONTINUATION_PRESSURE"}:
        relation="CONTINUATION_ON_AVAILABLE_WINDOWS"
    else:
        relation="MIXED_OR_INCOMPLETE"
    price={k:geometry.get(k) for k in {
        "V_REVERSAL":("impulse_points","recovery_fraction","post_extreme_close_change"),
        "SWING_EXHAUSTION":("adverse_extension_points","recovery_from_current_extreme"),
        "COMPRESSION_REVERSAL":("close_outside_range","failed_breakout"),
    }.get(pattern,())}
    if pattern=="V_REVERSAL":
        spot=_signed_state(geometry.get("post_extreme_close_change"),1)
    elif pattern=="COMPRESSION_REVERSAL":
        if geometry.get("failed_breakout") is True:
            spot="FAILED_BREAKOUT"
        else:
            spot="ALIGNED" if geometry.get("close_outside_range") is True else (
                "UNCONFIRMED" if geometry.get("close_outside_range") is False else "UNKNOWN")
    else:
        spot="ALIGNED" if item.get("same_anchor_retest_rejection")=="OBSERVED" else "UNCONFIRMED"
    sequence=geometry.get("structure_sequence",{})
    sequence_state=sequence.get("sequence_state","UNKNOWN")
    transition={}
    for h,window in item["futures_pressure"].items():
        current=window.get("joint_current_pressure","INCOMPLETE")
        prior=window.get("joint_previous_pressure","INCOMPLETE")
        if "CONFLICTING" in (prior,current):
            state="CONFLICTING"
        elif "INCOMPLETE" in (prior,current):
            state="INCOMPLETE"
        elif prior=="CONTINUATION_PRESSURE" and current=="ALIGNED":
            state="ADVERSE_TO_ALIGNED"
        elif prior==current=="CONTINUATION_PRESSURE":
            state="ADVERSE_PRESSURE_PERSISTS"
        elif prior==current=="ALIGNED":
            state="ALIGNED_PRESSURE_PERSISTS"
        elif prior=="ALIGNED" and current=="CONTINUATION_PRESSURE":
            state="ALIGNED_TO_ADVERSE"
        else:
            state="MIXED_OR_UNCONFIRMED"
        transition[h]=state
    sequence_relation={}
    for h,current in states.items():
        if current=="CONFLICTING":
            state="CONFLICTING_PRESSURE"
        elif current=="INCOMPLETE" or sequence_state=="UNKNOWN":
            state="INCOMPLETE"
        elif sequence_state in ("RECLAIM_LOST","ADVERSE_BOUNDARY_CLOSED_THROUGH","BREAKOUT_WICK_ONLY"):
            state="STRUCTURAL_SETBACK_OBSERVED"
        elif sequence_state in ("RECLAIM_RETEST_HELD","RECLAIM_NO_CONFIRMED_RETEST") and current=="CONTINUATION_PRESSURE":
            state="STRUCTURE_PRESSURE_CONFLICT"
        elif sequence_state=="RECLAIM_RETEST_HELD" and current=="ALIGNED":
            state="HELD_RETEST_WITH_ALIGNED_PRESSURE"
        elif sequence_state=="RECLAIM_NO_CONFIRMED_RETEST" and current=="ALIGNED":
            state="RECLAIM_WITH_ALIGNED_PRESSURE_RETEST_UNCONFIRMED"
        elif sequence_state=="REFERENCE_NOT_RECLAIMED":
            state="STRUCTURE_RECLAIM_UNCONFIRMED"
        else:
            state="UNCONFIRMED"
        sequence_relation[h]=state
    cross={}
    for h,future in states.items():
        if future=="CONFLICTING" or spot=="FAILED_BREAKOUT" and future=="ALIGNED" or (
                spot=="ALIGNED" and future=="CONTINUATION_PRESSURE") or (
                spot=="OPPOSED" and future=="ALIGNED"):
            cross[h]="CONFLICTING"
        elif spot=="UNKNOWN" or future=="INCOMPLETE":
            cross[h]="INCOMPLETE"
        elif spot=="ALIGNED" and future=="ALIGNED":
            cross[h]="CORROBORATED_PRICE_RESPONSE"
        else:
            cross[h]="UNCONFIRMED"
    return {"price_response":price,"spot_response_state":spot,
            "spot_futures_relation_by_horizon":cross,
            "structure_sequence":sequence,
            "pressure_transition_by_horizon":transition,
            "structure_pressure_relation_by_horizon":sequence_relation,
            "future_reversal_outcome_verified":False,
            "geometry_is_not_pattern_qualification":True,
            "rsi_divergence":item["rsi"]["divergence"],
            "rsi_extreme":item["rsi"]["rsi_30_or_70_extreme"],
            "divergence_required":False,
            "bb_squeeze_then_expansion":item.get("bb_squeeze_then_expansion","UNKNOWN"),
            "rsi_extreme_in_pre_expansion_range":item.get("rsi_extreme_in_pre_expansion_range","UNKNOWN"),
            "same_anchor_retest_rejection":item.get("same_anchor_retest_rejection","UNKNOWN"),
            "swing_efficiency_deterioration":item.get("previous_current_swing_pressure",{}).get("prior_positive_efficiency_declined","UNKNOWN"),
            "futures_joint_by_horizon":states,"futures_horizon_relation":relation,
            "source_groups":{"SPOT_CANDLES":["geometry","RSI","BB","retest"],
                             "FUTURES_QUOTES":["price","visible_book","volume_proxy","swing_pressure"]},
            "overlapping_horizons_are_not_independent":True,
            "actionable":False,"signal":None,"statistical_reliability_verified":False}


def _rsi_at_anchor(indicator,kind,anchor_i,previous_i=None):
    data=indicator.get("non_divergence_research",{})
    prefix="low" if kind=="LOW" else "high"
    pair=indicator.get(prefix+"_swing",{})
    divergence="UNKNOWN"
    swing_rsi={}
    # Pivot and recent turn index must point to the exact same bar as geometry.
    if pair.get("status")=="OBSERVED" and pair.get("current_index")==anchor_i and (previous_i is None or pair.get("previous_index")==previous_i):
        divergence=_state(pair.get("regular_divergence"))
        swing_rsi={k:pair.get(k) for k in ("previous_rsi","current_rsi",
                  "previous_above_60_current_below_60","both_swing_rsi_above_60",
                  "previous_below_40_current_above_40","rsi_lower_high","rsi_higher_low")}
    # A recent-extreme RSI observation can exist even before pivot confirmation.
    near=data.get("rsi_near_recent_"+prefix) if data.get("recent_"+prefix+"_index")==anchor_i else None
    return {"divergence":divergence,"matched_swing_rsi":swing_rsi,"rsi_near_anchor":near,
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
    prior=comp.get("previous_signed_progress_per_total_volume")
    current=comp.get("current_signed_progress_per_total_volume")
    return {"status":"OBSERVED","directional_progress_change":comp.get("directional_price_progress_change"),
            "effort_response_change":v,"efficiency_declined":_state(v<0) if _number(v) else "UNKNOWN",
            "prior_positive_efficiency_declined":_state(prior>0 and current<prior) if _number(prior) and _number(current) else "UNKNOWN",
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
        comparison=window.get("comparison") or {}
        a=comparison.get(direction,{})
        b=comparison.get(other,{})
        side=1 if direction=="bullish" else -1
        price=_signed_state(current.get("price_change"),side)
        book=_current_book(current,side)
        prior_price=_signed_state(previous.get("price_change"),side)
        prior_book=_current_book(previous,side)
        result[seconds]={"status":"OBSERVED","price_flip":_direction_state(a.get("price_direction_flip"),b.get("price_direction_flip")),
                         "visible_book_flip":_direction_state(a.get("visible_book_direction_flip"),b.get("visible_book_direction_flip")),
                         "absorption_like_effort_response":_state(a.get("absorption_like_effort_response")),
                         "current_price_direction":price,"current_visible_book_direction":book,
                         "joint_current_pressure":_joint_current(price,book),
                         "previous_price_direction":prior_price,"previous_visible_book_direction":prior_book,
                         "joint_previous_pressure":_joint_current(prior_price,prior_book),
                         "aggressor_side_verified":False}
    return result


def _timing_context(rows,anchor_i,geometry,step,frontier,pattern):
    """Bar-seal milestones, not historical detection or executable entry time."""
    anchor=rows[anchor_i]
    available={r["start_timestamp_ns"]:r["available_at_ns"] for r in rows}
    sequence=geometry.get("structure_sequence",{})
    prior=geometry.get("prior_price_breakout_followup") or {}
    def milestone(timestamp,origin):
        seal=available.get(timestamp)
        if type(seal) is not int or not origin<=seal<=frontier:return None
        return {"bar_start_ns":timestamp,"available_at_ns":seal,
                "elapsed_from_anchor_seal_ns":seal-origin}
    origin=anchor["available_at_ns"]
    milestones={k:milestone(sequence.get(k),origin) for k in (
        "first_reclaim_bar_start_ns","first_held_retest_bar_start_ns",
        "first_loss_bar_start_ns","first_adverse_close_bar_start_ns")}
    episodes=sequence.get("retest_episodes",[])
    for i,episode in enumerate(episodes[:2],1):
        milestones["retest_episode_"+str(i)]=milestone(episode["first_touch_bar_start_ns"],origin)
    prior_origin=available.get(prior.get("anchor_bar_start_ns"))
    prior_milestones=None
    if type(prior_origin) is int and prior_origin<=frontier:
        prior_milestones={k:milestone(prior.get(k),prior_origin) for k in (
            "first_reclaim_bar_start_ns","first_held_retest_bar_start_ns","first_loss_bar_start_ns")}
    pivot=None
    if pattern=="SWING_EXHAUSTION" and type(geometry.get("current_confirmed_age_minutes")) is int:
        i=len(rows)-1-geometry["current_confirmed_age_minutes"]//(step//MINUTE)
        if anchor_i<=i<len(rows):pivot=milestone(rows[i]["start_timestamp_ns"],origin)
    return {"anchor_available_at_ns":origin,"snapshot_available_at_ns":frontier,
            "elapsed_since_anchor_seal_ns":frontier-origin,"bar_resolution_ns":step,
            "structure_milestones":milestones,"swing_pivot_confirmation":pivot,
            "prior_price_breakout_milestones":prior_milestones,
            "pattern_selected_at_snapshot":True,"historical_first_detection_verified":False,
            "live_alert_latency_verified":False}


def _prior_trend_context(rows,anchor_i,timeframe,direction,cache):
    # Reuse existing regime calculation on strictly pre-anchor candles.
    if anchor_i not in cache:
        prefix=rows[:anchor_i]
        # A candle sealed after the anchor starts was not known at that time.
        while prefix and prefix[-1]["available_at_ns"]>rows[anchor_i]["start_timestamp_ns"]:
            prefix=prefix[:-1]
        cache[anchor_i]=describe_market_regime(prefix,timeframe=timeframe)["windows"] if (
            prefix and all(r.get("closed") is True for r in prefix)) else {}
    result={}
    for h in (15,30,60):
        state=cache[anchor_i].get(h,{}).get("regime_geometry","UNKNOWN")
        aligned="UPTREND_GEOMETRY" if direction=="bullish" else "DOWNTREND_GEOMETRY"
        opposed="DOWNTREND_GEOMETRY" if direction=="bullish" else "UPTREND_GEOMETRY"
        relation="WITH_PRIOR_TREND" if state==aligned else "AGAINST_PRIOR_TREND" if state==opposed else (
            "UNKNOWN" if state=="UNKNOWN" else "NON_DIRECTIONAL")
        result[h]={"regime":state,"relation":relation}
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
    prior_regime_cache={}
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
                    exact=retests.get("by_reference",{}).get(kind.lower(),{}).get(anchor_i,{})
                    retest=exact.get("latest_retest",retests.get(kind.lower()+"_retest",{}))
                    item["same_anchor_retest_episodes"]=exact
                    item["same_anchor_retest_rejection"]=_state(retest.get("rejection_observed")) if (
                        retest.get("status")=="OBSERVED" and retest.get("reference_pivot_index")==anchor_i
                        and retest.get("retest_on_latest_closed_bar") is True) else "UNKNOWN"
                if previous_i is not None:
                    item["previous_current_swing_pressure"]=_swing_pressure(
                        swings,kind,anchor,rows[previous_i]["start_timestamp_ns"],step,frontier)
                item["futures_pressure"]=_pressure(transfer,direction,anchor,step,frontier)
                item["confirmation_profile"]=_confirmation_profile(pattern,geometry,item)
                item["confirmation_profile"]["timing_context"]=_timing_context(
                    rows,anchor_i,geometry,step,frontier,pattern)
                item["confirmation_profile"]["pre_anchor_trend_context"]=_prior_trend_context(
                    rows,anchor_i,timeframe,direction,prior_regime_cache)
                if pattern=="COMPRESSION_REVERSAL":
                    item["confirmation_profile"]["prior_price_breakout_followup"]=geometry.get("prior_price_breakout_followup")
                    item["confirmation_profile"]["prior_breakout_shares_current_indicator_confirmation"]=False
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
            "market_regime":trend,"shared_spot_source_not_independent":True,
            "interpretation":"CONTEXT_AGREEMENT_NOT_ENTRY_CONFIRMATION"}

