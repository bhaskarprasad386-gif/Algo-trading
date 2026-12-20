from app.scanner.vptx_evidence_alignment_research import describe_aligned_evidence,MINUTE,SECOND

START=1797565500000000000
ROWS=[{"start_timestamp_ns":START+i*MINUTE,"available_at_ns":START+(i+1)*MINUTE} for i in range(10)]
FRONTIER=START+10*MINUTE


def evidence(indicators=None,transfer=None,swings=None,retests=None):
    structure={"windows":{10:{"status":"OBSERVED","bullish":{
        "V_REVERSAL":{"status":"OBSERVED","extreme_bars_ago":1},
        "SWING_EXHAUSTION":{"status":"OBSERVED","current_extreme_age_minutes":3,"minutes_between_extremes":4},
        "COMPRESSION_REVERSAL":{"status":"OBSERVED","compression_bars":5,"close_outside_range":True,"failed_breakout":False}},
        "bearish":{}}}}
    return describe_aligned_evidence(ROWS,timeframe="1m",indicators=indicators or {},structure=structure,
        regime={},retests=retests or {},swings=swings or {},transfer=transfer or {})["windows"][10]["bullish"]


def transfer(frontier=FRONTIER,boundary=None,seconds=60):
    if boundary is None:boundary=frontier-seconds*SECOND
    return {"frontier_ns":frontier,"windows":{seconds:{"status":"OBSERVED",
        "previous":{"start_ns":boundary-seconds*SECOND,"end_ns":boundary},
        "current":{"start_ns":boundary,"end_ns":frontier},
        "comparison":{"bullish":{"price_direction_flip":True,"visible_book_direction_flip":False},
                      "bearish":{"price_direction_flip":False,"visible_book_direction_flip":True}}}}}


def test_rsi_and_divergence_only_match_exact_anchor():
    indicator={"low_swing":{"status":"OBSERVED","current_index":8,"previous_index":2,"regular_divergence":False},
               "non_divergence_research":{"recent_low_index":8,"rsi_near_recent_low":25}}
    a=evidence(indicators=indicator)
    r=a["V_REVERSAL"]["rsi"]
    assert r["divergence"]=="NOT_OBSERVED" and r["rsi_30_or_70_extreme"]=="OBSERVED"
    assert r["divergence_required"] is False
    assert a["SWING_EXHAUSTION"]["rsi"]["divergence"]=="UNKNOWN"
    assert a["COMPRESSION_REVERSAL"]["rsi_extreme_in_pre_expansion_range"]=="OBSERVED"


def test_future_and_misaligned_pressure_not_used_and_opposition_explicit():
    aligned=transfer(seconds=90)
    a=evidence(transfer=aligned)["V_REVERSAL"]["futures_pressure"][90]
    assert a["price_flip"]=="ALIGNED" and a["visible_book_flip"]=="OPPOSED"
    assert a["absorption_like_effort_response"]=="UNKNOWN"
    assert evidence(transfer=transfer())["V_REVERSAL"]["futures_pressure"][60]["status"]=="UNKNOWN"
    assert evidence(transfer=transfer(frontier=FRONTIER+SECOND,boundary=START+8*MINUTE))["V_REVERSAL"]["futures_pressure"][60]["status"]=="UNKNOWN"


def test_matching_previous_and_current_futures_swing_and_retest():
    s={"LOW":{"previous":{"end_ns":START+3*MINUTE,"confirmed_at_ns":START+5*MINUTE},
              "current":{"end_ns":START+7*MINUTE,"confirmed_at_ns":FRONTIER},
              "comparison":{"signed_progress_per_total_volume_change":-.1}}}
    r={"low_retest":{"status":"OBSERVED","reference_pivot_index":6,
                       "retest_on_latest_closed_bar":True,"rejection_observed":True}}
    a=evidence(swings=s,retests=r)["SWING_EXHAUSTION"]
    assert a["same_anchor_retest_rejection"]=="OBSERVED"
    assert a["previous_current_swing_pressure"]["efficiency_declined"]=="OBSERVED"
    s["LOW"]["previous"]["end_ns"]+=MINUTE
    assert evidence(swings=s)["SWING_EXHAUSTION"]["previous_current_swing_pressure"]["status"]=="UNKNOWN"


def test_swing_previous_pair_must_match_not_only_current():
    indicator={"low_swing":{"status":"OBSERVED","current_index":6,"previous_index":1,"regular_divergence":True}}
    assert evidence(indicators=indicator)["SWING_EXHAUSTION"]["rsi"]["divergence"]=="UNKNOWN"
    indicator["low_swing"]["previous_index"]=2
    assert evidence(indicators=indicator)["SWING_EXHAUSTION"]["rsi"]["divergence"]=="OBSERVED"


def test_timeframe_context_disagreement_is_not_a_veto():
    from app.scanner.vptx_evidence_alignment_research import compare_timeframe_context
    indicators={"one_minute":{"non_divergence_research":{"direct_rebound_observed":True,"direct_rejection_observed":False}},
                "five_minute":{"non_divergence_research":{"direct_rebound_observed":False,"direct_rejection_observed":True}}}
    regimes={"1m":{"windows":{15:{"regime_geometry":"UPTREND_GEOMETRY"}}},
             "5m":{"windows":{15:{"regime_geometry":"DOWNTREND_GEOMETRY"}}}}
    aligned={"1m":{"frontier_ns":FRONTIER},"5m":{"frontier_ns":FRONTIER-2*MINUTE}}
    a=compare_timeframe_context(indicators,regimes,aligned)
    assert a["rsi_turn"]["relation"]=="OPPOSITE_DIRECTION"
    assert a["market_regime"][15]["relation"]=="OPPOSITE_DIRECTION"
    assert a["market_regime"][30]["relation"]=="UNKNOWN"
    assert not a["actionable"] and a["signal"] is None
    aligned["5m"]["frontier_ns"]=FRONTIER+MINUTE
    assert compare_timeframe_context(indicators,regimes,aligned)["status"]=="UNKNOWN_NONALIGNED_TIMEFRAMES"



def _current_pressure(t, seconds, *, price=4, bid=.8, ask=.1, imbalance=.4, span=.95, depth=.95):
    t["windows"][seconds]["current"].update(
        price_change=price, observed_receipt_span_fraction=span,
        depth_valid_duration_fraction=depth, visible_bid_dominance_duration_share=bid,
        visible_ask_dominance_duration_share=ask, visible_imbalance_time_weighted=imbalance)
    return t


def test_joint_confirmation_without_divergence_is_descriptive_not_entry():
    t=_current_pressure(transfer(seconds=90),90)
    indicator={"low_swing":{"status":"OBSERVED","current_index":8,"regular_divergence":False}}
    a=evidence(indicators=indicator,transfer=t)["V_REVERSAL"]
    p=a["confirmation_profile"]
    assert p["rsi_divergence"]=="NOT_OBSERVED" and not p["divergence_required"]
    assert p["futures_joint_by_horizon"]=={90:"ALIGNED"}
    assert p["futures_horizon_relation"]=="ALIGNED_ON_AVAILABLE_WINDOWS"
    # Current concurrence need not imply a simultaneous historical flip.
    assert a["futures_pressure"][90]["visible_book_flip"]=="OPPOSED"
    assert not p["actionable"] and p["signal"] is None and not p["statistical_reliability_verified"]
    assert p["source_groups"]["SPOT_CANDLES"]==["geometry","RSI","BB","retest"]


def test_same_window_price_book_conflict_and_adverse_continuation():
    t=_current_pressure(transfer(seconds=90),90,bid=.1,ask=.8,imbalance=-.4)
    a=evidence(transfer=t)["V_REVERSAL"]
    assert a["futures_pressure"][90]["joint_current_pressure"]=="CONFLICTING"
    t["windows"][90]["current"]["price_change"]=-4
    a=evidence(transfer=t)["V_REVERSAL"]
    assert a["confirmation_profile"]["futures_horizon_relation"]=="CONTINUATION_ON_AVAILABLE_WINDOWS"


def test_missing_or_partial_book_is_not_positive_or_negative_confirmation():
    t=_current_pressure(transfer(seconds=90),90,span=.6,depth=.7)
    a=evidence(transfer=t)["V_REVERSAL"]["futures_pressure"][90]
    assert a["current_visible_book_direction"]=="UNKNOWN"
    assert a["joint_current_pressure"]=="INCOMPLETE"
    t=_current_pressure(t,90,span=.8,depth=.8,bid=.7,ask=.2)
    a=evidence(transfer=t)["V_REVERSAL"]["futures_pressure"][90]
    assert a["current_visible_book_direction"]=="NO_PROVEN_MAJORITY"
    assert a["joint_current_pressure"]=="MIXED_OR_UNCONFIRMED"
    t["windows"][90]["comparison"]["bearish"].pop("price_direction_flip")
    assert evidence(transfer=t)["V_REVERSAL"]["futures_pressure"][90]["price_flip"]=="UNKNOWN"


def test_cross_horizon_conflict_and_no_cross_window_confirmation():
    t=_current_pressure(transfer(seconds=90),90)
    second=_current_pressure(transfer(seconds=120),120,price=-3,bid=.1,ask=.8,imbalance=-.4)
    t["windows"].update(second["windows"])
    p=evidence(transfer=t)["V_REVERSAL"]["confirmation_profile"]
    assert p["futures_horizon_relation"]=="CONFLICTING"
    assert p["overlapping_horizons_are_not_independent"]
    t["windows"][90]["current"].pop("visible_imbalance_time_weighted")
    t["windows"][120]["current"].pop("price_change")
    p=evidence(transfer=t)["V_REVERSAL"]["confirmation_profile"]
    assert p["futures_joint_by_horizon"]=={90:"INCOMPLETE",120:"INCOMPLETE"}
    assert p["futures_horizon_relation"]=="UNAVAILABLE"


def test_negative_prior_efficiency_is_not_verified_deterioration():
    s={"LOW":{"previous":{"end_ns":START+3*MINUTE,"confirmed_at_ns":START+5*MINUTE},
              "current":{"end_ns":START+7*MINUTE,"confirmed_at_ns":FRONTIER},
              "comparison":{"previous_signed_progress_per_total_volume":-.1,
                            "current_signed_progress_per_total_volume":-.2,
                            "signed_progress_per_total_volume_change":-.1}}}
    a=evidence(swings=s)["SWING_EXHAUSTION"]
    assert a["previous_current_swing_pressure"]["efficiency_declined"]=="OBSERVED"
    assert a["confirmation_profile"]["swing_efficiency_deterioration"]=="NOT_OBSERVED"
    s["LOW"]["comparison"]["previous_signed_progress_per_total_volume"]=.1
    assert evidence(swings=s)["SWING_EXHAUSTION"]["confirmation_profile"]["swing_efficiency_deterioration"]=="OBSERVED"


def test_book_dwell_and_weighted_imbalance_conflict_and_invalid_fields():
    from app.scanner.vptx_evidence_alignment_research import _current_book
    t=_current_pressure(transfer(seconds=90),90,imbalance=-.4)
    current=t["windows"][90]["current"]
    assert _current_book(current,1)=="CONFLICTING"
    assert _current_book(current,-1)=="CONFLICTING"
    current["visible_imbalance_time_weighted"]=float("nan")
    assert _current_book(current,1)=="UNKNOWN"
    current["visible_imbalance_time_weighted"]=.4
    current["visible_ask_dominance_duration_share"]=.8
    assert _current_book(current,1)=="UNKNOWN"


def test_spot_futures_corroboration_and_failed_breakout_remain_distinct():
    from app.scanner.vptx_evidence_alignment_research import _confirmation_profile
    item={"rsi":{"divergence":"NOT_OBSERVED","rsi_30_or_70_extreme":"OBSERVED"},
          "futures_pressure":{90:{"joint_current_pressure":"ALIGNED"}}}
    assert _confirmation_profile("V_REVERSAL",{"post_extreme_close_change":3},item)[
        "spot_futures_relation_by_horizon"]=={90:"CORROBORATED_PRICE_RESPONSE"}
    assert _confirmation_profile("COMPRESSION_REVERSAL",{"failed_breakout":True},item)[
        "spot_futures_relation_by_horizon"]=={90:"CONFLICTING"}
    assert _confirmation_profile("SWING_EXHAUSTION",{},item)[
        "spot_futures_relation_by_horizon"]=={90:"UNCONFIRMED"}
    item["same_anchor_retest_rejection"]="OBSERVED"
    assert _confirmation_profile("SWING_EXHAUSTION",{},item)[
        "spot_futures_relation_by_horizon"]=={90:"CORROBORATED_PRICE_RESPONSE"}
    item["futures_pressure"][90]["joint_current_pressure"]="CONTINUATION_PRESSURE"
    assert _confirmation_profile("SWING_EXHAUSTION",{},item)[
        "spot_futures_relation_by_horizon"]=={90:"CONFLICTING"}


def test_swing_rsi_values_do_not_leak_from_other_anchor():
    indicator={"low_swing":{"status":"OBSERVED","current_index":6,"previous_index":2,
                           "previous_rsi":25,"current_rsi":41,"regular_divergence":False,
                           "previous_below_40_current_above_40":True}}
    a=evidence(indicators=indicator)
    assert a["V_REVERSAL"]["rsi"]["matched_swing_rsi"]=={}
    assert a["SWING_EXHAUSTION"]["rsi"]["matched_swing_rsi"]["previous_below_40_current_above_40"]


def test_structural_reclaim_retest_and_loss_are_causal_and_symmetric():
    from app.scanner.vptx_pattern_structure_research import _structure_sequence
    # The high at index 1 is confirmed by index 3, before the anchor at 4.
    values=[(101,98,100),(110,100,106),(105,99,101),(102,95,97),
            (98,90,94),(112,96,111),(114,109,113),(112,105,108),
            (120,107,118)]
    bars=[(START+i*MINUTE,h,l,c) for i,(h,l,c) in enumerate(values)]
    pivots=[(1,"HIGH",110)]
    states=[]
    for n in range(5,len(bars)+1):
        a=_structure_sequence(bars[:n],4,1,pivots,2)
        states.append(a["sequence_state"])
        mirror=[(t,200-l,200-h,200-c) for t,h,l,c in bars[:n]]
        b=_structure_sequence(mirror,4,-1,[(1,"LOW",90)],2)
        assert a["sequence_state"]==b["sequence_state"]
        assert a["first_reclaim_bar_start_ns"]==b["first_reclaim_bar_start_ns"]
        assert a["first_held_retest_bar_start_ns"]==b["first_held_retest_bar_start_ns"]
        assert not a["future_outcome_verified"] and not a["intrabar_order_verified"]
    assert states==["NO_POST_ANCHOR_CLOSE","RECLAIM_NO_CONFIRMED_RETEST",
                    "RECLAIM_RETEST_HELD","RECLAIM_LOST","RECLAIM_LOST"]
    assert a["first_reclaim_bar_start_ns"]==START+5*MINUTE
    assert a["first_loss_bar_start_ns"]==START+7*MINUTE
    assert a["current_close_beyond_reference"] is True


def test_structure_does_not_borrow_pivot_confirmed_on_or_after_anchor():
    from app.scanner.vptx_pattern_structure_research import _structure_sequence
    bars=[(START+i*MINUTE,110,90,100) for i in range(8)]
    a=_structure_sequence(bars,4,1,[(2,"HIGH",110)],2)
    assert a["status"]=="UNKNOWN"
    # A candle that both reaches the extreme and closes through the prior
    # level does not establish the intrabar order.
    bars[4]=(START+4*MINUTE,115,90,112)
    a=_structure_sequence(bars,4,1,[(1,"HIGH",110)],2)
    assert a["sequence_state"]=="REFERENCE_ALREADY_CROSSED_AT_ANCHOR"


def test_compression_breakout_never_certifies_same_bar_retest():
    from app.scanner.vptx_pattern_structure_research import _structure_sequence
    bars=[(START+i*MINUTE,105,95,100) for i in range(5)]
    bars.append((START+5*MINUTE,110,100,109))
    a=_structure_sequence(bars,5,1,[],2,compression_bars=5)
    assert a["sequence_state"]=="RECLAIM_NO_CONFIRMED_RETEST"
    assert a["first_held_retest_bar_start_ns"] is None
    bars[-1]=(START+5*MINUTE,110,100,103)
    assert _structure_sequence(bars,5,1,[],2,compression_bars=5)["sequence_state"]=="BREAKOUT_WICK_ONLY"


def test_adverse_boundary_wick_and_close_are_separate():
    from app.scanner.vptx_pattern_structure_research import _structure_sequence
    bars=[(START+i*MINUTE,110,90,100) for i in range(5)]
    bars.append((START+5*MINUTE,106,89,96))
    a=_structure_sequence(bars,4,1,[(1,"HIGH",110)],2)
    assert a["sequence_state"]=="REFERENCE_NOT_RECLAIMED"
    assert a["first_adverse_wick_bar_start_ns"]==START+5*MINUTE
    assert a["first_adverse_close_bar_start_ns"] is None
    bars.append((START+6*MINUTE,96,87,88))
    assert _structure_sequence(bars,4,1,[(1,"HIGH",110)],2)["sequence_state"]=="ADVERSE_BOUNDARY_CLOSED_THROUGH"


def test_pressure_transfer_requires_two_jointly_measured_windows():
    t=_current_pressure(transfer(seconds=90),90)
    w=t["windows"][90]
    w["previous"].update(price_change=-4,observed_receipt_span_fraction=.95,
                         depth_valid_duration_fraction=.95,visible_bid_dominance_duration_share=.1,
                         visible_ask_dominance_duration_share=.8,visible_imbalance_time_weighted=-.4)
    p=evidence(transfer=t)["V_REVERSAL"]["confirmation_profile"]
    assert p["pressure_transition_by_horizon"]=={90:"ADVERSE_TO_ALIGNED"}
    w["previous"].pop("price_change")
    p=evidence(transfer=t)["V_REVERSAL"]["confirmation_profile"]
    assert p["pressure_transition_by_horizon"]=={90:"INCOMPLETE"}


def test_retest_with_pressure_does_not_claim_future_outcome():
    from app.scanner.vptx_evidence_alignment_research import _confirmation_profile
    item={"rsi":{"divergence":"NOT_OBSERVED","rsi_30_or_70_extreme":"OBSERVED"},
          "futures_pressure":{90:{"joint_current_pressure":"ALIGNED","joint_previous_pressure":"CONTINUATION_PRESSURE"}}}
    geometry={"structure_sequence":{"sequence_state":"RECLAIM_RETEST_HELD"}}
    p=_confirmation_profile("V_REVERSAL",geometry,item)
    assert p["structure_pressure_relation_by_horizon"]=={90:"HELD_RETEST_WITH_ALIGNED_PRESSURE"}
    assert not p["future_reversal_outcome_verified"] and not p["actionable"]
    item["futures_pressure"][90]["joint_current_pressure"]="CONTINUATION_PRESSURE"
    assert _confirmation_profile("V_REVERSAL",geometry,item)["structure_pressure_relation_by_horizon"]=={90:"STRUCTURE_PRESSURE_CONFLICT"}
    geometry["structure_sequence"]["sequence_state"]="RECLAIM_LOST"
    assert _confirmation_profile("V_REVERSAL",geometry,item)["structure_pressure_relation_by_horizon"]=={90:"STRUCTURAL_SETBACK_OBSERVED"}


def test_structure_sequence_is_exposed_from_verified_1m_and_5m_geometry():
    from app.scanner.vptx_pattern_structure_research import describe_pattern_structure
    # Compression example needs at least eight bars; verify horizon is
    # expressed in minutes and no intrabar retest is manufactured.
    for timeframe,step in (("1m",MINUTE),("5m",5*MINUTE)):
        start=START-START%step
        prices=[100,108,100,108,100,108,100,108,100,101,101,101,101,101,105]
        rows=[{"start_timestamp_ns":start+i*step,"available_at_ns":start+(i+1)*step,
               "closed":True,"underlying":"NIFTY","session_date":"2026-12-18",
               "open":p,"high":p+1,"low":p-1,"close":p} for i,p in enumerate(prices)]
        h=15*(step//MINUTE)
        geometry=describe_pattern_structure(rows,timeframe=timeframe,horizons=(h,))
        result=describe_aligned_evidence(rows,timeframe=timeframe,indicators={},structure=geometry,
                                        regime={},retests={},swings={},transfer={})
        p=result["windows"][h]["bullish"]["COMPRESSION_REVERSAL"]["confirmation_profile"]
        seq=p["structure_sequence"]
        assert seq["sequence_state"]=="RECLAIM_NO_CONFIRMED_RETEST"
        assert seq["first_reclaim_bar_start_ns"]==rows[-1]["start_timestamp_ns"]
        assert seq["post_anchor_closed_bars"]==0
        assert seq["first_held_retest_bar_start_ns"] is None
        assert p["structure_pressure_relation_by_horizon"]=={}


def test_distinct_retest_episodes_and_causal_seal_timing():
    from app.scanner.vptx_pattern_structure_research import _structure_sequence
    from app.scanner.vptx_evidence_alignment_research import _timing_context
    values=[(101,98,100),(110,100,106),(105,99,101),(102,95,97),
            (98,90,94),(112,96,111),(114,109,113),(115,109,114),
            (117,112,116),(116,109,114)]
    bars=[(START+i*MINUTE,h,l,c) for i,(h,l,c) in enumerate(values)]
    seq=_structure_sequence(bars,4,1,[(1,"HIGH",110)],2)
    assert seq["retest_episode_count"]==2
    first,second=seq["retest_episodes"]
    assert first["first_touch_bar_start_ns"]==START+6*MINUTE
    assert first["last_touch_bar_start_ns"]==START+7*MINUTE
    assert second["first_touch_bar_start_ns"]==START+9*MINUTE
    rows=[{"start_timestamp_ns":t,"available_at_ns":t+MINUTE+SECOND} for t,*_ in bars]
    result=_timing_context(rows,4,{"structure_sequence":seq},MINUTE,rows[-1]["available_at_ns"],"V_REVERSAL")
    assert result["structure_milestones"]["retest_episode_2"]["elapsed_from_anchor_seal_ns"]==5*MINUTE
    assert result["structure_milestones"]["retest_episode_2"]["available_at_ns"]==START+10*MINUTE+SECOND
    assert not result["historical_first_detection_verified"] and not result["live_alert_latency_verified"]


def test_exact_pivot_second_retest_is_available_without_relabelling_first():
    from app.scanner.vptx_closed_bar_retest_research import analyze_closed_bar_retest
    prices=[105,103,95,101,103,97,97,104,97]
    rows=[dict(start_timestamp_ns=START+i*MINUTE,closed=True,underlying="NIFTY",
               session_date="2026-12-18",open=p,high=p+1,low=p-1,close=p) for i,p in enumerate(prices)]
    # On bars 5, 6 and 8 touch the exact low 94 but close above it.
    for i in (5,6,8):rows[i]["low"]=94
    r=analyze_closed_bar_retest(rows,timeframe="1m",pivot_radius=2)
    record=r["by_reference"]["low"][2]
    assert record["first_retest"]["retest_index"]==5
    assert record["latest_retest"]["retest_index"]==8
    assert record["latest_retest"]["retest_on_latest_closed_bar"]
    assert record["episode_count"]==2
    assert record["episodes"][0]["last_touch_index"]==6


def test_pre_anchor_trend_excludes_late_seal_and_post_anchor_moves():
    from app.scanner.vptx_evidence_alignment_research import _prior_trend_context
    rows=[]
    for i in range(35):
        p=100+i if i<30 else 130-5*(i-29)
        rows.append(dict(start_timestamp_ns=START+i*MINUTE,available_at_ns=START+(i+1)*MINUTE,
                         closed=True,underlying="NIFTY",session_date="2026-12-18",
                         open=p,high=p+1,low=p-1,close=p))
    a=_prior_trend_context(rows,30,"1m","bearish",{})
    assert a[30]["relation"]=="AGAINST_PRIOR_TREND"
    assert a==_prior_trend_context(rows[:31],30,"1m","bearish",{})
    rows[29]["available_at_ns"]+=SECOND
    assert _prior_trend_context(rows,30,"1m","bearish",{})[30]["relation"]=="UNKNOWN"


def test_compression_prior_price_break_followup_is_not_latest_indicator_event():
    from app.scanner.vptx_pattern_structure_research import describe_pattern_structure
    prices=[100,100,100,100,100,100,104,105,105,105,105,105,105,105,105]
    rows=[dict(start_timestamp_ns=START+i*MINUTE,available_at_ns=START+(i+1)*MINUTE,
               closed=True,underlying="NIFTY",session_date="2026-12-18",
               open=p,high=p+1,low=p-1,close=p) for i,p in enumerate(prices)]
    structure=describe_pattern_structure(rows,timeframe="1m",horizons=(15,))
    out=describe_aligned_evidence(rows,timeframe="1m",indicators={"bb_squeeze_then_expansion":True},
          structure=structure,regime={},retests={},swings={},transfer={})
    p=out["windows"][15]["bullish"]["COMPRESSION_REVERSAL"]["confirmation_profile"]
    earlier=p["prior_price_breakout_followup"]
    assert earlier["anchor_bar_start_ns"]==START+6*MINUTE
    assert earlier["post_anchor_closed_bars"]==8
    assert not p["prior_breakout_shares_current_indicator_confirmation"]
    assert p["timing_context"]["prior_price_breakout_milestones"]["first_reclaim_bar_start_ns"]["elapsed_from_anchor_seal_ns"]==0
    assert p["bb_squeeze_then_expansion"]=="OBSERVED"
