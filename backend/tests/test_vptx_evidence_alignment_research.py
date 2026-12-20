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
