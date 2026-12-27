import pytest
from app.scanner.vptx_causal_multitimeframe_research import (
    SECOND, MINUTE, ordered_as_of, build_sealed_candles, analyze_causal_context, _leg_context)

START = 1797565500000000000
END = START+60*MINUTE


def spot(t, price, receipt=None, sequence=0):
    return dict(source_timestamp_ns=t, available_at_ns=t if receipt is None else receipt,
                sequence=sequence, price=price, instrument_id="NSE:NSE:99926000",
                underlying="NIFTY", session_date="2026-12-18", flow_provenance="SPOT_PRICE_ONLY")


def future(t, price, receipt=None, volume=100):
    return dict(spot(t,price,receipt), instrument_id="NFO:NFO:58875",
                contract_id="NFO:NFO:58875", flow_provenance="CUMULATIVE_VOLUME_AND_VISIBLE_BOOK_ONLY",
                futures_oi=1000, cumulative_volume=volume, bid=price-1, ask=price+1, bid_qty=20, ask_qty=10)


def ticks(n=60):
    return [spot(START+i*MINUTE+j*SECOND,25000+(i%10)*2+j/100) for i in range(n) for j in (0,15,30,45)]


def build(rows, as_of=END, grace=0):
    return build_sealed_candles(rows,session_start_ns=START,session_end_ns=END,
                                as_of_ns=as_of,seal_grace_ns=grace)


def test_same_event_distinct_receipts_preserve_high_low_and_determinism():
    rows=ticks(5)
    t=START+30*SECOND
    rows += [spot(t,26000,t+1,1),spot(t,24000,t+2,2)]
    result=build(list(reversed(rows)),START+5*MINUTE)
    m=result["one_minute"][0]
    assert (m["high"],m["low"]) == (26000,24000)
    assert result["equal_event_timestamp_repeats"] == 2
    assert result["five_minute"][0]["high"] == 26000
    assert result == build(rows,START+5*MINUTE)


def test_exact_duplicate_dedup_and_conflicting_ties_fail_closed():
    a=spot(START,100)
    assert ordered_as_of([a,a],as_of_ns=END)["exact_retransmissions"] == 1
    with pytest.raises(ValueError,match="ambiguous"):
        ordered_as_of([a,dict(a,price=101)],as_of_ns=END)


def test_sealed_bar_immutable_after_late_receipt_and_no_future_candle():
    rows=ticks(6)
    t=START+45*SECOND
    rows.append(spot(t,99999,START+MINUTE+1,5))
    early=build(rows,START+MINUTE)
    late=build(rows,START+5*MINUTE)
    assert early["one_minute"] == late["one_minute"][:1]
    assert late["excluded_after_minute_seal"] == 1
    assert len(early["five_minute"]) == 0
    assert len(late["five_minute"]) == 1


def test_explicit_grace_delays_seal():
    rows=ticks(1)+[spot(START+50*SECOND,99999,START+MINUTE+1,5)]
    assert not build(rows,START+MINUTE,grace=SECOND)["one_minute"]
    assert build(rows,START+MINUTE+SECOND,grace=SECOND)["one_minute"][0]["high"]==99999


def test_missing_minute_or_large_gap_never_filled():
    rows=ticks(10)
    rows=[r for r in rows if not START+2*MINUTE<=r["source_timestamp_ns"]<START+3*MINUTE]
    a=build(rows,START+10*MINUTE)
    assert len(a["one_minute"])==9
    assert len(a["five_minute"])==1
    assert a["five_minute"][0]["start_timestamp_ns"]==START+5*MINUTE
    assert len(a["missing_minutes"])==1


def test_causal_basis_requires_receipt_and_no_future_event():
    s=[spot(START,100),spot(START+10*SECOND,200,START+30*SECOND),
       spot(START+21*SECOND,300)]
    f=[future(START+20*SECOND,110),future(START+40*SECOND,120,volume=110)]
    a=_leg_context(s,f,START,START+MINUTE,30*SECOND,60*SECOND)
    assert a["basis_first"]["basis_points"]==10
    assert a["basis_last"]["basis_points"]==-180
    assert a["cumulative_volume_delta"]==10
    assert a["aggressor_side_verified"] is False


def test_sparse_futures_and_volume_reset_not_confirmation():
    f=[future(START+1*SECOND,110),future(START+2*SECOND,111)]
    assert _leg_context([],f,START,START+MINUTE,30*SECOND,5*SECOND)["status"]=="INSUFFICIENT_COVERAGE"
    f=[future(START+15*SECOND,110,volume=500),future(START+45*SECOND,111,volume=100)]
    a=_leg_context([],f,START,START+MINUTE,30*SECOND,5*SECOND)
    assert a["volume_reset_or_reordering"] and a["cumulative_volume_delta"] is None
    assert a["basis_change"] is None


def test_integrated_context_independent_rsi_history_and_time_window():
    a=analyze_causal_context(ticks(),[],session_start_ns=START,session_end_ns=END,
                             as_of_ns=END,swing_window_minutes=30)
    assert a["contiguous_1m_bars"] == 60 and a["contiguous_5m_bars"] == 12
    assert a["actual_swing_bars"] == 30
    assert a["indicators"]["one_minute"]["status"]=="OBSERVED"
    assert a["indicators"]["five_minute"]["status"]=="INSUFFICIENT_DATA"
    assert a["signal"] is None and not a["actionable"] and not a["backtest_executed"]


def test_missing_latest_bar_not_stale_indicator():
    a=analyze_causal_context(ticks(59),[],session_start_ns=START,session_end_ns=END,as_of_ns=END)
    assert a["contiguous_1m_bars"] == 0
    assert a["indicators"]["one_minute"]["status"]=="INSUFFICIENT_DATA"


def test_previous_current_comparison_keeps_total_volume_proxy_separate():
    from app.scanner.vptx_causal_multitimeframe_research import _compare_legs
    prior = dict(status="OBSERVED",price_change=12,cumulative_volume_delta=100,
                 oi_change=10,visible_imbalance_sample_mean=.2,basis_change=2)
    current = dict(prior,price_change=6,cumulative_volume_delta=150)
    comparison = _compare_legs(prior,current,"HIGH")
    assert comparison["directional_price_progress_change"] == -6
    assert comparison["cumulative_volume_delta_change"] == 50
    assert comparison["signed_progress_per_total_volume_change"] < 0
    assert _compare_legs(prior,dict(current,status="INSUFFICIENT_COVERAGE"),"HIGH") is None
    assert _compare_legs(prior,dict(current,cumulative_volume_delta=None),"HIGH")["signed_progress_per_total_volume_change"] is None


def test_cross_contract_and_session_rejected():
    f = [future(START+SECOND,25000)]
    f.append(dict(f[0],source_timestamp_ns=START+2*SECOND,available_at_ns=START+2*SECOND,
                  contract_id="OTHER"))
    with pytest.raises(ValueError,match="invalid futures contract"):
        analyze_causal_context(ticks(),f,session_start_ns=START,session_end_ns=END,as_of_ns=END)


def _previous_session(n=80):
    a=START-3*24*60*MINUTE
    return {"spot_rows":[dict(spot(a+i*MINUTE+j*SECOND,25000+i%7+j/100),
                              session_date="2026-12-15")
                         for i in range(n) for j in (0,15,30,45)],
            "session_start_ns":a,"session_end_ns":a+n*MINUTE,"session_date":"2026-12-15"}


def test_prior_session_seed_is_available_on_first_closed_minute_and_five_minutes():
    p=_previous_session()
    a=analyze_causal_context(ticks(5),[],session_start_ns=START,session_end_ns=END,
                             as_of_ns=START+5*MINUTE,prior_session=p)
    assert a["rsi_seed_status"]=="BOTH_TIMEFRAMES_SEEDED"
    for name in ("one_minute","five_minute"):
        r=a["indicators"][name]
        assert r["status"]=="OBSERVED" and r["rsi_seed_bars"]>14
        assert r["bb_squeeze_status"]=="WARMUP_INSUFFICIENT"
        assert r["high_swing"]["status"]=="INSUFFICIENT_PIVOTS"
    assert a["actual_swing_bars"]==5
    assert a["retests"]["1m"]["status"]=="INSUFFICIENT_DATA"


def test_prior_seed_refuses_missing_current_open_or_incomplete_prior():
    p=_previous_session()
    rows=ticks(6)[4:]
    a=analyze_causal_context(rows,[],session_start_ns=START,session_end_ns=END,
                             as_of_ns=START+6*MINUTE,prior_session=p)
    assert a["rsi_seed_status"]=="CURRENT_SESSION_GAP_OR_NO_CLOSED_BAR"
    p["spot_rows"]=p["spot_rows"][4:]
    a=analyze_causal_context(ticks(5),[],session_start_ns=START,session_end_ns=END,
                             as_of_ns=START+5*MINUTE,prior_session=p)
    assert a["rsi_seed_status"]=="PRECEDING_SESSION_INCOMPLETE"
    assert a["indicators"]["one_minute"]["status"]=="INSUFFICIENT_DATA"


def test_prior_seed_cannot_use_wrong_instrument_or_future_session():
    p=_previous_session()
    p["spot_rows"]=[dict(r,underlying="BANKNIFTY") for r in p["spot_rows"]]
    with pytest.raises(ValueError,match="identity"):
        analyze_causal_context(ticks(5),[],session_start_ns=START,session_end_ns=END,
                               as_of_ns=START+5*MINUTE,prior_session=p)
    p["session_end_ns"]=END
    with pytest.raises(ValueError,match="preceding session"):
        analyze_causal_context(ticks(5),[],session_start_ns=START,session_end_ns=END,
                               as_of_ns=START+5*MINUTE,prior_session=p)


def test_seeded_rsi_matches_reference_close_chain_including_overnight_gap():
    from app.scanner.vptx_rsi_bb_research import _rsi
    p=_previous_session()
    a=analyze_causal_context(ticks(5),[],session_start_ns=START,session_end_ns=END,
                             as_of_ns=START+5*MINUTE,prior_session=p)
    prior=build_sealed_candles(p["spot_rows"],session_start_ns=p["session_start_ns"],
                               session_end_ns=p["session_end_ns"],as_of_ns=START)
    for key in ("one_minute","five_minute"):
        expected=_rsi([b["close"] for b in prior[key]+a["candles"][key]])[-1]
        assert a["indicators"][key]["rsi_current"]==round(expected,4)
    assert a["indicators"]["one_minute"]["rsi_seed_policy"].endswith("INCLUDES_OVERNIGHT_GAP")


def test_integrated_market_context_is_independent_of_signal_and_futures_absence():
    a=analyze_causal_context(ticks(),[],session_start_ns=START,session_end_ns=END,as_of_ns=END)
    assert a["market_regime"]["1m"]["windows"][60]["status"]=="OBSERVED"
    assert a["futures_pressure_transfer"]["windows"][15]["status"]=="PARTIAL_OR_INSUFFICIENT"
    assert a["signal"] is None and not a["actionable"]


def test_evidence_uses_each_sealed_timeframe_frontier_not_later_ticks():
    t=START+59*MINUTE+30*SECOND
    f=[future(START+i*SECOND,25000+i%7,volume=100+i) for i in range(0,3600,3)]
    a=analyze_causal_context(ticks(),f,session_start_ns=START,session_end_ns=END,as_of_ns=t)
    assert a["aligned_evidence"]["1m"]["frontier_ns"]==START+59*MINUTE
    assert a["aligned_evidence"]["5m"]["frontier_ns"]==START+55*MINUTE
    b=analyze_causal_context(ticks(),f,session_start_ns=START,session_end_ns=END,as_of_ns=START+55*MINUTE)
    assert a["aligned_evidence"]["5m"]==b["aligned_evidence"]["5m"]
    assert a["signal"] is None and not a["actionable"] and not a["backtest_executed"]
