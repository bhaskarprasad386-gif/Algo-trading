import pytest
from app.scanner.vptx_market_context_research import describe_market_regime, describe_pressure_transfer,SECOND

START=1797565500000000000


def bars(prices):
    return [dict(start_timestamp_ns=START+i*60*SECOND,closed=True,session_date="2026-12-18",
                 underlying="NIFTY",open=p,close=p,high=p+2,low=p-2) for i,p in enumerate(prices)]


def quote(i,p,vol,bid=100,ask=100,receipt=None,source=None,sequence=None):
    t=START+i*SECOND
    return dict(source_timestamp_ns=t if source is None else source,
                available_at_ns=t if receipt is None else receipt,sequence=i if sequence is None else sequence,
                underlying="NIFTY",session_date="2026-12-18",contract_id="FUT",instrument_id="FUT",
                flow_provenance="CUMULATIVE_VOLUME_AND_VISIBLE_BOOK_ONLY",
                price=p,bid=p-1,ask=p+1,bid_qty=bid,ask_qty=ask,cumulative_volume=vol,futures_oi=1000)


def snapshot(rows,asof=30):
    return describe_pressure_transfer(rows,as_of_ns=START+asof*SECOND,
              session_start_ns=START,session_end_ns=START+300*SECOND,horizons=(15,))["windows"][15]


def complete():
    return [quote(i,100-i if i<15 else 85+(i-15)*.2,100+i*10 if i<15 else 250+(i-15)*20,
                  bid=20 if i<15 else 100,ask=100 if i<15 else 20) for i in range(0,30,3)]


def test_regime_trend_sideways_and_prior_range():
    a=describe_market_regime(bars(list(range(100,115))),timeframe="1m")["windows"][15]
    assert a["regime_geometry"]=="UPTREND_GEOMETRY" and a["close_path_efficiency"]==1
    b=describe_market_regime(bars([100,101]*7+[100]),timeframe="1m")["windows"][15]
    assert b["regime_geometry"]=="SIDEWAYS_GEOMETRY" and b["close_path_efficiency"]==0
    c=describe_market_regime(bars([100]*14+[110]),timeframe="1m")["windows"][15]
    assert c["prior_range_high"]==102 and c["close_above_prior_range"]
    assert c["close_position_in_prior_range"]>1


def test_failed_break_does_not_use_current_high_as_prior_range():
    b=bars([100]*15);b[-1]["high"]=110
    a=describe_market_regime(b,timeframe="1m")["windows"][15]
    assert a["failed_upside_break"] and not a["close_above_prior_range"]


def test_transfer_and_absorption_descriptive_only():
    a=snapshot(complete())
    assert a["status"]=="OBSERVED"
    c=a["comparison"]["bullish"]
    assert c["price_direction_flip"] and c["visible_book_direction_flip"]
    assert c["absorption_like_effort_response"]
    assert a["comparison"]["visible_imbalance_time_weighted_change"]>0
    b=describe_pressure_transfer(complete(),as_of_ns=START+30*SECOND,
              session_start_ns=START,session_end_ns=START+300*SECOND,horizons=(15,))
    assert not b["actionable"] and b["signal"] is None and not b["aggressor_side_verified"]


def test_volume_reset_or_zero_never_absorption_proof():
    q=complete();q[-1]["cumulative_volume"]=1
    a=snapshot(q)
    assert a["current"]["volume_reset_or_reordering"]
    assert a["comparison"]["bullish"]["absorption_like_effort_response"] is None
    q=complete()
    for r in q:r["cumulative_volume"]=100
    assert snapshot(q)["comparison"]["bullish"]["absorption_like_effort_response"] is None


def test_sparse_and_late_events_cannot_complete_window():
    q=complete()
    assert snapshot(q[:5])["comparison"] is None
    assert snapshot(q[:5]+[dict(r,available_at_ns=START+31*SECOND) for r in q[5:]])["comparison"] is None
    assert snapshot(q+[quote(30,1000,999)])==snapshot(q)


def test_duration_weighting_not_quote_count():
    q=complete()
    # Insert repeated short-lived observations at one end; long dwell dominates.
    a=snapshot(q)
    extra=[quote(16,85.2,270,bid=100,ask=20),quote(17,85.4,290,bid=100,ask=20)]
    b=snapshot(q+extra)
    assert a["current"]["visible_imbalance_time_weighted"]==pytest.approx(b["current"]["visible_imbalance_time_weighted"])


def test_out_of_order_and_mixed_contract_reject():
    q=complete();q[-1]["source_timestamp_ns"]=START+16*SECOND
    assert snapshot(q)["current"]["late_older_source_packets_excluded"]==1
    assert snapshot(q)["current"]["status"]=="OBSERVED"
    q=complete();q[-1]["contract_id"]="OTHER"
    with pytest.raises(ValueError,match="mixed futures identity"):snapshot(q)


def test_empty_visible_depth_is_not_a_pressure_flip():
    q=complete()
    for r in q[5:]:r.update(bid_qty=0,ask_qty=0)
    a=snapshot(q)
    assert a["current"]["visible_imbalance_time_weighted"] is None
    assert a["comparison"]["bullish"]["visible_book_direction_flip"] is None


def test_lagged_tape_not_treated_as_fresh_receipt_coverage():
    q=complete()
    for r in q[5:]:r["source_timestamp_ns"]-=9*SECOND
    # Previous/current windows independently reject excessive receipt lag.
    assert snapshot(q)["current"]["status"] in ("DELAYED_SOURCE_COVERAGE","INSUFFICIENT_COVERAGE_AFTER_STALE_EXCLUSION")


def test_visible_book_persistence_and_liquidity_change():
    a=snapshot(complete())
    assert a["previous"]["visible_ask_dominance_duration_share"]==1
    assert a["current"]["visible_bid_dominance_duration_share"]==1
    q=complete()
    for r in q[5:]:r.update(ask_qty=5,ask=r["price"]+3,bid=r["price"]-3)
    assert snapshot(q)["comparison"]["ask_depth_fall_with_spread_widening"]


def test_watermark_cannot_rewind_at_current_window_boundary():
    q=complete()
    stale=quote(15,9999,9999,source=START+SECOND,sequence=100)
    a=snapshot(q+[stale])
    assert a["current"]["late_older_source_packets_excluded"]==1
    assert a["current"]["price_change"]==snapshot(q)["current"]["price_change"]
    assert a["current"]["cumulative_volume_delta"]==snapshot(q)["current"]["cumulative_volume_delta"]
