from app.scanner.vptx_pattern_structure_research import describe_pattern_structure


def bars(prices):
    start=1797565500000000000
    return [dict(start_timestamp_ns=start+i*60_000_000_000,closed=True,
                 underlying="NIFTY",session_date="2026-12-18",
                 open=p,high=p+1,low=p-1,close=p) for i,p in enumerate(prices)]


def test_v_reversal_is_directional_geometry_not_signal():
    r=describe_pattern_structure(bars([110,108,105,100,106]),timeframe="1m")
    v=r["windows"][5]["bullish"]["V_REVERSAL"]
    assert v["status"]=="OBSERVED" and v["impulse_points"]==12
    assert v["recovery_points"]==7 and v["post_extreme_close_change"]==6
    assert r["windows"][15]["status"]=="INSUFFICIENT_WINDOW_HISTORY"
    assert r["signal"] is None and not r["actionable"]


def test_compression_break_and_failed_break_use_prior_band():
    # Use the last five bars as a tight reference in a 15-minute context.
    rows=bars([100,108,100,108,100,108,100,108,100,101,101,101,101,101,105])
    result=describe_pattern_structure(rows,timeframe="1m")["windows"][15]["bullish"]["COMPRESSION_REVERSAL"]
    assert result["close_outside_range"] and result["pre_expansion_range_points"]==2
    rows[-1].update(high=106,close=101,open=101,low=100)
    result=describe_pattern_structure(rows,timeframe="1m")["windows"][15]["bullish"]["COMPRESSION_REVERSAL"]
    assert not result["close_outside_range"] and result["failed_breakout"]


def test_pivot_confirmed_age_and_no_future_swing():
    rows=bars([110,108,100,103,108,111,106,98,102,108,110,107,105,104,103])
    result=describe_pattern_structure(rows,timeframe="1m",pivot_radius=2)
    v=result["windows"][15]["bullish"]["SWING_EXHAUSTION"]
    assert v["status"]=="OBSERVED" and v["adverse_extension_points"]==2
    assert v["current_confirmed_age_minutes"]>=0
