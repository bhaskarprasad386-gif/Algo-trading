import pytest
from app.scanner.vptx_rsi_bb_research import analyze_rsi_bb_bars, _rsi


def bars(timeframe, count=90):
    step = (60 if timeframe == "1m" else 300) * 1_000_000_000
    base = 1797555600000000000
    base -= base % step
    return [
        {"start_timestamp_ns": base + i*step, "session_date": "2026-12-18",
         "underlying": "NIFTY", "closed": True, "open": 25000 + i % 9,
         "high": 25002 + i % 9, "low": 24998 + i % 9,
         "close": 25000 + i % 9}
        for i in range(count)]


@pytest.mark.parametrize("timeframe", ["1m", "5m"])
def test_two_timeframes_are_read_only(timeframe):
    result = analyze_rsi_bb_bars(bars(timeframe), timeframe=timeframe)
    assert result["status"] == "OBSERVED"
    assert result["actionable"] is False
    assert result["signal"] is None
    assert result["backtest_executed"] is False
    assert 0 <= result["rsi_current"] <= 100


def test_wilder_rsi_uptrend_and_downtrend():
    assert _rsi(list(range(20)))[-1] == 100.0
    assert _rsi(list(range(20, 0, -1)))[-1] == 0.0


def test_missing_bar_rejected_no_fill():
    rows = bars("1m")
    del rows[30]
    with pytest.raises(ValueError, match="missing or duplicate"):
        analyze_rsi_bb_bars(rows, timeframe="1m")


def test_incomplete_bar_rejected():
    rows = bars("5m")
    rows[-1]["closed"] = False
    with pytest.raises(ValueError, match="closed"):
        analyze_rsi_bb_bars(rows, timeframe="5m")


def test_cross_underlying_rejected():
    rows = bars("1m")
    rows[-1]["underlying"] = "BANKNIFTY"
    with pytest.raises(ValueError, match="mixed"):
        analyze_rsi_bb_bars(rows, timeframe="1m")


def test_insufficient_warmup_fails_closed():
    result = analyze_rsi_bb_bars(bars("1m", 12), timeframe="1m")
    assert result["status"] == "INSUFFICIENT_DATA"
    assert result["signal"] is None


def test_swing_hypothesis_fields_are_explicit_and_non_actionable():
    rows = bars("1m", 100)
    result = analyze_rsi_bb_bars(rows, timeframe="1m")
    assert result["signal"] is None
    for kind in ("high_swing", "low_swing"):
        swing = result[kind]
        if swing["status"] == "OBSERVED":
            assert swing["current_confirmed_at_index"] > swing["current_index"]
            assert swing["previous_confirmed_at_index"] > swing["previous_index"]
    high = result["high_swing"]
    if high["status"] == "OBSERVED":
        assert high["previous_above_60_current_below_60"] == (
            high["previous_rsi"] > 60 and high["current_rsi"] < 60)
        assert high["both_swing_rsi_above_60"] == (
            high["previous_rsi"] > 60 and high["current_rsi"] > 60)


def test_session_boundary_rejected_not_silently_joined():
    rows = bars("1m")
    rows[50]["session_date"] = "2026-12-19"
    with pytest.raises(ValueError, match="mixed"):
        analyze_rsi_bb_bars(rows, timeframe="1m")


@pytest.mark.parametrize("timeframe", ["1m", "5m"])
def test_non_divergence_observations_are_not_blocked(timeframe):
    result = analyze_rsi_bb_bars(bars(timeframe), timeframe=timeframe)
    research = result["non_divergence_research"]
    assert research["divergence_required"] is False
    assert isinstance(research["direct_rebound_observed"], bool)
    assert isinstance(research["direct_rejection_observed"], bool)
    assert result["actionable"] is False
    assert result["signal"] is None
    assert research["futures_flow_confirmation"] == "NOT_EVALUATED_NO_FUTURES_INPUT"



def test_rsi_available_before_bb_squeeze_warmup():
    result = analyze_rsi_bb_bars(bars("5m", 15), timeframe="5m")
    assert result["status"] == "OBSERVED"
    assert result["rsi_current"] is not None
    assert result["bb_squeeze_status"] == "WARMUP_INSUFFICIENT"
    assert result["bb_squeeze_then_expansion"] is None


def test_unknown_divergence_not_non_divergent():
    rows = bars("1m", 41)
    for i, row in enumerate(rows):
        price = 25000-i if i < 40 else 24963
        row.update(open=price, high=price+1, low=price-1, close=price)
    result = analyze_rsi_bb_bars(rows, timeframe="1m")["non_divergence_research"]
    assert result["direct_rebound_observed"]
    assert result["rebound_divergence_unknown"]
    assert result["low_divergence_state"] == "UNKNOWN_NO_MATCHING_CONFIRMED_PAIR"
    assert not result["non_divergent_rebound_observed"]
    assert result["rebound_from_rsi30_extreme"]


def test_bb_expansion_requires_previous_squeeze():
    rows = bars("1m", 45)
    for i, row in enumerate(rows):
        price = 25000 if i < 44 else 25050
        row.update(open=price, high=price+1, low=price-1, close=price)
    result = analyze_rsi_bb_bars(rows, timeframe="1m")
    assert result["bb_previous_bar_squeeze"] is True
    assert result["bb_squeeze_then_expansion"] is True
    assert result["bb_new_lookback_low"] is False
