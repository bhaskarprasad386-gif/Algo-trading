import pytest
from app.scanner.vptx_rsi_timeframe_comparison import compare_timeframes


def make_bars(minutes, count, start=1797555600000000000):
    step = minutes * 60_000_000_000
    start -= start % (300_000_000_000)
    return [{"start_timestamp_ns": start+i*step, "closed": True,
             "session_date": "2026-12-18", "underlying": "NIFTY",
             "open": 25000+(i%9), "high": 25002+(i%9),
             "low": 24998+(i%9), "close": 25000+(i%9)}
            for i in range(count)]


def test_shared_frontier_read_only():
    one = make_bars(1, 450)
    five = make_bars(5, 90)
    result = compare_timeframes(one, five)
    assert result["status"] == "OBSERVED"
    assert result["actionable"] is False
    assert result["signal"] is None
    assert result["backtest_executed"] is False


def test_future_five_minute_candle_rejected():
    with pytest.raises(ValueError, match="closes after"):
        compare_timeframes(make_bars(1, 449), make_bars(5, 90))


def test_stale_five_minute_candle_rejected():
    with pytest.raises(ValueError, match="stale"):
        compare_timeframes(make_bars(1, 450), make_bars(5, 88))


def test_mixed_underlying_rejected():
    one, five = make_bars(1, 450), make_bars(5, 90)
    five[-1]["underlying"] = "BANKNIFTY"
    with pytest.raises(ValueError):
        compare_timeframes(one, five)
