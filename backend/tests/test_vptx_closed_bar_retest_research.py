import pytest
from app.scanner.vptx_closed_bar_retest_research import analyze_closed_bar_retest


def bars(count=75):
    start = 1797555600000000000
    start -= start % 60_000_000_000
    return [{"start_timestamp_ns": start + i*60_000_000_000,
             "closed": True, "underlying": "NIFTY", "session_date": "2026-12-18",
             "open": 100.0, "high": 101.0 + (i%7), "low": 99.0 - (i%7),
             "close": 100.0} for i in range(count)]


def test_retest_never_emits_signal():
    result = analyze_closed_bar_retest(bars(), timeframe="1m")
    assert result["status"] == "OBSERVED"
    assert result["signal"] is None
    assert result["actionable"] is False
    assert result["divergence_required"] is False
    assert result["backtest_executed"] is False


def test_unclosed_candle_rejected():
    data = bars()
    data[-1]["closed"] = False
    with pytest.raises(ValueError, match="closed"):
        analyze_closed_bar_retest(data, timeframe="1m")


def test_invalid_retest_parameters():
    with pytest.raises(ValueError):
        analyze_closed_bar_retest(bars(), timeframe="1m", tolerance_bps=float("nan"))
    with pytest.raises(ValueError):
        analyze_closed_bar_retest(bars(), timeframe="1m", pivot_radius=True)
