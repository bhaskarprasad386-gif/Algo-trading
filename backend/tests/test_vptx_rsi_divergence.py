"""Causal RSI divergence regressions; shadow-only evidence."""
from app.scanner.vptx_rsi_divergence import detect_divergence, rsi_series


def bars(closes, step=60_000):
    return [{"start_ms": i * step, "open": p, "high": p + 0.1,
             "low": p - 0.1, "close": p} for i, p in enumerate(closes)]


def test_rsi_constant_and_directional():
    assert rsi_series(bars([100] * 20))[14] == 50
    assert rsi_series(bars(list(range(100, 120))))[14] == 100
    assert rsi_series(bars(list(range(120, 100, -1))))[14] == 0


def test_short_history_never_emits():
    assert detect_divergence(bars([100] * 17)) == {
        "status": "INSUFFICIENT_HISTORY", "signals": []}


def test_gap_does_not_fabricate_contiguous_pivots():
    rows = bars([100] * 35)
    rows[19]["start_ms"] += 1
    assert detect_divergence(rows)["status"] == "GAPPED_HISTORY"


def test_no_unconfirmed_last_candle_pivot():
    rows = bars([100] * 30)
    rows[-1]["low"] = 1
    rows[-1]["high"] = 200
    assert detect_divergence(rows)["signals"] == []


def test_five_minute_support():
    rows = bars([100] * 35, 300_000)
    result = detect_divergence(rows, timeframe="5m")
    assert result["status"] == "READY"
    assert result["signals"] == []
