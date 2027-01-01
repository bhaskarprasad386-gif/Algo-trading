"""Regression tests for bounded, causal VPT-X market memory."""
import pytest
from app.scanner.vptx_rolling_context import RollingContext, VPTXContextMemory, MINUTE_MS


def test_hour_memory_and_five_minute_bars():
    ctx = RollingContext()
    for minute in range(75):
        ctx.observe(minute * MINUTE_MS + 1, 100 + minute)
    view = ctx.snapshot()
    assert len(view["one_minute"]) <= 60
    assert len(view["five_minute"]) <= 12
    assert view["one_minute"][-1]["start_ms"] == 73 * MINUTE_MS
    assert view["provisional_1m"]["start_ms"] == 74 * MINUTE_MS
    assert view["provisional_5m"]["start_ms"] == 70 * MINUTE_MS
    assert view["status"] == "READY"


def test_no_synthetic_missing_minute_or_five_minute():
    ctx = RollingContext()
    for minute in (0, 1, 2, 4, 5, 6, 7, 8, 9, 10):
        ctx.observe(minute * MINUTE_MS, 100)
    view = ctx.snapshot()
    assert [b["start_ms"] for b in view["five_minute"]] == [5 * MINUTE_MS]
    assert len(view["one_minute"]) == 9


def test_out_of_order_and_invalid_prices_rejected():
    ctx = RollingContext()
    ctx.observe(2 * MINUTE_MS, 100)
    with pytest.raises(ValueError):
        ctx.observe(MINUTE_MS, 101)
    with pytest.raises(ValueError):
        ctx.observe(3 * MINUTE_MS, float("nan"))
    assert ctx.snapshot()["provisional_1m"]["close"] == 100


def test_symbols_are_isolated():
    ctx = VPTXContextMemory()
    ctx.observe("NIFTY", MINUTE_MS, 25000)
    assert ctx.snapshot("BANKNIFTY")["one_minute"] == []
    assert ctx.snapshot("BANKNIFTY")["provisional_1m"] is None
    with pytest.raises(KeyError):
        ctx.observe("SENSEX", MINUTE_MS, 100)


def test_three_hour_warmup_preserves_one_hour_decision_window():
    ctx = RollingContext()
    for minute in range(190):
        ctx.observe(minute * MINUTE_MS + 1, 100 + minute * 0.01)
    view = ctx.snapshot()
    assert len(view["one_minute"]) == 59
    assert len(view["five_minute"]) == 35
    assert view["five_minute"][0]["start_ms"] == 15 * MINUTE_MS
    assert view["five_minute"][-1]["start_ms"] == 180 * MINUTE_MS
    assert view["provisional_5m"]["start_ms"] == 185 * MINUTE_MS
