from app.scanner.vptx_three_confirmations_research import (
    timeframe_flow, swing_comparison, control_transfer_audit,
)
import pytest


def tick(ms, price, buy=0, sell=0, volume=None):
    return {"timestamp_ms": ms, "price": price, "buy_volume": buy,
            "sell_volume": sell, "volume_delta": buy + sell if volume is None else volume}


def test_aligned_selling():
    rows = [tick(i * 1000, 100 - i, sell=10) for i in range(301)]
    result = timeframe_flow(rows)
    assert result["status"] == "ALIGNED"
    assert all(w["direction"] == "SELL" for w in result["windows"].values())


def test_conflicting_timeframes():
    rows = [tick(i * 1000, 100, buy=10) for i in range(250)]
    rows += [tick(i * 1000, 100, sell=20) for i in range(250, 301)]
    result = timeframe_flow(rows)
    assert result["status"] == "CONFLICT"


def test_missing_volume_not_confirmed():
    rows = [tick(i * 1000, 100, buy=1, volume=100) for i in range(301)]
    assert timeframe_flow(rows)["status"] == "INSUFFICIENT"


def test_reject_future_tick():
    with pytest.raises(ValueError):
        timeframe_flow([tick(1000, 100)], end_ms=999)


def test_previous_swing_optional_rsi():
    old = [tick(1000, 100, sell=50), tick(2000, 99, sell=50)]
    new = [tick(3000, 98, sell=20), tick(4000, 97, sell=20)]
    no_rsi = swing_comparison(old, new, direction="BUY")
    assert no_rsi["flow_weakening"] and no_rsi["rsi_status"] == "UNAVAILABLE"
    rsi = swing_comparison(old, new, direction="BUY", previous_rsi=24, current_rsi=32)
    assert rsi["rsi"]["bullish_divergence"]


def test_reject_overlapping_swings():
    with pytest.raises(ValueError):
        swing_comparison([tick(2000, 100)], [tick(1000, 99)], direction="BUY")


def test_prearm_not_entry():
    c = {"setup_ready": True, "control_shift": False, "pressure": {"control_transfer": False}}
    assert control_transfer_audit(c)["assessment"] == "PRE_ARM_ONLY"
    assert control_transfer_audit(c, lifecycle_status="TRIGGERED")["unconfirmed_trigger"]
    assert not control_transfer_audit(c, lifecycle_status="TRIGGERED")["entry_certified"]
