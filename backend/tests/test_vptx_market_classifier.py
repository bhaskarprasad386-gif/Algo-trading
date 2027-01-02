"""VPT-X context classifier regression tests; no live path side effects."""
from app.scanner.vptx_market_classifier import classify_context


def _bar(i, close, step):
    return {"start_ms": i * step, "open": close, "high": close + 2,
            "low": close - 2, "close": close}


def _snapshot(one_prices, five_prices):
    return {"one_minute": [_bar(i, p, 60_000) for i, p in enumerate(one_prices)],
            "five_minute": [_bar(i, p, 300_000) for i, p in enumerate(five_prices)]}


def test_short_history_is_unknown_not_reversal():
    result = classify_context(_snapshot([100] * 10, [100] * 2))
    assert result["state"] == "UNKNOWN"
    assert not result["reversal_armed"]


def test_gap_is_unknown_not_reversal():
    data = _snapshot([100] * 35, [100] * 7)
    data["one_minute"][15]["start_ms"] += 60_000
    assert classify_context(data)["reason"] == "GAPPED_HISTORY"


def test_uptrend_pullback_does_not_trigger_reversal():
    one = [110] * 31 + [109.8, 109.6, 109.4, 109.2]
    data = _snapshot(one, [90, 94, 98, 102, 106, 110])
    result = classify_context(data)
    assert result["trend"] == "UPTREND"
    assert result["state"] == "PULLBACK"
    assert not result["reversal_armed"]


def test_downtrend_pullback_does_not_trigger_reversal():
    one = [90] * 31 + [90.2, 90.4, 90.6, 90.8]
    data = _snapshot(one, [110, 106, 102, 98, 94, 90])
    result = classify_context(data)
    assert result["trend"] == "DOWNTREND"
    assert result["state"] == "PULLBACK"
    assert not result["reversal_armed"]


def test_structural_breach_only_arms_not_triggers_entry():
    one = [110] * 34 + [100]
    data = _snapshot(one, [90, 94, 98, 102, 106, 110])
    result = classify_context(data)
    assert result["state"] == "REVERSAL_ARMED"
    assert result["reversal_armed"]
    assert "entry" not in result
