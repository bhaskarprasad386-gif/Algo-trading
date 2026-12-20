"""Causal swing-pressure research contracts."""
from app.scanner.vptx_swing_pressure_research import analyze_previous_swing


def _rows(prices, buy=10, sell=10):
    return [{"price": p, "buy_volume": buy, "sell_volume": sell,
             "volume_delta": buy+sell} for p in prices]


def test_no_pivots_on_monotonic_tape():
    result = analyze_previous_swing(_rows(list(range(1, 30))))
    assert result["status"] == "INSUFFICIENT_DATA"
    assert not result["actionable"]


def test_rejects_unclassified_flow():
    prices = [10, 11, 12, 13, 12, 11, 10, 9, 10, 11, 12, 13, 14,
              13, 12, 11, 10, 9, 10, 11, 12, 13, 14, 15, 14, 13, 12, 11]
    rows = _rows(prices)
    for row in rows:
        row["volume_delta"] = 100
    result = analyze_previous_swing(rows)
    assert result["status"] == "INSUFFICIENT_DATA"


def test_future_tail_does_not_rewrite_prior_frontier():
    prices = [10, 11, 12, 13, 12, 11, 10, 9, 10, 11, 12, 13, 14,
              13, 12, 11, 10, 9, 10, 11, 12, 13, 14, 15, 14, 13, 12, 11]
    original = analyze_previous_swing(_rows(prices))
    assert original["status"] == "OBSERVED"
    assert original["current"]["end_index"] < len(prices) - 3
    assert original["actionable"] is False
    assert analyze_previous_swing(_rows(prices[:16]))["status"] == "INSUFFICIENT_DATA"
