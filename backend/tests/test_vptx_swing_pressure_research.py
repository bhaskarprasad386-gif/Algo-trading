"""Causal swing-pressure research contracts."""
from app.scanner.vptx_swing_pressure_research import analyze_previous_swing, analyze_swing_pair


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


def test_streaming_input_is_supported_and_bounded():
    prices = [10, 11, 12, 13, 12, 11, 10, 9, 10, 11, 12, 13, 14,
              13, 12, 11, 10, 9, 10, 11, 12, 13, 14, 15, 14, 13, 12, 11]
    expected = analyze_previous_swing(_rows(prices))
    streamed = analyze_previous_swing(iter(_rows(prices)), max_observations=100)
    assert streamed == expected


def test_invalid_volume_and_bad_configuration_fail_closed():
    assert analyze_previous_swing([{"price": 10, "buy_volume": -1,
                                    "sell_volume": 3}] * 20)["status"] == "INSUFFICIENT_DATA"
    import pytest
    with pytest.raises(ValueError):
        analyze_previous_swing([], pivot_radius=1)
    with pytest.raises(ValueError):
        analyze_previous_swing([], min_coverage=1.2)


def test_paired_directions_share_one_frontier():
    prices = [10, 11, 12, 13, 12, 11, 10, 9, 10, 11, 12, 13, 14,
              13, 12, 11, 10, 9, 10, 11, 12, 13, 14, 15, 14, 13, 12, 11]
    ticks = _rows(prices)
    pair = analyze_swing_pair(iter(ticks))
    assert pair["observation_count"] == len(ticks)
    assert pair["high"] == analyze_previous_swing(ticks, kind="HIGH")
    assert pair["low"] == analyze_previous_swing(ticks, kind="LOW")
    assert pair["actionable"] is False


def test_paired_empty_tape_is_non_actionable():
    pair = analyze_swing_pair(iter(()))
    assert pair["status"] == "PARTIAL_OR_INSUFFICIENT"
    assert pair["high"]["status"] == "INSUFFICIENT_DATA"
    assert pair["low"]["status"] == "INSUFFICIENT_DATA"



def test_starting_pivot_edge_not_counted_and_invalid_flow_fails():
    from app.scanner.vptx_swing_pressure_research import _leg
    rows = _rows([10, 11, 12])
    rows[0].update(buy_volume=1000, volume_delta=1010)
    leg = _leg(rows, 0, 2, "HIGH")
    assert leg["buy_volume_proxy"] == 20
    rows[1]["volume_delta"] = 1
    assert _leg(rows, 0, 2, "HIGH")["classified_volume_inconsistent"]


def test_missing_total_never_becomes_full_classified_coverage():
    from app.scanner.vptx_swing_pressure_research import _leg
    rows = _rows([10, 11, 12])
    del rows[1]["volume_delta"]
    assert _leg(rows, 0, 2, "HIGH")["classified_coverage"] == 0


def test_offline_candidate_overlay_is_non_mutating_and_non_actionable():
    from app.scanner.vptx_swing_pressure_research import annotate_research_candidates
    candidates = [{"pattern": "V_REVERSAL", "direction": "BUY"}]
    result = annotate_research_candidates(candidates, [])
    assert candidates == [{"pattern": "V_REVERSAL", "direction": "BUY"}]
    assert result[0]["previous_swing_pressure_shadow"]["actionable"] is False
    assert {k: v for k, v in result[0].items() if k != "previous_swing_pressure_shadow"} == candidates[0]
