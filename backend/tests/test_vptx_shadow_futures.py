"""VPT-X futures shadow evidence: causal, no side effects."""
from app.scanner.vptx_shadow_futures import futures_confirmation
from app.scanner.vptx_shadow_comparison import shadow_compare


def rows(prices, oi, volume):
    return [{"timestamp_ms": i * 1000, "price": p, "oi": o, "volume": v}
            for i, (p, o, v) in enumerate(zip(prices, oi, volume))]


def test_favorable_futures_participation_and_positioning_proxy():
    evidence = futures_confirmation(rows([100, 101, 102], [500, 510, 520], [100, 120, 140]), "BUY")
    assert evidence["verdict"] == "FAVORABLE_PARTICIPATION"
    assert evidence["positioning_proxy"] == "LONG_BUILDUP"
    assert evidence["shadow_only"]


def test_short_covering_and_opposing_direction():
    data = rows([100, 101, 102], [500, 490, 480], [100, 120, 140])
    assert futures_confirmation(data, "BUY")["positioning_proxy"] == "SHORT_COVERING"
    assert futures_confirmation(data, "SELL")["verdict"] == "OPPOSING_PARTICIPATION"


def test_missing_oi_is_unknown_not_confirmed():
    data = rows([100, 101, 102], [500, 490, 480], [100, 120, 140])
    data[0].pop("oi")
    assert futures_confirmation(data, "BUY")["verdict"] == "UNKNOWN"


def test_shadow_comparison_keeps_candidate_unchanged():
    candidate = {"pattern": "V_REVERSAL", "direction": "BUY", "status": "TRIGGERED"}
    data = rows([100, 101, 102], [500, 510, 520], [100, 120, 140])
    result = shadow_compare({"one_minute": [], "five_minute": []}, [candidate], data)
    assert candidate["status"] == "TRIGGERED"
    assert result["production_decision_changed"] is False
    assert result["comparisons"][0]["futures_evidence"]["verdict"] == "FAVORABLE_PARTICIPATION"


def test_older_futures_not_rejected_by_wall_clock_freshness():
    data = rows([100, 101, 102], [500, 510, 520], [100, 120, 140])
    evidence = futures_confirmation(data, "BUY", asof_ms=20_000)
    assert evidence["status"] == "READY"
    assert evidence["verdict"] == "FAVORABLE_PARTICIPATION"


def test_future_timestamp_rejected():
    data = rows([100, 101, 102], [500, 510, 520], [100, 120, 140])
    assert futures_confirmation(data, "BUY", asof_ms=1_000)["status"] == "INVALID_ASOF"


def test_old_history_outside_five_minute_window_is_excluded():
    data = rows([100, 101, 102], [500, 510, 520], [100, 120, 140])
    data[0]["timestamp_ms"] = 0
    data[1]["timestamp_ms"] = 300_001
    data[2]["timestamp_ms"] = 300_002
    assert futures_confirmation(data, "BUY")["status"] == "INSUFFICIENT_WINDOW"
