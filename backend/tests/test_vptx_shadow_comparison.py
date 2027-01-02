"""Shadow-only adapter must not mutate candidate decisions or issue alerts."""
from copy import deepcopy
from app.scanner.vptx_shadow_comparison import shadow_compare


def test_shadow_is_non_mutating_and_does_not_authorize_alerts():
    snapshot = {"one_minute": [], "five_minute": []}
    candidates = [
        {"pattern": "V_REVERSAL", "direction": "BUY", "status": "TRIGGERED"},
        {"pattern": "COMPRESSION_REVERSAL", "direction": "SELL", "status": "ARMED"},
        {"pattern": "SWING_EXHAUSTION", "direction": "BUY", "status": "WATCH"},
    ]
    before = deepcopy(candidates)
    result = shadow_compare(snapshot, candidates)
    assert candidates == before
    assert result["production_decision_changed"] is False
    assert len(result["comparisons"]) == 3
    assert all(x["shadow_only"] and x["assessment"] == "INSUFFICIENT_CONTEXT"
               for x in result["comparisons"])


def test_unknown_patterns_are_ignored_without_side_effects():
    result = shadow_compare({"one_minute": [], "five_minute": []},
                            [{"pattern": "OTHER", "direction": "BUY"}])
    assert result["comparisons"] == []
