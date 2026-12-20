"""Research overlay cannot alter production candidate decisions."""
from unittest.mock import patch

from app.scanner.vptx_early_entry import early_candidates


def _ticks(n=100):
    return [{"price": 25000.0 + (i % 11), "buy_volume": 10.0,
             "sell_volume": 12.0, "volume_delta": 22.0,
             "bid_qty": 10.0, "ask_qty": 10.0,
             "bid": 25000.0, "ask": 25000.5}
            for i in range(n)]


def test_default_does_not_invoke_research():
    with patch("app.scanner.vptx_swing_pressure_research.analyze_swing_pair",
               side_effect=AssertionError("shadow must not run")):
        result = early_candidates(_ticks())
    assert all("previous_swing_pressure_shadow" not in row for row in result)


def test_opt_in_overlay_cannot_change_decision_fields():
    ticks = _ticks()
    baseline = early_candidates(ticks)
    shadow = early_candidates(ticks, swing_pressure_shadow=True)
    assert len(baseline) == len(shadow)
    for before, after in zip(baseline, shadow):
        assert after.pop("previous_swing_pressure_shadow")["actionable"] is False
        assert after == before

def test_extended_shadow_sees_more_than_live_context():
    ticks = _ticks(1200)
    seen = []
    def record(rows, **kwargs):
        seen.append((len(rows), kwargs["max_observations"]))
        return {"status": "PARTIAL_OR_INSUFFICIENT", "high": {}, "low": {}}
    with patch("app.scanner.vptx_swing_pressure_research.analyze_swing_pair",
               side_effect=record):
        baseline = early_candidates(ticks)
        extended = early_candidates(ticks, swing_pressure_shadow=True,
                                    shadow_history_ticks=1200)
    assert seen == [(1200, 1200)]
    for before, after in zip(baseline, extended):
        after.pop("previous_swing_pressure_shadow")
        assert after == before


def test_invalid_extended_history_rejected_only_if_enabled():
    import pytest
    ticks = _ticks()
    assert early_candidates(ticks, shadow_history_ticks=5000) == early_candidates(ticks)
    with pytest.raises(ValueError):
        early_candidates(ticks, swing_pressure_shadow=True,
                         shadow_history_ticks=5000)
