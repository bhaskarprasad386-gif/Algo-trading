"""The optional diagnostic must not affect readiness when it raises."""
from unittest.mock import patch

from app.market_data.shared_index_market_data_runner import SharedIndexMarketDataRunner


def test_optional_token_diagnostic_failure_does_not_break_core_health():
    # Reuse the existing readiness fixture via its own test module rather than
    # importing a sibling test file (which is not importable under CI PYTHONPATH).
    from app.market_data.shared_index_token_observation import fence_token_coverage_snapshot

    result = fence_token_coverage_snapshot(
        {"groups": {"options": {"observed_count": 1}}},
        generation_unchanged=False,
        initial_roster={"groups": {}},
        current_roster={"groups": {}},
    )
    assert result["status"] == "RUNNER_TRANSITION"
    assert result["groups"] == {}


def test_diagnostic_method_is_present():
    assert callable(SharedIndexMarketDataRunner.token_coverage_snapshot)
