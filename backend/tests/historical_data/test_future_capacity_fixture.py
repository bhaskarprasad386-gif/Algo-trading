"""Offline synthetic-capacity regression checks."""
import pytest

from app.historical_data.future_capacity_fixture import exercise


@pytest.mark.parametrize("days", [30, 365])
def test_synthetic_future_capacity(days):
    report = exercise(days, cache_limit=7)
    assert report["source"] == "SYNTHETIC_FIXTURE"
    assert report["sessions"] == days
    assert report["sha256_verified"] == days * 2
    assert report["max_cached_sessions"] <= 7
    assert report["real_market_benchmark"] is False


@pytest.mark.parametrize("days,limit", [(29, 7), (366, 7), (30, 0)])
def test_invalid_fixture_arguments(days, limit):
    with pytest.raises(ValueError):
        exercise(days, cache_limit=limit)
