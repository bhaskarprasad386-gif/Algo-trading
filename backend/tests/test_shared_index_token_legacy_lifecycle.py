"""Regression: legacy health fixture must not require token identity API."""
from app.market_data.shared_index_market_data_runner import SharedIndexMarketDataRunner


def test_missing_lifecycle_identity_method_is_read_only_and_nonfatal():
    class LegacyLifecycle:
        def snapshot(self):
            return {"options_active": True}

    runner = object.__new__(SharedIndexMarketDataRunner)
    runner.lifecycle = LegacyLifecycle()
    result = runner.token_coverage_snapshot()
    assert result == {
        "status": "IDENTITY_SNAPSHOT_UNAVAILABLE",
        "snapshot_consistent": False,
        "groups": {},
        "broker_acknowledgement_verified": False,
    }
