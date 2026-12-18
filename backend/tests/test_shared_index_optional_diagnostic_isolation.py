from app.market_data.shared_index_market_data_runner import SharedIndexMarketDataRunner
from test_shared_index_health_snapshot import _ready_runner_fixture


def test_optional_token_diagnostic_failure_does_not_break_core_health():
    runner = _ready_runner_fixture()

    def diagnostic_fails():
        raise RuntimeError("synthetic diagnostic failure")

    runner.token_coverage_snapshot = diagnostic_fails
    result = runner.health_snapshot()
    assert result["token_coverage"]["status"] == "DIAGNOSTIC_UNAVAILABLE"
    assert result["token_coverage"]["groups"] == {}
    assert result["token_coverage"]["broker_acknowledgement_verified"] is False
    assert result["readiness_reason"] == "READY"
    assert result["core_market_data_ready"] is True
