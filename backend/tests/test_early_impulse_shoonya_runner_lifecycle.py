import pytest

from app.scanner.early_impulse_shoonya_runner import EarlyImpulseLiveRunner


def _roles():
    return {
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    }


def test_runner_session_readiness_requires_authenticated_connected_session():
    runner = EarlyImpulseLiveRunner()
    runner.configure_roles(_roles())
    runner.on_session("LIVE", 7, True, True)
    runner.enable()

    assert runner._authenticated is True
    assert runner.snapshot()["enabled"] is True

    runner.on_session("STOPPED", 8, False, False)
    assert runner._authenticated is False
    assert runner.snapshot()["history_sizes"] == {}


def test_runner_rejects_duplicate_market_data_roles():
    runner = EarlyImpulseLiveRunner()
    with pytest.raises(ValueError, match="each role"):
        runner.configure_roles({
            "NSE:NSE:26000": "spot",
            "NFO:NFO:12345": "spot",
            "NSE:NSE:26009": "cross",
        })


def test_runner_rejects_role_map_without_all_required_roles():
    runner = EarlyImpulseLiveRunner()
    with pytest.raises(ValueError, match="must include"):
        runner.configure_roles({
            "NSE:NSE:26000": "spot",
            "NFO:NFO:12345": "future",
        })
