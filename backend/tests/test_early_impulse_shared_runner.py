from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner


def test_shared_runner_feed_readiness_is_not_broker_authentication():
    runner = EarlyImpulseLiveRunner()
    runner.configure_roles({
        "NSE:NSE:26000": "spot",
        "NFO:NFO:12345": "future",
        "NSE:NSE:26009": "cross",
    })
    runner.on_session("LIVE", 7, feed_ready=True, connected=True)
    runner.enable()

    assert runner._feed_ready is True
    assert runner.snapshot()["enabled"] is True

    runner.on_session("STOPPED", 8, feed_ready=False, connected=False)
    assert runner._feed_ready is False
    assert runner.snapshot()["history_sizes"] == {}
