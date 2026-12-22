"""Regression tests for bounded Early Impulse health Telegram notifications."""
from app.scanner.early_impulse_health import EarlyImpulseHealth


def row(connected=True, count=1):
    return {
        "order_routing_enabled": False,
        "scanner_active": True,
        "feed_connected": connected,
        "aligned_evaluations": count,
        "current_evaluation": {},
    }


def test_transient_disconnect_is_not_sent():
    now = [0.0]
    messages = []
    monitor = EarlyImpulseHealth(lambda msg: messages.append(msg) or True,
                                 clock=lambda: now[0], startup_grace=0)
    monitor.observe({"NIFTY": row(False), "BANKNIFTY": row(True, 1)}, market_open=True)
    now[0] = 30
    monitor.observe({"NIFTY": row(True), "BANKNIFTY": row(True, 2)}, market_open=True)
    now[0] = 200
    monitor.observe({"NIFTY": row(True, 2), "BANKNIFTY": row(True, 3)}, market_open=True)
    assert messages == []


def test_sustained_warning_and_recovery_are_rate_limited():
    now = [0.0]
    messages = []
    monitor = EarlyImpulseHealth(lambda msg: messages.append(msg) or True,
                                 clock=lambda: now[0], startup_grace=0)
    monitor.observe({"NIFTY": row(False), "BANKNIFTY": row(True, 1)}, market_open=True)
    now[0] = 91
    monitor.observe({"NIFTY": row(False), "BANKNIFTY": row(True, 1)}, market_open=True)
    assert len(messages) == 1 and "HEALTH WARNING" in messages[0]
    now[0] = 100
    monitor.observe({"NIFTY": row(True, 2), "BANKNIFTY": row(True, 3)}, market_open=True)
    now[0] = 150
    monitor.observe({"NIFTY": row(False, 3), "BANKNIFTY": row(True, 4)}, market_open=True)
    now[0] = 250
    monitor.observe({"NIFTY": row(False, 3), "BANKNIFTY": row(True, 4)}, market_open=True)
    assert len(messages) == 1
    now[0] = 260
    monitor.observe({"NIFTY": row(True, 4), "BANKNIFTY": row(True, 5)}, market_open=True)
    now[0] = 381
    monitor.observe({"NIFTY": row(True, 5), "BANKNIFTY": row(True, 6)}, market_open=True)
    assert len(messages) == 2 and "RECOVERED" in messages[-1]
    now[0] = 400
    monitor.observe({"NIFTY": row(False, 6), "BANKNIFTY": row(True, 7)}, market_open=True)
    now[0] = 500
    monitor.observe({"NIFTY": row(False, 6), "BANKNIFTY": row(True, 7)}, market_open=True)
    assert len(messages) == 2
    assert monitor.snapshot()["indices"]["NIFTY"]["status"] == "CORE_DATA_MISSING"


def test_failed_queue_offer_does_not_claim_notification():
    now = [0.0]
    monitor = EarlyImpulseHealth(lambda msg: False, clock=lambda: now[0],
                                 startup_grace=0)
    monitor.observe({"NIFTY": row(False), "BANKNIFTY": row(True, 1)}, market_open=True)
    now[0] = 91
    monitor.observe({"NIFTY": row(False), "BANKNIFTY": row(True, 1)}, market_open=True)
    assert monitor.snapshot()["indices"]["NIFTY"]["last_queued"] is None
