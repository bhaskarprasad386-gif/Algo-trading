"""Health alerts do not alter signal eligibility, and do not spam per tick."""
from app.scanner.early_impulse_health import EarlyImpulseHealth


def row(n, **changes):
    return dict(scanner_active=True, feed_connected=True, aligned_evaluations=n,
                current_evaluation={"score": 50}, order_routing_enabled=False) | changes


def test_health_progress_stall_recovery_and_closed_market():
    messages = []
    now = [0.]
    h = EarlyImpulseHealth(lambda m: messages.append(m) or True,
                           clock=lambda: now[0], startup_grace=20,
                           stall_seconds=30, confirm_seconds=5)
    def observe(t, n, bank=None, open=True):
        now[0] = t
        h.observe({"NIFTY": row(n), "BANKNIFTY": row(n if bank is None else bank)}, market_open=open)
    observe(0, 0)
    observe(1, 1)
    observe(6, 2)
    assert len(messages) == 2
    assert all("I AM WORKING" in m for m in messages)
    observe(10, 3)
    observe(40, 3, 4)
    observe(45, 3, 5)
    assert len(messages) == 3
    assert messages[-1].splitlines()[0] == "EARLY IMPULSE PRO | NIFTY"
    assert "NO_CALCULATION_PROGRESS" in messages[-1]
    observe(46, 4, 6)
    observe(51, 5, 7)
    assert "RECOVERED" in messages[-1] and len(messages) == 4
    observe(52, 5, 7, open=False)
    observe(100, 5, 7, open=False)
    assert len(messages) == 4
    assert h.snapshot()["indices"]["NIFTY"]["status"] == "NO_LIVE_TICKS"


def test_missing_core_and_unavailable_are_debounced_and_age_is_ignored():
    messages = []
    now = [0.]
    h = EarlyImpulseHealth(lambda m: messages.append(m) or True,
                           clock=lambda: now[0], startup_grace=10, confirm_seconds=3)
    def observe(t, bank):
        now[0] = t
        h.observe({"NIFTY": row(int(t), stale_quote_count=3, quote_age_seconds=9999),
                   "BANKNIFTY": bank}, market_open=True)
    observe(0, row(0, feed_connected=False))
    observe(1, row(0, feed_connected=False))
    observe(5, row(0, feed_connected=False))
    assert len(messages) == 1 and "I AM WORKING" in messages[0]
    observe(10, row(0, feed_connected=False))
    assert len(messages) == 2 and "CORE_DATA_MISSING" in messages[-1]
    observe(11, None)
    observe(15, None)
    assert len(messages) == 3 and "STATUS_UNAVAILABLE" in messages[-1]


def test_queue_rejection_is_not_a_delivered_transition():
    now = [0.]
    attempts = []
    def offer(m):
        attempts.append(m)
        return len(attempts) > 2
    h = EarlyImpulseHealth(offer, clock=lambda: now[0], startup_grace=0, confirm_seconds=0)
    h.observe({}, market_open=True)
    assert h.snapshot()["indices"]["NIFTY"]["last_queued"] is None
    now[0] = 1
    h.observe({}, market_open=True)
    assert h.snapshot()["indices"]["NIFTY"]["last_queued"] == "STATUS_UNAVAILABLE"
    now[0] = 2
    h.observe({}, market_open=True)
    assert len(attempts) == 4


def test_input_observation_count_alone_never_claims_calculation_is_working():
    messages = []
    now = [0.]
    h = EarlyImpulseHealth(lambda m: messages.append(m) or True,
                           clock=lambda: now[0], startup_grace=0, confirm_seconds=0)
    for i in range(3):
        now[0] = float(i)
        h.observe({"NIFTY": row(0, evaluations=i, current_evaluation=None),
                   "BANKNIFTY": row(i)}, market_open=True)
    nifty = [m for m in messages if m.splitlines()[0] == "EARLY IMPULSE PRO | NIFTY"]
    banknifty = [m for m in messages if m.splitlines()[0] == "EARLY IMPULSE PRO | BANKNIFTY"]
    assert len(nifty) == len(banknifty) == 1
    assert "CALCULATION_RESULT_UNAVAILABLE" in nifty[0]
    assert "I AM WORKING" not in nifty[0]
    assert "I AM WORKING" in banknifty[0]
    assert "CALCULATION_RESULT_UNAVAILABLE" not in banknifty[0]
