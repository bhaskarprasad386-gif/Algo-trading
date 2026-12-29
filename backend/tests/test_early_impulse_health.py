"""Health alerts do not alter signal eligibility, and do not spam per tick."""
from app.scanner.early_impulse_health import EarlyImpulseHealth


def row(n, **changes):
    return dict(scanner_active=True, feed_connected=True, aligned_evaluations=n,
                current_evaluation={"score": 50}, order_routing_enabled=False) | changes


def test_health_progress_stall_recovery_and_closed_market():
    messages = []
    now = [0.]
    h = EarlyImpulseHealth(lambda m: messages.append(m) or True,
                           clock=lambda: now[0], startup_grace=0,
                           stall_seconds=30, confirm_seconds=5,
                           recovery_confirm_seconds=10)
    def observe(t, n, bank=None, open=True):
        now[0] = t
        h.observe({"NIFTY": row(n), "BANKNIFTY": row(n if bank is None else bank)},
                  market_open=open)
    observe(0, 0)
    observe(1, 1)
    observe(6, 2)
    assert messages == []  # no startup Telegram noise
    observe(40, 2, 3)
    observe(46, 2, 4)
    assert len(messages) == 1
    assert "NIFTY" in messages[0] and "NO_CALCULATION_PROGRESS" in messages[0]
    observe(47, 3, 5)
    observe(58, 4, 6)
    assert len(messages) == 2 and "RECOVERED" in messages[-1]
    observe(59, 4, 6, open=False)
    assert h.snapshot()["indices"]["NIFTY"]["status"] == "NO_LIVE_TICKS"


def test_missing_core_and_unavailable_are_debounced_and_age_is_ignored():
    messages = []
    now = [0.]
    h = EarlyImpulseHealth(lambda m: messages.append(m) or True,
                           clock=lambda: now[0], startup_grace=0,
                           confirm_seconds=3)
    def observe(t, bank):
        now[0] = t
        h.observe({"NIFTY": row(int(t), stale_quote_count=3, quote_age_seconds=9999),
                   "BANKNIFTY": bank}, market_open=True)
    observe(0, row(0, feed_connected=False))
    observe(4, row(0, feed_connected=False))
    assert len(messages) == 1 and "CORE_DATA_MISSING" in messages[0]
    observe(5, None)
    observe(9, None)
    assert len(messages) == 1  # changed reason is throttled
    assert h.snapshot()["indices"]["BANKNIFTY"]["status"] == "STATUS_UNAVAILABLE"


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
    assert len(nifty) == 1 and banknifty == []
    assert "CALCULATION_RESULT_UNAVAILABLE" in nifty[0]
    assert h.snapshot()["indices"]["BANKNIFTY"]["status"] == "HEALTHY"


def test_missing_prior_structure_warns_when_confirmation_only_enabled():
    messages = []
    now = [0.]
    h = EarlyImpulseHealth(lambda m: messages.append(m) or True,
                           clock=lambda: now[0], startup_grace=0, confirm_seconds=0)
    for i in range(3):
        now[0] = float(i)
        h.observe({
            "NIFTY": {**row(i), "confirmation_only_enabled": True, "prior_structure_available": False},
            "BANKNIFTY": {**row(i), "confirmation_only_enabled": True, "prior_structure_available": True},
        }, market_open=True)
    assert h.snapshot()["indices"]["NIFTY"]["status"] == "PRIOR_STRUCTURE_UNAVAILABLE"
    assert h.snapshot()["indices"]["BANKNIFTY"]["status"] == "HEALTHY"
    assert any("PRIOR_STRUCTURE_UNAVAILABLE" in m for m in messages if "NIFTY" in m)
