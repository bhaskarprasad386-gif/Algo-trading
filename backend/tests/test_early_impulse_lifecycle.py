from app.scanner.early_impulse_lifecycle import ImpulseLifecycle
from app.scanner.early_impulse_alerts import alert_text
from app.scanner.early_impulse_engine import evaluate_market_features


def candidate(price, direction="BUY", eligible=True):
    sign = 1 if direction == "BUY" else -1
    return {"entry": price, "direction": direction, "eligible": eligible,
            "invalidation": price-10*sign, "target_1": price+10*sign}


def start():
    h = ImpulseLifecycle()
    h.bind("SPOT")
    h.observe_spot(100)
    assert not h.evaluate(candidate(100))
    # Repeated futures/options evaluations cannot manufacture a second spot.
    for _ in range(20):
        assert not h.evaluate(candidate(100))
    h.observe_spot(101)
    assert h.evaluate(candidate(101))
    h.admitted_signal(candidate(101))
    return h


def test_active_impulse_blocks_same_and_opposite_direction_and_atm_rebind():
    h = start()
    h.observe_spot(100)
    assert not h.evaluate(candidate(100, "SELL"))
    h.bind("SPOT")
    h.observe_spot(99)
    assert not h.evaluate(candidate(99, "SELL"))
    h.observe_spot(102)
    assert not h.evaluate(candidate(102))
    assert h.snapshot()["active"]["entry"] == 101
    assert h.snapshot()["boundary_uncertain"]
    assert h.snapshot()["admitted"] == 1


def test_target_requires_retracement_before_new_entry():
    h = start()
    h.observe_spot(111)
    assert h.snapshot()["last_terminal"]["kind"] == "TARGET_OBSERVED"
    assert not h.evaluate(candidate(111))
    h.observe_spot(113)
    assert not h.evaluate(candidate(113))
    h.observe_spot(110)
    assert not h.evaluate(candidate(110))
    h.observe_spot(111)
    assert h.evaluate(candidate(111))
    h.admitted_signal(candidate(111))
    assert h.snapshot()["admitted"] == 2


def test_invalidation_then_reversal_needs_structural_move_and_confirmation():
    h = start()
    h.observe_spot(91)
    assert h.snapshot()["last_terminal"]["kind"] == "INVALIDATION_OBSERVED"
    assert not h.evaluate(candidate(91, "SELL"))
    h.observe_spot(90)
    assert not h.evaluate(candidate(90, "SELL"))
    h.observe_spot(88)
    assert not h.evaluate(candidate(88, "SELL"))
    h.observe_spot(87)
    assert h.evaluate(candidate(87, "SELL"))
    h.admitted_signal(candidate(87, "SELL"))
    assert h.snapshot()["active"]["direction"] == "SELL"


def test_conflicting_evaluation_resets_confirmation_and_session_reset():
    h = ImpulseLifecycle()
    h.bind("SPOT")
    h.observe_spot(100)
    assert not h.evaluate(candidate(100))
    assert not h.evaluate(candidate(100, "SELL"))
    h.observe_spot(101)
    assert not h.evaluate(candidate(101))
    h.observe_spot(102)
    assert h.evaluate(candidate(102))
    h.reset_session()
    assert h.snapshot()["active"] is None
    assert not h.evaluate(candidate(102))


def test_telegram_signal_time_is_ist():
    s = {**candidate(100), "underlying": "NIFTY", "score": 80, "grade": "B",
         "timestamp": "2026-12-11T03:46:21.712606+00:00"}
    assert "11-Dec-2026 09:16:21.712 IST" in alert_text(s)


def test_option_leg_does_not_overwrite_futures_spread_gate():
    base = {"prices": [100, 101, 102, 101], "current_price": 101,
            "bid": 99, "ask": 103, "bid_qty": 100, "ask_qty": 10,
            "quote_reference_price": 101, "feed_ready": True}
    # Narrow option BBO must not make a wide futures BBO pass.
    opt = {"underlying": "NIFTY", "expiry": "2026-12-15", "expiry_type": "WEEKLY",
           "strike": 100, "option_type": "CE", "ltp": 10, "bid": 9.99,
           "ask": 10, "bid_qty": 10, "ask_qty": 10}
    without = evaluate_market_features(base, latest_available=True)
    with_leg = evaluate_market_features({**base, "option_quotes": [opt]}, latest_available=True)
    assert without["features"]["spread_pct"] == with_leg["features"]["spread_pct"]
    assert with_leg["features"]["spread_pct"] > .15
