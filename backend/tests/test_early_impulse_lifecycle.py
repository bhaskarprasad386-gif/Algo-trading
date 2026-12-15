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


def opposing(price, direction="SELL", score=78, valid=True):
    return {**candidate(price, direction), "score": score,
            "gates": {"data_valid": valid, "spread_ok": True},
            "features": {"engine_directions": {
                "absorption": direction, "synthetic_spot": direction,
                "failed_auction": direction, "market_impact": direction,
                "cross_instrument": direction}}}


def test_exhaustion_requires_three_distinct_prices_and_price_deterioration():
    h = start()
    h.observe_spot(108)
    assert not h.evaluate(opposing(108))
    assert h.snapshot()["exhaustion_confirmation_count"] == 0
    h.observe_spot(102)
    assert not h.evaluate(opposing(102))
    for _ in range(100):
        assert not h.evaluate(opposing(102))
    assert h.snapshot()["exhaustion_confirmation_count"] == 1
    h.observe_spot(101)
    assert not h.evaluate(opposing(101))
    h.observe_spot(100)
    assert not h.evaluate(opposing(100))
    s = h.snapshot()
    assert s["active"] is None
    assert s["exhaustion_observations"] == 1
    assert s["last_terminal"]["kind"] == "EXHAUSTION_OBSERVED"
    assert s["last_terminal"]["observed_mfe_r"] == .7
    assert s["last_terminal"]["observed_mae_r"] == .1
    assert s["last_terminal"]["observed_exit_r"] == -.1
    assert not h.evaluate(opposing(100))
    assert s["admitted"] == 1
    assert s["target_observations"] == s["invalidation_observations"] == 0


def test_weak_invalid_and_rebind_evidence_cannot_force_exhaustion():
    h = start()
    h.observe_spot(95)
    h.evaluate(opposing(95))
    assert h.snapshot()["exhaustion_confirmation_count"] == 1
    h.observe_spot(94)
    h.evaluate(opposing(94, valid=False))
    assert h.snapshot()["exhaustion_confirmation_count"] == 0
    h.observe_spot(93)
    h.evaluate(opposing(93, score=64))
    assert h.snapshot()["exhaustion_confirmation_count"] == 0
    h.observe_spot(94)
    h.evaluate(opposing(94))
    h.bind("SPOT")
    h.observe_spot(93)
    h.evaluate(opposing(93))
    assert h.snapshot()["exhaustion_confirmation_count"] == 1
    assert h.snapshot()["boundary_uncertain"]
    h.observe_spot(91)
    assert h.snapshot()["last_terminal"]["kind"] == "INVALIDATION_OBSERVED"
    assert h.snapshot()["uncertain_terminal_observations"] == 1


def test_sell_exhaustion_is_symmetric_and_target_takes_precedence():
    h = ImpulseLifecycle()
    h.bind("SPOT")
    h.observe_spot(102)
    assert not h.evaluate(candidate(102, "SELL"))
    h.observe_spot(101)
    assert h.evaluate(candidate(101, "SELL"))
    h.admitted_signal(candidate(101, "SELL"))
    h.observe_spot(94)
    h.evaluate(opposing(94, "BUY"))
    for p in (100, 101, 102):
        h.observe_spot(p)
        assert not h.evaluate(opposing(p, "BUY"))
    assert h.snapshot()["exhaustion_observations"] == 1
    assert h.snapshot()["last_terminal"]["observed_mfe_r"] == .7
    assert h.snapshot()["last_terminal"]["observed_exit_r"] == -.1


def test_outcome_history_is_immutable_on_rearm_and_snapshot():
    h = start()
    h.observe_spot(111)
    h.observe_spot(114)
    h.observe_spot(110)
    s = h.snapshot()
    assert s["last_terminal"]["rearmed"]
    assert not s["recent_outcomes"][0]["rearmed"]
    s["recent_outcomes"][0]["kind"] = "MODIFIED"
    assert h.snapshot()["recent_outcomes"][0]["kind"] == "TARGET_OBSERVED"
