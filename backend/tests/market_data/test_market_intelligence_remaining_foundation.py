from datetime import date, timedelta
from dataclasses import replace

import pytest

from app.market_data.market_intelligence_observation import Observation, RollingMarketObservation, MIN_WINDOW_NS
from app.market_data.market_intelligence_previous_session import ContractIdentity, capture_near_close_reference
from app.market_data.market_intelligence_snapshot import MarketIntelligencePublisher
from app.market_data.market_intelligence_reference_store import SessionReference, SessionReferenceStore
from app.market_data.market_intelligence_options import ExecutableQuote, synthetic_forward, expiry_context
from app.market_data.market_intelligence_trigger import (
    DirectionalSetup, IndependentTrigger, MicrostructureQuote, TriggerPolicy,
)

S = 1_000_000_000
T = 1_800_000_000 * S
DAY = date(2027, 1, 15)
F = ContractIdentity("NIFTY", "NFO", "1", "2027-01-28", "FUTURE")
CE = ContractIdentity("NIFTY", "NFO", "2", F.expiry, "OPTION", 100, "CE")
PE = ContractIdentity("NIFTY", "NFO", "3", F.expiry, "OPTION", 100, "PE")


def test_unique_oi_acceleration_and_configured_five_minute_cadence():
    state = RollingMarketObservation(oi_max_interval_ns=300*S, oi_max_age_ns=300*S)
    for n, oi in ((0, 100), (300, 120), (600, 150)):
        assert state.observe(Observation(T+n*S, 100, oi=oi, oi_timestamp_ns=T+n*S))
    snap = state.snapshot(T+600*S)
    assert [c.delta for c in snap.oi_changes] == [20, 30]
    assert snap.oi_changes[-1].velocity_per_minute == 6
    assert snap.oi_changes[-1].acceleration_per_minute_squared == pytest.approx(.4)
    with pytest.raises(ValueError):
        state.snapshot(T+599*S)


def test_conflicting_carried_oi_not_used_for_previous_session_reference():
    state = RollingMarketObservation()
    state.observe(Observation(T, 100, oi=100, oi_timestamp_ns=T))
    state.observe(Observation(T+S, 101, oi=200, oi_timestamp_ns=T))
    assert state.snapshot(T+S).last_oi is None


def test_pressure_and_closed_indicators_have_no_future_data():
    state = RollingMarketObservation()
    for i in range(0, 31*60+1, 10):
        state.observe(Observation(T+i*S, 100+i/100, volume=i,
                                  bid=100+i/100, ask=100.1+i/100, bid_qty=3, ask_qty=1))
    snapshot = MarketIntelligencePublisher(underlying="NIFTY", contract=F).publish(
        observations=state, now_ns=T+31*60*S)
    assert [window.minutes for window in snapshot.windows] == [5,15,30,60]
    five = snapshot.windows[0]
    assert five.status == "FULL" and five.volume_delta == 300
    assert five.quote_imbalance == .5
    assert snapshot.windows[-1].status == "PARTIAL"
    assert snapshot.closed_indicators[0].rsi14 == 100
    assert snapshot.closed_indicators[0].bb20_upper is not None
    assert snapshot.closed_indicators[1].bb20_upper is None


def test_session_store_restart_exact_day_contract_and_immutability(tmp_path):
    ref = capture_near_close_reference(F, DAY, T, Observation(T, 100, oi=50, oi_timestamp_ns=T))
    session = SessionReference(DAY, T, (F,), (ref,))
    store = SessionReferenceStore(tmp_path)
    with pytest.raises(ValueError):
        store.finalize(session, now_ns=T-1)
    with pytest.raises(ValueError):
        store.finalize(replace(session, expected_contracts=(F,CE)), now_ns=T)
    store.finalize(session, now_ns=T)
    store.finalize(session, now_ns=T+S)
    restart = SessionReferenceStore(tmp_path)
    assert restart.load(DAY) == session
    assert restart.load(DAY+timedelta(days=1)) is None
    refs = restart.load_oi(DAY)
    assert refs.compare(F, current_oi=60, current_oi_timestamp_ns=T+S, now_ns=T+S).delta == 10
    assert refs.compare(CE, current_oi=60, current_oi_timestamp_ns=T+S, now_ns=T+S).delta is None
    with pytest.raises(ValueError):
        store.finalize(replace(session, observations=(replace(ref, oi=51),)), now_ns=T+S)
    (tmp_path / f"{DAY.isoformat()}.json").write_text("{")
    assert restart.load(DAY) is None


def test_executable_synthetic_matches_expiry_and_rejects_stale():
    call, put, future = (ExecutableQuote(CE,T,10,10.1), ExecutableQuote(PE,T,8,8.1),
                         ExecutableQuote(F,T,101.9,102.1))
    evidence = synthetic_forward(call, put, future, now_ns=T, max_relative_spread=.05)
    assert evidence.synthetic_bid == pytest.approx(101.9)
    assert evidence.synthetic_ask == pytest.approx(102.1)
    assert evidence.basis_low == pytest.approx(-.2)
    assert synthetic_forward(call, put, replace(future, contract=replace(F, expiry="2027-02-25")),
                             now_ns=T, max_relative_spread=.05).status == "CONTRACT_OR_EXPIRY_MISMATCH"
    assert synthetic_forward(call, put, future, now_ns=T+2*S,
                             max_relative_spread=.05).status == "STALE_OR_NONEXECUTABLE_QUOTE"
    assert expiry_context(session_day=DAY, option_expiry=DAY+timedelta(days=1)) == "EXPIRY_SENSITIVE"


def test_trigger_requires_confirmation_persistence_and_deduplicates():
    policy = TriggerPolicy(.01, .2, .01, 5*S, 10*S)
    trigger = IndependentTrigger(scanner="VPT_X", contract=F, policy=policy)
    setup = DirectionalSetup("VPT_X", F, "setup1", "BUY", T, MIN_WINDOW_NS, True,
                             True, False, 100, 98)
    def quote(t):
        return MicrostructureQuote(F,T+t,100,100.1,3,1)
    assert trigger.evaluate(setup, quote(0), now_ns=T).state == "PRE_ARM"
    setup = replace(setup, confirmed=True)
    assert trigger.evaluate(setup, quote(1), now_ns=T+1).state == "CONFIRMED"
    assert trigger.evaluate(setup, quote(1), now_ns=T+1).reason == "DUPLICATE_OR_DELAYED_QUOTE"
    event = trigger.evaluate(setup, quote(S+1), now_ns=T+S+1)
    assert event.state == "EARLY_ENTRY" and event.event_id
    assert trigger.evaluate(setup, quote(2*S), now_ns=T+2*S).state == "COOLDOWN"
    assert trigger.evaluate(setup, quote(7*S), now_ns=T+7*S).reason == "SETUP_ALREADY_CONSUMED"
    independent = IndependentTrigger(scanner="EARLY_IMPULSE_PRO", contract=F, policy=policy)
    assert independent.evaluate(setup, quote(2*S), now_ns=T+2*S).reason == "IDENTITY_OR_TIME_MISMATCH"


def test_trigger_no_chase_and_invalidates_opposite_before_entry():
    policy = TriggerPolicy(.01, .2, .01, 5*S, 10*S)
    trigger = IndependentTrigger(scanner="VPT_X", contract=F, policy=policy)
    setup = DirectionalSetup("VPT_X", F, "setup1", "BUY", T, MIN_WINDOW_NS, True,
                             True, True, 100, 98)
    q = MicrostructureQuote(F,T,102,102.1,3,1)
    assert trigger.evaluate(setup,q,now_ns=T).reason == "NO_CHASE"
    assert trigger.evaluate(replace(setup, setup_id="setup2", direction="SELL", invalidation_price=102),
                            replace(q,source_ns=T+S),now_ns=T+S).state == "COOLDOWN"


def test_single_owner_coordinator_fences_wrong_roster_and_missing_oi_provenance():
    from app.market_data.market_intelligence_coordinator import IntelligenceRoster, LiveMarketIntelligence
    roster = IntelligenceRoster(DAY, 1, F, (CE, PE))
    live = LiveMarketIntelligence(roster)
    assert not live.accept(F, Observation(T, 100), generation=2, session_day=DAY)
    for i in range(0, 360+1, 10):
        assert live.accept(F, Observation(T+i*S, 100+i/100), generation=1, session_day=DAY)
    assert live.accept(CE, Observation(T, 10, oi=100), generation=1, session_day=DAY)
    assert live.accept(CE, Observation(T+300*S, 11, oi=120, oi_timestamp_ns=T+300*S), generation=1, session_day=DAY)
    assert live.accept(CE, Observation(T+360*S, 12, oi=130, oi_timestamp_ns=T+360*S), generation=1, session_day=DAY)
    snap = live.publish(now_ns=T+360*S)
    assert snap.status == "READY"
    assert snap.option_strike_oi[0].delta == 10
    assert snap.option_contracts == (CE, PE)
    live.mark_gap()
    with pytest.raises(RuntimeError):
        live.publish(now_ns=T+361*S)


def test_roster_requires_matched_pairs_and_rejects_cross_expiry():
    from app.market_data.market_intelligence_coordinator import IntelligenceRoster
    with pytest.raises(ValueError):
        IntelligenceRoster(DAY,1,F,(CE,))
    with pytest.raises(ValueError):
        IntelligenceRoster(DAY,1,F,(CE,replace(PE,expiry="2027-02-25")))


def test_previous_trading_session_skips_weekend_holiday_but_not_unknown():
    from app.market_data.market_intelligence_reference_store import previous_trading_session
    monday = date(2026,12,28)
    holiday = date(2026,12,25)
    def calendar(day):
        return day.weekday() < 5 and day != holiday
    assert previous_trading_session(monday,is_session=calendar) == date(2026,12,24)
    assert previous_trading_session(monday,is_session=lambda day: None if day == holiday else calendar(day)) is None


def test_native_iv_expiry_decay_requires_independent_confirmation():
    from app.market_data.market_intelligence_options import NativeIVObservation, paired_native_iv
    expiry = date.fromisoformat(F.expiry)
    c1,p1 = NativeIVObservation(CE,T,15,10,"BROKER_NATIVE_IV"), NativeIVObservation(PE,T,14,8,"BROKER_NATIVE_IV")
    c2,p2 = replace(c1,timestamp_ns=T+S,iv=14.5,premium=9), replace(p1,timestamp_ns=T+S,iv=13.5,premium=7)
    kwargs = dict(now_ns=T+S,session_day=expiry-timedelta(days=1),option_expiry=expiry,
                  max_age_ns=S,max_pair_skew_ns=S,max_interval_ns=2*S)
    context = paired_native_iv(c1,p1,c2,p2,**kwargs)
    assert context.status == "EXPIRY_DECAY_CONFIRMATION_REQUIRED"
    assert context.straddle_premium_change == -2
    assert paired_native_iv(c1,p1,replace(c2,source="MODEL_IV"),p2,**kwargs).status == "UNVERIFIED_NATIVE_IV"
