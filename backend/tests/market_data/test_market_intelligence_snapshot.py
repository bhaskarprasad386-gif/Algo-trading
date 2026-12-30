"""Immutable snapshot integration tests; no replay/backtest or live services."""
from datetime import date

import pytest

from app.market_data.market_intelligence_observation import (
    MIN_WINDOW_NS, Observation, RollingMarketObservation,
)
from app.market_data.market_intelligence_previous_session import (
    ContractIdentity, PreviousSessionOIReferences, capture_near_close_reference,
)
from app.market_data.market_intelligence_snapshot import MarketIntelligencePublisher

START = 1_800_000_000_000_000_000
SECOND = 1_000_000_000


def test_publisher_revision_candles_and_readiness():
    contract = ContractIdentity("NIFTY", "NFO", "123", "2027-01-28", "FUTURE")
    publisher = MarketIntelligencePublisher(underlying="NIFTY", contract=contract)
    rolling = RollingMarketObservation()
    rolling.observe(Observation(START, 100, oi=100, oi_timestamp_ns=START))
    rolling.observe(Observation(START+MIN_WINDOW_NS, 102, oi=120,
                                oi_timestamp_ns=START+MIN_WINDOW_NS))
    snap = publisher.publish(observations=rolling, now_ns=START+MIN_WINDOW_NS)
    assert snap.status == "OBSERVATION_DISCONTINUITY"
    assert snap.revision == 1
    assert snap.schema_version == 1
    assert snap.candles_1m.completed
    assert snap.candles_5m.completed
    assert not snap.futures_zones
    with pytest.raises(ValueError):
        publisher.publish(observations=rolling, now_ns=START+MIN_WINDOW_NS)
    with pytest.raises((AttributeError, TypeError)):
        snap.status = "MUTATED"


def test_previous_session_and_empty_observations_are_safe():
    contract = ContractIdentity("BANKNIFTY", "NFO", "55", "2027-01-28", "FUTURE")
    ref = capture_near_close_reference(contract, date(2026, 12, 29), START,
        Observation(START, 63000, oi=100, oi_timestamp_ns=START))
    state = PreviousSessionOIReferences({contract: ref},
                                         expected_previous_session=date(2026, 12, 29))
    publisher = MarketIntelligencePublisher(underlying="BANKNIFTY", contract=contract)
    rolling = RollingMarketObservation()
    empty = publisher.publish(observations=rolling, now_ns=START+SECOND,
                              previous_session=state)
    assert empty.status == "WARMING"
    assert empty.previous_session_oi.delta is None
    rolling.observe(Observation(START+2*SECOND, 63020, oi=130,
                                oi_timestamp_ns=START+2*SECOND))
    snap = publisher.publish(observations=rolling, now_ns=START+3*SECOND,
                             previous_session=state)
    assert snap.previous_session_oi.delta == 30
    assert snap.status == "WARMING"


def test_publisher_contract_identity_guard():
    contract = ContractIdentity("NIFTY", "NFO", "123", "2027-01-28", "FUTURE")
    with pytest.raises(ValueError):
        MarketIntelligencePublisher(underlying="BANKNIFTY", contract=contract)


def test_continuous_candles_publish_ready_snapshot():
    contract = ContractIdentity("NIFTY", "NFO", "123", "2027-01-28", "FUTURE")
    publisher = MarketIntelligencePublisher(underlying="NIFTY", contract=contract)
    rolling = RollingMarketObservation()
    for second in range(0, 361, 10):
        assert rolling.observe(Observation(START + second * SECOND, 100 + second / 100))
    snap = publisher.publish(observations=rolling, now_ns=START + 360 * SECOND)
    assert snap.observation.eligible
    assert snap.candles_1m.completed[-1].quality == "CONTINUOUS"
    assert snap.candles_5m.completed[-1].quality == "CONTINUOUS"
    assert snap.status == "READY"


def test_publisher_rejects_invalid_timestamp_without_consuming_revision():
    contract = ContractIdentity("NIFTY", "NFO", "123", "2027-01-28", "FUTURE")
    publisher = MarketIntelligencePublisher(underlying="NIFTY", contract=contract)
    state = RollingMarketObservation()
    for bad in (0, -1, True, 1.5):
        with pytest.raises(ValueError):
            publisher.publish(observations=state, now_ns=bad)
    assert publisher.publish(observations=state, now_ns=START).revision == 1


def test_publisher_rejects_future_dated_and_inconsistent_strike_oi():
    from dataclasses import replace
    from app.market_data.market_intelligence_zones import StrikeOILevel
    contract = ContractIdentity("NIFTY", "NFO", "123", "2027-01-28", "FUTURE")
    publisher = MarketIntelligencePublisher(underlying="NIFTY", contract=contract)
    state = RollingMarketObservation()
    strike = StrikeOILevel("NIFTY", "2027-01-07", 26000, "CE", "99",
                           100, 120, START-SECOND, START, 20)
    for invalid in (
        replace(strike, current_timestamp_ns=START+SECOND),
        replace(strike, delta=999),
        replace(strike, previous_timestamp_ns=START),
        replace(strike, current_oi=-1),
    ):
        with pytest.raises(ValueError):
            publisher.publish(observations=state, now_ns=START,
                              option_strikes=(invalid,))
    assert publisher.publish(observations=state, now_ns=START,
                             option_strikes=(strike,)).revision == 1
