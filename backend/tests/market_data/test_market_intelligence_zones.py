"""Advisory zone evidence tests; no backtest/replay or live signal."""
import pytest

from app.market_data.market_intelligence_observation import Observation, OIChange
from app.market_data.market_intelligence_zones import (
    assess_zone, classify_positioning, futures_zone_from_change, strike_oi_change,
)

START = 1_800_000_000_000_000_000
SECOND = 1_000_000_000


def test_futures_zone_is_price_association_not_price_level_oi():
    rows = (Observation(START, 100), Observation(START+SECOND, 101),
            Observation(START+2*SECOND, 99))
    change = OIChange(START+2*SECOND, START, 200, 6000.0)
    zone = futures_zone_from_change(underlying="NIFTY", contract_token="123",
                                    expiry="2027-01-28", observations=rows,
                                    oi_change=change)
    assert (zone.low, zone.high, zone.oi_delta) == (99, 101, 200)
    assert zone.classification == "SHORT_BUILDUP_CANDIDATE"
    assert zone.provenance == "FUTURES_CONTRACT_OI_ASSOCIATED_WITH_PRICE_RANGE"


def test_missing_boundary_cannot_assign_contract_oi_to_zone():
    rows = (Observation(START+SECOND, 101), Observation(START+2*SECOND, 99))
    change = OIChange(START+2*SECOND, START, 200, 6000.0)
    assert futures_zone_from_change(underlying="NIFTY", contract_token="123",
        expiry="2027-01-28", observations=rows, oi_change=change) is None


def test_strike_oi_requires_exact_identity_and_ordered_timestamps():
    level = strike_oi_change(underlying="BANKNIFTY", expiry="2027-01-28",
        strike=63000, option_type="CE", token="42", previous_oi=1000,
        current_oi=1200, previous_timestamp_ns=START,
        current_timestamp_ns=START+SECOND)
    assert level.delta == 200
    assert strike_oi_change(underlying="BANKNIFTY", expiry="2027-01-28",
        strike=63000, option_type="CE", token="42", previous_oi=1000,
        current_oi=1200, previous_timestamp_ns=START,
        current_timestamp_ns=START) is None


def test_zone_needs_persistent_break_not_single_excursion():
    assert assess_zone(low=100, high=102,
        observed_prices=(101, 103, 101)).state == "TESTED"
    assert assess_zone(low=100, high=102,
        observed_prices=(101, 103, 104)).state == "INVALIDATED"
    assert assess_zone(low=100, high=102,
        observed_prices=(101,)).state == "CANDIDATE"


def test_positioning_ambiguity_and_invalid_prices():
    assert classify_positioning(0, 100) == "AMBIGUOUS"
    with pytest.raises(ValueError):
        assess_zone(low=102, high=100, observed_prices=(101,))
