"""Deterministic previous-day reference tests; no market replay."""
from datetime import date, timedelta

import pytest

from app.market_data.market_intelligence_observation import Observation
from app.market_data.market_intelligence_previous_session import (
    ContractIdentity, PreviousSessionOIReferences, capture_near_close_reference,
)

SECOND = 1_000_000_000
CLOSE = 1_800_000_000 * SECOND
DAY = date(2026, 12, 29)


def future(token="123", expiry="2027-01-28"):
    return ContractIdentity("NIFTY", "NFO", token, expiry, "FUTURE")


def test_capture_and_exact_contract_comparison():
    contract = future()
    reference = capture_near_close_reference(
        contract, DAY, CLOSE, Observation(CLOSE-SECOND, 26000, oi=1000,
                                           oi_timestamp_ns=CLOSE-SECOND))
    assert reference is not None
    assert reference.provenance == "NEAR_CLOSE_OBSERVED_NOT_OFFICIAL_EOD"
    state = PreviousSessionOIReferences({contract: reference}, expected_previous_session=DAY)
    result = state.compare(contract, current_oi=1250, current_oi_timestamp_ns=CLOSE+SECOND,
                           now_ns=CLOSE+2*SECOND)
    assert (result.delta, result.delta_pct) == (250, 25)
    assert state.compare(future(token="456"), current_oi=1200,
                         current_oi_timestamp_ns=CLOSE+SECOND,
                         now_ns=CLOSE+2*SECOND).status == "NO_MATCHING_PREVIOUS_CONTRACT"
    assert state.compare(future(expiry="2027-02-25"), current_oi=1200,
                         current_oi_timestamp_ns=CLOSE+SECOND,
                         now_ns=CLOSE+2*SECOND).delta is None


def test_missing_stale_and_unverified_reference_never_inferred():
    contract = future()
    assert capture_near_close_reference(contract, DAY, CLOSE,
        Observation(CLOSE-SECOND, 26000, oi=None, oi_timestamp_ns=None)) is None
    assert capture_near_close_reference(contract, DAY, CLOSE,
        Observation(CLOSE-SECOND, 26000, oi=100, oi_timestamp_ns=CLOSE-360*SECOND)) is None
    assert capture_near_close_reference(contract, DAY, CLOSE,
        Observation(CLOSE+SECOND, 26000, oi=100, oi_timestamp_ns=CLOSE+SECOND)) is None
    ref = capture_near_close_reference(contract, DAY, CLOSE,
        Observation(CLOSE, 26000, oi=0, oi_timestamp_ns=CLOSE))
    state = PreviousSessionOIReferences({contract: ref}, expected_previous_session=DAY)
    result = state.compare(contract, current_oi=20,
        current_oi_timestamp_ns=CLOSE+SECOND, now_ns=CLOSE+2*SECOND)
    assert result.delta == 20 and result.delta_pct is None
    assert state.compare(contract, current_oi=20,
        current_oi_timestamp_ns=CLOSE+SECOND, now_ns=CLOSE+400*SECOND).delta is None
    with pytest.raises(ValueError):
        PreviousSessionOIReferences({contract: ref},
                                    expected_previous_session=DAY+timedelta(days=1))


def test_option_strike_and_expiry_identity_required():
    with pytest.raises(ValueError):
        ContractIdentity("NIFTY", "NFO", "1", "2027-01-01", "OPTION")
    call = ContractIdentity("NIFTY", "NFO", "1", "2027-01-01", "OPTION", 26000, "CE")
    put = ContractIdentity("NIFTY", "NFO", "2", "2027-01-01", "OPTION", 26000, "PE")
    ref = capture_near_close_reference(call, DAY, CLOSE,
        Observation(CLOSE, 120, oi=1000, oi_timestamp_ns=CLOSE))
    state = PreviousSessionOIReferences({call: ref}, expected_previous_session=DAY)
    assert state.compare(put, current_oi=2000,
        current_oi_timestamp_ns=CLOSE+SECOND, now_ns=CLOSE+SECOND).delta is None


def test_negative_or_zero_timestamp_near_close_oi_is_rejected():
    contract = future()
    assert capture_near_close_reference(
        contract, DAY, CLOSE,
        Observation(CLOSE, 26000, oi=-1, oi_timestamp_ns=CLOSE)) is None
    assert capture_near_close_reference(
        contract, DAY, CLOSE,
        Observation(CLOSE, 26000, oi=100, oi_timestamp_ns=0)) is None


def test_previous_session_reference_cannot_be_compared_with_same_session_oi():
    contract = future()
    ref = capture_near_close_reference(
        contract, DAY, CLOSE,
        Observation(CLOSE, 26000, oi=100, oi_timestamp_ns=CLOSE))
    state = PreviousSessionOIReferences({contract: ref}, expected_previous_session=DAY)
    same_session = state.compare(contract, current_oi=200,
                                 current_oi_timestamp_ns=CLOSE,
                                 now_ns=CLOSE)
    assert same_session.delta is None
    assert same_session.status == "CURRENT_SESSION_NOT_AFTER_REFERENCE"
    carried = state.compare(contract, current_oi=200,
                            current_oi_timestamp_ns=CLOSE,
                            now_ns=CLOSE+SECOND)
    assert carried.delta is None
    assert carried.status == "CURRENT_SESSION_NOT_AFTER_REFERENCE"
    fresh = state.compare(contract, current_oi=200,
                          current_oi_timestamp_ns=CLOSE+SECOND,
                          now_ns=CLOSE+2*SECOND)
    assert fresh.delta == 100


def test_near_close_reference_rejects_invalid_price_and_timestamp():
    contract = future()
    for price in (0, -1, float("nan"), float("inf"), True):
        assert capture_near_close_reference(
            contract, DAY, CLOSE,
            Observation(CLOSE, price, oi=100, oi_timestamp_ns=CLOSE)) is None
    for source_ns in (0, -1, True):
        assert capture_near_close_reference(
            contract, DAY, CLOSE,
            Observation(source_ns, 26000, oi=100, oi_timestamp_ns=CLOSE)) is None
    assert capture_near_close_reference(
        contract, DAY, CLOSE,
        Observation(CLOSE, 26000, oi=100, oi_timestamp_ns=CLOSE)) is not None
