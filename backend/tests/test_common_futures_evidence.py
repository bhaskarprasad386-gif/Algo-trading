from dataclasses import replace

import pytest

from app.scanner.common_futures_evidence import (
    Evidence, FuturesEvidenceLane, LaneIdentity, Observation,
)

ID = LaneIdentity("NIFTY", "NFO:FUT:1", "2026-12-29", "angel-1", "g1", "2026-12-11")


def obs(n, **kwargs):
    base = Observation(ID, n, n * 10**9, 100., 1000, 500,
                       99., 101., 10., 10., 99., n * 10**9)
    return replace(base, **kwargs)


def test_initial_evidence_and_positive_flow():
    lane = FuturesEvidenceLane(ID)
    first = lane.observe(obs(1))
    assert first.status == "WARMING" and first.volume_delta is None
    e = lane.observe(obs(2, price=101., volume=1020, oi=490,
                         bid_qty=15., ask_qty=5.))
    assert e.positioning == "SHORT_COVERING"
    assert e.oi_delta == -10 and e.oi_price_delta == 1
    assert e.volume_delta == 20 and e.volume_rate == 20
    assert e.normalized_ofi == .25 and e.book_imbalance == .5
    assert e.microprice_displacement == .5
    assert e.ask_depletion == 5 and e.bid_refill == 5
    assert e.signed_touch_volume_proxy == 20 and e.basis_delta == 1
    assert e.price_impact_per_volume == .05


@pytest.mark.parametrize("price,oi,label", [
    (101., 510, "LONG_BUILD_UP"), (101., 490, "SHORT_COVERING"),
    (99., 510, "SHORT_BUILD_UP"), (99., 490, "LONG_UNWINDING"),
    (100., 490, None), (101., 500, None),
])
def test_positioning(price, oi, label):
    lane = FuturesEvidenceLane(ID)
    lane.observe(obs(1))
    assert lane.observe(obs(2, price=price, oi=oi)).positioning == label


def test_unchanged_oi_does_not_advance_oi_anchor():
    lane = FuturesEvidenceLane(ID)
    lane.observe(obs(1))
    lane.observe(obs(2, price=110.))
    e = lane.observe(obs(3, price=105., oi=490))
    assert e.oi_interval_start_ns == 10**9
    assert e.oi_price_delta == 5 and e.positioning == "SHORT_COVERING"


def test_duplicate_and_historical_inputs_do_not_corrupt_baselines():
    lane = FuturesEvidenceLane(ID)
    lane.observe(obs(2, volume=1005))
    assert lane.observe(obs(2, volume=9999)).status == "NON_FORWARD_SEQUENCE"
    assert lane.observe(obs(3, source_ns=1, volume=9999)).status == "HISTORICAL_NON_FORWARD"
    assert lane.observe(obs(4, volume=1010)).volume_delta == 5


def test_same_timestamp_distinct_sequence_and_long_elapsed_accepted():
    lane = FuturesEvidenceLane(ID)
    lane.observe(obs(1))
    e = lane.observe(obs(2, source_ns=10**9, volume=1010, oi=490))
    assert e.volume_delta == 10 and e.volume_rate is None
    e = lane.observe(obs(3, source_ns=101 * 10**9, volume=1030))
    assert e.volume_delta == 20 and e.volume_rate == .3


def test_reset_and_missing_do_not_invent_counter_deltas():
    lane = FuturesEvidenceLane(ID)
    lane.observe(obs(1))
    e = lane.observe(obs(2, volume=5, oi=None))
    assert e.volume_status == "CUMULATIVE_RESET" and e.volume_delta is None
    e = lane.observe(obs(3, volume=10, oi=400))
    assert e.oi_delta is None and e.volume_delta == 5
    lane.observe(obs(4, volume=None))
    assert lane.observe(obs(5, volume=20)).volume_delta is None


def test_no_cross_identity_or_future_spot():
    lane = FuturesEvidenceLane(ID)
    lane.observe(obs(1))
    for field in ("contract", "expiry", "provider_session", "generation", "trading_session"):
        other = replace(ID, **{field: "different"})
        assert lane.observe(obs(2, identity=other)).status == "IDENTITY_MISMATCH"
    e = lane.observe(obs(2, volume=1010, spot_source_ns=3 * 10**9))
    assert e.basis is None and e.volume_delta == 10


def test_partial_book_and_level_change():
    lane = FuturesEvidenceLane(ID)
    lane.observe(obs(1))
    e = lane.observe(obs(2, bid=100., ask=102., bid_qty=15., ask_qty=5.))
    assert e.ask_depletion is None and e.bid_refill is None
    assert e.normalized_ofi is not None
    e = lane.observe(obs(3, bid_qty=None))
    assert e.book_imbalance is None and e.normalized_ofi is None and e.spread == 2
    e = lane.observe(obs(4, bid=102., ask=101.))
    assert e.spread is None and e.book_imbalance is None


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), True, 0, -1, 10**400])
def test_invalid_price_cannot_advance_lane(bad):
    lane = FuturesEvidenceLane(ID)
    assert lane.observe(obs(1, price=bad)).status == "INVALID_PRICE"
    assert lane.observe(obs(1)).status == "WARMING"


def test_volume_rate_ratio_and_constant_state():
    lane = FuturesEvidenceLane(ID)
    lane.observe(obs(1))
    lane.observe(obs(2, volume=1010))
    assert lane.observe(obs(3, volume=1030)).volume_rate_ratio == 2
    for n in range(4, 1004):
        e = lane.observe(obs(n, volume=1030+n))
        assert isinstance(e, Evidence)
    assert not hasattr(lane, "__dict__")
