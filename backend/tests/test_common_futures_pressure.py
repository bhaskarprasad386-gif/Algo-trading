from dataclasses import replace

from app.scanner.common_futures_evidence import LaneIdentity, Observation
from app.scanner.common_futures_pressure import FuturesPressureLane

ID = LaneIdentity("NIFTY", "NFO:FUT:1", "2026-12-29", "angel", "g1", "2026-12-11")


def obs(n, price=100., volume=1000, bid=99., ask=101., bq=10., aq=10., **kw):
    return replace(Observation(ID, n, n * 10**9, price, volume, 500,
                               bid, ask, bq, aq), **kw)


def test_buy_persistence_requires_distinct_trade_backed_observations():
    lane = FuturesPressureLane(ID)
    assert lane.observe(obs(1)).status == "WARMING"
    a = lane.observe(obs(2, 101., 1010, 100., 102., 20., 5.))
    assert a.status == "BUILDING" and a.direction is None
    assert lane.observe(obs(2, 101., 1010)).status == "NON_FORWARD_SEQUENCE"
    b = lane.observe(obs(3, 102., 1030, 101., 103., 30., 4.))
    assert b.direction == "BULLISH" and b.persistence == 2
    assert b.volume_expansion is True and b.touch_volume_bias == 1


def test_control_shift_requires_confirmed_opposite_pressure():
    lane = FuturesPressureLane(ID)
    lane.observe(obs(1))
    lane.observe(obs(2, 101., 1010, 100., 102., 20., 5.))
    lane.observe(obs(3, 102., 1030, 101., 103., 30., 4.))
    a = lane.observe(obs(4, 101., 1060, 100., 102., 4., 30.))
    assert a.control_shift is None and a.direction is None
    b = lane.observe(obs(5, 100., 1090, 99., 101., 3., 40.))
    assert b.direction == "BEARISH" and b.control_shift == "BEARISH"


def test_quote_only_and_spread_expansion_do_not_confirm_direction():
    lane = FuturesPressureLane(ID)
    lane.observe(obs(1))
    a = lane.observe(obs(2, 101., 1000, 100., 102., 40., 1.))
    assert a.direction is None and a.persistence == 0
    b = lane.observe(obs(3, 102., 1030, 100., 110., 50., 1.))
    assert b.spread_expansion is True and b.direction is None


def test_missing_data_and_reset_clear_control():
    lane = FuturesPressureLane(ID)
    lane.observe(obs(1))
    lane.observe(obs(2, 101., 1010, 100., 102., 20., 5.))
    lane.observe(obs(3, 102., 1030, 101., 103., 30., 4.))
    assert lane.observe(obs(4, volume=1040, aq=None)).status == "PARTIAL_EVIDENCE"
    assert lane.observe(obs(5, volume=10)).status == "VOLUME_RESET"
    assert lane.observe(obs(6, 101., 20, 100., 102., 20., 5.)).direction is None


def test_identity_and_historical_observations_never_advance():
    lane = FuturesPressureLane(ID)
    lane.observe(obs(1))
    a = lane.observe(obs(2, identity=replace(ID, generation="g2")))
    assert a.status == "IDENTITY_MISMATCH"
    lane.observe(obs(2, 101., 1010, 100., 102., 20., 5.))
    a = lane.observe(obs(3, source_ns=1))
    assert a.status == "HISTORICAL_NON_FORWARD"
    b = lane.observe(obs(4, 102., 1030, 101., 103., 30., 4.))
    assert b.persistence == 2


def test_absorption_proxy_and_unclassified_volume():
    lane = FuturesPressureLane(ID)
    lane.observe(obs(1, bq=10., aq=10.))
    a = lane.observe(obs(2, volume=1020, ask=100.5, bq=12., aq=50.))
    assert a.absorption_proxy == "BULLISH"
    assert a.direction is None and a.touch_volume_bias == 0


def test_no_age_cutoff_and_constant_state():
    lane = FuturesPressureLane(ID)
    lane.observe(obs(1))
    a = lane.observe(obs(2, 101., 1010, 100., 102., 20., 5., source_ns=100*10**9))
    b = lane.observe(obs(3, 102., 1030, 101., 103., 30., 4., source_ns=100*10**9))
    assert a.status == "BUILDING" and b.status == "PERSISTENT"
    assert not hasattr(lane, "__dict__")
