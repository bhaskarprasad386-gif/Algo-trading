from app.scanner.iv_skew_flip.alerts.india_vix_advisory_lane import IndiaVIXAdvisoryLane
from app.scanner.iv_skew_flip.alerts.india_vix_feed_adapter import VerifiedVIXTick

S=1_000_000_000
def tick(t, **kwargs):
    data=dict(exchange="NSE",symbol="INDIA VIX",token="abc",ltp=13.1,
        exchange_timestamp_ns=t*S,session="2026-12-31",
        feed_owner="ANGEL_ONE_SHARED_RUNNER",instrument_master_verified=True)
    data.update(kwargs)
    return VerifiedVIXTick(**data)

def test_lane_disabled_by_default():
    lane=IndiaVIXAdvisoryLane(expected_token="abc")
    assert lane.on_verified_shared_tick(tick(1),now_ns=S)["status"]=="DISABLED"

def test_valid_tick_updates_advisory_without_authorizing():
    lane=IndiaVIXAdvisoryLane(expected_token="abc",enabled=True)
    x=lane.on_verified_shared_tick(tick(1),now_ns=S)
    assert x["authorization"]=="OBSERVATION_ONLY"
    assert x["directional_confirmation"] is False

def test_invalid_tick_resets_and_blocks_stale_snapshot():
    lane=IndiaVIXAdvisoryLane(expected_token="abc",enabled=True)
    lane.on_verified_shared_tick(tick(1),now_ns=S)
    x=lane.on_verified_shared_tick(tick(61,token="wrong"),now_ns=61*S)
    assert x["status"]=="UNVERIFIED_INSTRUMENT_OR_FEED"
    assert lane.snapshot(now_ns=61*S)["status"]=="UNVERIFIED_INSTRUMENT_OR_FEED"

def test_snapshot_freshness_checked_without_new_tick():
    lane=IndiaVIXAdvisoryLane(expected_token="abc",enabled=True)
    lane.on_verified_shared_tick(tick(1),now_ns=S)
    assert lane.snapshot(now_ns=100*S)["status"]=="STALE_SOURCE"

def test_snapshot_isolation_prevents_external_mutation():
    lane=IndiaVIXAdvisoryLane(expected_token="abc",enabled=True)
    lane.on_verified_shared_tick(tick(1),now_ns=S)
    lane.on_verified_shared_tick(tick(301,ltp=13.4),now_ns=301*S)
    first=lane.snapshot(now_ns=301*S)
    first["windows"]["5m"]["status"]="TAMPERED"
    assert lane.snapshot(now_ns=301*S)["windows"]["5m"]["status"]=="OBSERVED"

def test_clock_regression_invalidates_cached_observation():
    lane=IndiaVIXAdvisoryLane(expected_token="abc",enabled=True)
    lane.on_verified_shared_tick(tick(100),now_ns=100*S)
    assert lane.snapshot(now_ns=99*S)["status"]=="STALE_SOURCE"
