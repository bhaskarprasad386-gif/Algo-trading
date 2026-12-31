from app.scanner.iv_skew_flip.alerts.india_vix_feed_adapter import (
    VerifiedVIXTick, adapt_verified_vix_tick)

S=1_000_000_000
def tick(**changes):
    args=dict(exchange="NSE",symbol="INDIA VIX",token="verified-123",
              ltp=13.2,exchange_timestamp_ns=100*S,session="2026-12-31",
              feed_owner="ANGEL_ONE_SHARED_RUNNER",instrument_master_verified=True)
    args.update(changes)
    return VerifiedVIXTick(**args)

def test_verified_shared_feed_only():
    r=adapt_verified_vix_tick(tick(),expected_token="verified-123",now_ns=101*S)
    assert r["status"]=="VERIFIED"
    assert r["point"].source=="BROKER_INDIA_VIX"
    assert r["authorization"]=="OBSERVATION_ONLY"

def test_wrong_token_rejected():
    assert adapt_verified_vix_tick(tick(),expected_token="other",now_ns=101*S)["point"] is None

def test_unverified_master_rejected():
    r=adapt_verified_vix_tick(tick(instrument_master_verified=False),
                              expected_token="verified-123",now_ns=101*S)
    assert r["status"]=="UNVERIFIED_INSTRUMENT_OR_FEED"

def test_wrong_socket_owner_rejected():
    r=adapt_verified_vix_tick(tick(feed_owner="NEW_SOCKET"),
                              expected_token="verified-123",now_ns=101*S)
    assert r["status"]=="UNVERIFIED_INSTRUMENT_OR_FEED"

def test_future_and_stale_ticks_rejected():
    for now in (99*S,200*S):
        r=adapt_verified_vix_tick(tick(),expected_token="verified-123",now_ns=now)
        assert r["status"]=="INVALID_OR_STALE_TICK"

def test_truthy_non_boolean_master_verification_is_rejected():
    r=adapt_verified_vix_tick(tick(instrument_master_verified="yes"),
                              expected_token="verified-123",now_ns=101*S)
    assert r["status"]=="UNVERIFIED_INSTRUMENT_OR_FEED"
    assert r["point"] is None
