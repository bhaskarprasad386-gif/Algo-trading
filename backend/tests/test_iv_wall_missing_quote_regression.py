from app.scanner.iv_skew_flip.alerts.wall_dissolution import WallPoint, observe_wall_dissolution

NS=1_000_000_000
def point(*, quote=None, timestamp=100):
    return WallPoint(token="123",expiry="2027-01-07",session="2026-12-31",
        option_type="CE",strike=25000.0,oi=100,
        oi_observed_ns=(timestamp-1)*NS,quote_ns=timestamp*NS,
        premium=quote,spot=25000.0)

def test_missing_quote_is_invalid_source_not_exception():
    result=observe_wall_dissolution(point(quote=None,timestamp=100),
        point(quote=100.0,timestamp=200),now_ns=200*NS)
    assert result["status"]=="INVALID_SOURCE_OBSERVATION"
    assert result["authorization"]=="OBSERVATION_ONLY"

def test_missing_current_quote_is_invalid_source_not_exception():
    result=observe_wall_dissolution(point(quote=100.0,timestamp=100),
        point(quote=None,timestamp=200),now_ns=200*NS)
    assert result["status"]=="INVALID_SOURCE_OBSERVATION"

def test_old_oi_with_fresh_quote_cannot_imply_wall_dissolution():
    old=WallPoint(token="123",expiry="2027-01-07",session="2026-12-31",
        option_type="CE",strike=25000.0,oi=150,oi_observed_ns=100*NS,
        quote_ns=100*NS,premium=100.0,spot=25000.0)
    current=WallPoint(token="123",expiry="2027-01-07",session="2026-12-31",
        option_type="CE",strike=25000.0,oi=100,oi_observed_ns=200*NS,
        quote_ns=1000*NS,premium=110.0,spot=25000.0)
    r=observe_wall_dissolution(old,current,now_ns=1000*NS)
    assert r["status"]=="STALE_OI_CAPTURE"
    assert r["wall_oi_change"] is None

def test_recent_oi_can_be_observed():
    old=WallPoint(token="123",expiry="2027-01-07",session="2026-12-31",
        option_type="CE",strike=25000.0,oi=150,oi_observed_ns=100*NS,
        quote_ns=100*NS,premium=100.0,spot=25000.0)
    current=WallPoint(token="123",expiry="2027-01-07",session="2026-12-31",
        option_type="CE",strike=25000.0,oi=100,oi_observed_ns=200*NS,
        quote_ns=300*NS,premium=110.0,spot=25000.0)
    r=observe_wall_dissolution(old,current,now_ns=300*NS)
    assert r["status"]=="OBSERVED"
    assert r["weakening_hypothesis"] is True
