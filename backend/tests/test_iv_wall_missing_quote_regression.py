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
