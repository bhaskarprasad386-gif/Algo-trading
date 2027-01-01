from app.scanner.iv_skew_flip.alerts.gradual_iv import observe_gradual_iv

def test_non_numeric_window_is_invalid_not_exception():
    result=observe_gradual_iv([],now_ns=100,window_seconds="300")
    assert result["status"]=="INVALID_ARGUMENTS"

def test_boolean_and_fractional_capture_requirements_rejected():
    for value in (True,3.5):
        result=observe_gradual_iv([],now_ns=100,minimum_distinct=value)
        assert result["status"]=="INVALID_ARGUMENTS"

def test_minimum_span_cannot_exceed_window():
    result=observe_gradual_iv([],now_ns=100,window_seconds=60,
                              minimum_span_seconds=120)
    assert result["status"]=="INVALID_ARGUMENTS"

def test_invalid_capture_sequence_rejected():
    result=observe_gradual_iv(123,now_ns=100)
    assert result["status"]=="INVALID_CAPTURE_SEQUENCE"

def test_malformed_point_rejected_without_attribute_exception():
    result=observe_gradual_iv([object()],now_ns=100)
    assert result["status"]=="INVALID_CAPTURE"
    assert result["authorization"]=="OBSERVATION_ONLY"

def test_mixed_point_types_rejected_without_exception():
    from app.scanner.iv_skew_flip.alerts.gradual_iv import IVPoint
    point=IVPoint(1,12.0,"token","2027-01-07","2026-12-31")
    result=observe_gradual_iv([point,{"capture_ns":2}],now_ns=100)
    assert result["status"]=="INVALID_CAPTURE"
