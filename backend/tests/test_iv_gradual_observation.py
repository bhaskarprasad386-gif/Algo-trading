from app.scanner.iv_skew_flip.alerts.gradual_iv import IVPoint, observe_gradual_iv

S = 1_000_000_000

def rows(values):
    return [IVPoint((i*60+1)*S, iv, "t", "2027-01-07", "2026-12-31")
            for i,iv in enumerate(values)]

def test_gradual_iv_observed_without_authorizing_alert():
    result = observe_gradual_iv(rows([12,12.04,12.08,12.12,12.16]), now_ns=241*S)
    assert result["status"] == "OBSERVED"
    assert result["net_change_pp"] > .15
    assert result["positive_step_fraction"] == 1
    assert result["authorization"] == "OBSERVATION_ONLY"

def test_duplicate_capture_fails_closed():
    r = rows([12,12.1,12.2,12.3])
    r[2] = IVPoint(r[1].capture_ns,12.2,"t","2027-01-07","2026-12-31")
    assert observe_gradual_iv(r,now_ns=181*S)["status"] == "NON_MONOTONE_IV_CAPTURE"

def test_contract_shift_fails_closed():
    r = rows([12,12.1,12.2,12.3])
    r[-1] = IVPoint(r[-1].capture_ns,12.3,"different","2027-01-07","2026-12-31")
    assert observe_gradual_iv(r,now_ns=181*S)["status"] == "CONTRACT_OR_SESSION_SHIFT"

def test_short_observed_span_cannot_count_as_gradual():
    r = [IVPoint((i+1)*S,12+i*.1,"t","2027-01-07","2026-12-31") for i in range(4)]
    assert observe_gradual_iv(r,now_ns=4*S)["status"] == "INSUFFICIENT_OBSERVED_SPAN"

def test_old_captures_do_not_fill_window():
    assert observe_gradual_iv(rows([10,11,12,13,14,15,16]),
        now_ns=361*S,window_seconds=180)["status"] == "WARMING"
