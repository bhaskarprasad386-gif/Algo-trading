from app.scanner.iv_skew_flip.alerts.setup_memory import DirectionalSetupMemory, SetupEvidence

S = 1_000_000_000

def ev(i, direction="BULLISH", **kwargs):
    args = dict(symbol="NIFTY", expiry="2027-01-07", session="2026-12-31",
                source_ns=i*S, direction=direction, strength=.6, quality=True, token="ce1")
    args.update(kwargs)
    return SetupEvidence(**args)

def test_requires_distinct_observed_span_and_never_authorizes():
    memory = DirectionalSetupMemory()
    assert memory.observe(ev(1),now_ns=S)["state"] == "WATCH"
    assert memory.observe(ev(31),now_ns=31*S)["state"] == "WATCH"
    r = memory.observe(ev(61),now_ns=61*S)
    assert r["state"] == "FORMING"
    assert r["authorization"] == "OBSERVATION_ONLY"

def test_opposite_evidence_resets_prior_direction():
    memory = DirectionalSetupMemory()
    for i in (1,31,61):
        memory.observe(ev(i),now_ns=i*S)
    r = memory.observe(ev(91,"BEARISH"),now_ns=91*S)
    assert r["state"] == "WATCH"
    assert r["direction"] == "BEARISH"
    assert r["evidence_count"] == 1

def test_duplicate_or_out_of_order_fails_closed():
    memory = DirectionalSetupMemory()
    memory.observe(ev(61),now_ns=61*S)
    r = memory.observe(ev(61),now_ns=61*S)
    assert r["reason"] == "NON_MONOTONE_EVIDENCE"
    assert r["evidence_count"] == 0

def test_expiry_shift_cannot_reuse_setup():
    memory = DirectionalSetupMemory()
    for i in (1,31,61):
        memory.observe(ev(i),now_ns=i*S)
    r = memory.observe(ev(91,expiry="2027-01-14"),now_ns=91*S)
    assert r["evidence_count"] == 1
    assert r["state"] == "WATCH"

def test_sequence_gap_and_bad_quality_fail_closed():
    memory = DirectionalSetupMemory()
    for i in (1,31,61):
        memory.observe(ev(i),now_ns=i*S)
    assert memory.observe(ev(91),now_ns=91*S,sequence_gap=True)["state"] == "WATCH"
    assert memory.observe(ev(121,quality=False),now_ns=121*S)["reason"] == "INVALID_OR_UNTRUSTED_EVIDENCE"

def test_bounded_and_expiring():
    memory = DirectionalSetupMemory(window_seconds=120,max_points=3,max_gap_seconds=120)
    for i in (1,61,121,181):
        r = memory.observe(ev(i),now_ns=i*S)
    assert r["evidence_count"] == 3
    assert r["span_seconds"] == 120

def test_wrong_universe_is_not_stored():
    memory = DirectionalSetupMemory()
    assert memory.observe(ev(1,symbol="FINNIFTY"),now_ns=S)["reason"] == "WRONG_UNIVERSE"
