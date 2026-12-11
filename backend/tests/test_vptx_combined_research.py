import json
from hashlib import sha256
import pytest
from app.scanner.vptx_combined_research import combined_candidates,combined_entry_reason,CombinedScanner
from app.scanner.vptx_actual_outcomes import ObserverScanner,replay_outcomes
from app.scanner.vptx_early_entry import early_candidates
from app.scanner.vptx_live_worker import LiveScanner
from tests.test_vptx_adaptive_research import interval
from tests.test_vptx_live_worker import NOW
from benchmarks.benchmark_vptx_incremental import make_frames

@pytest.mark.parametrize("length",[37,150])
def test_combined_deterministic_preserves_default_and_mandatory_gates(length):
    ticks=[interval(25000+i*.2,10,0) for i in range(length)]
    before=early_candidates(ticks)
    rows=combined_candidates(ticks)
    assert len(rows)==6
    assert rows==combined_candidates(ticks)
    assert early_candidates(ticks)==before==LiveScanner()._entry_candidates(ticks)
    assert all(c["setup_ready"]== (not c["arm_blockers"]) for c in rows)
    assert not any(c["setup_ready"] for c in rows)
    assert all(not c["order_routing_enabled"] for c in rows)

@pytest.mark.parametrize("side",[1,-1])
def test_alternative_routes_preserve_frozen_scale_and_retest_trade_requirement(side):
    def p(x): return 100+side*x
    a=dict(unit=1,micro_pivot=p(1),pivot_margin=.25,entry_limit=p(3),
           invalidation_price=p(-1),extreme_price=p(0),calibration={},
           armed_pressure={"absorption":True,"failed_continuation":True})
    c=dict(unit=1,control_shift=False,pressure={"state":"PARTIAL"},
           quote_anticipation={"qualified":True,"spread":.2},
           spot_led_transfer={"qualified":True})
    assert combined_entry_reason(c,a,side*p(1),side)=="SPOT_LED_TRANSFER_RESEARCH"
    assert combined_entry_reason({**c,"spot_led_transfer":{}},a,side*p(1),side)=="QUOTE_ANTICIPATION_RESEARCH"
    assert combined_entry_reason({**c,"unit":2},a,side*p(1),side) is None
    assert combined_entry_reason({**c,"pressure":{"state":"ADVERSE_PRESSURE"}},a,side*p(1),side) is None
    retest={**a,"calibration":{"retest_research":{"old_arm_signal_id":"old"}}}
    assert combined_entry_reason(c,retest,side*p(1),side) is None
    assert combined_entry_reason({**c,"control_shift":True},retest,side*p(2),side)=="BASELINE_ARMED"

def test_combined_replay_runs_identical_frames_and_preserves_accounting(tmp_path):
    raw=b"".join(json.dumps(f).encode()+b"\n" for f in make_frames())
    path=tmp_path/"combined.jsonl"
    path.write_bytes(raw)
    r=replay_outcomes(path,sha256(raw).hexdigest(),"synthetic",research_policy="combined_reversal")
    assert r["paired_forward_observations"]>0
    assert r["combined_spot_context_enabled"]
    assert not r["advanced_entry_enabled"] and not r["orders_enabled"] and not r["external_notifications_sent"]
    assert not r["production_accuracy_certified"]
    assert set(r["unified_arbitration"]["counts"])=={"BASELINE","COMBINED_REVERSAL"}
    assert all(c["policy"] in {"BASELINE","COMBINED_REVERSAL"} for c in r["cohorts"])
    s=ObserverScanner(False,research_policy="combined_reversal")
    assert s.retest_enabled and s.spot_led and s._entry_candidates is combined_candidates
    for f in make_frames(): s.frame(f)
    assert s._entry_candidates is combined_candidates
    assert CombinedScanner().retest_enabled
