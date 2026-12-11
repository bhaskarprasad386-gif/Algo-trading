import pytest
from collections import Counter
from app.scanner.vptx_arbitration_research import arbitrate,record_decision,assert_accounting
from app.scanner.vptx_actual_outcomes import OutcomeStudy,HORIZONS
from tests.test_vptx_live_worker import NOW

def entry(pattern="V_REVERSAL",side="BUY"):
    sign=1 if side=="BUY" else -1
    return dict(pattern=pattern,direction=side,reference_price=100,
                invalidation_price=100-sign*2,entry_limit=100+sign*3,route="BASELINE_ARMED")

@pytest.mark.parametrize("side",["BUY","SELL"])
def test_correlated_patterns_one_fixed_representative(side):
    entries=[entry("V_REVERSAL",side),entry("SWING_EXHAUSTION",side),entry("COMPRESSION_REVERSAL",side)]
    d=arbitrate(entries,100)
    assert d["status"]=="CORRELATED_GROUP"
    assert d["selected"]["representative_pattern"]=="SWING_EXHAUSTION"
    assert d["selected"]["invalidation_price"]==entries[1]["invalidation_price"]
    assert arbitrate(list(reversed(entries)),100)==d
    assert entries[0]["pattern"]=="V_REVERSAL"
    c=Counter()
    record_decision(c,d)
    assert c["raw_entries"]==3 and c["selected_entries"]==1 and c["correlated_duplicates_removed"]==2
    assert_accounting(c)

def test_opposing_actual_entries_abstain_not_vote():
    d=arbitrate([entry("V_REVERSAL"),entry("COMPRESSION_REVERSAL"),entry("SWING_EXHAUSTION","SELL")],100)
    assert d["status"]=="OPPOSITE_DIRECTION_CONFLICT" and d["selected"] is None
    c=Counter()
    record_decision(c,d)
    assert c["abstained_raw_entries"]==3
    assert_accounting(c)

@pytest.mark.parametrize("changes",[{"reference_price":99},{"entry_limit":99},{"invalidation_price":100},
                                    {"pattern":"UNKNOWN"},{"invalidation_price":float("nan")}])
def test_invalid_entry_never_selected(changes):
    d=arbitrate([{**entry(),**changes}],100)
    assert d["status"]=="INVALID_EVIDENCE" and d["selected"] is None

def test_duplicate_pattern_is_invalid_and_empty_is_not_conflict():
    assert arbitrate([entry(),entry()],100)["status"]=="INVALID_EVIDENCE"
    assert arbitrate([],100)["status"]=="NO_ENTRY"

@pytest.mark.parametrize("side",["BUY","SELL"])
def test_unified_first_touch_is_one_outcome_not_three(side):
    d=arbitrate([entry(p,side) for p in ("SWING_EXHAUSTION","COMPRESSION_REVERSAL","V_REVERSAL")],100)
    s=OutcomeStudy()
    s.observe("NIFTY",NOW,100,[d["selected"]],[])
    s.observe("NIFTY",NOW+1,102 if side=="BUY" else 98,[],[])
    r=s.report()["cohorts"]
    assert len(r)==len(HORIZONS)
    assert all(c["entries"]==c["target_first"]==1 for c in r)

def test_uncertain_group_censored_without_dropping_raw_accounting():
    d=arbitrate([entry()],100)
    c=Counter()
    record_decision(c,d,"ACCEPTED_GAP")
    assert c["uncertain_raw_entries"]==1
    assert_accounting(c)
    s=OutcomeStudy()
    s.observe("NIFTY",NOW,100,[d["selected"]],[],"ACCEPTED_GAP")
    assert all(x["censored"]==1 and x["target_first"]==0 for x in s.report()["cohorts"])
