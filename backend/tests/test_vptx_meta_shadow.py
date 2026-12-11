"""Causal structure/auction policy tests; no production orders or sockets."""
import pytest

from app.scanner.vptx_meta_shadow import Auction, MetaPolicy, multiscale
from app.scanner.vptx_microstructure_shadow import MicrostructureStudy
from tests.test_vptx_microstructure_shadow import setup, evidence


@pytest.mark.parametrize("direction,side",[("BUY",1),("SELL",-1)])
def test_disjoint_scales_distinguish_recovery_from_continuation(direction,side):
    prices=[200-i*.2 for i in range(88)]
    recover=prices+[prices[-1]+.2*i for i in range(1,9)]
    continue_=prices+[prices[-1]-.2*i for i in range(1,9)]
    def rows(p):
        return [{"price":x if side==1 else 400-x} for x in p]
    assert multiscale(rows(recover[:-1]))=={}
    view=multiscale(rows(recover))[direction]
    assert view["prior_adverse"] and view["recovery"]
    assert not view["persistent_continuation"]
    view=multiscale(rows(continue_))[direction]
    assert view["persistent_continuation"] and not view["recovery"]


@pytest.mark.parametrize("side",[1,-1])
def test_two_distinct_failed_attacks_not_two_ticks(side):
    a=Auction()
    def observe(p):
        return a.observe(p if side==1 else 200-p,100,1,side)
    assert observe(99)["attack_active"]
    assert observe(98.5)["failures"]==0
    assert observe(100)["failures"]==1
    assert observe(100.2)["failures"]==1
    assert observe(99)["attack_active"]
    view=observe(100)
    assert view["failures"]==2 and view["weakening"]
    assert observe(105)["failures"]==0


def test_meta_policy_missing_or_continuing_structure_does_not_qualify():
    p=MetaPolicy(("NIFTY","BANKNIFTY"))
    e={"continuation":False,"quote_pressure_agreement":True}
    assert not p.gate("NIFTY","BUY",e)
    e["structure"]={"prior_adverse":True,"recovery":True,"persistent_continuation":True}
    assert not p.gate("NIFTY","BUY",e)
    e["structure"]["persistent_continuation"]=False
    assert p.gate("NIFTY","BUY",e)
    assert not p.gate("NIFTY","BUY",{**e,"quote_pressure_agreement":None})
    assert not p.gate("NIFTY","BUY",{**e,"auction":{"attack_active":True}})
    assert not p.report()["BANKNIFTY"]


def test_parallel_policies_have_independent_episode_flags_and_outcomes():
    symbols=("NIFTY",)
    baseline=MicrostructureStudy(symbols,4)
    meta=MicrostructureStudy(symbols,4,policy=MetaPolicy(symbols))
    memory={"BUY":{}}
    e=evidence()
    e["structure"]={"prior_adverse":True,"recovery":True,"persistent_continuation":False}
    args=(memory,[setup()],[],{"BUY":e},lambda *x:None)
    for study in (baseline,meta):
        study.observe("NIFTY",100,99.5,*args)
        study.observe("NIFTY",102,100,*args)
    assert memory["BUY"]["microstructure_emitted"] and memory["BUY"]["meta_emitted"]
    for study in (baseline,meta):
        c=study.report()["cohorts"]
        buy=next(x for x in c if x["route"]=="SWEEP_RECLAIM" and x["direction"]=="BUY")
        assert buy["opportunities"]==buy["target_first"]==1
