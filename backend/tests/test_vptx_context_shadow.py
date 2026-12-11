"""Causal cross-market and volume context tests."""
import pytest

from app.scanner.vptx_context_shadow import (
    ContextPolicy, contexts, oi_context, spot_context, volume_context,
)
from app.scanner.vptx_meta_shadow import MetaPolicy
from app.scanner.vptx_microstructure_shadow import MicrostructureStudy
from tests.test_vptx_microstructure_shadow import setup, evidence


def row(i,p,kind="future",oi=100):
    return {"price":p,"timestamp_ns":(i+1)*1_000_000_000,
            "key":kind,"session":"provider:3:"+("2" if kind=="future" else "0")+":1",
            "oi":oi}


def tape(side=1):
    prices=[100-i for i in range(8)]+[92+i for i in range(8)]
    fut=[row(i,200+side*(p-100)) for i,p in enumerate(prices)]
    spot=[row(i,100+side*(p-100),"index") for i,p in enumerate(prices)]
    return fut,spot


@pytest.mark.parametrize("direction,side",[("BUY",1),("SELL",-1)])
def test_asof_agreement_excludes_future_spot_observations(direction,side):
    fut,spot=tape(side)
    original=spot_context(fut,spot)
    assert original["quality"]=="ASOF_SNAPSHOT_CONTEXT"
    assert spot_context(fut,spot+[row(16,999,"index")])==original
    ticks=[{"volume_known":True,"volume_delta":1} for _ in fut[1:]]
    assert contexts(fut,spot,ticks)[direction]["relation"]=="AGREEMENT"
    opposite=[row(i,100-side*i,"index") for i in range(16)]
    assert contexts(fut,opposite,ticks)[direction]["relation"]=="SPOT_ADVERSE"


def test_missing_sparse_or_other_epoch_spot_is_unknown_not_adverse():
    fut,spot=tape()
    assert spot_context(fut,[])["quality"]=="UNAVAILABLE"
    assert spot_context(fut,spot[:2])["quality"]=="INSUFFICIENT_DISTINCT_SPOT_ENDPOINTS"
    foreign=[{**r,"session":"foreign:3:0:1"} for r in spot]
    assert spot_context(fut,foreign)["quality"]=="PROVIDER_MISMATCH"


def test_bounded_vwap_proxy_and_missing_volume():
    rows=[row(0,100),row(1,101),row(2,103)]
    ticks=[{"volume_known":True,"volume_delta":1},{"volume_known":True,"volume_delta":3}]
    assert volume_context(rows,ticks)["vwap_proxy"]==102.5
    assert volume_context(rows,[ticks[0],{"volume_known":False,"volume_delta":0}])["quality"]=="PARTIAL_VOLUME"
    assert volume_context(rows,[])["quality"]=="UNAVAILABLE"


@pytest.mark.parametrize("price,oi,state",[
    (101,110,"LONG_BUILDUP_PROXY"),(101,90,"SHORT_COVERING_PROXY"),
    (99,110,"SHORT_BUILDUP_PROXY"),(99,90,"LONG_UNWINDING_PROXY"),
])
def test_oi_change_uses_distinct_update_not_repeated_oi(price,oi,state):
    rows=[row(0,100),row(1,price,oi=oi),row(2,200,oi=oi)]
    assert oi_context(rows)["state"]==state
    assert oi_context([row(0,100),row(1,200)])["quality"]=="NO_OBSERVED_OI_CHANGE"


def test_cross_policy_blocks_only_observed_adverse_spot_not_missing_context():
    p=ContextPolicy(("NIFTY",))
    e=evidence()
    e["structure"]={"prior_adverse":True,"recovery":True,"persistent_continuation":False}
    assert p.gate("NIFTY","BUY",e)
    assert not p.gate("NIFTY","BUY",{**e,"market_context":{"relation":"SPOT_ADVERSE"}})
    assert p.gate("NIFTY","BUY",{**e,"market_context":{"relation":"AGREEMENT","oi_state":"UNKNOWN","location":"UNKNOWN"}})


def test_parallel_meta_variant_records_frozen_context_without_changing_baseline():
    symbols=("NIFTY",)
    meta=MicrostructureStudy(symbols,4,policy=MetaPolicy(symbols))
    context=MicrostructureStudy(symbols,4,policy=ContextPolicy(symbols))
    memory={"BUY":{}}
    e=evidence()
    e["structure"]={"prior_adverse":True,"recovery":True,"persistent_continuation":False}
    e["market_context"]={"relation":"SPOT_ADVERSE","location":"BELOW_PROXY","oi_state":"UNKNOWN"}
    args=(memory,[setup()],[],{"BUY":e},lambda *x:None)
    for s in (meta,context):
        s.observe("NIFTY",100,99.5,*args)
    assert memory["BUY"]["meta_emitted"] and not memory["BUY"].get("context_emitted")
    e["market_context"]["relation"]="AGREEMENT"
    for s in (meta,context):
        s.observe("NIFTY",102,100,*args)
    report=meta.report()
    assert report["market_context_outcomes"]["NIFTY"]["BUY:relation:SPOT_ADVERSE:TARGET_FIRST"]==1
    assert context.policy_name=="META_CROSS_MARKET"
