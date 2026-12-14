"""Confirmation checkpoint qualification; no live alert authority."""
import json
from datetime import datetime, timedelta
import pytest
from app.scanner.early_impulse_lifecycle import ImpulseLifecycle
from app.scanner.early_impulse_signal_store import EarlyImpulseSignalStore
from app.scanner.early_impulse_publication_state import (
    export_lifecycle_state,restore_lifecycle_state,export_store_state,restore_store_state,
)
from app.scanner.early_impulse_engine_state import export_engine_state,restore_engine_state
from app.scanner.early_impulse_history_process import HistoryEngine,MAX_RECORDS
from app.scanner.early_impulse_structure import prior_week,IST
from tests.test_early_impulse_history_process import SETUP,events
from tests.test_early_impulse_confirmation import sample,evaluate_confirmation

def wire(s):
    return json.loads(json.dumps(s,allow_nan=False))

def test_candidate_and_store_recovery_never_revert_to_score():
    f,p,oi=sample()
    a=evaluate_confirmation(dict(score=0,features={}),f,p,"NIFTY",oi)
    assert a["eligible"]
    h=ImpulseLifecycle(confirmation_only=True)
    h.bind("SPOT")
    h.observe_spot(a["entry"])
    assert not h.evaluate(a)
    state=wire(export_lifecycle_state(h))
    with pytest.raises(ValueError):
        restore_lifecycle_state(state,expected_identity="SPOT")
    recovered=restore_lifecycle_state(state,expected_identity="SPOT",confirmation_only=True)
    price=a["entry"]+6
    b=dict(a,entry=price,target_1=price+18,invalidation=price-12)
    for obj in (h,recovered):
        obj.observe_spot(price)
        assert not obj.evaluate(b)
        assert obj.evaluate(dict(b,pressure_sequence=11))
    assert wire(export_lifecycle_state(h))==wire(export_lifecycle_state(recovered))
    store=EarlyImpulseSignalStore(confirmation_only=True)
    assert store.publish(dict(a,underlying="NIFTY",feed_epoch=1),now=1)
    saved=wire(export_store_state(store,confirmation_only=True))
    with pytest.raises(ValueError):
        restore_store_state(saved,expected_epoch=1)
    restored=restore_store_state(saved,expected_epoch=1,confirmation_only=True)
    assert wire(export_store_state(restored,confirmation_only=True))==saved

def setup_candidate():
    trading=datetime.fromtimestamp(SETUP["wall"]/1e9,IST).date()
    first,last=prior_week(trading)
    friday=first+timedelta(days=4)
    row=dict(previous_high=27000,previous_low=25000,weekly_high=28000,weekly_low=24000)
    context=dict(contract="impulse-prior-structure-v1",source="NSE_AUTHORIZED_EOD",
        for_session=trading.isoformat(),previous_session=friday.isoformat(),
        weekly_first_session=first.isoformat(),weekly_last_session=friday.isoformat(),
        weekly_observations=5,indices={"NIFTY":row,"BANKNIFTY":dict(row)})
    return dict(SETUP,confirmation_only=True,structure_context=context)

def consume(engine,rows):
    out=[]
    for start in range(0,len(rows),MAX_RECORDS):
        out.extend(engine.consume_sequenced(rows[start:start+MAX_RECORDS]))
    return out

@pytest.mark.parametrize("split",[0,36,143,145,200])
def test_detached_confirmation_checkpoint_continuation(split):
    setup=setup_candidate()
    rows=[dict(row,journal_sequence=row["sequence"]+100) for row in events()]
    a=HistoryEngine()
    a.setup(**setup)
    consume(a,rows[:split])
    saved=wire(export_engine_state(a,setup=setup))
    with pytest.raises(ValueError):
        restore_engine_state(saved,setup=SETUP)
    b=restore_engine_state(saved,setup=setup)
    assert b.runner._confirmation_only and not b.snapshot()["live_alert_authority"]
    assert wire(export_engine_state(b,setup=setup))==saved
    assert consume(b,rows[split:])==consume(a,rows[split:])
    assert wire(export_engine_state(b,setup=setup))==wire(export_engine_state(a,setup=setup))


@pytest.mark.parametrize("fault",["legacy","missing_gate","score","watermark","false_ready"])
def test_confirmation_result_corruption_rejected(fault):
    from app.scanner.early_impulse_publication_state import _pack,_unpack
    setup=setup_candidate()
    engine=HistoryEngine()
    engine.setup(**setup)
    rows=[dict(row,journal_sequence=row["sequence"]+100) for row in events()]
    consume(engine,rows[:36])
    saved=wire(export_engine_state(engine,setup=setup))
    result=_unpack(saved["last_result"])
    assert result["decision_policy"]=="CONFIRMATION_ONLY_V1"
    if fault=="legacy":result.pop("decision_policy")
    elif fault=="missing_gate":result["confirmation_gates"].pop("oi")
    elif fault=="score":result["score"]=100
    elif fault=="watermark":result["pressure_sequence"]=0
    else:result["publication_ready"]=True
    saved["last_result"]=_pack(result)
    with pytest.raises(ValueError):
        restore_engine_state(saved,setup=setup)
