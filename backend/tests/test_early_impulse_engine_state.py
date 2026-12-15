import json
import pytest

from app.scanner.early_impulse_provider_session import ProviderSessionFence,SessionDecision
from app.scanner.early_impulse_provider_state import export_provider_state,restore_provider_state
from app.scanner.early_impulse_engine_state import export_engine_state,restore_engine_state
from app.scanner.early_impulse_history_process import HistoryEngine,MAX_RECORDS
from tests.test_early_impulse_history_process import SETUP,events


def wire(value):
    return json.loads(json.dumps(value,allow_nan=False))


def test_provider_roundtrip_retains_retired_ids_floor_and_exhaustion():
    f=ProviderSessionFence(("spot","future","cross"))
    assert f.observe("spot","a",100)==SessionDecision.ACCEPT
    assert f.observe("future","a",101)==SessionDecision.ACCEPT
    assert f.observe("future",None,102)==SessionDecision.ACCEPT
    assert f.observe("future","b",104)==SessionDecision.CHANGED
    r=restore_provider_state(wire(export_provider_state(f)),expected_keys=("spot","future","cross"),
                             maximum_receive_ns=104)
    rows=[("spot","a",103),("future","a",105),("future","b",105),
          ("future",None,106),("cross","c",107)]
    rows.extend(("future",f"s{i}",108+i) for i in range(65))
    for row in rows:
        assert r.observe(*row)==f.observe(*row)
        assert export_provider_state(r)==export_provider_state(f)
    assert f.exhausted
    r=restore_provider_state(wire(export_provider_state(f)),expected_keys=("spot","future","cross"),
                             maximum_receive_ns=1000)
    assert r.observe("spot","a",1001)==SessionDecision.EXHAUSTED


@pytest.mark.parametrize("fault",["floor","current_retired","duplicate","key","exhausted"])
def test_bad_provider_state_rejected(fault):
    f=ProviderSessionFence(("spot",))
    f.observe("spot","a",10)
    f.observe("spot","b",20)
    s=export_provider_state(f)
    if fault=="floor":s["floor_ns"]=21
    elif fault=="current_retired":s["states"]["spot"]["retired"]=["b"]
    elif fault=="duplicate":s["states"]["spot"]["retired"]=["a","a"]
    elif fault=="key":s["keys"]=["future"]
    else:s["exhausted"]=True
    with pytest.raises(ValueError):
        restore_provider_state(s,expected_keys=("spot",),maximum_receive_ns=20)


def consume(engine,rows):
    result=[]
    for i in range(0,len(rows),MAX_RECORDS):
        result.extend(engine.consume_sequenced(rows[i:i+MAX_RECORDS]))
    return result


@pytest.mark.parametrize("split",[0,1,8,36,120,143,144,145,200,287])
def test_fresh_engine_restore_no_prefix_replay_exact_continuation(split):
    rows=[dict(row,journal_sequence=row["sequence"]+100) for row in events()]
    a=HistoryEngine()
    a.setup(**SETUP)
    consume(a,rows[:split])
    saved=wire(export_engine_state(a,setup=SETUP))
    b=restore_engine_state(saved,setup=SETUP)
    assert b is not a and b.runner is not a.runner
    assert wire(export_engine_state(b,setup=SETUP))==saved
    assert consume(b,rows[split:])==consume(a,rows[split:])
    assert wire(export_engine_state(b,setup=SETUP))==wire(export_engine_state(a,setup=SETUP))
    assert not b.snapshot()["live_alert_authority"]


@pytest.mark.parametrize("fault",["config","clock","journal","count","pressure","result"])
def test_engine_state_corruption_fails_closed(fault):
    a=HistoryEngine()
    a.setup(**SETUP)
    consume(a,[dict(row,journal_sequence=row["sequence"]+100) for row in events()[:36]])
    state=wire(export_engine_state(a,setup=SETUP))
    if fault=="config":state["config"]="wrong"
    elif fault=="clock":state["clocks"][0]=0
    elif fault=="journal":state["journal_sequence"]=1
    elif fault=="count":state["option_records"]=100
    elif fault=="pressure":state["pressure"]["identity"]["generation"]="other"
    else:state["last_result"]=["object",[]]
    with pytest.raises(ValueError):
        restore_engine_state(state,setup=SETUP)
