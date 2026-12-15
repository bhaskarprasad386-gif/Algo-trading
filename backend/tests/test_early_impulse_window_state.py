import json
import pytest

from app.scanner.early_impulse_history_process import HistoryEngine,MAX_RECORDS
from app.scanner.early_impulse_window_state import export_window_state,decode_window_state
from tests.test_early_impulse_history_process import SETUP,events


def consume(engine,rows):
    output=[]
    for i in range(0,len(rows),MAX_RECORDS):
        output.extend(engine.consume(rows[i:i+MAX_RECORDS]))
    return output


def wire(engine):
    state=export_window_state(engine.runner)
    raw=json.dumps(state,allow_nan=False,separators=(",",":"))
    assert len(raw.encode())<512*1024
    return json.loads(raw)


@pytest.mark.parametrize("split",[0,1,8,36,120,143,144,145,200,287])
def test_window_component_roundtrip_continuation(split):
    rows=events()
    baseline,restored=HistoryEngine(),HistoryEngine()
    for engine in (baseline,restored):
        engine.setup(**SETUP)
        consume(engine,rows[:split])
    # Replay supplies all OTHER component state. This test replaces only
    # the quote window component, not a full engine checkpoint.
    state=wire(baseline)
    component=decode_window_state(state,setup=dict(SETUP,generation=baseline.generation),
                                  mono=baseline.clocks[0],wall=baseline.clocks[1])
    for key,value in component.items():
        setattr(restored.runner,"_"+key,value)
    assert wire(restored)==state
    assert consume(restored,rows[split:])==consume(baseline,rows[split:])
    assert wire(restored)==wire(baseline)


@pytest.mark.parametrize("fault",["generation","receive","quote","aligned","segment","basis","option"])
def test_invalid_window_state_rejected_without_mutating_source(fault):
    engine=HistoryEngine()
    engine.setup(**SETUP)
    consume(engine,events()[:36])
    original=wire(engine)
    state=wire(engine)
    key=next(iter(state["history"]))
    if fault=="generation":state["generation"]+=1
    elif fault=="receive":state["received"][key]+=1
    elif fault=="quote":state["history"][key][0]["price"]=float("nan")
    elif fault=="aligned":state["aligned"][-1][key]["price"]+=1
    elif fault=="segment":state["segments"][key]+=1
    elif fault=="basis":state["basis_computations"]=0
    else:state["options"]["wrong"]={}
    with pytest.raises(ValueError):
        decode_window_state(state,setup=SETUP,mono=engine.clocks[0],wall=engine.clocks[1])
    assert wire(engine)==original


def test_selected_pair_state_and_invalid_refresh_reason_roundtrip():
    from app.market_data.contracts import InstrumentKey,InstrumentType,MarketDataRecord,OptionType
    from tests.test_early_impulse_history_process import BASE
    ce,pe=InstrumentKey("NFO","NFO","ce"),InstrumentKey("NFO","NFO","pe")
    pair=dict(underlying="NIFTY",strike=26000.,expiry="2026-12-15",expiry_type="WEEKLY",
              ce_key=ce.value,pe_key=pe.value)
    setup=dict(SETUP,selection=pair)
    engine=HistoryEngine()
    engine.setup(**setup)
    consume(engine,events()[:30])
    for n,key,side in ((31,ce,OptionType.CALL),(32,pe,OptionType.PUT)):
        mono=n*1000000
        stamp=BASE+n*100000000
        r=MarketDataRecord(key,side.value,InstrumentType.OPTION,stamp,
            exchange_timestamp_ns=stamp,received_at_monotonic_ns=mono,received_at_wall_ns=stamp,
            underlying="NIFTY",strike=26000.,expiry=pair["expiry"],expiry_type="WEEKLY",
            option_type=side,ltp=100.,bid=99.95,ask=100.05,bid_qty=100,ask_qty=90,
            volume=1000,oi=500,provider_session_id="s1")
        engine.consume([dict(sequence=n,generation=1,mono=mono,wall=stamp,record=r.as_dict())])
    state=wire(engine)
    component=decode_window_state(state,setup=setup,mono=engine.clocks[0],wall=engine.clocks[1])
    assert component["option_quotes"]==state["options"]
    assert len(component["option_quotes"])==2
    state["options"][ce.value]["consumer_generation"]=2
    with pytest.raises(ValueError):
        decode_window_state(state,setup=setup,mono=engine.clocks[0],wall=engine.clocks[1])
