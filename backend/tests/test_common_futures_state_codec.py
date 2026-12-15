import json
from dataclasses import replace
import pytest

from app.scanner.common_futures_pressure import FuturesPressureLane
from app.scanner.common_futures_state_codec import export_pressure_state,restore_pressure_state
from tests.test_common_futures_pressure import ID,obs


def trace():
    return [
        obs(1),obs(2,101.,1010,100.,102.,20.,5.),
        obs(3,102.,1030,101.,103.,30.,4.),
        obs(4,101.,1060,100.,102.,4.,30.,oi=480),
        obs(5,100.,1090,99.,101.,3.,40.),
        obs(6,99.,1120,98.,100.,3.,40.,source_ns=5*10**9),
        obs(7,99.,1120,98.,100.,3.,40.,source_ns=1),
        obs(8,98.,1140,97.,99.,4.,30.,oi=470),
        obs(9,volume=1160,aq=None),
        obs(10,volume=10),obs(11,volume=None),
        obs(12,101.,20,100.,102.,20.,5.,oi=None),
        obs(13,102.,40,101.,103.,30.,4.,oi=510),
        obs(14,103.,60,102.,104.,35.,3.,oi=520),
    ]


def wire(state):
    raw=json.dumps(state,allow_nan=False,separators=(",",":"))
    assert len(raw.encode())<4096
    return json.loads(raw)


@pytest.mark.parametrize("split",range(15))
def test_compact_pressure_roundtrip_exact_future_outputs(split):
    rows=trace()
    baseline=FuturesPressureLane(ID)
    for row in rows[:split]:
        baseline.observe(row)
    restored=restore_pressure_state(wire(export_pressure_state(baseline)),expected_identity=ID)
    assert wire(export_pressure_state(restored))==wire(export_pressure_state(baseline))
    for row in rows[split:]:
        assert restored.observe(row)==baseline.observe(row)
        assert wire(export_pressure_state(restored))==wire(export_pressure_state(baseline))


@pytest.mark.parametrize("fault",["identity","version","extra","nan","bool","book","anchor","candidate","streak"])
def test_compact_invalid_state_fails_closed(fault):
    lane=FuturesPressureLane(ID)
    for row in trace()[:3]:lane.observe(row)
    original=wire(export_pressure_state(lane))
    bad=wire(original)
    if fault=="identity":bad["identity"]["generation"]="other"
    elif fault=="version":bad["contract"]="other"
    elif fault=="extra":bad["extra"]=0
    elif fault=="nan":bad["pressure"]["flow"]=float("nan")
    elif fault=="bool":bad["evidence"]["sequence"]=True
    elif fault=="book":bad["evidence"]["previous"]["book"][0]=0
    elif fault=="anchor":bad["evidence"]["oi_anchor"][2]=10**19
    elif fault=="candidate":bad["pressure"]["candidate"]=0
    else:bad["pressure"]["streak"]=256
    with pytest.raises(ValueError):
        restore_pressure_state(bad,expected_identity=ID)
    assert wire(export_pressure_state(lane))==original
    with pytest.raises(ValueError):
        restore_pressure_state(original,expected_identity=replace(ID,trading_session="2026-12-12"))
