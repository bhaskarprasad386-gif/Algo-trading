"""Indicator-only restart recovery with source identity and continuity proof."""
from copy import deepcopy
import json

import pytest

from app.scanner import vptx_candle_checkpoint as cp
from app.scanner.vptx_live_advanced import AdvancedEntry
from app.scanner.vptx_live_mailbox import write_snapshot
from app.scanner.vptx_live_worker import WorkerRuntime
from tests.test_vptx_live_worker import NOW, frame, row, state


def ring(count=35):
    return [{**row(NOW+i*60_000, 25000 + (i%7)*.5, volume=1000+i*20),
             "ordinal":i+1} for i in range(count)]


def setup():
    rows=ring()
    a=AdvancedEntry()
    for r in rows[:30]:
        a.observe(r["price"], cp.source_ms(r))
    entry=cp.capture(a,"generation",rows[29],rows[29])
    assert entry is not None
    return rows, entry


def test_restore_matches_uninterrupted_indicator_math_but_not_episode():
    rows, entry=setup()
    restored=cp.restore(entry,"generation",rows[25:],rows[-1])
    assert restored is not None
    continuous=AdvancedEntry()
    for r in rows:
        continuous.observe(r["price"], cp.source_ms(r))
    assert restored.latest==continuous.latest
    assert list(restored.candle.closes)==list(continuous.candle.closes)
    assert list(restored.candle.widths)==list(continuous.candle.widths)
    assert restored.candle.avg==continuous.candle.avg
    assert restored.candle.memory=={}
    assert restored.snapshot()["status"]=="READY"
    assert restored.snapshot()["recovery_status"]=="RESTORED_CONTIGUOUS_INDICATORS"


@pytest.mark.parametrize("fault",["generation","contract","gap","eviction","revision","day","bad_state","bad_anchor"])
def test_invalid_continuity_or_state_never_restores(fault):
    rows,entry=setup()
    rows=deepcopy(rows)
    generation="generation"
    if fault=="generation":
        generation="different"
    elif fault=="contract":
        rows[-1]["key"]="different"
    elif fault=="gap":
        del rows[31]
    elif fault=="eviction":
        rows=rows[30:]
    elif fault=="revision":
        rows[31]["timestamp_ns"]=rows[30]["timestamp_ns"]-1
    elif fault=="day":
        rows[-1]["timestamp_ns"]+=86_400_000_000_000
    elif fault=="bad_state":
        entry["widths"]=[-1]
    elif fault=="bad_anchor":
        rows[29]["price"]+=1
    assert cp.restore(entry,generation,rows,rows[-1]) is None


def test_checkpoint_roundtrip_and_corrupt_or_oversized_file(tmp_path):
    _,entry=setup()
    path=tmp_path/"state.json"
    cp.save(path,{"NIFTY":entry})
    assert cp.load(path)=={"NIFTY":entry}
    envelope=json.loads(path.read_text())
    envelope["payload"]["symbols"]["NIFTY"]["close"]+=1
    path.write_text(json.dumps(envelope))
    assert cp.load(path)=={}
    path.write_text("x"*(cp.MAX_BYTES+1))
    assert cp.load(path)=={}


def test_worker_restart_restores_from_existing_ring_no_retroactive_alerts(tmp_path):
    rows=ring()
    feed,result,path=(tmp_path/n for n in ("feed.json","result.json","state.json"))
    first=frame(NOW)
    first["arrivals"]={"NIFTY":{"future":rows[:30]}}
    first["tapes"]["NIFTY"]["future"]=rows[:30]
    now=cp.source_ms(rows[29])
    first["published_at_ms"]=now
    write_snapshot(feed,first)
    runtime=WorkerRuntime(feed,result,advanced_entry=True,checkpoint_path=path)
    assert runtime.cycle(now)
    assert cp.load(path)["NIFTY"]["ordinal"]==30
    second=deepcopy(first)
    second["arrivals"]["NIFTY"]["future"]=rows[25:]
    second["tapes"]["NIFTY"]["future"]=rows[25:]
    now=cp.source_ms(rows[-1])
    second["published_at_ms"]=now
    write_snapshot(feed,second)
    restarted=WorkerRuntime(feed,result,advanced_entry=True,checkpoint_path=path)
    assert restarted.cycle(now)
    out=json.loads(result.read_text())
    item=state(out)
    assert item["advanced_context"]["status"]=="READY"
    assert item["advanced_context"]["recovery_status"]=="RESTORED_CONTIGUOUS_INDICATORS"
    assert out["notification_stream"]["last_ordinal"]==0
    assert out["owns_broker_websocket"] is out["order_routing_enabled"] is False
    assert out["runtime_health"]["candle_checkpoint_failures"]==0


def test_checkpoint_write_failure_does_not_block_live_publication(tmp_path):
    feed,result=(tmp_path/n for n in ("feed.json","result.json"))
    write_snapshot(feed,frame())
    runtime=WorkerRuntime(feed,result,advanced_entry=True,
                          checkpoint_path=tmp_path/"missing"/"state.json")
    assert runtime.cycle(NOW)
    assert result.exists()
    assert runtime.checkpoint_failures==1
