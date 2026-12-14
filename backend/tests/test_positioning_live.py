"""Four-regime scanner acceptance; synthetic evidence, never broker orders."""
from copy import deepcopy
from datetime import datetime
from zoneinfo import ZoneInfo
import json
import time

import pytest

from app.scanner.short_covering_long_unwinding.live_engine import (
    Lane, OIChanges, REGIMES, Setup, directional_scores, features, epoch,
    positioning, key, CAPACITY, OI_CAPACITY,
)
from app.scanner.short_covering_long_unwinding.live_worker import (
    PositioningScanner, Runtime, RESULT_MAX_BYTES,
)
from app.scanner.vptx_live_mailbox import SOURCE, write_snapshot, read_snapshot
from app.scanner.short_covering_long_unwinding import routes

BASE = int(datetime(2026,12,7,10,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1e9)
SYMBOLS = ("NIFTY","BANKNIFTY")


def row(i, p, *, oi=1000, symbol="NIFTY", kind="future", session="one", ordinal=None):
    stamp = BASE+i*100_000_000
    return {"key":f"{symbol}:{kind}", "session":session,
            "expiry":"2026-12-29" if kind=="future" else None,
            "canonical_ns":stamp,"timestamp_ns":stamp,"received_ns":stamp+1000,
            "sequence":i,"price":p,"oi":oi,"volume":1000+i*10,
            "bid":p-.05,"ask":p+.05,"bid_qty":200,"ask_qty":50,
            **({"ordinal":ordinal} if ordinal is not None else {})}


def frame(length=48):
    f = {"source":SOURCE,"version":1,"generation":"instance:1","enabled":True,
         "published_at_ms":BASE//1_000_000,"journal_path":None,"tapes":{},"arrivals":{}}
    for symbol in SYMBOLS:
        f["tapes"][symbol],f["arrivals"][symbol] = {},{}
        for kind in ("index","future"):
            base = 26000 if symbol=="NIFTY" else 60000
            rows = [row(i,base+i*.1+(30 if kind=="future" else 0),
                        oi=1000 if i<length-1 else 990,kind=kind,symbol=symbol) for i in range(length)]
            f["tapes"][symbol][kind] = rows[-180:]
            f["arrivals"][symbol][kind] = [{**r,"ordinal":i+1} for i,r in enumerate(rows)][-512:]
    return f


def append(f, r, symbol="NIFTY", kind="future", ordinal=None):
    tape = f["tapes"][symbol][kind]
    arrivals = f["arrivals"][symbol][kind]
    new_ordinal = ordinal if ordinal is not None else arrivals[-1]["ordinal"]+1
    arrivals[:] = (arrivals+[{**r,"ordinal":new_ordinal}])[-512:]
    tape[:] = sorted(tape+[r],key=key)[-180:]


def index(result,s="NIFTY"):
    return next(r for r in result["symbols"] if r["underlying"]==s)


@pytest.mark.parametrize("dp,doi,expected",[
    (10,-20,"SHORT_COVERING"),(-10,-20,"LONG_UNWINDING"),
    (10,20,"LONG_BUILD_UP"),(-10,20,"SHORT_BUILD_UP"),
    (0,20,None),(10,0,None),(10,None,None),(None,20,None),
])
def test_all_four_positioning_quadrants(dp,doi,expected):
    assert positioning(dp,doi)==expected


@pytest.mark.parametrize("direction,oi_direction,label",[
    (1,-1,"SHORT_COVERING"),(-1,-1,"LONG_UNWINDING"),
    (1,1,"LONG_BUILD_UP"),(-1,1,"SHORT_BUILD_UP"),
])
def test_oi_change_inference_survives_long_constant_period(direction,oi_direction,label):
    tracker=OIChanges()
    for i in range(1500):
        tracker.insert(row(i,26000+direction*i*.05,oi=1000))
    tracker.insert(row(1500,26000+direction*75,oi=1000+oi_direction*10))
    initial=tracker.evidence()
    assert initial["classification"]==label
    assert initial["price_delta"]==direction*75
    assert len(tracker.rows)<=OI_CAPACITY
    # Thousands of unchanged observations never invent a new OI print.
    for i in range(1501,3000):
        tracker.insert(row(i,26000+direction*i*.05,oi=1000+oi_direction*10))
    assert tracker.evidence()==initial


def test_late_oi_observation_revises_source_interval_not_latest():
    tracker=OIChanges()
    for i,price,oi in [(1,100,1000),(10,110,990),(20,111,990)]:
        tracker.insert(row(i,price,oi=oi))
    tracker.insert(row(5,105,oi=1000))
    assert tracker.evidence()["classification"]=="SHORT_COVERING"
    assert tracker.evidence()["source_ns"]==key(row(10,110))[0]
    assert tracker.evidence()["value"]==990


def test_bootstrap_both_indices_no_historical_alerts_no_repeated_calculations():
    scanner=PositioningScanner()
    f=frame()
    result=scanner.step(f)
    assert result["time_freshness_gate"] is False
    assert result["owns_broker_websocket"] is result["order_routing_enabled"] is False
    for symbol in SYMBOLS:
        r=index(result,symbol)
        assert r["status"]=="CALCULATED"
        assert set(r["regimes"])==set(REGIMES)
        assert r["positioning"]["classification"]=="SHORT_COVERING"
        assert r["recent_alerts"]==[]
    before=index(result)["evaluations"]
    f["published_at_ms"]+=24*3600*1000
    out=scanner.step(f,changed=False)
    assert index(out)["evaluations"]==before
    assert index(out)["positioning"]==index(result)["positioning"]


def test_every_forward_and_delayed_tick_calculates_without_age_gate():
    f=frame()
    scanner=PositioningScanner()
    old=index(scanner.step(f))
    for i in range(48,58):
        append(f,row(i,26040+i*.1,oi=990))
    # Publisher receipt time arbitrarily later is not a calculation gate.
    f["published_at_ms"]+=3*3600*1000
    r=index(scanner.step(f))
    assert r["lanes"]["future"]["observations"]==old["lanes"]["future"]["observations"]+10
    assert r["evaluations"]>=old["evaluations"]+10
    price=r["features"]["price"]
    late=row(15,26031.35,oi=1000)
    late["canonical_ns"]+=1; late["received_ns"]+=1
    append(f,late)
    rev=index(scanner.step(f))
    assert rev["lanes"]["future"]["late"]==1
    assert rev["features"]["price"]==price
    assert rev["evaluations"]>r["evaluations"]
    assert rev["recent_alerts"]==r["recent_alerts"]


def test_partial_quote_volume_reset_and_missing_oi_kept_as_price():
    f=frame(); scanner=PositioningScanner(); scanner.step(f)
    r=row(48,26045,oi=None);r.update(bid=None,ask=None,volume=1,bid_qty=None)
    append(f,r)
    data=index(scanner.step(f))
    assert data["status"]=="CALCULATED" and data["features"]["price"]==26045
    assert not data["features"]["quote_quality"]
    assert data["positioning"]["value"]==990
    assert data["features"]["imbalance"] is None


def test_contract_rollover_resets_only_affected_index():
    f=frame(); scanner=PositioningScanner(); scanner.step(f)
    r=row(48,26100,oi=2000,session="two");r.update(key="NIFTY:future:new",expiry="2027-01-26")
    f["tapes"]["NIFTY"]["future"]=[r];f["arrivals"]["NIFTY"]["future"]=[{**r,"ordinal":1}]
    result=scanner.step(f)
    assert index(result)["status"]=="WARMING_UP"
    assert index(result,"BANKNIFTY")["status"]=="CALCULATED"
    assert scanner.lanes[("NIFTY","future")].oi.evidence()["delta"] is None
    assert index(result)["recent_alerts"]==[]


def test_invalid_symbol_quarantine_does_not_interrupt_other_symbol():
    f=frame(); scanner=PositioningScanner();scanner.step(f)
    f["arrivals"]["NIFTY"]["index"][-1]["ordinal"]+=3
    result=scanner.step(f)
    assert index(result)["status"]=="INVALID_SHARED_TAPE"
    assert index(result,"BANKNIFTY")["status"]=="CALCULATED"
    assert scanner.step(f,changed=False)["input_status"]=="PARTIAL_FRAME"


def test_gap_no_retroactive_alert_and_explicit_unresolved_count():
    f=frame();scanner=PositioningScanner();scanner.step(f)
    # simulate ring replacement hiding accepted ordinals 49..59
    r=row(60,26100,oi=800)
    f["arrivals"]["NIFTY"]["future"]=[{**r,"ordinal":60}]
    f["tapes"]["NIFTY"]["future"].append(r)
    result=index(scanner.step(f))
    recovery=result["arrival_recovery"]["future"]
    assert recovery["missed"]==11 and recovery["unresolved"]==11
    assert result["recent_alerts"]==[]
    assert result["features"]["price"]==26100


def test_source_disabled_or_generation_change_fences_setup():
    f=frame();scanner=PositioningScanner();scanner.step(f)
    f["enabled"]=False
    assert index(scanner.step(f))["status"]=="NO_DATA"
    f["generation"]="new:2";f["enabled"]=True
    assert index(scanner.step(f))["recent_alerts"]==[]


def test_no_data_age_filter_in_state_machine_and_fixed_levels():
    setup=Setup()
    m={"price":100.0,"unit":.5,"high":101.0,"low":98.,"quote_quality":True,"regime":"BALANCED"}
    scores={1:{"score":65,"supporting_groups":3,"coverage":1},-1:{"score":8,"supporting_groups":0,"coverage":1}}
    oi={"classification":None,"source_ns":None}
    setup.step(m,scores,oi,BASE,actionable=True)
    assert setup.state=="PRE_IMPULSE" and setup.pivot==101
    m.update(price=101.2,high=110)
    oi={"classification":"SHORT_COVERING","source_ns":BASE+7200*10**9,"interval_start_ns":BASE,"price_delta":1.2,"delta":-10}
    setup.step(m,scores,oi,BASE+7200*10**9,actionable=True)
    assert setup.state=="TRIGGERED" and setup.pivot==101
    m["price"]=102
    setup.step(m,scores,oi,BASE+7201*10**9,actionable=True)
    assert setup.state=="ACTIVE"
    m.update(price=97,low=90)
    setup.step(m,scores,oi,BASE+7202*10**9,actionable=True)
    assert setup.state=="INVALIDATED" and setup.invalidation==98
    assert [x["state"] for x in setup.alerts]==["PRE_IMPULSE","TRIGGERED","ACTIVE","INVALIDATED"]


def test_no_late_entry_when_already_above_pivot_or_conflicting():
    setup=Setup()
    m={"price":102.0,"unit":.5,"high":101.0,"low":98.,"quote_quality":True,"regime":"BALANCED"}
    scores={1:{"score":65,"supporting_groups":3,"coverage":1},-1:{"score":8,"supporting_groups":0,"coverage":1}}
    oi={"classification":None,"source_ns":None}
    setup.step(m,scores,oi,BASE,actionable=True)
    assert setup.state=="PRESSURE_BUILDING" and not setup.alerts
    scores[-1]["score"]=60
    setup.step(m,scores,oi,BASE+1,actionable=True)
    assert setup.state=="CONFLICT" and not setup.alerts


def test_bounded_tape_and_oi_runs():
    lane=Lane();lane.reset(epoch(row(0,100)))
    for i in range(1000):
        lane.add(row(i,100+i*.1,oi=1000+i))
    assert lane.observations==1000 and len(lane.tape.rows)==CAPACITY
    assert len(lane.oi.rows)<=OI_CAPACITY
    lane.add(row(1,100.2))
    assert lane.late==1 and lane.outside_window==1


def test_runtime_atomic_mailbox_and_idle_no_recalculation(tmp_path):
    f=frame();feed=tmp_path/"tape.json";result=tmp_path/"result.json"
    write_snapshot(feed,f,max_bytes=2*1024*1024)
    runtime=Runtime(feed,result)
    assert runtime.cycle()
    first=read_snapshot(result,max_bytes=RESULT_MAX_BYTES)
    assert runtime.cycle()
    second=read_snapshot(result,max_bytes=RESULT_MAX_BYTES)
    assert index(first)["evaluations"]==index(second)["evaluations"]
    assert second["performance"]["reused_frames"]==1
    feed.write_text("{bad")
    assert runtime.cycle()
    failed=read_snapshot(result,max_bytes=RESULT_MAX_BYTES)
    assert index(failed)["status"]=="SOURCE_UNAVAILABLE"
    assert index(failed)["recent_alerts"]==[]


def test_api_generation_fence_age_diagnostic_only(tmp_path,monkeypatch):
    scanner=PositioningScanner()
    result=scanner.step(frame())
    result["published_at_ms"]=BASE//1_000_000
    path=tmp_path/"result.json";write_snapshot(path,result,max_bytes=RESULT_MAX_BYTES)
    monkeypatch.setattr(routes,"RESULT_PATH",path)
    monkeypatch.setattr(routes,"live_generation",lambda:"instance:1")
    monkeypatch.setattr(routes.time,"time_ns",lambda:BASE+7*3600*10**9)
    live=routes.live()
    assert live["scanner_active"] and not live["market_open"]
    assert live["worker_age_ms"]==7*3600*1000
    assert index(live)["status"]=="CALCULATED"
    monkeypatch.setattr(routes,"live_generation",lambda:"new:2")
    assert not routes.live()["scanner_active"]


def test_market_calendar_closed_weekend_and_holiday():
    for date,expected in [(datetime(2026,12,7,10),True),(datetime(2026,12,7,16),False),
                          (datetime(2026,12,25,10),False),(datetime(2026,12,6,10),False)]:
        assert routes.market_open(int(date.replace(tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1000)) is expected


def test_no_chase_on_missing_quote_and_price_overshoot():
    setup=Setup()
    m={"price":100.0,"unit":.5,"high":101.0,"low":98.,"quote_quality":True,"regime":"BALANCED"}
    scores={1:{"score":65,"supporting_groups":3,"coverage":1},-1:{"score":8,"supporting_groups":0,"coverage":1}}
    oi={"classification":None,"source_ns":None}
    setup.step(m,scores,oi,BASE,actionable=True)
    m.update(price=103,quote_quality=False)
    setup.step(m,scores,oi,BASE+1,actionable=True)
    assert setup.state=="MISSED"
    m.update(quote_quality=True,price=102.5)
    setup.step(m,scores,oi,BASE+2,actionable=True)
    assert not any(a["state"]=="TRIGGERED" for a in setup.alerts)


def test_spot_alignment_does_not_consume_future_source_observation():
    f=frame();scanner=PositioningScanner();scanner.step(f)
    # Spot advances past the futures frontier. It cannot create future lead
    # using information that was not present as-of the futures observation.
    existing=index(scanner.step(f))["features"]["spot_price"]
    append(f,row(100,30000,kind="index"),kind="index")
    out=index(scanner.step(f))
    assert out["features"]["spot_price"]==existing


def test_journal_gap_recovers_exact_count_only_and_no_retroactive_alert(tmp_path):
    import sqlite3
    def write_journal(path,rows):
        with sqlite3.connect(path) as db:
            db.execute("CREATE TABLE data_catalog(source,instrument,timeframe,timestamp_ns INTEGER,sequence INTEGER,payload_json)")
            db.execute("CREATE INDEX arrival_idx ON data_catalog(source,instrument,timeframe,sequence)")
            db.execute("CREATE INDEX anchor_idx ON data_catalog(source,instrument,timeframe,timestamp_ns)")
            for n,r in rows:
                payload={"provider_session_id":r["session"],"provider_sequence_number":r["sequence"],
                         "exchange_timestamp_ns":r["timestamp_ns"],"received_at_wall_ns":r["received_ns"],
                         "ltp":r["price"],**{k:r.get(k) for k in ("bid","ask","bid_qty","ask_qty","volume","oi","expiry")}}
                db.execute("INSERT INTO data_catalog VALUES (?,?,?,?,?,?)",
                           ("shared-index-runner",r["key"],"tick",r["canonical_ns"],n,json.dumps(payload)))
    f=frame();scanner=PositioningScanner();scanner.step(f)
    before=f["arrivals"]["NIFTY"]["future"][-1]
    b=row(48,26040,oi=980)
    c=row(49,26041,oi=970)
    d=row(50,26042,oi=960)
    journal=tmp_path/"journal.sqlite3"
    write_journal(journal,[(100,before),(102,b),(104,c),(106,d)])
    original=journal.read_bytes()
    f["journal_path"]=str(journal)
    f["arrivals"]["NIFTY"]["future"]=[{**d,"ordinal":51}]
    f["tapes"]["NIFTY"]["future"].append(d)
    initial=index(scanner.step(f))
    assert initial["arrival_recovery"]["future"]["pending"]==2
    for _ in range(8):
        scanner.recover_one(f)
    out=index(scanner.step(f,changed=False))
    rec=out["arrival_recovery"]["future"]
    assert rec["count_matched"]==rec["replayed"]==2
    assert rec["pending"]==rec["unresolved"]==0
    assert out["recent_alerts"]==initial["recent_alerts"]==[]
    assert out["features"]["price"]==d["price"]
    assert journal.read_bytes()==original


def test_sibling_live_hubs_do_not_cross_publish():
    import asyncio
    from types import SimpleNamespace
    from app.scanner.vptx_live_stream import serve_live

    async def run():
        app=SimpleNamespace(state=SimpleNamespace())
        class Socket:
            headers={}
            def __init__(self): self.app=app;self.sent=asyncio.Queue()
            async def accept(self): pass
            async def receive(self): await asyncio.Future()
            async def send_text(self,text): await self.sent.put(json.loads(text))
            async def close(self,**kwargs): pass
        a,b=Socket(),Socket()
        tasks=[asyncio.create_task(serve_live(a,lambda:{"scanner":"VPTX","generation":"g","scanner_active":True},lambda:"g",lambda:{})),
               asyncio.create_task(serve_live(b,lambda:{"scanner":"POSITIONING","generation":"g","scanner_active":True},lambda:"g",lambda:{},hub_name="positioning_live_hub"))]
        try:
            one,two=await asyncio.wait_for(asyncio.gather(a.sent.get(),b.sent.get()),timeout=2)
            assert one["scanner"]=="VPTX" and two["scanner"]=="POSITIONING"
            assert app.state.vptx_live_hub is not app.state.positioning_live_hub
        finally:
            for task in tasks: task.cancel()
            await asyncio.gather(*tasks,return_exceptions=True)
            await asyncio.gather(*(h.task for h in [app.state.vptx_live_hub,app.state.positioning_live_hub] if h.task))
    asyncio.run(run())


def test_end_to_end_pre_impulse_precedes_crossing_and_oi_print():
    f=frame();scanner=PositioningScanner()
    prices=[26030+(4 if i%12 in (0,1) else 2 if i%12 in (2,3,4) else 0 if i%12 in (5,6,7,8) else 1) for i in range(48)]
    for i,p in enumerate(prices):
        r=row(i,p,oi=1000)
        f["tapes"]["NIFTY"]["future"][i]=r
        f["arrivals"]["NIFTY"]["future"][i]={**r,"ordinal":i+1}
    scanner.step(f)
    for i,p in enumerate([26030.2,26030.6,26031.0,26031.5,26032,26032.4,26032.8,26033.2,26033.6,26034.1],48):
        append(f,row(i,p,oi=1000 if i<57 else 990))
    result=index(scanner.step(f))
    alerts=result["recent_alerts"]
    early=next(a for a in alerts if a["state"]=="PRE_IMPULSE" and a["direction"]=="BULLISH")
    triggered=next(a for a in alerts if a["state"]=="TRIGGERED" and a["direction"]=="BULLISH")
    assert early["price"]<early["trigger_level"]<triggered["price"]
    assert early["source_ns"]<triggered["source_ns"]
    assert early["positioning"] is None
    assert triggered["positioning"]=="SHORT_COVERING"


def test_futures_oi_dynamics_from_distinct_prints_and_late_revisions():
    tracker=OIChanges()
    for i,p,oi in ((0,100,1000),(10,102,990),(20,105,970)):
        tracker.insert(row(i,p,oi=oi))
    e=tracker.evidence()
    assert e["classification"]=="SHORT_COVERING"
    assert e["velocity"]==-20 and e["previous_velocity"]==-10
    assert e["acceleration"]==-10 and e["interval_seconds"]==1
    assert e["dynamics"]=="ACCELERATING" and e["same_quadrant_continuation"]
    for i in range(21,300):
        tracker.insert(row(i,106,oi=970))
    assert tracker.evidence()==e
    tracker.insert(row(15,103,oi=990))
    assert tracker.evidence()==e
    tracker.insert(row(300,99,oi=980))
    e=tracker.evidence()
    assert e["classification"]=="SHORT_BUILD_UP"
    assert e["dynamics"]=="OI_DIRECTION_CHANGED"
    assert not e["same_quadrant_continuation"]


def test_oi_dynamics_do_not_invent_rate_at_equal_source_timestamp():
    tracker=OIChanges()
    a=row(0,100,oi=1000)
    b={**a,"price":101,"oi":990,"received_ns":a["received_ns"]+1,"sequence":1}
    tracker.insert(a);tracker.insert(b)
    e=tracker.evidence()
    assert e["classification"]=="SHORT_COVERING"
    assert e["velocity"] is None and e["acceleration"] is None
    assert e["dynamics"]=="UNAVAILABLE"


def test_oi_evidence_cache_reuses_unchanged_tail_and_rebuilds_on_revision(monkeypatch):
    tracker=OIChanges()
    for i,p,oi in ((0,100,1000),(10,102,990),(20,105,970),(21,105,970)):
        tracker.insert(row(i,p,oi=oi))
    calls=[]
    calculate=tracker._calculate_evidence
    def counted():
        calls.append(1)
        return calculate()
    monkeypatch.setattr(tracker,"_calculate_evidence",counted)
    initial=tracker.evidence()
    for i in range(22,1022):
        tracker.insert(row(i,106,oi=970))
        assert tracker.evidence()==initial
    assert len(calls)==1
    tampered=tracker.evidence()
    tampered["delta"]=0
    assert tracker.evidence()==initial
    tracker.insert(row(15,103,oi=980))
    revised=tracker.evidence()
    assert len(calls)==2 and revised["delta"]==-10
    tracker.insert(row(1022,107,oi=960))
    assert tracker.evidence()["delta"]==-10 and len(calls)==3
    assert tracker.evidence()==tracker._calculate_evidence()
