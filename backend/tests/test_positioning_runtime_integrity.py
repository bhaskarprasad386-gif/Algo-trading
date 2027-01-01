"""Phase 6 resource/fault acceptance; no real sockets, services or orders."""
from bisect import bisect_left
from copy import deepcopy
import json
import random
import sqlite3

import pytest

from app.scanner.short_covering_long_unwinding import live_worker as worker, routes
from app.scanner.short_covering_long_unwinding.live_engine import (
    Lane, OIChanges, OI_CAPACITY, epoch, key, features, directional_scores,
)
from app.scanner.short_covering_long_unwinding.live_worker import PositioningScanner, Runtime, RESULT_MAX_BYTES
from app.scanner.short_covering_long_unwinding.runtime_integrity import PositioningJournal, MAX_ROW_BYTES
from app.scanner.vptx_live_mailbox import read_snapshot,write_snapshot,MAX_FEED_BYTES
from tests.test_positioning_live import BASE,frame,row,append,index


def test_signal_only_metrics_match_full_projection_across_mixed_arrivals():
    rng=random.Random(17)
    future,spot,other=Lane(),Lane(),Lane()
    for lane,r in ((future,row(0,26030)),(spot,row(0,26000,kind="index")),
                   (other,row(0,60030,symbol="BANKNIFTY"))):
        lane.reset(epoch(r));lane.add(r)
    for i in range(1,400):
        j=max(1,i-rng.randrange(10)) if i%7==0 else i
        p=26030+rng.uniform(-6,6)
        r=row(j,p,oi=rng.randrange(1000,1020))
        if i%11==0:r["bid_qty"]=None
        if i%13==0:r["volume"]=None
        future.add(r)
        spot.add(row(i,26000+rng.uniform(-5,5),kind="index"))
        other.add(row(i,60030+rng.uniform(-8,8),symbol="BANKNIFTY"))
        full=features(future,spot,other);fast=features(future,spot,other,project=False)
        if full is None:
            assert fast is None;continue
        assert {name:full[name] for name in fast}==fast
        assert directional_scores(full)==directional_scores(fast)
        assert set(full)-set(fast)=={"bid_depletion","ask_depletion","bid_refill","ask_refill",
                                    "buy_impact","sell_impact","basis_acceleration","cross_move"}


def test_oi_fast_path_matches_reference_compaction_with_late_and_repeated_values():
    rng=random.Random(40)
    x=OIChanges()
    expected=[]
    for i in range(1200):
        stamp=i if i%7 else max(0,i-10)
        value=1000+rng.randrange(5)
        sample=((stamp,stamp,stamp),float(value),100.+i*.001)
        x.insert_sample(sample)
        pos=bisect_left([r[0] for r in expected],sample[0])
        if pos<len(expected) and expected[pos][0]==sample[0]:expected[pos]=sample
        else:expected.insert(pos,sample)
        compact=[]
        for item in expected:
            if len(compact)>1 and compact[-1][1]==compact[-2][1]==item[1]:compact[-1]=item
            else:compact.append(item)
        expected=compact[-OI_CAPACITY:]
        assert x.rows==expected


def test_disabled_heartbeats_do_not_recreate_state_or_notification_stream():
    c=PositioningScanner();f=frame();c.step(f)
    f["enabled"]=False
    a=c.step(f);stream=a["notification_stream"]["id"]
    for _ in range(5):
        o=c.step(f,changed=False)
        assert o["input_status"]=="SOURCE_DISABLED"
        assert o["notification_stream"]["id"]==stream
        assert all(x["status"]=="NO_DATA" for x in o["symbols"])
    f["enabled"]=True
    assert index(c.step(f,changed=False))["status"]=="CALCULATED"
    assert not index(c.step(f,changed=False))["recent_alerts"]


def test_regressed_ordinal_quarantines_only_affected_symbol_without_cursor_mutation():
    c=PositioningScanner();f=frame();c.step(f)
    bad=deepcopy(f)
    bad["arrivals"]["NIFTY"]["future"].pop()
    bad["tapes"]["NIFTY"]["future"].pop()
    before=c.recovery.cursors[("NIFTY","future")]
    append(bad,row(48,60035,symbol="BANKNIFTY"),symbol="BANKNIFTY")
    out=c.step(bad)
    assert out["input_status"]=="PARTIAL_FRAME"
    assert index(out)["transport_reason"]=="ORDINAL_REGRESSION"
    assert c.recovery.cursors[("NIFTY","future")]==before
    assert index(out,"BANKNIFTY")["status"]=="CALCULATED"
    append(f,row(48,26045))
    recovered=index(c.step(f))
    assert recovered["status"]=="CALCULATED" and recovered["transport_faults"]==1


def test_same_ordinal_identity_conflict_and_transport_size_guard():
    c=PositioningScanner();f=frame();c.step(f)
    bad=deepcopy(f);bad["arrivals"]["NIFTY"]["future"][-1]["received_ns"]+=99
    assert index(c.step(bad))["transport_reason"]=="ORDINAL_IDENTITY_CONFLICT"
    bad=deepcopy(f);bad["arrivals"]["NIFTY"]["future"][-1]["price"]={"raw":"x"*20000}
    assert index(c.step(bad))["transport_reason"]=="INVALID_COMPACT_ROW"
    bad=deepcopy(f);bad["tapes"]["NIFTY"]["future"][-1]["key"]="x"*161
    assert index(c.step(bad))["transport_reason"]=="INVALID_COMPACT_ROW"
    assert c.recovery.cursors[("NIFTY","future")][1]["ordinal"]==48


def test_duplicate_contract_lane_cannot_cross_contaminate_two_indices():
    c=PositioningScanner();f=frame()
    for name in ("tapes","arrivals"):
        for r in f[name]["BANKNIFTY"]["future"]:r["key"]="NIFTY:future"
    out=c.step(f)
    assert all(x["transport_reason"]=="DUPLICATE_CONTRACT_LANE" for x in out["symbols"])
    assert not c.recovery.cursors


def test_same_key_new_epoch_bootstrap_and_retired_epoch_not_reattached():
    c=PositioningScanner();f=frame();c.step(f)
    next_frame=deepcopy(f)
    append(next_frame,row(48,26045,session="two"))
    out=c.step(next_frame)
    assert index(out)["status"]=="WARMING_UP"
    assert c.recovery.cursors[("NIFTY","future")][0][1]=="two"
    # Older source identity cannot replace the new active frontier.
    bad=c.step(f)
    assert index(bad)["transport_reason"]=="RETIRED_SOURCE_EPOCH"


def test_delayed_same_epoch_arrival_still_calculates_no_age_limit():
    c=PositioningScanner();f=frame();c.step(f)
    prior=c.evaluations["NIFTY"]
    late=row(30,26015,oi=800);late["received_ns"]+=1000
    append(f,late)
    out=index(c.step(f))
    assert out["status"]=="CALCULATED"
    assert out["lanes"]["future"]["late"]==1
    assert out["evaluations"]>prior
    assert out["arrival_recovery"]["future"]["delivered"]==1
    assert out["recent_alerts"]==[]


def test_transient_calculation_failure_retries_unchanged_frame_without_retro_alert(monkeypatch):
    c=PositioningScanner();f=frame();c.step(f)
    original=worker.features
    failed=False
    def unstable(future,*args,**kwargs):
        nonlocal failed
        if future.epoch[0]=="NIFTY:future" and not failed:
            failed=True;raise RuntimeError("synthetic transient feature failure")
        return original(future,*args,**kwargs)
    monkeypatch.setattr(worker,"features",unstable)
    append(f,row(48,26040));append(f,row(48,60040,symbol="BANKNIFTY"),symbol="BANKNIFTY")
    out=c.step(f)
    assert index(out)["status"]=="CALCULATION_ERROR"
    assert index(out,"BANKNIFTY")["status"]=="CALCULATED"
    assert out["input_status"]=="PARTIAL_FRAME"
    recovered=index(c.step(f,changed=False))
    assert recovered["status"]=="CALCULATED"
    assert recovered["features"]["price"]==26040
    assert recovered["recent_alerts"]==[]
    assert recovered["arrival_recovery"]["future"]["status"]=="REBOOTSTRAPPED_AFTER_CALCULATION_FAILURE"


def test_optional_session_can_rebuild_without_losing_core_state(monkeypatch):
    c=PositioningScanner();f=frame();c.step(f)
    def fail(*args):raise RuntimeError("unexpected session calculation fault")
    monkeypatch.setattr(c.sessions["NIFTY"],"add",fail)
    append(f,row(48,26040))
    out=index(c.step(f))
    assert out["status"]=="CALCULATED" and out["session_context"]["status"]=="SESSION_CALCULATION_ERROR"
    for _ in range(12):
        c.step(f,changed=False);c.recover_one(f)
    out=index(c.step(f,changed=False))
    assert out["session_rebuilds"]==1 and out["session_context"]["bootstrap_truncated"]
    assert out["session_context"]["faults"]==1
    assert out["lanes"]["future"]["observations"]==49 and out["recent_alerts"]==[]


def test_unexpected_options_fault_cannot_stop_futures(monkeypatch):
    c=PositioningScanner();f=frame();c.step(f)
    def fail(*args):raise RuntimeError("synthetic optional error")
    monkeypatch.setattr(c.options.chains["NIFTY"],"asof",fail)
    append(f,row(48,26040));out=c.step(f)
    assert index(out)["status"]=="CALCULATED"
    assert index(out)["options_context"] is None
    assert c.options.faults>0


def write_journal(path,entries):
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE data_catalog(source,instrument,timeframe,timestamp_ns INTEGER,sequence INTEGER,payload_json)")
        db.execute("CREATE INDEX arrival_idx ON data_catalog(source,instrument,timeframe,sequence)")
        db.execute("CREATE INDEX anchor_idx ON data_catalog(source,instrument,timeframe,timestamp_ns)")
        for seq,r,extra in entries:
            raw={"provider_session_id":r["session"],"provider_sequence_number":r["sequence"],
                 "exchange_timestamp_ns":r["timestamp_ns"],"received_at_wall_ns":r["received_ns"],
                 "ltp":r["price"],**{k:r.get(k) for k in ("bid","ask","bid_qty","ask_qty","volume","oi","expiry")},**extra}
            db.execute("INSERT INTO data_catalog VALUES (?,?,?,?,?,?)",
                       ("shared-index-runner",r["key"],"tick",r["canonical_ns"],seq,json.dumps(raw)))


def test_gap_journal_payload_overflow_ends_job_without_mutating_live_context(tmp_path):
    c=PositioningScanner();f=frame();c.step(f)
    before=f["arrivals"]["NIFTY"]["future"][-1]
    missing=row(48,26040);after=row(49,26045)
    p=tmp_path/"journal.sqlite3"
    write_journal(p,[(10,before,{}),(11,missing,{"oversize":"x"*MAX_ROW_BYTES}),(12,after,{})])
    f["journal_path"]=str(p)
    f["tapes"]["NIFTY"]["future"].append(after)
    f["arrivals"]["NIFTY"]["future"]=[{**after,"ordinal":50}]
    result=index(c.step(f));assert result["arrival_recovery"]["future"]["pending"]==1
    assert c.recovery.pending[0].context==[]
    for _ in range(10):c.recover_one(f)
    out=index(c.step(f,changed=False))
    rec=out["arrival_recovery"]["future"]
    assert rec["status"]=="JOURNAL_INTEGRITY_ERROR" and rec["unresolved"]==1 and rec["count_matched"]==0
    assert out["features"]["price"]==26045 and not out["recent_alerts"]


def test_gap_wrong_expiry_cannot_match_expected_count(tmp_path):
    c=PositioningScanner();f=frame();c.step(f)
    before=f["arrivals"]["NIFTY"]["future"][-1]
    missing=row(48,26040);missing["expiry"]="2027-01-26"
    after=row(49,26045)
    p=tmp_path/"journal.sqlite3"
    write_journal(p,[(10,before,{}),(11,missing,{}),(12,after,{})])
    f["journal_path"]=str(p);f["tapes"]["NIFTY"]["future"].append(after)
    f["arrivals"]["NIFTY"]["future"]=[{**after,"ordinal":50}]
    c.step(f)
    for _ in range(10):c.recover_one(f)
    rec=index(c.step(f,changed=False))["arrival_recovery"]["future"]
    assert rec["status"]=="JOURNAL_COUNT_MISMATCH" and rec["unresolved"]==1 and rec["count_matched"]==0


def test_journal_shard_discovery_bounded_fails_closed(tmp_path,monkeypatch):
    from app.scanner.short_covering_long_unwinding import runtime_integrity as integ
    monkeypatch.setattr(integ,"MAX_SHARDS",2)
    for i in range(3):(tmp_path/f"journal_2026_12_0{i+1}.sqlite3").touch()
    with pytest.raises(ValueError,match="shard"):PositioningJournal(tmp_path/"journal.sqlite3").paths()


def runtime_fixture(tmp_path):
    f=frame();feed=tmp_path/"feed.json";result=tmp_path/"result.json"
    write_snapshot(feed,f,max_bytes=MAX_FEED_BYTES)
    return Runtime(feed,result,tmp_path/"options.json"),f


def test_overload_defers_only_background_work_and_preserves_all_arrivals(tmp_path,monkeypatch):
    r,f=runtime_fixture(tmp_path)
    monkeypatch.setattr(worker,"CYCLE_CPU_BUDGET_MS",0.)
    calls=[]
    monkeypatch.setattr(r.scanner,"recover_one",lambda frame:calls.append(frame["generation"]))
    assert r.cycle()
    for i in range(48,52):
        append(f,row(i,26034+i*.1))
        write_snapshot(r.feed,f,max_bytes=MAX_FEED_BYTES)
        assert r.cycle()
    output=read_snapshot(r.result,max_bytes=RESULT_MAX_BYTES)
    assert len(calls)==1 and r.background_deferrals==4
    assert index(output)["lanes"]["future"]["observations"]==52
    p=output["performance"]
    assert p["previous_total_cpu_ms"]>0 and p["previous_wall_ms"]>0 and p["peak_rss_kib"]>0
    assert p["over_budget_cycles"]==4


def test_background_exception_does_not_cancel_publication_watchdog_or_next_cycle(tmp_path,monkeypatch):
    r,_=runtime_fixture(tmp_path);notifications=[];attempts=[]
    monkeypatch.setattr(worker,"notify",notifications.append)
    # Deterministically grant optional work its CPU headroom in this fault
    # test. The overload case below exercises the real deferral predicate.
    monkeypatch.setattr(worker.time,"process_time",lambda:0.)
    def fail_once(frame):
        # Publication AND watchdog must already have succeeded before recovery.
        assert len(notifications)==len(attempts)+1
        assert read_snapshot(r.result)["performance"]["cycles"]==len(notifications)
        attempts.append(frame["generation"])
        if len(attempts)==1:
            raise RuntimeError("synthetic optional background fault")
    monkeypatch.setattr(r.scanner,"recover_one",fail_once)
    assert r.cycle()
    first=read_snapshot(r.result)["performance"]
    assert first["background_faults"]==0 and first["background_attempts"]==0
    assert first["previous_background_outcome"]=="NOT_RUN"
    assert r.background_faults==1 and r.background_attempts==1
    assert r.cycle()
    out=read_snapshot(r.result);p=out["performance"]
    assert len(notifications)==2 and len(attempts)==2
    assert p["background_faults"]==1 and p["background_attempts"]==1
    assert p["previous_background_outcome"]=="FAULT"
    assert index(out)["status"]=="CALCULATED"
    assert r.cycle()
    p=read_snapshot(r.result)["performance"]
    assert p["background_faults"]==1 and p["background_attempts"]==2
    assert p["previous_background_outcome"]=="COMPLETED"


def test_background_fault_after_cpu_deferrals_is_reported_on_next_publication(tmp_path,monkeypatch):
    r,_=runtime_fixture(tmp_path);notifications=[];attempts=[]
    writes=[]
    original=worker.write_snapshot
    def tracked_write(path,output,**kwargs):
        writes.append(output["performance"]["cycles"])
        return original(path,output,**kwargs)
    monkeypatch.setattr(worker,"write_snapshot",tracked_write)
    monkeypatch.setattr(worker,"notify",notifications.append)
    # Force CPU pressure without changing the production threshold or waiting
    # for real scheduling. Each cycle has four process_time measurements.
    ticks=iter(i*.1 for i in range(100))
    monkeypatch.setattr(worker.time,"process_time",lambda:next(ticks))
    def fail(frame):
        attempts.append(frame["generation"])
        raise RuntimeError("synthetic fault after bounded deferral")
    monkeypatch.setattr(r.scanner,"recover_one",fail)
    for _ in range(worker.MAX_BACKGROUND_DEFERRALS):
        assert r.cycle()
    assert not attempts
    assert r.cycle()  # bounded progress despite CPU pressure, after publication
    p=read_snapshot(r.result)["performance"]
    assert p["previous_background_outcome"]=="DEFERRED"
    assert p["background_attempts"]==0 and p["background_faults"]==0
    assert p["background_deferrals"]==worker.MAX_BACKGROUND_DEFERRALS
    assert len(attempts)==1 and r.background_faults==1
    assert r.cycle()
    p=read_snapshot(r.result)["performance"]
    assert p["previous_background_outcome"]=="FAULT"
    assert p["background_attempts"]==1 and p["background_faults"]==1
    assert len(writes)==len(notifications)==worker.MAX_BACKGROUND_DEFERRALS+2
    assert writes==list(range(1,len(writes)+1))
    assert index(read_snapshot(r.result))["status"]=="CALCULATED"


def test_bad_publication_cannot_leave_actionable_old_result(tmp_path,monkeypatch):
    r,_=runtime_fixture(tmp_path);notifications=[]
    monkeypatch.setattr(worker,"notify",notifications.append)
    assert r.cycle()
    original=r.scanner.step
    def bad(*args,**kwargs):
        output=original(*args,**kwargs)
        output["extra"]=float("nan")
        return output
    monkeypatch.setattr(r.scanner,"step",bad)
    assert not r.cycle()
    out=read_snapshot(r.result)
    assert out["input_status"]=="PUBLICATION_ERROR"
    assert "notification_stream" not in out
    assert not index(out)["recent_alerts"] and out["performance"]["publication_fallbacks"]==1
    assert len(notifications)==1
    monkeypatch.setattr(r.scanner,"step",original)
    assert r.cycle() and len(notifications)==2
    assert read_snapshot(r.result)["input_status"]=="TRACKING"


def test_disk_write_error_withholds_watchdog_does_not_retry_disk(tmp_path,monkeypatch):
    r,_=runtime_fixture(tmp_path);calls=[];notifications=[]
    monkeypatch.setattr(worker,"notify",notifications.append)
    def fail(*args,**kwargs):calls.append(1);raise OSError("synthetic disk fault")
    monkeypatch.setattr(worker,"write_snapshot",fail)
    assert not r.cycle()
    assert len(calls)==1 and not notifications and r.consecutive_publication_failures==1


def test_api_rejects_foreign_safety_flags_and_unknown_calendar(tmp_path,monkeypatch):
    c=PositioningScanner();d=c.step(frame())
    d["published_at_ms"]=BASE//1_000_000
    p=tmp_path/"result.json"
    monkeypatch.setattr(routes,"RESULT_PATH",p)
    monkeypatch.setattr(routes,"live_generation",lambda:"instance:1")
    write_snapshot(p,{**d,"order_routing_enabled":True},max_bytes=RESULT_MAX_BYTES)
    assert routes.live()["scanner_active"] is False
    from datetime import datetime
    from zoneinfo import ZoneInfo
    unknown=int(datetime(2027,1,4,10,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp()*1000)
    assert routes.calendar_status(unknown)=="UNVERIFIED_YEAR"
    assert routes.market_open(unknown) is False


def test_worker_import_never_loads_broker_or_market_data():
    # New interpreter: the backend test collector may already have loaded
    # market_data, masking an import-time dependency or SDK network side effect.
    import subprocess
    import sys
    from pathlib import Path
    script = """
import importlib.abc, sys, socket
class RejectBroker(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path=None, target=None):
        root = fullname.lower()
        if root.startswith(('smartapi', 'app.market_data', 'app.brokers', 'fastapi', 'sqlalchemy')):
            raise AssertionError('unexpected worker dependency: ' + fullname)
def blocked(*a, **kw):
    raise AssertionError('unexpected network operation during worker import')
socket.getaddrinfo = blocked
socket.socket.connect = blocked
socket.socket.connect_ex = blocked
sys.meta_path.insert(0, RejectBroker())
from app.scanner.short_covering_long_unwinding.live_worker import Runtime
assert Runtime().scanner is not None
"""
    result=subprocess.run([sys.executable,"-c",script],cwd=Path(__file__).resolve().parents[1],
                          capture_output=True,text=True,timeout=10)
    assert result.returncode==0,result.stderr


def test_safe_frontier_remains_false_while_spot_epoch_is_none(monkeypatch):
    c = PositioningScanner()
    f = frame()
    # Keep NIFTY futures ticks, omit NIFTY index ticks so spot_lane.epoch stays None.
    f["tapes"]["NIFTY"]["index"] = []
    f["arrivals"]["NIFTY"]["index"] = []
    calls = []
    orig_lane = c._lane

    def spy_lane(frame_arg, events_arg, symbol, kind, *, allow_alerts=False):
        calls.append((symbol, kind, allow_alerts))
        return orig_lane(frame_arg, events_arg, symbol, kind, allow_alerts=allow_alerts)

    monkeypatch.setattr(c, "_lane", spy_lane)
    out = c.step(f)
    assert c.lanes[("NIFTY", "index")].epoch is None
    assert ("NIFTY", "future", False) in calls
    assert index(out)["recent_alerts"] == []
