"""Offline causal validation tests; all data synthetic, no broker/network."""
from contextlib import closing
from hashlib import sha256
import json
from pathlib import Path
import sqlite3

import pytest

from app.backtesting.historical_catalog import HistoricalCatalog, HistoricalRecord
from app.scanner.short_covering_long_unwinding.live_engine import key
from app.scanner.short_covering_long_unwinding.offline_replay import Replay, run
from app.scanner.short_covering_long_unwinding.replay_journal import detached_paths
from app.scanner.short_covering_long_unwinding.research_metrics import Research, Window, NS, HORIZONS
from scripts.replay_positioning_journal import main
from tests.test_positioning_live import BASE,row
from tests.test_positioning_quality import live_prefix,live_follow

DAY="2026-12-07"


def tick(seconds,price,*,side="NIFTY",bid=None,ask=None):
    stamp=BASE+int(seconds*NS)
    r=row(1,price,symbol=side)
    r.update(canonical_ns=stamp,timestamp_ns=stamp,received_ns=stamp+1,
             bid=price-.1 if bid is None else bid,ask=price+.1 if ask is None else ask)
    return r


def event(state,seconds,price,*,side=1,setup="a",symbol="NIFTY",positioning=None):
    return {"event_id":f"{setup}:{state}","setup_id":setup,"underlying":symbol,
            "state":state,"source_ns":BASE+seconds*NS,"session_date":DAY,
            "direction":"BULLISH" if side==1 else "BEARISH","price":price,"score":68.,
            "invalidation_level":price-2*side,"positioning":positioning}


@pytest.mark.parametrize("side",[1,-1])
def test_first_touch_mfe_mae_and_strict_next_quote_cost(side):
    w=Window(30,BASE,side,100.,2.,.5)
    w.observe(tick(0,120))
    assert w.samples==0
    w.observe(tick(1,100+side))
    w.observe(tick(5,100+side*3))
    w.observe(tick(10,100-side*4))
    w.observe(tick(30,100+side*2))
    w.observe(tick(31,100-side*50))
    r=w.result(True,"")
    assert r["outcome"]=="TARGET_FIRST"
    assert r["first_touch_offset_seconds"]==5
    assert r["mfe_points"]==3 and r["mae_points"]==4
    assert r["hypothetical_net_points"]==pytest.approx(.3)
    assert r["samples"]==4 and r["last_offset_seconds"]==30


def test_stop_first_not_relabelled_by_later_target_and_cost_unknown():
    w=Window(60,BASE,1,100,2,None)
    w.observe(tick(1,97));w.observe(tick(20,110))
    r=w.result(True,"")
    assert r["outcome"]=="STOP_FIRST" and r["hypothetical_net_points"] is None
    assert r["quote_path_observed"]


def test_unfinished_or_no_observation_horizon_censored_not_fake_loss():
    w=Window(30,BASE,1,100,2,None)
    assert w.result(True,"")["reason"]=="NO_IN_WINDOW_OBSERVATION"
    w.observe(tick(5,110))
    assert w.result(False,"END_OF_CORPUS")=={"status":"CENSORED","reason":"END_OF_CORPUS"}


def test_missing_quotes_do_not_fabricate_fill_or_expectancy():
    w=Window(30,BASE,1,100,2,0.)
    w.observe(tick(5,103,bid=0));w.observe(tick(10,104,bid=0))
    r=w.result(True,"")
    assert r["outcome"]=="TARGET_FIRST" and not r["quote_path_observed"]
    assert r["hypothetical_net_points"] is None


def test_watch_lead_and_recall_strictly_before_reference_move():
    records=[]
    r=Research(move_bps=100,trace=records.append)
    r.observe("NIFTY",tick(0,100),DAY)
    r.observe("NIFTY",tick(1,100.2),DAY)
    r.event(event("PRE_IMPULSE",1,100.2),"BALANCED")
    r.observe("NIFTY",tick(3,102),DAY)
    # A trigger at the same crossing is not an early detection.
    r.event(event("TRIGGERED",3,102,positioning="LONG_BUILD_UP"),"TRENDING")
    r.observe("NIFTY",tick(10,105),DAY)
    r.observe("NIFTY",tick(20,103),DAY)
    r.observe("NIFTY",tick(40,104),DAY)
    r.observe("NIFTY",tick(70,104),DAY)
    r.observe("NIFTY",tick(190,105),DAY)
    out=r.finish()
    w=out["early_watches"][0]
    assert w["conversion"]==1 and w["mean_lead_seconds"]==2
    moves=out["reference_moves"][0]
    assert moves["PRE_IMPULSE_recall"]==1 and moves["TRIGGERED_recall"]==0
    a=[x for x in out["trigger_outcomes"] if x["group"]=="ALL"]
    assert [x["horizon_seconds"] for x in a]==list(HORIZONS)
    assert all(x["precision_target_first"]==1 for x in a)
    assert all(x["hypothetical_expectancy_points"] is None for x in a)
    assert len(records)==out["trace_records"]
    assert len([x for x in records if x["type"]!="REFERENCE_WINDOW"])==5
    assert {x["event_id"] for x in records if x["type"]=="OUTCOME"}=={"a:TRIGGERED"}


def test_identity_fence_and_separate_symbol_outcome():
    r=Research()
    for symbol in ("NIFTY","BANKNIFTY"):
        r.observe(symbol,tick(0,100,side=symbol),DAY)
        r.event(event("TRIGGERED",0,100,symbol=symbol,setup=symbol),"BALANCED")
    r.fence("NIFTY","IDENTITY_CHANGE")
    r.observe("BANKNIFTY",tick(1,103,side="BANKNIFTY"),DAY)
    r.observe("BANKNIFTY",tick(181,105,side="BANKNIFTY"),DAY)
    out=r.finish()
    a=[x for x in out["trigger_outcomes"] if x["group"]=="ALL"]
    assert all(x["censored"]==1 for x in a if x["symbol"]=="NIFTY")
    assert all(x["complete"]==1 for x in a if x["symbol"]=="BANKNIFTY")


def test_capacity_is_bounded_and_censored():
    from app.scanner.short_covering_long_unwinding.research_metrics import MAX_PENDING
    r=Research()
    for i in range(MAX_PENDING):
        r.event(event("TRIGGERED",i,100,setup=str(i)),"BALANCED")
    assert len(r.pending["NIFTY"])==MAX_PENDING and r.overflow>0
    out=r.finish()
    assert all(x["precision_target_first"] is None for x in out["trigger_outcomes"])


def record(seq,symbol,kind,r):
    instrument=f"NSE:{'CM' if kind=='index' else 'FO'}:{symbol}-{kind}"
    payload={"exchange":"NSE","segment":"CM" if kind=="index" else "FO",
             "token":f"{symbol}-{kind}","underlying":symbol,
             "instrument_type":kind,"timestamp_ns":key(r)[0],"exchange_timestamp_ns":key(r)[0],
             "provider_session_id":r["session"],"provider_sequence_number":seq,
             "received_at_wall_ns":r["received_ns"],"expiry":r["expiry"],"ltp":r["price"],
             **{k:r[k] for k in ("bid","ask","bid_qty","ask_qty","volume","oi")}}
    return HistoricalRecord("shared-index-runner",instrument,"tick",key(r)[0],payload,seq)


def create(path,rows):
    c=HistoricalCatalog(str(path))
    c.ingest(rows)
    c.close()
    return path


def corpus(tmp_path):
    f=live_prefix()
    f=live_follow(f)
    source=f["tapes"]
    ordered=[]
    for i in range(48):
        for symbol in ("NIFTY","BANKNIFTY"):
            for kind in ("index","future"):
                ordered.append((symbol,kind,source[symbol][kind][i]))
    for r in source["NIFTY"]["future"][48:]:ordered.append(("NIFTY","future",r))
    for seconds in (10,20,40,70,190):
        ordered.append(("NIFTY","future",tick(seconds,26045.0)))
    records=[record(i+1,*item) for i,item in enumerate(ordered)]
    # Interleave two detached shards to assert global sequence merge.
    return [create(tmp_path/"a.sqlite3",records[::2]),create(tmp_path/"b.sqlite3",records[1::2])],len(records)


def test_real_worker_replay_deterministic_ledger_and_read_only(tmp_path):
    paths,n=corpus(tmp_path)
    before=[p.read_bytes() for p in paths]
    traces=[]
    report=run(paths,trace=traces.append,holdout_from=DAY)
    assert report==run(paths,holdout_from=DAY)
    assert [p.read_bytes() for p in paths]==before
    assert report["input"]["rows"]==n and report["input"]["sequence_gaps"]==0
    assert not report["exact_live_reconstruction"] and not report["options_replayed"]
    assert not report["probability_calibrated"] and not report["time_freshness_gate"]
    arm=next(r for r in traces if r["type"]=="SIGNAL" and r["state"]=="PRE_IMPULSE")
    trig=next(r for r in traces if r["type"]=="SIGNAL" and r["state"]=="TRIGGERED")
    assert arm["setup_id"]==trig["setup_id"] and arm["source_ns"]<trig["source_ns"]
    assert trig["positioning"]=="SHORT_COVERING" and trig["split"]=="HOLDOUT"
    assert trig["journal_sequence"]>arm["journal_sequence"] and trig["source_key"][0]==trig["source_ns"]
    assert any(r["type"]=="OUTCOME" and r["event_id"]==trig["event_id"] for r in traces)
    assert all(r["split"]=="HOLDOUT" for r in report["trigger_outcomes"])


def test_truncate_explicit_no_overwrite_cli_and_trace_hash(tmp_path):
    paths,n=corpus(tmp_path)
    rep=run(paths,max_rows=5)
    assert rep["input"]["truncated"] and rep["input"]["rows"]==5
    assert rep["status"]=="INSUFFICIENT_EVIDENCE"
    out,trace=tmp_path/"report.json",tmp_path/"trace.jsonl"
    args=["--offline-copy",*[str(p) for p in paths],"--output",str(out),"--trace-output",str(trace)]
    assert main(args)==0
    result=json.loads(out.read_bytes())
    assert result["trace"]["sha256"]==sha256(trace.read_bytes()).hexdigest()
    assert len(trace.read_text().splitlines())==result["trace_records"]
    assert main(args)==1


def test_journal_duplicate_sequence_wrong_checksum_and_sidecars(tmp_path):
    p=create(tmp_path/"a", [record(1,"NIFTY","future",row(1,100))])
    q=create(tmp_path/"b", [record(1,"NIFTY","index",row(1,100,kind="index"))])
    with pytest.raises(ValueError,match="sequence"):run([p,q])
    with closing(sqlite3.connect(p)) as db:
        db.execute("UPDATE data_catalog SET payload_hash='bad'")
        db.commit()
    # Explicitly close/checkpoint detached test DB before immutable read.
    with pytest.raises(ValueError,match="hash mismatch"):run([p])
    sidecar=Path(str(q)+"-wal");sidecar.touch()
    with pytest.raises(ValueError,match="sidecars"):detached_paths([q])


def test_late_same_epoch_revises_but_no_retroactive_outcomes():
    traces=[]
    r=Replay(Research(trace=traces.append),warmup=12)
    for i in range(20):
        r.consume("NIFTY","index",row(i,26000+i*.1,kind="index"))
        r.consume("NIFTY","future",row(i,26030+i*.1))
    count=len(traces)
    r.consume("NIFTY","future",row(4,26020,oi=999))
    assert r.lane_stats[("NIFTY","future")]["late_or_duplicate"]==1
    assert len(traces)==count
    assert r.entry_diagnostics[("NIFTY","bullish")]["observations"]==8
    assert r.entry_diagnostics[("NIFTY","bearish")]["observations"]==8
    assert r.entry_diagnostics[("BANKNIFTY","bullish")]["observations"]==0
    assert r.scanner.lanes[("NIFTY","future")].observations==21


def test_ambiguous_contract_and_retired_session_are_not_blended():
    r=Replay(Research(),warmup=12)
    r.consume("NIFTY","future",row(1,100))
    r.consume("NIFTY","future",row(2,101,session="two"))
    r.consume("NIFTY","future",row(3,102,session="one"))
    assert r.lane_stats[("NIFTY","future")]["retired_identity"]==1
    assert r.scanner.lanes[("NIFTY","future")].epoch[1]=="two"
    different=row(4,100);different["key"]="different-contract"
    with pytest.raises(ValueError,match="multiple active"):r.consume("NIFTY","future",different)


def test_equal_deadline_observations_remain_until_strictly_later_frontier():
    trace=[]
    r=Research(trace=trace.append)
    r.event(event("TRIGGERED",0,100),"TRENDING")
    r.observe("NIFTY",tick(30,101),DAY)
    r.observe("NIFTY",tick(30,103),DAY)
    assert not [x for x in trace if x["type"]=="OUTCOME"]
    r.observe("NIFTY",tick(31,99),DAY)
    final=next(x for x in trace if x["type"]=="OUTCOME")
    assert final["horizon_seconds"]==30
    assert final["mfe_points"]==3 and final["samples"]==2


def test_missing_sequence_is_diagnostic_but_null_sequence_fails(tmp_path):
    p=create(tmp_path/"a",[record(1,"NIFTY","future",row(1,100)),
                           record(3,"NIFTY","future",row(2,100))])
    assert run([p])["input"]["sequence_gaps"]==1
    with closing(sqlite3.connect(p)) as db:
        db.execute("UPDATE data_catalog SET sequence=NULL WHERE sequence=3")
        db.commit()
    with pytest.raises(ValueError,match="sequence"):run([p])


def test_payload_identity_mismatch_fails_even_when_checksum_matches(tmp_path):
    a=record(1,"NIFTY","future",row(1,100))
    bad=HistoricalRecord(a.source,a.instrument,a.timeframe,a.timestamp_ns,
                         {**a.payload,"token":"foreign"},a.sequence)
    p=create(tmp_path/"a",[bad])
    with pytest.raises(ValueError,match="identity mismatch"):run([p])


def test_holdout_is_session_separated_and_no_cost_is_not_zero():
    r=Research(holdout_from="2026-12-08")
    assert r.split(DAY)=="DEVELOPMENT" and r.split("2026-12-08")=="HOLDOUT"
    assert r.cost is None
    with pytest.raises(ValueError):Research(cost=float("nan"))


def test_censored_window_due_to_epoch_change_never_completed_from_new_epoch():
    r=Replay(Research(),warmup=12)
    r.consume("NIFTY","future",tick(0,100))
    r.research.event(event("TRIGGERED",0,100),"BALANCED")
    shifted=tick(180,120)
    shifted["session"]="two"
    r.consume("NIFTY","future",shifted)
    outcomes=r.report()["trigger_outcomes"]
    assert all(x["censored"]==1 and x["precision_target_first"] is None for x in outcomes)


def test_output_is_never_published_on_corrupt_input(tmp_path):
    a=record(1,"NIFTY","future",row(1,100))
    bad=HistoricalRecord(a.source,a.instrument,a.timeframe,a.timestamp_ns,
                         {**a.payload,"token":"foreign"},a.sequence)
    p=create(tmp_path/"input",[bad])
    out,trace=tmp_path/"result.json",tmp_path/"trace.jsonl"
    assert main(["--offline-copy",str(p),"--output",str(out),"--trace-output",str(trace)])==1
    assert not out.exists() and not trace.exists()


@pytest.mark.parametrize("symbol,direction,oi_sign,expected",[
    ("NIFTY",1,-1,"SHORT_COVERING"),
    ("BANKNIFTY",1,1,"LONG_BUILD_UP"),
    ("NIFTY",-1,-1,"LONG_UNWINDING"),
    ("BANKNIFTY",-1,1,"SHORT_BUILD_UP"),
])
def test_all_four_real_replay_classifications(symbol,direction,oi_sign,expected):
    source=live_follow(live_prefix())["tapes"]["NIFTY"]
    traces=[]
    r=Replay(Research(trace=traces.append))
    def transform(original,kind,i):
        # Mirror price path, quotes and depth symmetrically about the correct
        # underlying's base. Change only the final distinct futures OI print.
        center=26030 if kind=="future" else 26000
        base=center+(34000 if symbol=="BANKNIFTY" else 0)
        out={**original,"key":f"{symbol}:{kind}",
             "price":base+direction*(original["price"]-center)}
        out["bid"],out["ask"]=out["price"]-.05,out["price"]+.05
        if direction==-1:out["bid_qty"],out["ask_qty"]=out["ask_qty"],out["bid_qty"]
        if kind=="future":out["oi"]=1000 if i<57 else 1000+oi_sign*10
        return out
    for i in range(48):
        for kind in ("index","future"):
            r.consume(symbol,kind,transform(source[kind][i],kind,i))
    for i,value in enumerate(source["future"][48:],48):
        r.consume(symbol,"future",transform(value,"future",i))
    arm=next(x for x in traces if x["type"]=="SIGNAL" and x["state"]=="PRE_IMPULSE")
    trig=next(x for x in traces if x["type"]=="SIGNAL" and x["state"]=="TRIGGERED")
    assert arm["setup_id"]==trig["setup_id"]
    assert trig["positioning"]==expected and trig["underlying"]==symbol
    assert trig["direction"]==("BULLISH" if direction==1 else "BEARISH")


def test_missing_quote_fields_and_old_source_arrivals_not_rejected_by_wall_age(tmp_path):
    a=record(1,"NIFTY","index",row(1,26000,kind="index"))
    b=record(2,"NIFTY","future",row(1,26030))
    a=HistoricalRecord(a.source,a.instrument,a.timeframe,a.timestamp_ns,
                       {**a.payload,"provider_session_id":None,"provider_sequence_number":None},a.sequence)
    b=HistoricalRecord(b.source,b.instrument,b.timeframe,b.timestamp_ns,
                       {**b.payload,"bid":None,"ask":None,"oi":None},b.sequence)
    p=create(tmp_path/"detached",[a,b])
    result=run([p])
    assert result["input"]["rows"]==2
    assert sum(lane.get("consumed",0) for lane in result["lanes"])==2
    assert sum(lane.get("partial_price",0) for lane in result["lanes"])==0


def daily_fixture():
    return {"version":1,"source":"NSE_AUTHORIZED_EOD","for_session":DAY,
            "previous_session":"2026-12-04",
            "indices":{"NIFTY":{"open":25900,"high":26100,"low":25800,"close":26000},
                       "BANKNIFTY":{"open":59900,"high":60100,"low":59800,"close":60000}},
            "month_context":{"coverage":"OBSERVED_SESSIONS_ONLY","sessions":2,
                "first_session":"2026-12-03","last_session":"2026-12-04",
                "indices":{"NIFTY":{"high":26200,"low":25700,"mean_daily_range":300},
                           "BANKNIFTY":{"high":60200,"low":59700,"mean_daily_range":300}}}}


def test_daily_research_preserves_baseline_and_partitions_every_outcome(tmp_path):
    paths,_=corpus(tmp_path)
    baseline=run(paths)
    traces=[]
    studied=run(paths,daily_snapshot=daily_fixture(),trace=traces.append)
    assert studied["events"]==baseline["events"]
    assert studied["early_watches"]==baseline["early_watches"]
    assert studied["entry_diagnostics"]==baseline["entry_diagnostics"]
    outcomes=studied["trigger_outcomes"]
    assert [x for x in outcomes if not x["group"].startswith(("DAILY:","MONTH:"))]==baseline["trigger_outcomes"]
    for row in (x for x in outcomes if x["group"]=="ALL"):
        for prefix in ("DAILY:","MONTH:"):
            cohort=[x for x in outcomes if x["group"].startswith(prefix)
                    and all(x[k]==row[k] for k in ("split","symbol","horizon_seconds"))]
            for field in ("total","complete","censored","target_first","stop_first","neither"):
                assert sum(x[field] for x in cohort)==row[field]
    assert all("daily_geometry" in x and "month_geometry" in x
               for x in traces if x["type"]=="SIGNAL")
    assert studied["daily_context_study"]["independent_pre_session_availability_verified"] is False


def test_daily_labels_use_earlier_spot_not_futures_or_future_spot():
    r=Replay(Research(),warmup=12,daily_snapshot=daily_fixture())
    spot=row(1,26050,kind="index")
    r.consume("NIFTY","index",spot)
    e=event("TRIGGERED",1,27000)
    e["source_ns"]=key(spot)[0]+1
    assert r.daily_labels(e)==("PRIOR_RANGE_DIRECTIONAL_HALF","INSIDE_OBSERVED_MONTH")
    assert r.daily_labels({**e,"direction":"BEARISH"})==("PRIOR_RANGE_OPPOSITE_HALF","INSIDE_OBSERVED_MONTH")
    assert r.daily_labels({**e,"source_ns":key(spot)[0]})==("UNKNOWN","UNKNOWN")
    assert r.daily_labels({**e,"session_date":"2026-12-08"})==("UNKNOWN","UNKNOWN")
    assert r.daily_labels({**e,"underlying":"BANKNIFTY"})==("UNKNOWN","UNKNOWN")


def test_daily_snapshot_cli_bounds_and_hash(tmp_path):
    paths,_=corpus(tmp_path)
    snapshot=tmp_path/"daily.json"
    snapshot.write_text(json.dumps(daily_fixture()))
    out=tmp_path/"daily-report.json"
    args=["--offline-copy",*[str(p) for p in paths],"--daily-context",str(snapshot),"--output",str(out)]
    assert main(args)==0
    result=json.loads(out.read_bytes())
    assert result["daily_context_study"]["snapshot_sha256"]==sha256(snapshot.read_bytes()).hexdigest()
    snapshot.write_bytes(b"x"*4097)
    assert main(["--offline-copy",str(paths[0]),"--daily-context",str(snapshot)])==1
