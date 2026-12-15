"""Session-map acceptance; synthetic Shared Runner frames and read-only journal."""
from datetime import datetime
import json
import sqlite3

import pytest

from app.scanner.short_covering_long_unwinding.live_engine import epoch, key, directional_scores
from app.scanner.short_covering_long_unwinding.live_worker import PositioningScanner, Runtime
from app.scanner.short_covering_long_unwinding.session_context import (
    SessionContext, VolumeLedger, ObservedRange, PriorSessionReader,
    VOLUME_WINDOW, PROFILE_RADIUS, PRIOR_PAGE, previous_regular_day,
)
from app.scanner.vptx_live_mailbox import write_snapshot, read_snapshot, MAX_FEED_BYTES
from tests.test_positioning_live import frame, row, append, index
from zoneinfo import ZoneInfo

IST=ZoneInfo("Asia/Kolkata")


def tick(h,m,s,p,vol,*,d=7,seq=1,expiry="2026-12-29",session="one",symbol="NIFTY"):
    r=row(seq,p,symbol=symbol,session=session)
    stamp=int(datetime(2026,12,d,h,m,s,tzinfo=IST).timestamp()*1e9)+seq
    r.update(canonical_ns=stamp,timestamp_ns=stamp,received_ns=stamp+1,sequence=seq,
             volume=vol,expiry=expiry)
    return r


def context(rows,symbol="NIFTY"):
    c=SessionContext(symbol);c.reset(epoch(rows[0]))
    for r in rows:c.add(r)
    return c


def test_session_volume_matches_independent_source_order_reference():
    rows=[tick(9,15,i,26000+p,v,seq=i+1) for i,(p,v) in enumerate([
        (0,100),(7,125),(12,210),(8,255),(22,275),(19,300)])]
    c=context([rows[0],rows[2],rows[3],rows[5],rows[1],rows[4]])
    weights=[b["volume"]-a["volume"] for a,b in zip(rows,rows[1:])]
    total=sum(weights)
    oracle=sum(w*b["price"] for w,b in zip(weights,rows[1:]))/total
    e=c.snapshot()
    assert e["observed_volume"]==total
    assert e["vwap"]==pytest.approx(oracle)
    assert e["profiled_volume"]==total
    assert e["profile_coverage"]==1
    assert e["high"]==26022 and e["low"]==26000 and e["open"]==26000
    assert e["opening_status"]=="FORMING" and e["opening_observations"]==6
    assert e["vwap_lower"]<=e["vwap"]<=e["vwap_upper"]
    assert e is c.snapshot()


def test_volume_resets_missing_and_gap_cannot_create_false_volume():
    a=tick(9,15,0,26000,500)
    b=tick(9,15,1,26001,550)
    reset=tick(9,15,2,26002,5)
    missing=tick(9,15,3,26003,None)
    d=tick(9,15,4,26004,100)
    c=context([a,b,reset,missing,d])
    c.mark_gap()
    c.add(tick(9,15,5,26005,100_000))
    c.add(tick(9,15,6,26006,100_010))
    e=c.snapshot()
    assert e["observed_volume"]==60
    assert e["volume_resets"]==1 and e["missing_volume_edges"]==2
    assert e["gap_edges"]==1 and e["arrival_gaps"]==1


def test_volume_window_bound_and_old_tick_keeps_extrema_without_false_volume():
    rows=[]
    for i in range(500):
        r=tick(9,15+i//60,i%60,26000+i*.01,1000+i,seq=i+1)
        rows.append(r)
    c=context(rows)
    before=c.snapshot()
    assert before["observed_volume"]==499 and len(c.volume.rows)==VOLUME_WINDOW
    late=tick(9,15,0,25800,999,seq=0)
    c.add(late)
    e=c.snapshot()
    assert e["low"]==25800 and e["open"]==25800
    assert e["observed_volume"]==before["observed_volume"]
    assert e["late_volume_unallocated"]==1 and e["observations"]==501
    assert len(c.volume.bins)<=2*PROFILE_RADIUS+1


def test_profile_bounded_overflow_nodes_and_value_area():
    prices=[26000,26005,26015,26025,26035,26045,30000]
    volumes=[0,10,60,65,105,115,125]
    c=context([tick(9,15,i,p,v,seq=i+1) for i,(p,v) in enumerate(zip(prices,volumes))])
    e=c.snapshot()
    assert e["profile_overflow_volume"]==10
    assert e["observed_volume"]==125 and e["profiled_volume"]==115
    assert e["poc"]==26015
    assert e["hvn"]==[26015,26035]
    assert e["lvn"]==[26025]
    assert e["value_area_low"]<=e["poc"]<=e["value_area_high"]


def test_opening_range_membership_source_clock_not_wall_freshness():
    rows=[tick(9,14,59,25900,10),tick(9,15,0,26000,20),
          tick(9,29,59,26030,100),tick(9,30,0,26100,120),
          tick(15,30,1,26200,150)]
    c=context(rows)
    e=c.snapshot()
    assert e["outside_session_observations"]==2
    assert e["opening_high"]==26030 and e["opening_low"]==26000
    assert e["high"]==26100 and e["opening_status"]=="OBSERVED"
    # A delayed opening observation still revises the opening range.
    c.add(tick(9,20,0,25950,25))
    assert c.snapshot()["opening_low"]==25950


def test_previous_regular_day_and_expiry_fence():
    assert previous_regular_day("2026-12-07")=="2026-12-04"
    assert previous_regular_day("2026-12-28")=="2026-12-24"
    assert previous_regular_day("2027-01-04") is None
    old=tick(10,0,0,26000,10,d=4)
    c=context([old,tick(10,0,1,26020,20,d=4)])
    c.reset(epoch(tick(10,0,0,26100,5,d=7,session="two")))
    e=c.snapshot()
    assert e["prior"]["source"]=="PREVIOUS_LIVE_PARTIAL" and e["prior"]["high"]==26020
    assert e["high"] is None and e["observed_volume"]==0
    c.reset(epoch(tick(10,0,0,26100,5,d=7,expiry="2027-01-26")))
    assert c.snapshot()["prior"]["source"] is None


def make_journal(path,rows):
    with sqlite3.connect(path) as db:
        db.execute("""CREATE TABLE data_catalog (source TEXT,instrument TEXT,timeframe TEXT,
                   timestamp_ns INTEGER,sequence INTEGER,payload_json TEXT)""")
        db.execute("CREATE INDEX ix ON data_catalog(source,instrument,timeframe,timestamp_ns,sequence)")
        for i,r in enumerate(rows,1):
            payload={"ltp":r["price"],"provider_session_id":r["session"],
                     "provider_sequence_number":r["sequence"],"received_at_wall_ns":r["received_ns"],
                     "exchange_timestamp_ns":r["timestamp_ns"],"expiry":r["expiry"],"volume":r["volume"]}
            db.execute("INSERT INTO data_catalog VALUES (?,?,?,?,?,?)",
                       ("shared-index-runner",r["key"],"tick",r["canonical_ns"],i,json.dumps(payload)))


def journal_rows():
    return [tick(9,15+i//60,i%60,26000+i,100+i,d=4,seq=i+1) for i in range(PRIOR_PAGE+4)]


def test_prior_journal_exact_day_contract_paginated_and_not_published_until_complete(tmp_path):
    rows=journal_rows()
    rows += [tick(10,0,0,999999,10,d=4,expiry="2027-01-26"),
             tick(10,0,0,888888,10,d=4,symbol="BANKNIFTY"),
             tick(8,0,0,777777,10,d=4),tick(10,0,0,666666,10,d=3)]
    base=tmp_path/"journal.sqlite3"
    shard=tmp_path/"journal_2026_12_04.sqlite3"
    make_journal(shard,rows)
    c=context([tick(10,0,0,26100,10)])
    assert not c.work_prior(str(base))
    assert c.snapshot()["prior"]["status"]=="READING_JOURNAL"
    assert c.snapshot()["prior"]["high"] is None
    assert c.work_prior(str(base))
    p=c.snapshot()["prior"]
    assert p["status"]=="JOURNAL_OBSERVED" and p["pages"]==2
    assert p["observations"]==PRIOR_PAGE+4
    assert p["low"]==26000 and p["high"]==26000+PRIOR_PAGE+3
    assert not c.work_prior(str(base))
    assert c.snapshot()["prior"]==p


def test_prior_missing_and_corrupt_are_optional(tmp_path):
    c=context([tick(10,0,0,26100,10)])
    base=tmp_path/"missing.sqlite3"
    assert not c.work_prior(str(base))
    assert c.snapshot()["prior"]["status"]=="JOURNAL_NOT_PRESENT"
    assert c.snapshot()["prior"]["high"] is None
    with sqlite3.connect(base) as db:db.execute("CREATE TABLE unrelated (a TEXT)")
    for _ in range(21):c.work_prior(str(base))
    assert c.snapshot()["prior"]["status"]=="JOURNAL_RETRY"
    assert c.snapshot()["prior"]["high"] is None


def test_causal_opening_sweep_uses_same_liquidity_cap():
    c=context([tick(9,15,i,p,100+i,seq=i+1) for i,p in enumerate([100,110,102])])
    path=[tick(9,31,i,p,200+i,seq=i+1) for i,p in enumerate([102,100,98,99,101,104])]
    m={"unit":1.,"fast":2.,"slow":2.,"price":104.,"bull_reclaim":False,"bear_reclaim":False,
       "flow":None,"flow_coverage":0.,"imbalance":None,"basis_change":None,
       "buy_absorption_proxy":False,"sell_absorption_proxy":False,"window_vwap":None}
    c.corroborate(path,m)
    assert m["session_bull_reclaim"]=="OPENING_LOW"
    assert m["session_bear_reclaim"] is None
    scores=directional_scores(m)
    assert scores[1]["groups"]["liquidity"]==.5
    m["bull_reclaim"]=True
    assert directional_scores(m)[1]["groups"]["liquidity"]==1.
    earlier=[tick(9,20,i,p,200+i,seq=i+1) for i,p in enumerate([102,100,98,99,101,104])]
    c.corroborate(earlier,m)
    assert m["session_bull_reclaim"] is None


def test_worker_session_keeps_all_arrivals_and_idle_cache():
    f=frame(length=48)
    c=PositioningScanner();out=c.step(f)
    first=index(out)["session_context"]
    assert first["observations"]==48 and first["observed_volume"]==470
    for i in range(48,700):append(f,row(i,26000+i*.1))
    out=c.step(f)
    e=index(out)["session_context"]
    # 652 new futures arrivals overflow the 512 ring; explicit gap, no
    # unobserved volume across the ordinal discontinuity.
    assert e["arrival_gaps"]==1
    assert e["observations"]==48+512
    assert e["observed_volume"]==470+5110
    assert e["status"]=="OBSERVED_PARTIAL"
    idle=c.step(f,changed=False)
    assert index(idle)["session_context"] is e


def test_runtime_prior_page_after_publication_and_no_retroactive_alert(tmp_path):
    f=frame()
    base=tmp_path/"journal.sqlite3"
    make_journal(base,journal_rows())
    f["journal_path"]=str(base)
    feed,result,options=[tmp_path/x for x in ("feed.json","result.json","options.json")]
    write_snapshot(feed,f,max_bytes=MAX_FEED_BYTES)
    runtime=Runtime(feed,result,options)
    assert runtime.cycle()
    assert index(read_snapshot(result))["session_context"]["prior"]["status"]=="WAITING_FOR_JOURNAL"
    for _ in range(10):assert runtime.cycle()
    n=index(read_snapshot(result))
    assert n["session_context"]["prior"]["status"]=="JOURNAL_OBSERVED"
    assert not n["recent_alerts"]


def test_recovered_range_merges_only_after_verified_replay():
    c=context([tick(10,0,0,26020,100)])
    c.mark_gap()
    r=ObservedRange()
    r.add(tick(9,15,0,25900,10))
    r.add(tick(9,25,0,26040,20))
    c.merge_recovered_range(r)
    e=c.snapshot()
    assert e["opening_low"]==25900 and e["opening_high"]==26040
    assert e["observations"]==3 and e["observed_volume"]==0


def test_opening_range_journal_restores_midday_context_without_volume_double_count(tmp_path):
    base=tmp_path/"journal.sqlite3"
    shard=tmp_path/"journal_2026_12_07.sqlite3"
    rows=[tick(9,15,0,25900,100),tick(9,20,0,26040,1000),
          tick(9,29,59,25950,2000),tick(9,30,0,29000,10000)]
    make_journal(shard,rows)
    c=context([tick(10,0,0,26010,10000),tick(10,0,1,26012,10050)])
    for _ in range(5):c.work_history(str(base))
    e=c.snapshot()
    assert e["opening_status"]=="JOURNAL_OBSERVED"
    assert e["opening_high"]==26040 and e["opening_low"]==25900
    assert e["opening_observations"]==0 and e["opening_journal"]["observations"]==3
    assert e["high"]==26040 and e["low"]==25900
    assert e["observed_volume"]==50 and e["vwap"]==26012
    assert e["observations"]==2
    # A delayed current-session tick can revise the journal range without
    # importing any journal volume into the observed live ledger.
    c.add(tick(9,25,0,26060,1500))
    assert c.snapshot()["opening_high"]==26060


def test_auxiliary_session_failure_isolated_from_both_futures_engines(monkeypatch):
    c=PositioningScanner();f=frame();c.step(f)
    def fail(*args):
        raise RuntimeError("synthetic auxiliary fault")
    monkeypatch.setattr(c.sessions["NIFTY"],"add",fail)
    append(f,row(48,26040))
    append(f,row(48,60040,symbol="BANKNIFTY"),symbol="BANKNIFTY")
    out=c.step(f)
    assert index(out)["status"]==index(out,"BANKNIFTY")["status"]=="CALCULATED"
    assert index(out)["features"]["price"]==26040
    assert index(out)["session_context"]["status"]=="SESSION_CALCULATION_ERROR"
    assert index(out)["session_context"]["faults"]==1
    assert index(out,"BANKNIFTY")["session_context"]["observations"]==49
    append(f,row(49,26041))
    assert index(c.step(f))["features"]["price"]==26041


def test_prior_reader_bounded_oversized_payload_fails_optional_context(tmp_path):
    base=tmp_path/"journal.sqlite3"
    make_journal(base,journal_rows()[:1])
    with sqlite3.connect(base) as db:
        db.execute("UPDATE data_catalog SET payload_json=?",("x"*20000,))
    c=context([tick(10,0,0,26020,100)])
    assert c.work_prior(str(base))
    assert c.snapshot()["prior"]["status"]=="JOURNAL_INVALID"
    assert c.snapshot()["prior"]["high"] is None
    assert c.snapshot()["high"]==26020


def test_late_in_window_randomized_vwap_reference():
    import random
    rng=random.Random(270)
    rows=[tick(9,15+i//60,i%60,26000+rng.randrange(-25,25),1000+i*10,seq=i+1)
          for i in range(120)]
    reordered=rows.copy();rng.shuffle(reordered)
    c=context(reordered)
    e=c.snapshot()
    expect=sum(r["price"]*10 for r in rows[1:])/((len(rows)-1)*10)
    assert e["vwap"]==pytest.approx(expect)
    assert e["observed_volume"]==1190
    assert e["profiled_volume"]==1190
