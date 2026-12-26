"""Exact incremental edge and full-scanner differential acceptance."""
from copy import deepcopy
from random import Random

import pytest

from app.scanner.vptx_incremental_tape import IncrementalTape, FullRebuildTape
from app.scanner.vptx_live_worker import (
    LiveScanner, classify_interval, classified_ticks, live_flow_metrics, observation_key,
)
from app.scanner.vpt_x_reversal_engine import _metrics
from app.scanner.vptx_replay import semantic_result
from tests.test_vptx_live_worker import NOW, row, frame
from tests.test_vptx_early_entry import IMPULSE, replay_frame


def tape(rows, capacity=180, cls=IncrementalTape):
    return cls(rows, key=observation_key, classifier=classify_interval, capacity=capacity)


def test_incremental_classification_work_at_boundaries():
    rows = [row(NOW+i, 100+i, volume=i) for i in range(5)]
    t = tape(rows, capacity=5)
    assert t.classifications == 4
    assert t.insert(row(NOW+5, 105, volume=5)) == (True, True)
    assert t.classifications == 5
    revised = {**rows[2], "price": 109, "volume": 23}
    assert t.insert(revised) == (False, True)
    assert t.classifications == 7
    late = {**rows[3], "canonical_ns": rows[3]["timestamp_ns"]+1, "price": 88}
    assert t.insert(late) == (False, True)
    assert t.classifications == 9
    assert t.insert(rows[0]) == (False, False)
    assert t.classifications == 9
    assert t.classified() == classified_ticks(t.rows)
    assert len(t.rows) == 5 and len(t.intervals) == 4


def test_source_mutation_cannot_corrupt_cached_intervals():
    rows = [row(NOW+i, 100+i, volume=i) for i in range(4)]
    t = tape(rows)
    rows[1]["price"] = 200
    assert t.rows[1]["price"] == 101
    t.insert(rows[1])
    assert t.rows[1]["price"] == 200
    assert t.classified() == classified_ticks(t.rows)


@pytest.mark.parametrize("capacity", [2, 17, 180])
def test_random_late_revisions_and_eviction_against_full_rebuild(capacity):
    rng=Random(907)
    inc, ref = tape([], capacity), tape([],capacity,FullRebuildTape)
    for i in range(1000):
        n=max(0,i-rng.randint(0, min(i,300))) if i%3==0 else i
        r=row(NOW+n//2, 100+rng.uniform(-2,2), volume=rng.choice([None,0,3.7,i/3,i*17]))
        # Multiple canonical events at one source exchange millisecond.
        r["canonical_ns"]=(NOW+n//2)*1_000_000+n%2
        r["received_ns"]=r["canonical_ns"]
        if i%7==0: r["bid"]=None
        if i%11==0: r["ask_qty"]=None
        assert inc.insert(r)==ref.insert(r)
        assert inc.rows==ref.rows
        assert inc.classified()==ref.classified()
        assert inc.classified()==classified_ticks(inc.rows)
        assert len(inc.rows)<=capacity and len(inc.intervals)==max(0,len(inc.rows)-1)
    assert inc.classifications <= 2000


def test_live_flow_subset_exact_to_manual_geometry_reference():
    rng=Random(111)
    for n in (24,25,37,70,179):
        rows=[row(NOW+i, 25000+rng.uniform(-20,20), volume=rng.choice([i*10,i/3,None])) for i in range(n+1)]
        ticks,_=classified_ticks(rows)
        expected=_metrics(ticks)
        actual=live_flow_metrics(ticks)
        assert actual=={k:expected[k] for k in actual}


@pytest.mark.parametrize("sign", [1,-1])
def test_actual_reversal_prefixes_emit_identical_lifecycle_and_notification(sign):
    a,b=LiveScanner(),LiveScanner(reference=True)
    base=[p if sign>0 else 50000-p for p in IMPULSE]
    for n in range(25,len(base)+1):
        f,now=replay_frame(base[:n])
        assert semantic_result(a.step(f,now))==semantic_result(b.step(f,now))
    f,now=replay_frame(base+[base[-1]+sign*i for i in (.4,.8,1.2,2,3)])
    f["published_at_ms"] = now+180000
    out=a.step(f,now+180000)
    assert semantic_result(out)==semantic_result(b.step(f,now+180000))
    assert any(e["status"]=="TRIGGERED" for e in out["notification_stream"]["events"])


def add_ring_baseline(f):
    f["arrivals"]={}
    for sym,t in f["tapes"].items():
        f["arrivals"][sym]={}
        for kind, rows in t.items():
            for r in rows: r["canonical_ns"]=r["timestamp_ns"]
            f["arrivals"][sym][kind]=[{**rows[-1],"ordinal":len(rows)}]
    return f


def push(f,sym,kind, r):
    ring=f["arrivals"][sym][kind]
    r=dict(r)
    r.setdefault("canonical_ns",r["timestamp_ns"])
    ring.append({**r,"ordinal":ring[-1]["ordinal"]+1 if ring else 1})
    del ring[:-512]
    rows=f["tapes"][sym][kind]
    records={observation_key(v):v for v in rows}
    records[observation_key(r)]=r
    f["tapes"][sym][kind]=[records[k] for k in sorted(records)[-180:]]


def test_differential_interleaved_lanes_gap_rollover_and_delayed_ticks():
    a,b=LiveScanner(),LiveScanner(reference=True)
    f=add_ring_baseline(frame())
    def compare(now):
        f["published_at_ms"]=now
        out=a.step(deepcopy(f),now)
        assert semantic_result(out)==semantic_result(b.step(deepcopy(f),now))
        return out
    compare(NOW)
    for i in range(1,80):
        for sym in ("NIFTY","BANKNIFTY"):
            for kind in ("index","future"):
                last=f["tapes"][sym][kind][-1]
                r=row(NOW+i*100, last["price"]+(-1)**i*.25,
                      kind=kind,symbol=sym,volume=1000+i*17,session=last["session"])
                if i%9==0:
                    # Late event, including a timestamp much older than the
                    # retained context; receipt continues in arrival order.
                    r["timestamp_ns"]=(NOW-600000-i)*1_000_000
                if i%13==0: r["volume"]=None
                push(f,sym,kind,r)
        if i%4==0: compare(NOW+i*100+180000)
    compare(NOW+200000)
    # Actual ordinal overflow, not elapsed-time filtering.
    lane=f["arrivals"]["NIFTY"]["future"]
    prior=lane[-1]["ordinal"]
    last=f["tapes"]["NIFTY"]["future"][-1]
    push(f,"NIFTY","future",row(NOW+240000,last["price"]+.1,volume=5000,session=last["session"]))
    fresh=lane[-1]
    fresh["ordinal"]=prior+5
    lane[:]=[fresh]
    out=compare(NOW+240000)
    assert out["symbols"][0]["arrival_recovery"]["future"]["missed"]==4
    # Futures contract/session rotation and no backdated external alert.
    for kind in ("future","index"):
        last=dict(f["tapes"]["NIFTY"][kind][-1],session="new:1")
        f["tapes"]["NIFTY"][kind]=[last]
        f["arrivals"]["NIFTY"][kind]=[{**last,"ordinal":1}]
    compare(NOW+241000)
    f["generation"]="new-generation:1"
    compare(NOW+242000)
