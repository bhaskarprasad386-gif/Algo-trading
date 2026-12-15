from datetime import datetime
from hashlib import sha256
import json
from zoneinfo import ZoneInfo

from app.analytics.iv_research_recorder import TapeReceiver

DAY="2026-12-11"
STAMP=int(datetime(2026,12,11,10,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9


def envelope(op,**kwargs):
    return {"contract":"iv-research-tape-ipc-v1","session_date":DAY,"generation":"a"*32,
            "operation":op,**kwargs}


def frame(seq):
    return envelope("frame",sequence=seq,frame={"underlying":"NIFTY","expiry":"2026-12-15",
        "now_ns":STAMP+seq,"status":"DEGRADED","spot":None,"live_samples":[],"evaluation_policy":{}})


def test_missing_sequence_and_tail_visible_in_seal(tmp_path):
    r=TapeReceiver(tmp_path,min_free=0)
    assert r.accept(frame(1))
    assert r.accept(frame(3))
    assert r.accept(envelope("finish",offered=4))
    path=next(tmp_path.glob("*.jsonl"))
    seal=json.loads((tmp_path/(path.name+".seal.json")).read_text())
    assert seal["missing"]==2 and seal["sequence_gaps"]==1
    assert seal["sha256"]==sha256(path.read_bytes()).hexdigest()
    assert not seal["lossless_offered_prefix"] and not seal["training_ready"]
    r.close()


def test_crash_prefix_not_resumed_or_sealed(tmp_path):
    r=TapeReceiver(tmp_path,min_free=0)
    assert r.accept(frame(1))
    r.close()
    assert not list(tmp_path.glob("*.seal.json"))
    other=TapeReceiver(tmp_path,min_free=0)
    assert not other.accept(frame(2))
    assert not list(tmp_path.glob("*.seal.json"))
    other.close()


def test_order_and_storage_budget_fail_closed(tmp_path):
    r=TapeReceiver(tmp_path,min_free=0)
    assert r.accept(frame(2))
    assert not r.accept(frame(1))
    assert not r.accept(envelope("finish",offered=2))
    assert not list(tmp_path.glob("*.seal.json"))
    r.close()
    sub=tmp_path/"small"
    sub.mkdir()
    small=TapeReceiver(sub,max_tape=1024,max_total=1024,min_free=0)
    assert not small.accept(frame(1))
    assert not list(sub.glob("*.seal.json"))
