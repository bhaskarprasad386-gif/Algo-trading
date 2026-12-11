from datetime import datetime
from hashlib import sha256
import json
from zoneinfo import ZoneInfo

import pytest

from app.analytics.iv_research_recorder import TapeReceiver
from app.scanner.iv_skew_flip.alerts.replay import _decode,POLICY,replay_frames
from app.scanner.iv_skew_flip.alerts.tape_verification import verified_tape

DAY="2026-12-11"
STAMP=int(datetime(2026,12,11,9,15,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
GEN="a"*32


def make_tape(tmp_path,lossy=False):
    receiver=TapeReceiver(tmp_path,min_free=0)
    def envelope(operation,**kwargs):
        return {"contract":"iv-research-tape-ipc-v1","session_date":DAY,"generation":GEN,
                "operation":operation,**kwargs}
    for seq,symbol in ((1,"NIFTY"),(3 if lossy else 2,"BANKNIFTY")):
        frame={"underlying":symbol,"expiry":"2026-12-15" if symbol=="NIFTY" else "2026-12-29",
               "now_ns":STAMP+seq,"status":"DEGRADED","spot":None,"live_samples":[],
               "evaluation_policy":dict(zip(("strike_step","max_consolidation_points",
                    "wall_tolerance_points","spot_sync_tolerance_points"),POLICY[symbol]))}
        assert receiver.accept(envelope("frame",sequence=seq,frame=frame))
    assert receiver.accept(envelope("finish",offered=3 if lossy else 2))
    receiver.close()
    return tmp_path/(DAY+"-"+GEN+".jsonl")


def test_verified_tape_and_actual_replay(tmp_path):
    path=make_tape(tmp_path)
    with verified_tape(path,_decode) as (frames,evidence):
        report=replay_frames(frames)
    assert report["performance"]["frames"]==2
    assert evidence["frames"]==2 and evidence["sha256"]==sha256(path.read_bytes()).hexdigest()
    assert evidence["indices"]["NIFTY"]["regular_minute_buckets"]==1
    assert evidence["indices"]["BANKNIFTY"]["regular_live_frames"]==0
    assert not evidence["complete_session_certified"] and not evidence["training_ready"]


def test_lossy_missing_and_tampered_tapes_rejected(tmp_path):
    path=make_tape(tmp_path,lossy=True)
    with pytest.raises(ValueError,match="lossy"):
        with verified_tape(path,_decode):
            pass
    clean=tmp_path/"clean"
    clean.mkdir()
    path=make_tape(clean)
    raw=path.read_bytes()
    path.write_bytes(raw.replace(b"DEGRADED",b"DEGRADEE",1))
    with pytest.raises(ValueError,match="digest"):
        with verified_tape(path,_decode):
            pass
    path.write_bytes(raw)
    seal=clean/(path.name+".seal.json")
    seal.unlink()
    with pytest.raises(FileNotFoundError):
        with verified_tape(path,_decode):
            pass


def test_second_pass_and_exhaustion_required(tmp_path):
    path=make_tape(tmp_path)
    with pytest.raises(ValueError,match="incomplete"):
        with verified_tape(path,_decode) as (frames,_):
            next(frames)
    with pytest.raises(ValueError,match="digest|changed"):
        with verified_tape(path,_decode) as (frames,_):
            path.write_bytes(path.read_bytes().replace(b"DEGRADED",b"DEGRADEE",1))
            list(frames)
