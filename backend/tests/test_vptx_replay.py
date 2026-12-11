from hashlib import sha256
import importlib.util
import json
from pathlib import Path

import pytest

from app.scanner.vptx_replay import replay, validate_frame
from app.scanner.vptx_live_mailbox import write_snapshot, MAX_FEED_BYTES
from tests.test_vptx_live_worker import NOW, frame, row
from tests.test_vptx_incremental_tape import add_ring_baseline, push


def corpus(tmp_path):
    f=add_ring_baseline(frame())
    p=tmp_path/"corpus.jsonl"
    with p.open("w") as fp:
        fp.write(json.dumps(f)+"\n")
        for i in range(1,6):
            for sym in ("NIFTY","BANKNIFTY"):
                for kind in ("index","future"):
                    old=f["tapes"][sym][kind][-1]
                    push(f,sym,kind,row(NOW+i*100,old["price"]+.4,kind=kind,symbol=sym,volume=1500+i*10,session=old["session"]))
            f["published_at_ms"]=NOW+i*100
            fp.write(json.dumps(f)+"\n")
    return p,sha256(p.read_bytes()).hexdigest()


def test_offline_replay_exact_parity_no_real_calibration_claim(tmp_path):
    p,digest=corpus(tmp_path)
    result=replay(p,expected_sha256=digest,source_kind="synthetic")
    assert result["semantic_parity"] and result["frames"]==6
    assert result["arrival_coverage"]["NIFTY"]["future"]["delivered"]==5
    assert result["arrival_coverage"]["BANKNIFTY"]["index"]["delivered"]==5
    assert result["real_market_calibration_accepted"] is False
    assert result["external_notifications_sent"] is result["orders_enabled"] is False
    with pytest.raises(ValueError,match="SHA-256 mismatch"):
        replay(p,expected_sha256="0"*64,source_kind="synthetic")


@pytest.mark.parametrize("field,value", [("version",True),("source","MANUAL"),("enabled","true"),("published_at_ms",False)])
def test_capture_validator_rejects_invalid_envelope(field,value):
    f=add_ring_baseline(frame())
    f[field]=value
    with pytest.raises(ValueError):
        validate_frame(f)


def test_capture_strips_journal_path_private_exclusive_output(tmp_path):
    path=Path(__file__).resolve().parents[1]/"scripts/replay_vptx_accepted_tape.py"
    spec=importlib.util.spec_from_file_location("vptx_capture",path)
    mod=importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    source=tmp_path/"tape.json";target=tmp_path/"capture.jsonl"
    f=add_ring_baseline(frame());f["journal_path"]="/private/not-read.sqlite3"
    write_snapshot(source,f,max_bytes=MAX_FEED_BYTES)
    result=mod.capture(source,target,frames=1,interval=.5)
    assert result["sha256"]==sha256(target.read_bytes()).hexdigest()
    assert target.stat().st_mode & 0o777==0o600
    assert "journal_path" not in json.loads(target.read_text())
    with pytest.raises(FileExistsError):
        mod.capture(source,target,frames=1,interval=.5)
