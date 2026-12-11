from datetime import datetime
from types import SimpleNamespace
from time import monotonic,sleep
from zoneinfo import ZoneInfo
import hashlib
import json

from app.scanner.iv_skew_flip.alerts.durable_capture import DurableEvaluationCapture

STAMP=int(datetime(2026,12,11,10,tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9


def offer(capture,stamp=STAMP):
    return capture.offer(underlying="NIFTY",expiry="2026-12-15",now_ns=stamp,
        snapshot={"status":"DEGRADED","live_samples":()},spot=SimpleNamespace(price=25900,timestamp_ns=stamp),
        policy={"strike_step":50.0},futures_context={"mode":"SHADOW_ONLY"})


def admit(capture,stamp=STAMP):
    end=monotonic()+1
    while monotonic()<end:
        if offer(capture,stamp):
            return True
        sleep(.005)
    return False


def test_sealed_prefix_digest_and_loss_accounting(tmp_path):
    path=tmp_path/"frames.jsonl"
    capture=DurableEvaluationCapture(path,session_date="2026-12-11")
    assert capture.start()
    with capture._lock:
        assert not offer(capture)
    assert admit(capture)
    result=capture.close()
    assert result["sealed"] and result["written"]==1
    raw=path.read_bytes()
    seal=json.loads(capture.manifest.read_text())
    assert seal["sha256"]==hashlib.sha256(raw).hexdigest()
    assert not seal["lossless_offered_prefix"]
    assert not seal["training_ready"]
    assert json.loads(raw)["futures_context"]["mode"]=="SHADOW_ONLY"


def test_exclusive_creation_and_failed_encoding_never_seal(tmp_path):
    path=tmp_path/"existing.jsonl"
    path.write_text("keep")
    capture=DurableEvaluationCapture(path,session_date="2026-12-11")
    assert not capture.start()
    assert capture.close()["error"]=="FileExistsError"
    assert path.read_text()=="keep"
    other=DurableEvaluationCapture(tmp_path/"bad.jsonl",session_date="2026-12-11")
    assert other.start()
    assert admit(other,stamp=1)
    result=other.close()
    assert result["error"]=="ValueError"
    assert not result["sealed"] and not other.manifest.exists()
