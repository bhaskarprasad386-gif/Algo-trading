from datetime import datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo
import json

from app.scanner.iv_skew_flip.alerts.frame_capture import EvaluationFrameCapture
from app.scanner.iv_skew_flip.alerts.models import OptionObservation
from app.scanner.iv_skew_flip.alerts.orchestrator import IVEarlyEntryAlertEngine

NOW=datetime(2026,12,11,12,0,tzinfo=ZoneInfo("Asia/Kolkata"))
NS=int(NOW.timestamp())*10**9

def inputs():
    row=OptionObservation("CE","BANKNIFTY","2026-12-29",64600,"CE",
        NS-30*10**9,NS,NS,64600,12.0,"BROKER_NATIVE",99,101,100,
        None,None,100,"ANGEL_ONE",NS)
    return dict(underlying="BANKNIFTY",expiry="2026-12-29",now_ns=NS,
                snapshot={"status":"LIVE","live_samples":[row]},
                spot=SimpleNamespace(price=64600,timestamp_ns=NS),
                policy={"strike_step":100.0})

def test_capture_preserves_original_timestamps_and_missing_oi_without_io():
    capture=EvaluationFrameCapture(max_frames=1)
    assert capture.offer(**inputs())
    assert not capture.offer(**inputs())
    status=capture.snapshot()
    assert status["frames"]==1 and status["dropped"]==1 and not status["runtime_parity"]
    line,=capture.seal()
    frame=json.loads(line)
    assert frame["live_samples"][0]["oi"] is None
    assert frame["live_samples"][0]["source_timestamp_ns"]==NS-30*10**9
    assert frame["evaluation_policy"]["strike_step"]==100.0

def test_capture_failure_does_not_change_evaluator_watch():
    class Store:
        def expire_session_alerts(self,**kw):return 0
        def invalidate_breached_oi_walls(self,**kw):return 0
    class FailedCapture:
        def offer(self,**kw):raise RuntimeError("capture failure")
    engine=IVEarlyEntryAlertEngine(Store(),frame_capture=FailedCapture())
    result=engine.evaluate(sampler=SimpleNamespace(),spot=None,expiry="2026-12-29",
        now=NOW,now_ns=NS,underlying="BANKNIFTY",
        sampler_snapshot={"status":"DEGRADED","live_samples":[]})
    assert result["reason"]=="SAMPLER_NOT_AVAILABLE"

def test_capture_byte_budget_and_nonblocking_export():
    capture=EvaluationFrameCapture(max_bytes=1024)
    params=inputs()
    # Force the byte bound with multiple full observations.
    params["snapshot"]["live_samples"]*=4
    assert not capture.offer(**params)
    assert capture.snapshot()["closed"] and capture.snapshot()["bytes"]==0
    other=EvaluationFrameCapture()
    with other._lock:
        assert not other.offer(**inputs())
    assert other.snapshot()["dropped"]==1
