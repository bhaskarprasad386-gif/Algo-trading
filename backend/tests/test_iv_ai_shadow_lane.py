from datetime import datetime
from threading import Event
from time import monotonic,sleep
from types import SimpleNamespace
from zoneinfo import ZoneInfo
from copy import deepcopy

from app.scanner.iv_skew_flip.alerts.ai_shadow_lane import IVAIShadowLane
from app.scanner.iv_skew_flip.alerts.research_chart import ChartHistory
from app.scanner.iv_skew_flip.alerts.models import AlertCandidate,AlertState

NS=10**9
IST=ZoneInfo("Asia/Kolkata")
STAMP=int(datetime(2026,12,11,10,tzinfo=IST).timestamp())*NS
MODEL="a"*64


def fixture():
    days=["2026-11-30","2026-12-01","2026-12-02","2026-12-03","2026-12-04",
          "2026-12-07","2026-12-08","2026-12-09","2026-12-10"]
    rows={d:{"available_at_ns":int(datetime.fromisoformat(d+"T18:00:00").replace(tzinfo=IST).timestamp())*NS,
        "indices":{"NIFTY":{"open":25900,"high":25950,"low":25850,"close":25910},
                   "BANKNIFTY":{"open":64600,"high":64700,"low":64500,"close":64610}}} for d in days}
    chart=ChartHistory({"contract":"iv-eod-chart-history-v1","source":"NSE_AUTHORIZED_EOD",
        "for_session":"2026-12-11","coverage_start":days[0],"expected_sessions":days,
        "as_of_ns":STAMP-3600*NS,"rows":rows},session_date="2026-12-11",first_frame_ns=STAMP)
    candidate=AlertCandidate("IV_VOLUME_MOMENTUM","NIFTY","2026-12-15",25900,
        "BULLISH","CE",AlertState.EARLY_ENTRY,STAMP,25900,100,.4,3,"test",
        {"market_structure":{"quality":"OBSERVED","spot":25900,"spot_timestamp_ns":STAMP}})
    return chart,candidate


class Client:
    def __init__(self,invalid=False,hold=False):
        self.invalid=invalid
        self.hold=hold
        self.entered=Event()
        self.release=Event()
        self.request=None

    def submit_with_result(self,request):
        self.request=request
        self.entered.set()
        if self.hold:
            self.release.wait(2)
        return "job"

    def request_result(self,job,*,timeout_seconds):
        r=self.request
        value={k:v for k,v in r.items() if k not in {"contract","features"}}
        value.update(contract="iv-ai-shadow-result-v1",mode="SHADOW_ONLY",
            signals_allowed=False,activation_allowed=False,model_id=MODEL,
            probabilities={"early_adverse_target":.9,"strong_move_target":.1},
            risk_threshold=.5,hypothetical_risk_veto=True)
        if self.invalid:
            value["setup_id"]="b"*64
        return {"status":"READY","value":value}


def offer(lane,candidate,event=1):
    return lane.offer(candidate,event_id=event,now_ns=STAMP,spot_price=25900,spot_timestamp_ns=STAMP)


def admit_for_test(lane,candidate):
    # Retry only synthetic admission; production offers never wait or retry.
    end=monotonic()+1
    while monotonic()<end:
        if offer(lane,candidate):
            return True
        sleep(.005)
    return False


def wait_for(lane,key):
    end=monotonic()+2
    while monotonic()<end:
        snap=lane.snapshot()
        if snap["counts"][key]:
            return snap
        sleep(.01)
    raise AssertionError("shadow result timeout")


def test_shadow_exact_identity_and_invalid_result():
    chart,candidate=fixture()
    for invalid in (False,True):
        lane=IVAIShadowLane(Client(invalid=invalid),chart=chart,expected_model_id=MODEL)
        lane.start()
        try:
            assert admit_for_test(lane,candidate)
            result=wait_for(lane,"invalid" if invalid else "completed")
            assert not result["signals_allowed"]
            assert len(result["recent_results"])==(0 if invalid else 1)
            if not invalid:
                row=result["recent_results"][0]
                assert row["event_id"]==1
                assert row["prediction"]["hypothetical_risk_veto"]
                assert len(row["features"])==29
        finally:
            lane.stop()


def test_bounded_queue_and_nonblocking_lock_contention():
    chart,candidate=fixture()
    client=Client(hold=True)
    lane=IVAIShadowLane(client,chart=chart,expected_model_id=MODEL)
    lane.start()
    try:
        assert admit_for_test(lane,candidate)
        assert client.entered.wait(1)
        for event in range(2,6):
            assert offer(lane,candidate,event)
        assert not offer(lane,candidate,6)
        assert lane.snapshot()["pending"]==4
        assert lane.snapshot()["counts"]["dropped_full"]==1
        with lane._lock:
            assert not offer(lane,candidate,7)
    finally:
        client.release.set()
        lane.stop()
    assert not offer(lane,candidate)
