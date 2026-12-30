from datetime import date
from threading import Event, Thread
from time import monotonic_ns

from app.market_data.market_intelligence_live import _Delivery, NANO
from app.market_data.market_intelligence_admission import (
    publication_allowed, read_mailbox, alert_evidence_lines,
)
from app.market_data.market_intelligence_reference_store import SessionReferenceStore

def test_all_three_scanners_causal_independent_gate_and_evidence(tmp_path, intelligence_case):
    x=intelligence_case.lane(tmp_path)
    now=intelligence_case.warm(x)
    for scanner in ("VPT_X","EARLY_IMPULSE_PRO","VOLATILITY_PULSE_PRO"):
        c=intelligence_case.assess(x,now,scanner=scanner,option_expiry=intelligence_case.CE_EXP,native_confirmed=True)
        assert c["status"]=="CONFIRMED",c
        assert publication_allowed("enforce",c)
        assert c["packet_oi_change"]["velocity"] is None
        assert "quote proxy" in alert_evidence_lines(c)[1]
        assert intelligence_case.assess(x,now,scanner=scanner,direction="SELL")["status"]=="BLOCKED"
    assert intelligence_case.assess(x,now,scanner="VOLATILITY_PULSE_PRO",option_expiry=intelligence_case.CE_EXP)["status"]=="BLOCKED"
    assert intelligence_case.assess(x,now,generation=2)["status"]=="BLOCKED"
    assert intelligence_case.assess(x,now,future_expiry=intelligence_case.CE_EXP)["status"]=="BLOCKED"
    assert intelligence_case.assess(x,now,source_ns=now-1)["status"]=="BLOCKED"
    assert intelligence_case.assess(x,now,now_ns=now+3*NANO)["status"]=="BLOCKED"
    blocked=intelligence_case.assess(x,now,direction="SELL")
    assert publication_allowed("observe",blocked)
    assert not publication_allowed("enforce",blocked)
    external=x.read_frames()
    external[-1]["symbols"].clear()
    assert intelligence_case.assess(x,now)["status"]=="CONFIRMED"

def test_minimum_observation_rotation_and_generation(tmp_path, intelligence_case):
    x=intelligence_case.lane(tmp_path)
    d=intelligence_case.roster()[0]
    intelligence_case.handle(x,d,intelligence_case.START)
    x._publish(intelligence_case.START)
    assert intelligence_case.assess(x,intelligence_case.START)["status"]=="BLOCKED"
    now=intelligence_case.warm(x)
    old=x._roster
    desc=tuple(item for item in intelligence_case.roster() if item.key.token not in {"1025","1026"})
    x.configure(1,desc)
    assert not x.read_frames()
    x._handle(_Delivery(old,intelligence_case.record(d,now+NANO),monotonic_ns()),now+NANO)
    intelligence_case.handle(x,d,now+NANO,volume=1500)
    x._publish(now+NANO)
    assert x.read_frames()[-1]["symbols"]["NIFTY"]["coverage_ns"]>=300*NANO
    assert x.read_frames()[-1]["symbols"]["NIFTY"]["option_expiry"] is None
    x.configure(2,intelligence_case.roster())
    assert not x.offer(intelligence_case.record(d,now+NANO),1)
    intelligence_case.handle(x,d,now+2*NANO)
    x._publish(now+2*NANO)
    assert x.read_frames()[-1]["symbols"]["NIFTY"]["coverage_ns"]==0

def test_bounded_overflow_fences_intelligence_not_recorder(tmp_path, intelligence_case):
    x=intelligence_case.lane(tmp_path,capacity=1)
    d=intelligence_case.roster()[0]
    r=intelligence_case.record(d,intelligence_case.START)
    assert x.offer(r,1)
    assert not x.offer(r,1)
    assert x.snapshot()["error"]=="INTELLIGENCE_QUEUE_OVERFLOW"
    assert x.snapshot()["overflow"]==1
    assert not x.read_frames()

def test_event_driven_complete_close_reference_and_restart(tmp_path, intelligence_case):
    x=intelligence_case.lane(tmp_path)
    for d in intelligence_case.roster():
        intelligence_case.handle(x,d,intelligence_case.CLOSE-NANO,oi=101)
    x._finalize(intelligence_case.CLOSE-1)
    assert not x._finalized
    x._finalize(intelligence_case.CLOSE+NANO)
    assert intelligence_case.DAY in x._finalized
    assert x._io.get_nowait()[0]=="load"
    job=x._io.get_nowait()
    assert job[0]=="finalize"
    ref=job[1]
    assert len(ref.observations)==50
    assert len(ref.contract_metadata)==50
    assert all(r.provenance=="BROKER_PACKET_OBSERVED_OI_NOT_UPDATE_TIME" for r in ref.observations)
    store=SessionReferenceStore(tmp_path/"ref")
    store.finalize(ref,now_ns=job[2])
    restart=SessionReferenceStore(tmp_path/"ref")
    assert restart.load(intelligence_case.DAY)==ref
    assert restart.load(date(2026,12,29)) is None
    x._finalize(intelligence_case.CLOSE+2*NANO)
    assert x._io.empty()

def test_incomplete_close_never_finalized(tmp_path, intelligence_case):
    x=intelligence_case.lane(tmp_path)
    for d in intelligence_case.roster()[:-1]:
        intelligence_case.handle(x,d,intelligence_case.CLOSE-NANO)
    x._finalize(intelligence_case.CLOSE+NANO)
    assert not x._finalized
    assert x.snapshot()["previous_session_reference"]=="INCOMPLETE_CLOSE_UNAVAILABLE"

def test_mailbox_independent_of_reference_disk(tmp_path,monkeypatch, intelligence_case):
    x=intelligence_case.lane(tmp_path,clock=lambda:intelligence_case.START)
    now=intelligence_case.warm(x)
    entered,release=Event(),Event()
    def slow(self,day):
        entered.set()
        release.wait(3)
        return None
    monkeypatch.setattr(SessionReferenceStore,"load_oi",slow)
    io=Thread(target=x._run_io,daemon=True)
    ipc=Thread(target=x._run_mailbox,daemon=True)
    io.start(); ipc.start()
    try:
        assert entered.wait(1)
        from time import sleep
        for _ in range(100):
            if read_mailbox(tmp_path/"ipc.json"):
                break
            sleep(.01)
        assert read_mailbox(tmp_path/"ipc.json")[-1]["as_of_ns"]==now
    finally:
        release.set()
        x._stop.set()
        io.join(2);ipc.join(2)
