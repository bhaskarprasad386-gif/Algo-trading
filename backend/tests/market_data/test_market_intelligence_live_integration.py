from datetime import date
from threading import Event, Thread
from time import monotonic_ns

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.registry import InstrumentDescriptor
from app.market_data.market_intelligence_live import (
    MarketIntelligenceLiveLane, _Delivery, _stamp, NANO,
)
from app.market_data.market_intelligence_admission import (
    assess_context, publication_allowed, read_mailbox, alert_evidence_lines,
)
from app.market_data.market_intelligence_reference_store import SessionReferenceStore

DAY = date(2026,12,30)
START = _stamp(DAY,9,15)
CLOSE = _stamp(DAY,15,30)
FUT_EXP = "2027-01-25"
CE_EXP = "2027-01-05"

def roster():
    items=[]
    for symbol, count, base in (("NIFTY",13,1000),("BANKNIFTY",11,2000)):
        items.append(InstrumentDescriptor(InstrumentKey("NFO","NFO",str(base)),symbol+"FUT","future","NFO","NFO",expiry=FUT_EXP,underlying=symbol))
        for i in range(count):
            for j,side in enumerate(("CE","PE")):
                strike=25000+100*i
                items.append(InstrumentDescriptor(InstrumentKey("NFO","NFO",str(base+1+2*i+j)),symbol+str(strike)+side,"option","NFO","NFO",
                     expiry=CE_EXP if symbol=="NIFTY" else FUT_EXP,strike=strike,option_type=side,
                     underlying=symbol,expiry_type="WEEKLY" if symbol=="NIFTY" else "MONTHLY"))
    return tuple(items)

def record(d,ts,oi=100,volume=1000,session="a",buy=True):
    return MarketDataRecord(instrument=d.key,symbol=d.symbol,instrument_type=InstrumentType(d.instrument_type),
                            timestamp_ns=ts,exchange_timestamp_ns=ts,provider_session_id=session,
                            ltp=25000.,bid=24999.,ask=25001.,bid_qty=80. if buy else 20.,
                            ask_qty=20. if buy else 80.,volume=volume,oi=oi,underlying=d.underlying,
                            expiry=d.expiry,strike=d.strike,
                            option_type=OptionType(d.option_type) if d.option_type else None,
                            payload={"open_interest":oi})

def lane(tmp_path, **kw):
    x=MarketIntelligenceLiveLane(mailbox=tmp_path/"ipc.json",reference_directory=tmp_path/"ref",
                                 calendar=lambda d:d.weekday()<5,**kw)
    x.configure(1,roster())
    return x

def handle(x,d,ts,**kw):
    x._handle(_Delivery(x._roster,record(d,ts,**kw),monotonic_ns()),ts)

def warm(x):
    d=roster()[0]
    for i in range(361):
        handle(x,d,START+i*NANO,oi=100+i//120,volume=1000+i)
    for i in (4,8,12,16):
        handle(x,d,START+360*NANO+i*NANO//10,volume=1400+i,oi=103)
    now=START+360*NANO+16*NANO//10
    x._publish(now)
    return now

def assess(x,now,**kwargs):
    options=dict(scanner="VPT_X",underlying="NIFTY",direction="BUY",now_ns=now,source_ns=now,
                 future_key="NFO:NFO:1000",future_expiry=FUT_EXP,generation=1,instance=x.instance)
    options.update(kwargs)
    return assess_context(x.read_frames(),**options)

def test_all_three_scanners_causal_independent_gate_and_evidence(tmp_path):
    x=lane(tmp_path)
    now=warm(x)
    for scanner in ("VPT_X","EARLY_IMPULSE_PRO","VOLATILITY_PULSE_PRO"):
        c=assess(x,now,scanner=scanner,option_expiry=CE_EXP,native_confirmed=True)
        assert c["status"]=="CONFIRMED",c
        assert publication_allowed("enforce",c)
        assert c["packet_oi_change"]["velocity"] is None
        assert "quote proxy" in alert_evidence_lines(c)[1]
        assert assess(x,now,scanner=scanner,direction="SELL")["status"]=="BLOCKED"
    assert assess(x,now,scanner="VOLATILITY_PULSE_PRO",option_expiry=CE_EXP)["status"]=="BLOCKED"
    assert assess(x,now,generation=2)["status"]=="BLOCKED"
    assert assess(x,now,future_expiry=CE_EXP)["status"]=="BLOCKED"
    assert assess(x,now,source_ns=now-1)["status"]=="BLOCKED"
    assert assess(x,now,now_ns=now+3*NANO)["status"]=="BLOCKED"
    blocked=assess(x,now,direction="SELL")
    assert publication_allowed("observe",blocked)
    assert not publication_allowed("enforce",blocked)
    external=x.read_frames()
    external[-1]["symbols"].clear()
    assert assess(x,now)["status"]=="CONFIRMED"

def test_minimum_observation_rotation_and_generation(tmp_path):
    x=lane(tmp_path)
    d=roster()[0]
    handle(x,d,START)
    x._publish(START)
    assert assess(x,START)["status"]=="BLOCKED"
    now=warm(x)
    old=x._roster
    desc=tuple(item for item in roster() if item.key.token not in {"1025","1026"})
    x.configure(1,desc)
    assert not x.read_frames()
    x._handle(_Delivery(old,record(d,now+NANO),monotonic_ns()),now+NANO)
    handle(x,d,now+NANO,volume=1500)
    x._publish(now+NANO)
    assert x.read_frames()[-1]["symbols"]["NIFTY"]["coverage_ns"]>=300*NANO
    assert x.read_frames()[-1]["symbols"]["NIFTY"]["option_expiry"] is None
    x.configure(2,roster())
    assert not x.offer(record(d,now+NANO),1)
    handle(x,d,now+2*NANO)
    x._publish(now+2*NANO)
    assert x.read_frames()[-1]["symbols"]["NIFTY"]["coverage_ns"]==0

def test_bounded_overflow_fences_intelligence_not_recorder(tmp_path):
    x=lane(tmp_path,capacity=1)
    d=roster()[0]
    r=record(d,START)
    assert x.offer(r,1)
    assert not x.offer(r,1)
    assert x.snapshot()["error"]=="INTELLIGENCE_QUEUE_OVERFLOW"
    assert x.snapshot()["overflow"]==1
    assert not x.read_frames()

def test_event_driven_complete_close_reference_and_restart(tmp_path):
    x=lane(tmp_path)
    for d in roster():
        handle(x,d,CLOSE-NANO,oi=101)
    x._finalize(CLOSE-1)
    assert not x._finalized
    x._finalize(CLOSE+NANO)
    assert DAY in x._finalized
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
    assert restart.load(DAY)==ref
    assert restart.load(date(2026,12,29)) is None
    x._finalize(CLOSE+2*NANO)
    assert x._io.empty()

def test_incomplete_close_never_finalized(tmp_path):
    x=lane(tmp_path)
    for d in roster()[:-1]:
        handle(x,d,CLOSE-NANO)
    x._finalize(CLOSE+NANO)
    assert not x._finalized
    assert x.snapshot()["previous_session_reference"]=="INCOMPLETE_CLOSE_UNAVAILABLE"

def test_mailbox_independent_of_reference_disk(tmp_path,monkeypatch):
    x=lane(tmp_path,clock=lambda:START)
    now=warm(x)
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
