"""Synthetic live qualification only: no broker, historical replay, or orders."""
from dataclasses import replace
from time import monotonic_ns
from types import SimpleNamespace
from threading import Event

from app.market_data.market_intelligence_live import _Delivery, NANO
from app.market_data.market_intelligence_admission import assess_context, publication_allowed
from app.market_data.market_intelligence_directional import option_context
from app.market_data.market_intelligence_live_evidence import native_pair_evidence, PreviousPriceZoneTracker
from app.market_data.market_intelligence_candles import Candle
from app.market_data.market_intelligence_coordinator import observation_from_record
from app.market_data.market_intelligence_live import identity_from_descriptor
from app.market_data.primary_live_projection import PrimaryLiveProjection


def push(x, case, d, at, price, *, volume=1000, oi=100, session="a", buy=True):
    r=replace(case.record(d,at,oi=oi,volume=volume,session=session,buy=buy),
              ltp=price,bid=price-1,ask=price+1)
    x._handle(_Delivery(x._roster,r,monotonic_ns()),at)
    return r


def iv(d, at, price, value):
    return SimpleNamespace(token=d.key.token,underlying=d.underlying,expiry=d.expiry,
        strike=d.strike,option_type=d.option_type,iv_input="BROKER_NATIVE",iv_source="ANGEL_ONE",
        iv=value,bid=price-1,ask=price+1,iv_timestamp_ns=at,source_timestamp_ns=at,sampled_at_ns=at)


def test_strict_three_scanner_pipeline_after_causal_confirmation(tmp_path, intelligence_case):
    c=intelligence_case
    x=c.lane(tmp_path)
    fut,ce,pe=c.roster()[:3]
    for i in range(361):
        price=25010-i/8 if i<240 else 24980+(i-240)*.3
        push(x,c,fut,c.START+i*NANO,price,volume=1000+i,oi=100+i//120)
    at=c.START+360*NANO
    x._publish(at)
    def assess(scanner, now, **kw):
        return c.assess(x,now,scanner=scanner,require_directional=True,**kw)
    # Earlier quotes cannot retroactively satisfy the persistence window.
    for scanner in ("VPT_X","EARLY_IMPULSE_PRO"):
        blocked=assess(scanner,at)
        assert blocked["reason"]=="MICROSTRUCTURE_NOT_CONFIRMED",blocked
        assert not publication_allowed("enforce",blocked)
    for fraction in (4,8,12,16):
        ts=at+fraction*NANO//10
        push(x,c,fut,ts,25016+fraction/100,volume=1400+fraction,oi=103)
        push(x,c,ce,ts,110.)
        push(x,c,pe,ts,95.)
        assert x.offer_native_iv((iv(ce,ts,110.,16.),iv(pe,ts,95.,14.)),1,sampled_ns=ts)
        x._publish(ts)
    for scanner in ("VPT_X","EARLY_IMPULSE_PRO"):
        result=assess(scanner,ts)
        assert result["stage"]=="EARLY_ENTRY",result
        assert result["micro"]["first_quote_ns"]>=result["directional"]["confirmed_since_ns"]
        assert publication_allowed("enforce",result)
        assert not publication_allowed("enforce",assess(scanner,ts,direction="SELL"))
    native=native_pair_evidence(iv(ce,ts,110.,16.),iv(pe,ts,95.,14.),
        iv(ce,ts-5*NANO,100.,15.),iv(pe,ts-5*NANO,100.,15.),
        now_ns=ts,session_day=c.DAY,direction="BUY")
    result=assess("VOLATILITY_PULSE_PRO",ts,option_expiry=c.CE_EXP,native_confirmed=True,
        native_evidence=native,require_native_alignment=True,expected_future_source_ns=ts)
    assert result["stage"]=="EARLY_ENTRY",result
    assert result["native_pair"]["change_status"]=="ALIGNED_NATIVE_CHANGE"
    assert len(x.read_frames()[-1]["symbols"]["NIFTY"]["native_iv"])==2
    assert result["option_context"]["synthetic"]["status"]=="MATCHING_ACTUAL_EXPIRY_UNAVAILABLE"
    # Exact roster revision is part of qualification across IPC.
    assert not publication_allowed("enforce",assess("VPT_X",ts,roster_revision=999))
    # A flat context and stale prior epoch cannot trigger any fresh entry.
    x.configure(2,c.roster())
    assert not publication_allowed("enforce",assess("VPT_X",ts))


def test_strike_concentration_and_same_expiry_synthetic_only(intelligence_case):
    c=intelligence_case
    fut=next(d for d in c.roster() if d.underlying=="BANKNIFTY" and d.instrument_type=="future")
    options=[d for d in c.roster() if d.underlying=="BANKNIFTY" and d.instrument_type=="option"][:2]
    fc=identity_from_descriptor(fut); legs=tuple(map(identity_from_descriptor,options))
    at=c.START+NANO
    future=observation_from_record(c.record(fut,at),fc)
    quotes={k:{"quote_ns":at,"bid":100.,"ask":101.} for k in legs}
    oi={legs[0]:(at,120,100.),legs[1]:(at,200,100.)}
    got=option_context(legs,quotes,oi,{},fc,future,now_ns=at)
    assert got["status"]=="COMPLETE_OBSERVED_PAIRS"
    assert got["peaks"]["pe"]["oi"]==200
    assert got["synthetic"]["status"]=="SECONDARY_ONLY_UNADJUSTED_CARRY"
    got=option_context(legs,quotes,{legs[0]:oi[legs[0]]},{},fc,future,now_ns=at)
    assert got["status"]=="PARTIAL_OR_UNAVAILABLE" and not got["peaks"]


def test_reconnect_rejects_retired_provider_and_resets_packet_oi(tmp_path, intelligence_case):
    c=intelligence_case
    x=c.lane(tmp_path); d=c.roster()[0]
    push(x,c,d,c.START,25000.,oi=100)
    push(x,c,d,c.START+NANO,25005.,oi=120)
    assert x._packet_oi_change
    # Provider epoch transition discards the interrupted-source baseline.
    push(x,c,d,c.START+2*NANO,25010.,oi=500,session="new")
    push(x,c,d,c.START+3*NANO,25012.,oi=900,session="a")
    assert not x._packet_oi
    push(x,c,d,c.START+4*NANO,25015.,oi=500,session="new")
    assert not x._packet_oi_change
    x.configure(2,c.roster())
    push(x,c,d,c.START+5*NANO,25016.,oi=800,session="next")
    assert not x._packet_oi_change
    assert not x._session_oi_zones


def test_zone_does_not_use_precreation_candle_or_validate_without_flow(intelligence_case):
    c=intelligence_case
    tracker=PreviousPriceZoneTracker(None)
    at=c.START+60*NANO
    tracker.add_packet_zone(name="z",low=100.,high=101.,side="SUPPORT",source_ns=at,delta=20)
    def candle(start, close):
        return Candle(start,start+60*NANO,100.,103.,99.,close,100,20,True,"CONTINUOUS")
    assert tracker.observe((candle(at-60*NANO,103.),),flow_by_end={})[0]["state"]=="CANDIDATE"
    assert tracker.observe((candle(at,103.),),flow_by_end={})[0]["state"]=="TESTED"
    assert tracker.observe((candle(at+60*NANO,103.),),flow_by_end={at+120*NANO:.4})[0]["state"]=="HELD"


def test_primary_new_generation_clears_all_same_token_state(intelligence_case):
    c=intelligence_case
    class State:
        def __init__(self): self.rows={}
        def retain_instruments(self,keys):
            keep={k.value for k in keys}
            self.rows={k:v for k,v in self.rows.items() if k in keep}
        def on_record(self,r):
            self.rows[r.instrument.value]=r
            return True
    seen=Event()
    p=PrimaryLiveProjection(State,lambda *_:seen.set())
    roster=c.roster()
    p.configure(1,roster);p.start()
    try:
        for d in roster[:2]:
            assert p.offer(c.record(d,c.START),1)
        p.queue.join()
        assert len(p.read_state().rows)==2
        p.configure(2,roster)
        assert not p.read_state().rows
        assert p.offer(c.record(roster[0],c.START+NANO),2)
        p.queue.join()
        assert set(p.read_state().rows)=={roster[0].key.value}
    finally:
        assert p.stop(2)

def test_native_capture_conflict_freshness_and_roster_fence(tmp_path,intelligence_case):
    c=intelligence_case
    x=c.lane(tmp_path)
    d=c.roster()[1]
    at=c.START+NANO
    push(x,c,d,at,100.)
    assert x.offer_native_iv((iv(d,at,100.,15.),),1,sampled_ns=at)
    x._publish(at)
    assert x.read_frames()[-1]["symbols"]["NIFTY"]["native_iv"][0]["iv"]==15.
    assert x.offer_native_iv((iv(d,at,100.,17.),),1,sampled_ns=at+NANO)
    x._publish(at+NANO)
    assert not x.read_frames()[-1]["symbols"]["NIFTY"]["native_iv"]
    x.configure(2,c.roster())
    assert not x.offer_native_iv((iv(d,at,100.,15.),),1,sampled_ns=at+2*NANO)
    push(x,c,d,at+2*NANO,100.)
    # Do not carry a native capture from before the new owner quote.
    assert x.offer_native_iv((iv(d,at,100.,15.),),2,sampled_ns=at+2*NANO)
    x._publish(at+2*NANO)
    assert not x.read_frames()[-1]["symbols"]["NIFTY"]["native_iv"]

def test_iv_durable_telegram_uncertain_restart_no_duplicate(tmp_path,intelligence_case):
    from sqlalchemy import create_engine
    from sqlalchemy.orm import sessionmaker
    from app.models.iv_early_entry_alert import IVEarlyEntryAlertEvent, IVEarlyEntryCooldown
    from app.models.iv_early_entry_notification import IVEarlyEntryNotificationOutbox
    from app.scanner.iv_skew_flip.alerts.models import AlertCandidate, AlertState
    from app.scanner.iv_skew_flip.alerts.store import AlertCooldownStore
    from app.scanner.iv_skew_flip.alerts.notifications import TelegramOutboxWorker, AmbiguousDeliveryError
    from app.market_data.market_intelligence_admission import alert_evidence_lines
    c=intelligence_case
    x=c.lane(tmp_path); now=c.warm(x)
    context=c.assess(x,now,scanner="VOLATILITY_PULSE_PRO",option_expiry=c.CE_EXP,native_confirmed=True)
    url=f"sqlite:///{tmp_path/'iv-outbox.sqlite'}"
    engine=create_engine(url)
    tables=(IVEarlyEntryAlertEvent.__table__,IVEarlyEntryCooldown.__table__,IVEarlyEntryNotificationOutbox.__table__)
    for table in tables:
        table.create(engine)
    factory=sessionmaker(bind=engine)
    candidate=AlertCandidate("IV_VOLUME_MOMENTUM","NIFTY",c.CE_EXP,25000.,"BULLISH","CE",
        AlertState.EARLY_ENTRY,now,25000.,100.,1.,2.,"synthetic qualification",{"market_intelligence":context})
    accepted=AlertCooldownStore(factory).record(candidate)
    assert accepted["accepted"]
    calls=[]
    def ambiguous(payload):
        calls.append(payload)
        assert "Book-pressure persistence" in "\n".join(alert_evidence_lines(payload["metadata"]["market_intelligence"]))
        raise AmbiguousDeliveryError("synthetic lost response")
    worker=TelegramOutboxWorker(factory)
    assert worker.process_one(now_ns=now,sender=ambiguous,configured=True)["status"]=="UNCERTAIN"
    engine.dispose()
    engine=create_engine(url)
    try:
        factory=sessionmaker(bind=engine)
        assert not AlertCooldownStore(factory).record(candidate)["accepted"]
        assert not TelegramOutboxWorker(factory).process_one(
            now_ns=now+60*NANO,sender=ambiguous,configured=True)["processed"]
        with factory() as session:
            assert session.query(IVEarlyEntryNotificationOutbox).one().status=="UNCERTAIN"
        assert len(calls)==1
    finally:
        engine.dispose()

def test_complete_two_symbol_native_snapshot_stays_within_mailbox_bound(tmp_path,intelligence_case):
    import json
    from app.market_data.market_intelligence_live import MAX_FRAME_BYTES
    c=intelligence_case
    x=c.lane(tmp_path)
    futures=[d for d in c.roster() if d.instrument_type=="future"]
    options=[d for d in c.roster() if d.instrument_type=="option"]
    for i in range(361):
        for d in futures:
            push(x,c,d,c.START+i*NANO,25000+i/20,volume=1000+i,oi=100+i//30)
    at=c.START+360*NANO
    for i in range(8):
        ts=at+(i+1)*NANO
        for d in futures:
            push(x,c,d,ts,25020+i,volume=1500+i,oi=120+i)
        for j,d in enumerate(options):
            push(x,c,d,ts,100+j,volume=1000+i,oi=100+j+i)
        assert x.offer_native_iv(tuple(iv(d,ts,100+j,15.) for j,d in enumerate(options)),1,sampled_ns=ts)
        x._publish(ts)
    frames=x.read_frames()
    assert len(frames)==8
    assert len(json.dumps({"frames":frames},separators=(",",":"),allow_nan=False).encode())<=MAX_FRAME_BYTES
    for symbol,count in (("NIFTY",26),("BANKNIFTY",22)):
        data=frames[-1]["symbols"][symbol]
        assert len(data["native_iv"])==count
        assert data["option_context"]["status"]=="COMPLETE_OBSERVED_PAIRS"
