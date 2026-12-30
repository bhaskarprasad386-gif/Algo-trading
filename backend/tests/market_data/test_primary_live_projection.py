from threading import Event
from types import SimpleNamespace

from app.market_data.primary_live_projection import PrimaryLiveProjection
from app.market_data.market_intelligence_live_evidence import native_pair_evidence,PreviousPriceZoneTracker
from app.market_data.market_intelligence_admission import alert_evidence_lines
from app.market_data.market_intelligence_candles import Candle
from app.market_data.market_intelligence_reference_store import SessionPriceContext, SessionReferenceStore
from app.market_data.market_intelligence_live import NANO

class State:
    def __init__(self):
        self.allowed=set()
        self.rows={}
    def retain_instruments(self,keys):
        self.allowed={k.value for k in keys}
        self.rows={k:r for k,r in self.rows.items() if k in self.allowed}
    def on_record(self,r):
        assert r.instrument.value in self.allowed
        self.rows[r.instrument.value]=r
        return True

def test_projection_delivers_while_recorder_ack_pending_and_reconnect_fenced(intelligence_case):
    accepted=[]
    ack=Event()
    delivered=Event()
    def publication(r,g):
        assert not ack.is_set()
        accepted.append((r,g))
        delivered.set()
    p=PrimaryLiveProjection(State,publication)
    d=intelligence_case.roster()[0]
    p.configure(1,intelligence_case.roster())
    p.start()
    try:
        assert p.offer(intelligence_case.record(d,intelligence_case.START,session="old"),1)
        assert delivered.wait(2)
        assert p.read_state().rows[d.key.value].provider_session_id=="old"
        delivered.clear()
        assert p.offer(intelligence_case.record(d,intelligence_case.START+NANO,session="new"),1)
        assert delivered.wait(2)
        assert p.offer(intelligence_case.record(d,intelligence_case.START+2*NANO,session="old"),1)
        p.queue.join()
        assert len(accepted)==2
        assert p.read_state().rows[d.key.value].provider_session_id=="new"
        p.configure(2,intelligence_case.roster())
        assert not p.read_state().rows
        assert not p.offer(intelligence_case.record(d,intelligence_case.START+3*NANO),1)
        assert p.offer(intelligence_case.record(d,intelligence_case.START+3*NANO,session="next"),2)
        p.queue.join()
        assert p.read_state().rows[d.key.value].provider_session_id=="next"
    finally:
        p.stop(2)

def test_primary_queue_overflow_fails_closed_without_ack(intelligence_case):
    p=PrimaryLiveProjection(State,lambda *_:None,capacity=1)
    p.configure(1,intelligence_case.roster())
    r=intelligence_case.record(intelligence_case.roster()[0],intelligence_case.START)
    assert p.offer(r,1)
    assert not p.offer(r,1)
    assert p.snapshot()["error"]=="PRIMARY_LIVE_QUEUE_OVERFLOW"
    assert not p.ready()
    assert not p.read_state().rows

def iv_row(token,side,at,expiry,price=100.,iv=15.):
    return SimpleNamespace(token=str(token),underlying="NIFTY",expiry=expiry,strike=25000.,
        option_type=side,iv_input="BROKER_NATIVE",iv_source="ANGEL_ONE",iv=iv,
        bid=price-1,ask=price+1,iv_timestamp_ns=at,source_timestamp_ns=at,sampled_at_ns=at)

def test_expiry_guard_blocks_decay_and_unknown_baseline(intelligence_case):
    now=intelligence_case.START+10*NANO
    ce=iv_row(1001,"CE",now,"2026-12-30",110.,16.)
    pe=iv_row(1002,"PE",now,"2026-12-30",95.,15.)
    old_ce=iv_row(1001,"CE",now-5*NANO,"2026-12-30",100.,15.)
    old_pe=iv_row(1002,"PE",now-5*NANO,"2026-12-30",100.,15.)
    kw=dict(now_ns=now,session_day=intelligence_case.DAY,direction="BUY")
    assert native_pair_evidence(ce,pe,old_ce,old_pe,**kw)["status"]=="ALIGNED_NATIVE_PAIR"
    assert native_pair_evidence(ce,pe,None,old_pe,**kw)["status"]=="EXPIRY_DECAY_BASELINE_UNAVAILABLE"
    pe.bid,pe.ask=80.,82.
    assert native_pair_evidence(ce,pe,old_ce,old_pe,**kw)["status"]=="EXPIRY_DECAY_UNCONFIRMED"
    ce.iv_source="MODEL"
    assert native_pair_evidence(ce,pe,old_ce,old_pe,**kw)["status"]=="UNVERIFIED_NATIVE_PAIR"

def test_exact_native_iv_shared_quote_and_future_alignment(tmp_path, intelligence_case):
    x=intelligence_case.lane(tmp_path); now=intelligence_case.warm(x)
    # publish a new revision containing exact paired option source quotes.
    ts=now+NANO//2
    intelligence_case.handle(x,intelligence_case.roster()[0],ts,volume=1600)
    for d in intelligence_case.roster()[1:3]:
        intelligence_case.handle(x,d,ts)
    x._publish(ts)
    ce=iv_row(1001,"CE",ts,intelligence_case.CE_EXP,price=25000.)
    pe=iv_row(1002,"PE",ts,intelligence_case.CE_EXP,price=25000.)
    native=native_pair_evidence(ce,pe,None,None,now_ns=ts,session_day=intelligence_case.DAY,direction="BUY")
    kw=dict(scanner="VOLATILITY_PULSE_PRO",option_expiry=intelligence_case.CE_EXP,native_confirmed=True,
            native_evidence=native,require_native_alignment=True,expected_future_source_ns=ts)
    context=intelligence_case.assess(x,ts,**kw)
    assert context["status"]=="CONFIRMED",context
    assert any("Native CE/PE" in line for line in alert_evidence_lines(context))
    assert intelligence_case.assess(x,ts,**{**kw,"expected_future_source_ns":ts-1})["reason"]=="NATIVE_FUTURE_SOURCE_NOT_ALIGNED"
    native["legs"][0]["token"]="wrong"
    assert intelligence_case.assess(x,ts,**kw)["reason"]=="NATIVE_OPTION_SHARED_QUOTE_NOT_ALIGNED"

def test_previous_price_zone_lifecycle_and_no_single_wick_invalidation(intelligence_case):
    c=SessionPriceContext(None,110.,90.,1000,100.)
    tracker=PreviousPriceZoneTracker(c)
    def candle(t,high,low,close,volume=100):
        return Candle(t-60*NANO,t,100.,high,low,close,volume,10,True,"CONTINUOUS")
    t=intelligence_case.START+60*NANO
    assert tracker.observe((candle(t,111.,109.,109.),))[0]["state"]=="HELD"
    assert tracker.observe((candle(t+60*NANO,112.,110.,111.),))[0]["state"]=="TESTED"
    assert tracker.observe((candle(t+120*NANO,114.,111.,113.),))[0]["state"]=="INVALIDATED"
    assert tracker.observe((candle(t+180*NANO,111.,108.,109.),))[0]["state"]=="INVALIDATED"

def test_real_transport_pre_ack_delivery(intelligence_case):
    # The transport and its queue are exercised, not a mocked recorder callback.
    # No broker, DB, journal or network is used.
    from app.market_data.shared_index_event_transport import SharedIndexEventTransport,TransportAdmission
    admitted=Event(); release=Event(); live=Event()
    def recorder(event):
        admitted.set()
        release.wait(5)
        return True
    t=SharedIndexEventTransport(recorder,on_ingress_accepted=lambda event:live.set())
    t.start()
    try:
        assert t.enqueue_result(intelligence_case.record(intelligence_case.roster()[0],intelligence_case.START),owner_generation=1) is TransportAdmission.ACCEPTED
        assert admitted.wait(2)
        assert live.wait(1) and not release.is_set()
    finally:
        release.set()
        assert t.stop(timeout=5,drain=True)

def test_vpt_and_impulse_outbox_restart_deduplicates_intelligence_entry(tmp_path, intelligence_case):
    from app.scanner.vptx_telegram import Outbox, SOURCE
    from app.scanner.early_impulse_durable_outbox import DurableImpulseOutbox
    x=intelligence_case.lane(tmp_path); now=intelligence_case.warm(x)
    context=intelligence_case.assess(x,now)
    event={"ordinal":1,"underlying":"NIFTY","pattern":"V_REVERSAL","direction":"BUY",
           "status":"TRIGGERED","group_id":"a"*64,"source_at_ms":now//1_000_000,
           "observed_at_ms":now//1_000_000,"reference_price":25000.,
           "micro_pivot":25001.,"entry_limit":25010.,"invalidation_price":24990.,
           "market_intelligence":context}
    frame={"version":1,"source":SOURCE,"scanner_only":True,"order_routing_enabled":False,
           "notification_stream":{"id":"b"*32,"last_ordinal":0,"events":[]}}
    path=tmp_path/"vpt-outbox.sqlite"
    out=Outbox(path)
    out.ingest(frame,configured=True)
    frame["notification_stream"].update(last_ordinal=1,events=[event])
    out.ingest(frame,configured=True)
    claimed=out.claim(now/NANO)
    assert claimed is not None and "Book-pressure persistence" in claimed[1]
    out.close()  # crash/ambiguous delivery, not a confirmed send
    out=Outbox(path)
    try:
        out.ingest(frame,configured=True)
        assert out.claim(now/NANO) is None
        assert out.db.execute("SELECT status FROM alerts").fetchone()[0]=="UNKNOWN"
    finally:
        out.close()
    kw=dict(destination="c"*64,session=intelligence_case.DAY.isoformat(),confirmation_only=True)
    path=tmp_path/"impulse-outbox.sqlite"
    out=DurableImpulseOutbox(path,**kw)
    assert out.enqueue("d"*64,"NIFTY","ENTRY","EARLY ENTRY\n"+"\n".join(alert_evidence_lines(context)),now)=="COMMITTED"
    assert "Book-pressure persistence" in out.claim(now=now/NANO).message
    out.close()
    out=DurableImpulseOutbox(path,**kw)
    try:
        assert out.enqueue("d"*64,"NIFTY","ENTRY","same id",now)=="DUPLICATE"
        assert out.claim(now=now/NANO) is None
        assert out.db.execute("SELECT status FROM alerts").fetchone()[0]=="UNKNOWN"
    finally:
        out.close()

def test_previous_packet_zone_roundtrip(tmp_path, intelligence_case):
    x=intelligence_case.lane(tmp_path)
    future=intelligence_case.roster()[0]
    intelligence_case.handle(x,future,intelligence_case.START,oi=100)
    intelligence_case.handle(x,future,intelligence_case.START+NANO,oi=120)
    for d in intelligence_case.roster():
        intelligence_case.handle(x,d,intelligence_case.START+2*NANO,oi=120)
        intelligence_case.handle(x,d,intelligence_case.CLOSE-NANO,oi=120)
    close=intelligence_case.CLOSE
    x._finalize(close+NANO)
    x._io.get_nowait()
    job=x._io.get_nowait()
    assert len(job[1].packet_oi_zones)==1
    assert job[1].packet_oi_zones[0].delta==20
    store=SessionReferenceStore(tmp_path/"ref")
    store.finalize(job[1],now_ns=job[2])
    assert store.load(intelligence_case.DAY)==job[1]


def test_primary_latency_budget_is_independent_of_recorder(monkeypatch, intelligence_case):
    import app.market_data.primary_live_projection as module
    d = intelligence_case.roster()[0]
    p = PrimaryLiveProjection(State, lambda *_: None)
    p.configure(1, intelligence_case.roster())
    # Deterministic local completion clocks: 501ms is visible, never a
    # recorder-ACK deadline or reason to drop a valid live observation.
    monkeypatch.setattr(module, "monotonic_ns", lambda: 1_501_000_000)
    r = intelligence_case.record(d, intelligence_case.START)
    p._consume(p.roster, r, 1_000_000_000)
    snap = p.snapshot()
    assert snap["processed"] == 1
    assert snap["over_500ms_count"] == 1
    assert snap["max_lag_ns"] == 501_000_000
    assert snap["invalid_clock_count"] == 0
    assert snap["latency_scope"] == "PRIMARY_OFFER_TO_PROJECTION_COMPLETION_NOT_TELEGRAM"
    assert p.read_state().rows[d.key.value] is r
