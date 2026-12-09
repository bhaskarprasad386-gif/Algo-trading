from dataclasses import replace

import pytest

from app.market_data.admission_roster_dictionary import AdmissionRosterDictionary
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.registry import InstrumentDescriptor
from app.market_data.shared_admission_roster import AdmissionRosterStamp
from app.market_data.shared_index_external_replay import ExternalObservation, ExternalReplayPage, ExternalReplayUnavailable
from app.scanner.iv_skew_flip.external_sampler_projection import ShadowIVSamplerReducer, open_shadow_iv_sampler


def inputs(store):
    spot_key = InstrumentKey("NSE", "NSE", "spot")
    opt_key = InstrumentKey("NFO", "NFO", "option")
    spot = InstrumentDescriptor(spot_key, "NIFTY", "index", "NSE", "NSE", underlying="NIFTY")
    opt = InstrumentDescriptor(opt_key, "NIFTYCE", "option", "NFO", "NFO",
        expiry="2026-12-15", strike=25000., option_type="CE", lot_size=25,
        underlying="NIFTY", expiry_type="WEEKLY")
    def stamp(revision, descriptors):
        return AdmissionRosterStamp.for_keys("a"*32,revision,(d.key.value for d in descriptors),
            descriptor_sha256=store.register(descriptors))
    first = stamp(1,(spot,opt))
    second = stamp(2,(spot,replace(opt,lot_size=50)))
    spot_quote = MarketDataRecord(spot_key,"NIFTY",InstrumentType.INDEX,100,
        exchange_timestamp_ns=100,underlying="NIFTY",ltp=25000.)
    quote = MarketDataRecord(opt_key,"NIFTYCE",InstrumentType.OPTION,100,
        exchange_timestamp_ns=100,underlying="NIFTY",expiry=opt.expiry,strike=opt.strike,
        option_type=OptionType.CALL,lot_size=25,ltp=10.,oi=100)
    return first,second,spot_quote,quote


def page(after, items, maximum=8):
    return ExternalReplayPage("a"*32,maximum,after,tuple(items),
        (("journal_2026_12_09.sqlite3",maximum,1,2,0),))


def test_prior_arrival_spot_provenance_and_delayed_options(tmp_path):
    store = AdmissionRosterDictionary(tmp_path)
    a,b,spot,quote = inputs(store)
    items = (
        ExternalObservation(1,quote,a),
        ExternalObservation(2,spot,a),
        ExternalObservation(3,replace(quote,ltp=11.),a),
        ExternalObservation(4,replace(quote,timestamp_ns=90,exchange_timestamp_ns=90),a),
        ExternalObservation(5,replace(quote,lot_size=50),b),
        ExternalObservation(6,replace(spot,timestamp_ns=110,exchange_timestamp_ns=110),b),
        ExternalObservation(7,replace(quote,lot_size=50,timestamp_ns=110,exchange_timestamp_ns=110),b),
        ExternalObservation(8,replace(quote,lot_size=50,timestamp_ns=120,exchange_timestamp_ns=120),b),
    )
    reduce = ShadowIVSamplerReducer(store)
    whole = reduce(page(0,items),{})
    first = reduce(page(0,items[:4]),{})
    assert reduce(page(4,items[4:]),first) == whole
    rows = whole["recent"]["NIFTY"]
    assert [r["sequence"] for r in rows] == [1,3,4,5,7,8]
    assert [r["spot_status"] for r in rows] == [
        "NO_PROVEN_PRIOR_SPOT","PRIOR_ARRIVAL_SAME_PREFLIGHT_ROSTER",
        "PRIOR_ARRIVAL_SPOT_AFTER_OPTION_SOURCE_TIME","ROSTER_MISMATCH",
        "PRIOR_ARRIVAL_SAME_PREFLIGHT_ROSTER","PRIOR_ARRIVAL_SAME_PREFLIGHT_ROSTER"]
    assert rows[1]["spot"]["sequence"] == 2 and rows[-1]["spot"]["sequence"] == 6
    assert rows[0]["timestamp_ns"] == rows[1]["timestamp_ns"]
    assert rows[2]["timestamp_ns"] == 90
    assert all(r["iv"] is None and not r["authorizes_signals"] for r in rows)


def test_atomic_sample_checkpoint_rollback_and_reopen(tmp_path,monkeypatch):
    source,private,rosters = [tmp_path/x for x in ("source","private","rosters")]
    for directory in (source,private,rosters):
        directory.mkdir()
    store = AdmissionRosterDictionary(rosters)
    a,_,spot,quote = inputs(store)
    items = (ExternalObservation(1,spot,a),ExternalObservation(2,quote,a),
             ExternalObservation(3,replace(quote,ltp=11.),a))
    class Reader:
        base = source/"journal.sqlite3"
        def page(self,*,after_sequence,**kwargs):
            return page(after_sequence,(o for o in items if o.sequence>after_sequence),3)
    reader = Reader()
    consumer,cp,reducer = open_shadow_iv_sampler(reader,private,store)
    try:
        def fail(db,values):
            raise OSError("injected after cursor SQL before sample state SQL")
        with monkeypatch.context() as patch:
            patch.setattr(cp,"_write_projection",fail)
            with pytest.raises(OSError):
                consumer.consume_once(reducer)
        assert cp.load_projection()[1:] == (0,(),{})
        assert consumer.consume_once(reducer) == 3
        committed = cp.load_projection()
        assert committed[1] == 3
        assert [r["ltp"] for r in committed[3]["recent"]["NIFTY"]] == [10.,11.]
    finally:
        cp.close()
    consumer,cp,reducer = open_shadow_iv_sampler(reader,private,store)
    try:
        assert consumer.consume_once(reducer) == 0
        assert cp.load_projection() == committed
    finally:
        cp.close()


def test_missing_option_provenance_blocks_atomic_materialization(tmp_path):
    store = AdmissionRosterDictionary(tmp_path)
    a,_,spot,quote = inputs(store)
    reduce = ShadowIVSamplerReducer(store)
    prior = reduce(page(0,(ExternalObservation(1,spot,a),)),{})
    with pytest.raises(ExternalReplayUnavailable,match="reference absent"):
        reduce(page(1,(ExternalObservation(2,quote),)),prior)
    assert prior["audit"]["cursor"] == 1 and not prior["recent"]["NIFTY"]


def test_sequence_decision_transaction_rolls_back_and_reopens(tmp_path,monkeypatch):
    from app.scanner.iv_skew_flip.external_sampler_transaction import open_shadow_iv_decision_sampler
    source,private,rosters = [tmp_path/x for x in ("source","private","rosters")]
    for directory in (source,private,rosters):
        directory.mkdir()
    store=AdmissionRosterDictionary(rosters)
    a,_,spot,quote=inputs(store)
    items=(ExternalObservation(1,spot,a),ExternalObservation(2,quote,a),
           ExternalObservation(3,replace(quote,ltp=11.),a))
    class Reader:
        base=source/"journal.sqlite3"
        def page(self,*,after_sequence,**kwargs):
            return page(after_sequence,(o for o in items if o.sequence>after_sequence),3)
    reader=Reader()
    consumer,cp,reducer=open_shadow_iv_decision_sampler(reader,private,store)
    try:
        original=cp._write_decisions
        def fail(db,rows):
            original(db,rows)
            raise OSError("crash boundary after all writes before transaction commit")
        with monkeypatch.context() as patch:
            patch.setattr(cp,"_write_decisions",fail)
            with pytest.raises(OSError):
                consumer.consume_once(reducer)
        assert cp.load_projection()[1:]==(0,(),{})
        assert cp.read_decision("a"*32,2) is None
        assert consumer.consume_once(reducer)==3
        left=cp.read_decision("a"*32,2)
        right=cp.read_decision("a"*32,3)
        assert left["observation_sha256"]!=right["observation_sha256"]
        assert left["native"]["status"]=="NO_EXPLICIT_NATIVE_DECISION"
        assert left["spot"]["sequence"]==1
        committed=cp.load_projection()
    finally:
        cp.close()
    consumer,cp,reducer=open_shadow_iv_decision_sampler(reader,private,store)
    try:
        assert consumer.consume_once(reducer)==0
        assert cp.load_projection()==committed
        assert cp.read_decision("a"*32,2)==left
        assert cp.read_decision("a"*32,3)==right
    finally:
        cp.close()


def test_explicit_native_decision_requires_exact_sequence_fingerprint(tmp_path):
    from app.scanner.iv_skew_flip.broker_iv import BrokerIVValue
    from app.scanner.iv_skew_flip.native_iv_capture import NativeIVCaptureStore
    from app.scanner.iv_skew_flip.universe import ResolvedOptionContract,ResolvedOptionUniverse
    from app.scanner.iv_skew_flip.sampler import OptionMetricSample
    from app.scanner.iv_skew_flip.external_sampler_transaction import (
        ExplicitNativeDecision, ShadowIVDecisionReducer, observation_digest,
    )
    store=AdmissionRosterDictionary(tmp_path)
    captures=NativeIVCaptureStore(tmp_path)
    a,_,spot,quote=inputs(store)
    contract=ResolvedOptionContract(quote.symbol,quote.instrument.token,"NFO",quote.expiry,
                                    quote.strike,"CE",25)
    universe=ResolvedOptionUniverse("NIFTY","WEEKLY",quote.expiry,"NSE","NFO",50.,25000.,
                                    (25000.,),(contract,))
    digest=captures("b"*32,1,"NIFTY_WEEKLY",1,universe,90,120,(
        BrokerIVValue("NIFTY",quote.expiry,quote.strike,"CE",quote.instrument.token,.1425,120),
    ))
    sample=OptionMetricSample(token=quote.instrument.token,underlying="NIFTY",expiry=quote.expiry,
        strike=quote.strike,option_type="CE",sampled_at_ns=150,source_timestamp_ns=100,
        spot_timestamp_ns=100,spot_price=25000.,oi=100,mark=10.,ltp=10.,iv=14.25,
        iv_input="BROKER_NATIVE",iv_source="ANGEL_ONE",iv_timestamp_ns=120,
        native_iv_capture_digest=digest)
    event=ExternalObservation(2,quote,a)
    p=page(0,(ExternalObservation(1,spot,a),event))
    decision=ExplicitNativeDecision(p.stream_id,2,observation_digest(p.stream_id,event),sample)
    reduce=ShadowIVDecisionReducer(store,captures,lambda _:{2:decision})
    state,rows=reduce(p,{})
    assert rows[0]["native"]["status"]=="EXPLICIT_RECEIPT_VERIFIED"
    assert rows[0]["native"]["receipt"]["digest"]==digest
    assert rows[0]["native"]["iv_percent"]==14.25
    assert state["recent"]["NIFTY"][0]["iv"] is None  # shadow view never authorizes IV
    changed=replace(event,record=replace(quote,ltp=11.))
    with pytest.raises(ExternalReplayUnavailable,match="exact observation"):
        reduce(page(0,(ExternalObservation(1,spot,a),changed)),{})
    bad=replace(decision,sample=replace(sample,iv=15.))
    with pytest.raises(ExternalReplayUnavailable,match="receipt verification"):
        ShadowIVDecisionReducer(store,captures,lambda _:{2:bad})(p,{})


def test_native_shadow_producer_exact_receipt_retry_and_coverage(tmp_path):
    from app.market_data.shared_index_projection_lineage import SequencedProjectionPrefix
    from app.scanner.iv_skew_flip.broker_iv import BrokerIVValue, AngelOneBrokerIVCache
    from app.scanner.iv_skew_flip.native_iv_capture import NativeIVCaptureStore
    from app.scanner.iv_skew_flip.native_iv_decision_producer import (
        NativeDecisionProducerStore, NativeShadowDecisionProducer, NativeDecisionReplayProvider,
    )
    from app.scanner.iv_skew_flip.external_sampler_transaction import ShadowIVDecisionReducer
    from app.scanner.iv_skew_flip.sampler import SpotSnapshot
    from app.scanner.iv_skew_flip.universe import ResolvedOptionContract, ResolvedOptionUniverse
    dictionary=AdmissionRosterDictionary(tmp_path)
    captures=NativeIVCaptureStore(tmp_path)
    a,_,spot,quote=inputs(dictionary)
    contract=ResolvedOptionContract(quote.symbol,quote.instrument.token,"NFO",quote.expiry,
                                    quote.strike,"CE",25)
    universe=ResolvedOptionUniverse("NIFTY","WEEKLY",quote.expiry,"NSE","NFO",50.,25000.,
                                    (25000.,),(contract,))
    class Client:
        def option_greeks(self,*args):
            return {"data":[{"expiry":"15DEC2026","strikePrice":"25000",
                             "optionType":"CE","impliedVolatility":"14.25"}]}
    clock=[120]
    cache=AngelOneBrokerIVCache(client=Client(),clock_ns=lambda:clock[0],capture_sink=captures)
    cache.set_universe("NIFTY_WEEKLY",universe)
    cache._fetch("NIFTY_WEEKLY",universe)
    digest=cache.snapshot()["historical_capture"]["last_digest"]
    assert digest is not None
    events=(ExternalObservation(1,spot,a),ExternalObservation(2,quote,a),
            ExternalObservation(3,replace(quote,ltp=11.),a))
    p=page(0,events,3)
    prefix=SequencedProjectionPrefix(p.stream_id,0,3,3,events)
    clock[0]=150
    db=tmp_path/"native.sqlite3"
    with NativeDecisionProducerStore(tmp_path,"native") as store:
        provider=NativeDecisionReplayProvider(db)
        with pytest.raises(ExternalReplayUnavailable,match="coverage pending"):
            provider(p)
        producer=NativeShadowDecisionProducer(store,cache,dictionary,captures,
            lambda _:SpotSnapshot(25000.,100),lambda:None,clock_ns=lambda:clock[0])
        producer(prefix,lambda:False)
        first=provider(p)
        assert set(first)=={2,3}
        assert first[2].sample.native_iv_capture_digest==digest
        assert first[2].sample.ltp==10. and first[3].sample.ltp==11.
        assert first[2].observation_sha256!=first[3].observation_sha256
        clock[0]=999
        producer(prefix,lambda:False)
        assert provider(p)==first
        assert store.coverage()==(p.stream_id,3,2)
        _,rows=ShadowIVDecisionReducer(dictionary,captures,provider)(p,{})
        assert all(row["native"]["status"]=="EXPLICIT_RECEIPT_VERIFIED" for row in rows)
    with NativeDecisionProducerStore(tmp_path,"native") as store:
        assert NativeDecisionReplayProvider(db)(p)==first
        assert store.coverage()==(p.stream_id,3,2)


def test_native_producer_no_coverage_on_failed_guard_and_missing_receipt(tmp_path):
    from app.market_data.shared_index_projection_lineage import SequencedProjectionPrefix
    from app.scanner.iv_skew_flip.native_iv_decision_producer import (
        NativeDecisionProducerStore, NativeDecisionReplayProvider,
    )
    dictionary=AdmissionRosterDictionary(tmp_path)
    a,_,spot,quote=inputs(dictionary)
    events=(ExternalObservation(1,spot,a),ExternalObservation(2,quote,a))
    p=page(0,events,2)
    prefix=SequencedProjectionPrefix(p.stream_id,0,2,2,events)
    with NativeDecisionProducerStore(tmp_path,"native") as store:
        def failed(*_args):
            raise RuntimeError("superseded")
        with pytest.raises(RuntimeError,match="superseded"):
            store.publish_prefix(prefix,lambda *_:None,guard=failed)
        assert store.coverage()==(None,0,0)
        store.publish_prefix(prefix,lambda *_:None)
        assert NativeDecisionReplayProvider(tmp_path/"native.sqlite3")(p)=={}
        assert store.coverage()==(p.stream_id,2,1)


def test_native_registration_owns_store_in_consumer_thread(tmp_path):
    from threading import Thread, get_ident
    from app.market_data.shared_index_projection_lineage import SequencedProjectionPrefix
    from app.scanner.iv_skew_flip.native_iv_decision_producer import (
        register_native_shadow_producer, NativeDecisionReplayProvider, NativeDecisionProducerStore,
    )
    dictionary=AdmissionRosterDictionary(tmp_path)
    a,_,spot,quote=inputs(dictionary)
    events=(ExternalObservation(1,spot,a),ExternalObservation(2,quote,a))
    prefix=SequencedProjectionPrefix("a"*32,0,2,2,events)
    owner=get_ident()
    registered={}
    errors=[]
    class Runner:
        def register_sequenced_projection_consumer(self,name,callback,journal,**kwargs):
            registered.update(kwargs)
    def guard():
        assert get_ident()!=owner
    # No valid spot => explicit missing decision, no broker call required.
    path=register_native_shadow_producer(Runner(),object(),directory=tmp_path,
        name="iv-native-shadow-test",cache=None,dictionary=dictionary,capture_store=None,
        spot_provider=lambda _:None,guard=guard,clock_ns=lambda:150)
    def work():
        try:
            with registered["worker_context"]() as callback:
                callback(prefix,lambda:False)
        except BaseException as exc:
            errors.append(exc)
    for _ in range(2):
        thread=Thread(target=work)
        thread.start()
        thread.join(5)
        assert not thread.is_alive() and not errors
    assert NativeDecisionReplayProvider(path)(page(0,events,2))=={}
    with NativeDecisionProducerStore(tmp_path,"iv-native-shadow-test") as store:
        assert store.coverage()==("a"*32,2,1)
