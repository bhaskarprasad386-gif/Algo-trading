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
