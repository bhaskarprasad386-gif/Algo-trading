from dataclasses import replace

import pytest

from app.market_data.admission_roster_dictionary import AdmissionRosterDictionary
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.registry import InstrumentDescriptor
from app.market_data.shared_admission_roster import AdmissionRosterStamp
from app.market_data.shared_index_external_replay import ExternalObservation, ExternalReplayPage, ExternalReplayUnavailable
from app.scanner.iv_skew_flip.external_attachment import bind_historical_iv_page


def inputs(store):
    key = InstrumentKey("NFO", "NFO", "one")
    descriptor = InstrumentDescriptor(key, "ONECE", "option", "NFO", "NFO",
        expiry="2026-12-15", strike=25000., option_type="CE", lot_size=25,
        tick_size=.05, underlying="NIFTY", expiry_type="WEEKLY")
    digest = store.register((descriptor,))
    stamp = AdmissionRosterStamp.for_keys("a"*32, 1, (key.value,), descriptor_sha256=digest)
    quote = MarketDataRecord(key, "ONECE", InstrumentType.OPTION, 1,
        ltp=100., expiry=descriptor.expiry, strike=descriptor.strike, option_type=OptionType.CALL,
        lot_size=25, tick_size=.05, underlying="NIFTY")
    return descriptor, stamp, quote


def page(*observations):
    return ExternalReplayPage("a"*32, 10, 0, observations, ())


def test_historical_binding_uses_original_roster_after_metadata_rotation(tmp_path):
    store = AdmissionRosterDictionary(tmp_path)
    descriptor, stamp, quote = inputs(store)
    new = replace(descriptor, lot_size=50)
    digest = store.register((new,))
    later_stamp = AdmissionRosterStamp.for_keys("a"*32, 2, (new.key.value,), descriptor_sha256=digest)
    observations = (ExternalObservation(1, quote, stamp),
                    ExternalObservation(3, replace(quote, lot_size=50, ltp=101.), later_stamp),
                    ExternalObservation(5, replace(quote, ltp=102.), stamp))
    result = bind_historical_iv_page(page(*observations), store)
    assert [(r.sequence,r.roster_revision,r.descriptor.lot_size) for r in result] == [
        (1,1,25),(3,2,50),(5,1,25)]
    assert result[0].descriptor == result[2].descriptor == descriptor


def test_missing_or_conflicting_metadata_cannot_bind(tmp_path):
    store = AdmissionRosterDictionary(tmp_path)
    descriptor, stamp, quote = inputs(store)
    with pytest.raises(ExternalReplayUnavailable, match="reference absent"):
        bind_historical_iv_page(page(ExternalObservation(1,quote)), store)
    with pytest.raises(ExternalReplayUnavailable, match="metadata mismatch"):
        bind_historical_iv_page(page(ExternalObservation(1,replace(quote,lot_size=50),stamp)), store)
    with pytest.raises(ExternalReplayUnavailable, match="sequence regression"):
        bind_historical_iv_page(page(ExternalObservation(2,quote,stamp),ExternalObservation(1,quote,stamp)), store)
    (tmp_path/(stamp.descriptor_sha256+".json")).unlink()
    with pytest.raises(ExternalReplayUnavailable, match="resolution failed"):
        bind_historical_iv_page(page(ExternalObservation(1,quote,stamp)), store)
