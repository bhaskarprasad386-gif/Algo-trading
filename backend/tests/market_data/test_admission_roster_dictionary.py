from dataclasses import replace
from time import time_ns

import pytest

from app.market_data.admission_roster_dictionary import AdmissionRosterDictionary, RosterDictionaryError
from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.registry import InstrumentDescriptor
from app.market_data.shared_admission_roster import AdmissionRosterStamp, extract_preflight_roster
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState


def descriptor(token="one", strike=25000.):
    return InstrumentDescriptor(InstrumentKey("NFO", "NFO", token), token, "option",
        "NFO", "NFO", expiry="2026-12-15", strike=strike, option_type="CE",
        lot_size=25, underlying="NIFTY", expiry_type="WEEKLY")


def stamp(digest, descriptors):
    return AdmissionRosterStamp.for_keys("a"*32, 1, [d.key.value for d in descriptors],
                                        descriptor_sha256=digest)


def test_dictionary_reuses_content_and_survives_reopen(tmp_path):
    store = AdmissionRosterDictionary(tmp_path)
    a, b = descriptor(), descriptor("two", 25050.)
    digest = store.register((a,b))
    assert store.register((b,a)) == digest
    assert len(list(tmp_path.glob("*.json"))) == 1
    assert AdmissionRosterDictionary(tmp_path).resolve(stamp(digest,(a,b))) == (a,b)
    changed = replace(a, lot_size=50)
    other = store.register((changed,b))
    assert other != digest
    assert store.resolve(stamp(other,(changed,b))) == (changed,b)
    assert store.resolve(stamp(digest,(a,b))) == (a,b)


def test_missing_corrupted_or_mismatched_roster_fails_closed(tmp_path):
    store = AdmissionRosterDictionary(tmp_path)
    a = descriptor()
    digest = store.register((a,))
    with pytest.raises(RosterDictionaryError, match="membership"):
        store.resolve(stamp(digest,(descriptor("other"),)))
    with pytest.raises(RosterDictionaryError, match="absent"):
        store.resolve(AdmissionRosterStamp.for_keys("a"*32,1,(a.key.value,)))
    path = tmp_path/(digest+".json")
    path.write_bytes(b"corrupt")
    with pytest.raises(RosterDictionaryError, match="checksum"):
        store.resolve(stamp(digest,(a,)))
    with pytest.raises(RosterDictionaryError):
        store.register((a,))
    path.unlink()
    with pytest.raises(RosterDictionaryError, match="unavailable"):
        store.resolve(stamp(digest,(a,)))


def test_metadata_revision_even_with_same_membership(tmp_path):
    store = AdmissionRosterDictionary(tmp_path)
    a = descriptor()
    seen = []
    state = SharedIndexMarketDataState(admit=lambda row: seen.append(row) or True,
                                      capture_admission_roster=True)
    first = store.register((a,))
    state.retain_instruments((a.key,), descriptor_sha256=first)
    quote = MarketDataRecord(a.key,a.symbol,InstrumentType.OPTION,time_ns(),
        underlying="NIFTY", expiry=a.expiry, strike=a.strike, option_type=OptionType.CALL,
        lot_size=25, ltp=100.)
    assert state.on_record(quote)
    changed = replace(a,lot_size=50)
    second = store.register((changed,))
    state.retain_instruments((changed.key,),descriptor_sha256=second)
    assert state.on_record(replace(quote,lot_size=50,ltp=101.))
    left,right = [extract_preflight_roster(row.as_dict()) for row in seen]
    assert left.revision == 1 and right.revision == 2
    assert left.keys_sha256 == right.keys_sha256
    assert store.resolve(left) == (a,) and store.resolve(right) == (changed,)


def test_publish_failure_never_returns_reference(tmp_path, monkeypatch):
    import app.market_data.admission_roster_dictionary as module
    store = AdmissionRosterDictionary(tmp_path)
    def fail(_fd):
        raise OSError("injected fsync failure")
    monkeypatch.setattr(module.os,"fsync",fail)
    with pytest.raises(RosterDictionaryError, match="publication"):
        store.register((descriptor(),))
    assert not list(tmp_path.glob("*.json"))
    assert not list(tmp_path.glob(".roster-*"))
