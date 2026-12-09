from dataclasses import replace
from time import time_ns

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.shared_admission_roster import FIELD, extract_preflight_roster
from app.market_data.shared_index_admission_continuation import AdmissionTicket
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState


def record(token="x"):
    return MarketDataRecord(InstrumentKey("NSE", "NSE", token), token,
        InstrumentType.INDEX, time_ns(), ltp=100., payload={"sdk": 1})


def test_preflight_stamp_fenced_across_rotation_before_ack():
    queued = []
    ticket = AdmissionTicket()
    def submit(item):
        queued.append(item)
        return ticket
    state = SharedIndexMarketDataState(admit=lambda _: True, submit_admission=submit,
                                       capture_admission_roster=True)
    original = record()
    state.retain_instruments((original.instrument,))
    deferred = state.begin_record(original)
    old = extract_preflight_roster(queued[0].as_dict())
    state.retain_instruments((record("y").instrument,))
    ticket._settle()
    assert not deferred.resume(None)
    assert old.revision == 1 and old.key_count == 1
    assert FIELD not in original.payload
    assert state.latest(original.instrument.value) is None


def test_batch_preserves_single_preflight_revision_and_original_records():
    queued = []
    ticket = AdmissionTicket()
    def submit(items):
        queued.extend(items)
        return ticket
    state = SharedIndexMarketDataState(admit=lambda _: True, submit_admission=lambda _: ticket,
        submit_batch_admission=submit, capture_admission_roster=True)
    a = record()
    b = replace(a, ltp=101.)
    state.retain_instruments((a.instrument,))
    deferred = state.begin_batch((a,b))
    assert deferred.admitted == (True, True)
    assert extract_preflight_roster(queued[0].as_dict()) == extract_preflight_roster(queued[1].as_dict())
    ticket._settle()
    assert deferred.resume_one(0, None)
    assert deferred.resume_one(1, None)
    assert FIELD not in state.latest(a.instrument.value).payload


def test_default_path_and_missing_roster():
    seen = []
    original = record()
    state = SharedIndexMarketDataState(admit=lambda item: seen.append(item) or True)
    assert state.on_record(original)
    assert seen[0] is original and extract_preflight_roster(seen[0].as_dict()) is None
    strict = SharedIndexMarketDataState(admit=lambda item: seen.append(item) or True,
                                       capture_admission_roster=True)
    assert not strict.on_record(original)
    assert strict.durable_admission_failed() and len(seen) == 1
    with pytest.raises(ValueError):
        extract_preflight_roster({"payload": {FIELD: {"revision": True}}})


def test_state_clear_creates_new_epoch():
    seen = []
    state = SharedIndexMarketDataState(admit=lambda item: seen.append(item) or True,
                                       capture_admission_roster=True)
    a = record()
    state.retain_instruments((a.instrument,))
    assert state.on_record(a)
    state.clear()
    state.retain_instruments((a.instrument,))
    assert state.on_record(a)
    left, right = [extract_preflight_roster(item.as_dict()) for item in seen]
    assert left.epoch != right.epoch and left.revision == right.revision == 1
    assert left.keys_sha256 == right.keys_sha256
