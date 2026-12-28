"""Canonical hot-path optimizations must not change public data contracts."""
from dataclasses import asdict, replace
import copy
import pickle
from threading import Barrier, Lock, Thread
from time import time_ns

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord, OptionType
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.shared_index_process_snapshot import _RECORD_FIELDS


def _record():
    return MarketDataRecord(InstrumentKey(" NFO ", "NFO", " 101 "), "NIFTYCE",
                            InstrumentType.OPTION, time_ns(), strike=25000, option_type=OptionType.CALL,
                            ltp=101, bid=100, ask=102, volume=0, oi=0, lot_size=50,
                            tick_size=.05, payload={"private": [1, 2]})


def test_canonical_key_cache_does_not_change_dataclass_wire_equality_or_replace():
    key = InstrumentKey(" NSE ", "NSE", " 123 ")
    assert key.value == "NSE:NSE:123"
    assert key.value is key.value  # same object, no repeated string construction
    assert asdict(key) == {"exchange": " NSE ", "segment": "NSE", "token": " 123 "}
    assert key != InstrumentKey("NSE", "NSE", "123")  # raw dataclass equality unchanged
    for restored in (copy.deepcopy(key), pickle.loads(pickle.dumps(key))):
        assert restored == key and hash(restored) == hash(key)
        assert restored.value == key.value
    assert replace(key, token="124").value == "NSE:NSE:124"
    # Simulate a pre-optimization instance from a prior pickle.
    object.__delattr__(key, "_canonical_value")
    assert key.value == "NSE:NSE:123"


@pytest.mark.parametrize("field", ["exchange", "segment", "token"])
def test_cached_key_still_rejects_blank_fields(field):
    with pytest.raises(ValueError, match=f"{field} is required"):
        replace(InstrumentKey("NFO", "NFO", "1"), **{field: " "})


@pytest.mark.parametrize("field", ["ltp", "bid", "ask", "bid_qty", "ask_qty",
                                   "high", "low", "open", "close", "strike", "tick_size"])
@pytest.mark.parametrize("value", [True, float("nan"), float("inf"), "1"])
def test_direct_float_validation_preserves_field_specific_rejection(field, value):
    with pytest.raises(ValueError, match=f"{field} must be finite"):
        replace(_record(), **{field: value})


@pytest.mark.parametrize("field", ["volume", "oi", "lot_size"])
@pytest.mark.parametrize("value", [False, -1, 1.0, "1"])
def test_direct_integer_validation_preserves_field_specific_rejection(field, value):
    with pytest.raises(ValueError, match=f"{field} must be a non-negative integer"):
        replace(_record(), **{field: value})


def test_snapshot_wire_schema_and_private_payload_exclusion():
    record = _record()
    before = {name: getattr(record, name) for name in _RECORD_FIELDS}
    before.update(asdict(record.instrument))
    after = record.as_dict(include_payload=False)
    assert after == before  # InstrumentType/OptionType str enums compare equal
    assert "payload" not in after and "_canonical_value" not in after


def test_same_mode_claim_is_lock_free_after_single_atomic_initial_claim():
    # The write mode is a monotonic per-instance state. Race two initial
    # contradictory modes and prove only one succeeds before using fast path.
    journal = object.__new__(SharedIndexObservationJournal)
    journal._write_mode = None
    journal._mode_lock = Lock()
    barrier, results = Barrier(2), []
    def claim(mode):
        barrier.wait(timeout=2)
        try:
            journal._claim_write_mode(mode)
            results.append((mode, True))
        except RuntimeError:
            results.append((mode, False))
    workers = [Thread(target=claim, args=(mode,)) for mode in ("spooled", "queued")]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(timeout=2)
        assert not worker.is_alive()
    assert len(results) == 2
    assert [mode for mode, ok in results if ok] == [journal._write_mode]
    # Once assigned, a matching admission never waits for the mode lock.
    class MustNotAcquire:
        def __enter__(self):
            raise AssertionError("same-mode claim unnecessarily acquired a lock")
        def __exit__(self, *_args):
            return False
    journal._mode_lock = MustNotAcquire()
    journal._claim_write_mode(journal._write_mode)


def test_canonical_duplicate_identity_and_coarse_quote_change_are_unchanged():
    record = _record()
    assert SharedIndexMarketDataState._same_source_observation(record, replace(record))
    assert not SharedIndexMarketDataState._same_source_observation(record, replace(record, ltp=102))
    assert not SharedIndexMarketDataState._same_source_observation(record, replace(record, payload={}))
    seq = replace(record, provider_session_id="test:3:2:1", provider_sequence_number=1)
    assert SharedIndexMarketDataState._same_source_observation(seq, replace(seq, ltp=102))
    assert not SharedIndexMarketDataState._same_source_observation(seq, replace(seq, provider_sequence_number=2))
