import time
from threading import Event, Thread

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.shared_index_spool_recorder import SpoolRecorderError


def _record(token="NIFTY"):
    return MarketDataRecord(
        instrument=InstrumentKey("NSE", "NSE", token),
        symbol=token,
        instrument_type=InstrumentType.INDEX,
        timestamp_ns=time.time_ns(),
        ltp=25000.0,
        underlying="NIFTY",
        received_at_wall_ns=time.time_ns(),
    )


def test_unexpected_append_worker_exception_releases_all_waiters(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "worker-failure.sqlite3"),
        spool_path=str(tmp_path / "worker-failure.spool"),
    )
    recorder = journal._spool_recorder
    assert recorder is not None

    def explode():
        raise RuntimeError("unexpected worker failure")

    monkeypatch.setattr(recorder, "_flush_append_groups", explode)
    errors = []

    def append():
        try:
            recorder.append(_record("WORKER-FAIL"))
        except Exception as exc:
            errors.append(exc)

    caller = Thread(target=append)
    try:
        caller.start()
        caller.join(timeout=2.0)
        assert not caller.is_alive(), "append caller was stranded after worker failure"
        assert len(errors) == 1
        assert isinstance(errors[0], SpoolRecorderError)
        snapshot = recorder.snapshot()
        assert snapshot["failed"] is True
        assert snapshot["append_in_flight"] == 0
        assert snapshot["append_queue_depth"] == 0
    finally:
        journal.close(timeout=3.0)


def test_close_drains_inflight_append_before_closing_spool(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "worker-close.sqlite3"),
        spool_path=str(tmp_path / "worker-close.spool"),
    )
    recorder = journal._spool_recorder
    assert recorder is not None
    entered = Event()
    release = Event()
    original = recorder.spool.append_many
    results = []
    errors = []

    def blocked(payloads):
        entered.set()
        assert release.wait(2.0)
        return original(payloads)

    monkeypatch.setattr(recorder.spool, "append_many", blocked)

    def append():
        try:
            results.append(recorder.append(_record("WORKER-CLOSE")))
        except Exception as exc:
            errors.append(exc)

    caller = Thread(target=append)
    closer = Thread(target=lambda: journal.close(timeout=3.0))
    caller.start()
    try:
        assert entered.wait(1.0)
        closer.start()
        time.sleep(0.03)
        assert closer.is_alive()
        release.set()
        caller.join(timeout=2.0)
        closer.join(timeout=2.0)
        assert not caller.is_alive()
        assert not closer.is_alive()
        assert errors == []
        assert len(results) == 1
    finally:
        release.set()
        caller.join(timeout=2.0)
        if closer.ident is None:
            journal.close(timeout=3.0)
        else:
            closer.join(timeout=3.0)
