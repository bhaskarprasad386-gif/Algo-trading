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
    entered = Event()
    release = Event()
    errors = []

    def explode():
        entered.set()
        assert release.wait(2.0)
        raise RuntimeError("unexpected worker failure")

    monkeypatch.setattr(recorder, "_flush_append_groups", explode)

    def append(token):
        try:
            recorder.append(_record(token))
        except Exception as exc:
            errors.append(exc)

    callers = [
        Thread(target=append, args=("WORKER-FAIL-1",)),
        Thread(target=append, args=("WORKER-FAIL-2",)),
    ]
    try:
        callers[0].start()
        assert entered.wait(1.0)
        callers[1].start()
        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline:
            if recorder.snapshot()["append_queue_depth"] >= 2:
                break
            time.sleep(0.005)
        assert recorder.snapshot()["append_queue_depth"] == 2
        release.set()
        for caller in callers:
            caller.join(timeout=2.0)
        assert all(not caller.is_alive() for caller in callers), (
            "append callers were stranded after worker failure"
        )
        assert len(errors) == 2
        assert all(isinstance(error, SpoolRecorderError) for error in errors)
        snapshot = recorder.snapshot()
        assert snapshot["failed"] is True
        assert snapshot["append_in_flight"] == 0
        assert snapshot["append_queue_depth"] == 0
    finally:
        release.set()
        for caller in callers:
            caller.join(timeout=2.0)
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



def test_append_worker_start_failure_releases_request_and_allows_safe_retry(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "append-start-failure.sqlite3"),
        spool_path=str(tmp_path / "append-start-failure.spool"),
    )
    recorder = journal._spool_recorder
    assert recorder is not None
    original = recorder._ensure_append_worker_locked
    attempts = 0

    def fail_once():
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise RuntimeError("injected append worker startup failure")
        return original()

    monkeypatch.setattr(recorder, "_ensure_append_worker_locked", fail_once)
    try:
        with pytest.raises(RuntimeError, match="injected append worker startup failure"):
            recorder.append(_record("APPEND-START-FAILURE"))
        snapshot = recorder.snapshot()
        assert snapshot["append_queue_depth"] == 0
        assert snapshot["append_in_flight"] == 0
        assert snapshot["failed"] is False

        offset = recorder.append(_record("APPEND-START-RETRY"))
        assert offset >= 0
        assert attempts == 2
        frames = list(recorder.spool.replay())
        assert len(frames) == 1
        assert frames[0][1]["record"]["symbol"] == "APPEND-START-RETRY"
    finally:
        journal.close(timeout=3.0)



def test_append_io_failure_fences_recorder_and_releases_callback(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "append-io-failure.sqlite3"),
        spool_path=str(tmp_path / "append-io-failure.spool"),
    )
    recorder = journal._spool_recorder
    assert recorder is not None

    def fail_io(_payloads):
        raise OSError("injected disk I/O failure")

    monkeypatch.setattr(recorder.spool, "append_many", fail_io)
    try:
        with pytest.raises(SpoolRecorderError, match="spool append group failed"):
            recorder.append(_record("APPEND-IO-FAILURE"))

        snapshot = recorder.snapshot()
        assert snapshot["failed"] is True
        assert snapshot["append_queue_depth"] == 0
        assert snapshot["append_in_flight"] == 0
        assert snapshot["recorder_errors"] >= 1
        with pytest.raises(SpoolRecorderError, match="spool recorder failed"):
            recorder.append(_record("APPEND-AFTER-IO-FAILURE"))
    finally:
        journal.close(timeout=3.0)


def test_close_timeout_keeps_spool_open_and_retry_drains_after_inflight_append(tmp_path, monkeypatch):
    journal = SharedIndexObservationJournal(
        str(tmp_path / "worker-close-timeout.sqlite3"),
        spool_path=str(tmp_path / "worker-close-timeout.spool"),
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
        assert release.wait(3.0)
        return original(payloads)

    monkeypatch.setattr(recorder.spool, "append_many", blocked)

    def append():
        try:
            results.append(recorder.append(_record("WORKER-CLOSE-TIMEOUT")))
        except Exception as exc:
            errors.append(exc)

    caller = Thread(target=append)
    caller.start()
    try:
        assert entered.wait(1.0)
        with pytest.raises(TimeoutError, match="append worker did not drain"):
            journal.close(timeout=0.02)

        # A timed-out close must not close the file descriptor underneath the
        # in-flight fsync, and must continue rejecting new admission.
        assert recorder.spool.snapshot()["closed"] is False
        with pytest.raises(RuntimeError, match="closing or closed"):
            recorder.append(_record("AFTER-CLOSE-TIMEOUT"))

        release.set()
        caller.join(timeout=2.0)
        assert not caller.is_alive()
        assert errors == []
        assert len(results) == 1

        # The same close operation is retryable after the blocked append exits.
        journal.close(timeout=3.0)
        assert recorder.spool.snapshot()["closed"] is True
        assert recorder.snapshot()["spool"]["closed"] is True
    finally:
        release.set()
        caller.join(timeout=2.0)
        if not recorder.snapshot()["spool"]["closed"]:
            journal.close(timeout=3.0)
