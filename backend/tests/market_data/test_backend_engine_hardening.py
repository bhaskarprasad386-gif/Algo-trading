"""Engine-only fault injection; no broker connections or strategy formulas."""
from dataclasses import replace
from pathlib import Path
import os
import subprocess
import sys
from threading import Event, Thread
from time import monotonic, sleep, time_ns

import pytest

from app.market_data.contracts import InstrumentKey, InstrumentType, MarketDataRecord
from app.market_data.provider_sequence_tracker import ProviderSequenceTracker
from app.market_data.shared_index_event_transport import SharedIndexEventTransport
from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
from app.market_data.shared_index_recovery_health import degraded_event_transport_lanes
from app.market_data.shared_index_spool_recorder import SharedIndexSpoolRecorder, SpoolRecorderError


def _record(token="TEST", *, kind=InstrumentType.FUTURE, **kwargs):
    return MarketDataRecord(
        instrument=InstrumentKey("NFO" if kind == InstrumentType.FUTURE else "NSE",
                                 "NFO" if kind == InstrumentType.FUTURE else "NSE", token),
        symbol=token, instrument_type=kind, timestamp_ns=time_ns(),
        ltp=25000.0, underlying="NIFTY", **kwargs,
    )


def _wait_for(predicate, timeout=3):
    deadline = monotonic() + timeout
    while monotonic() < deadline:
        if predicate():
            return True
        sleep(.005)
    return bool(predicate())


def test_spool_stall_fences_admission_without_blocking_health_and_replays_late_write(tmp_path, monkeypatch):
    committed = []
    def commit(rows):
        committed.extend(row["record"].symbol for row in rows)
        return (True,) * len(rows)

    recorder = SharedIndexSpoolRecorder(str(tmp_path / "engine.spool"), commit,
                                        append_ack_timeout_seconds=.08)
    original = recorder.spool.append_many
    entered, release = Event(), Event()
    errors = []

    def stall(payloads):
        with recorder.spool._lock:
            entered.set()
            assert release.wait(3)
        return original(payloads)

    monkeypatch.setattr(recorder.spool, "append_many", stall)
    recorder.start()
    def submit():
        try:
            recorder.append(_record())
        except Exception as exc:
            errors.append(exc)

    caller = Thread(target=submit)
    caller.start()
    try:
        assert entered.wait(1)
        caller.join(1)
        assert not caller.is_alive()
        assert len(errors) == 1 and isinstance(errors[0], SpoolRecorderError)
        assert "deadline" in str(errors[0])
        start = monotonic()
        health = recorder.snapshot()
        assert monotonic() - start < .5
        assert health["failed"] is True
        assert health["spool_snapshot_consistent"] is False
        assert health["append_in_flight"] == 1
        assert health["append_ack_timeout_count"] == 1
        assert recorder.retry_after_failure() is False
        with pytest.raises(SpoolRecorderError):
            recorder.append(_record("OTHER"))
        release.set()
        assert _wait_for(lambda: recorder.snapshot()["append_late_durable_count"] == 1)
        assert _wait_for(lambda: not recorder.snapshot()["running"])
        assert recorder.retry_after_failure()
        assert _wait_for(lambda: recorder.snapshot()["sqlite_committed"] == 1)
        assert committed == ["TEST"]
        assert recorder.snapshot()["append_late_durable_count"] == 1
    finally:
        release.set()
        caller.join(3)
        recorder.close(timeout=3)


def test_stalled_handler_is_not_healthy_while_other_lanes_progress():
    entered, release, spot_done = Event(), Event(), Event()
    def handler(event):
        if event.lane == "futures":
            entered.set()
            assert release.wait(3)
        else:
            spot_done.set()
        return True

    transport = SharedIndexEventTransport(handler, handler_stall_seconds=.03)
    transport.start()
    try:
        assert transport.enqueue(_record())
        assert entered.wait(1)
        assert _wait_for(lambda: transport.snapshot()["lanes"]["futures"]["status"] == "DEGRADED_HANDLER_STALL")
        assert transport.enqueue(_record("SPOT", kind=InstrumentType.INDEX))
        assert spot_done.wait(1)
        assert degraded_event_transport_lanes(transport.snapshot()) == {"futures": "DEGRADED_HANDLER_STALL"}
    finally:
        release.set()
        assert transport.stop()


def test_distinct_sequenced_ticks_with_same_exchange_timestamp_keep_exact_cursors():
    cursors = iter((101, 102, 103))
    state = SharedIndexMarketDataState(admit=lambda _: (True, next(cursors)))
    first = _record(provider_session_id="session", provider_sequence_number=10)
    changed = replace(first, ltp=25001.0, provider_sequence_number=11)
    assert state.on_record(first)
    assert state.on_record(changed)
    assert state.take_admission_sequence(first) == 101
    assert state.take_admission_sequence(changed) == 102
    assert state.latest(first.instrument.value) == changed
    assert not state.on_record(replace(changed, received_at_wall_ns=time_ns()))
    assert len(state._observation_history[first.instrument.value]) == 2
    # Time-bucket history is still unique by timestamp; raw events are not.
    assert tuple(state._tick_history[first.instrument.value])[0][1] == 25001.0
    assert len(state._tick_history[first.instrument.value]) == 1
    later = replace(changed, timestamp_ns=first.timestamp_ns + 1, provider_sequence_number=12, ltp=25002.0)
    assert state.on_record(later)
    assert state.take_admission_sequence(later) == 103


def test_unsequenced_changed_spot_tick_and_delayed_collision_do_not_regress_latest():
    state = SharedIndexMarketDataState()
    first = _record("SPOT", kind=InstrumentType.INDEX)
    newer = replace(first, timestamp_ns=first.timestamp_ns + 2, ltp=25010.0)
    late = replace(first, ltp=25003.0)
    assert state.on_record(first)
    assert state.on_record(newer)
    assert state.on_record(late)
    assert not state.on_record(replace(late, received_at_wall_ns=time_ns()))
    assert state.latest(first.instrument.value) == newer
    raw = state._observation_history[first.instrument.value]
    assert [item.ltp for item in raw] == [25000.0, 25003.0, 25010.0]


def test_sequence_tracking_memory_is_bounded_across_rollovers_and_reconnects():
    tracker = ProviderSequenceTracker(max_instruments=4)
    for i in range(500):
        tracker.observe("active", f"session-{i}", i + 1)
    assert tracker.snapshot()["tracked_session_cursors"] == 1
    for i in range(100):
        tracker.observe(f"retired-{i}", "session", 1)
    health = tracker.snapshot()
    assert health["tracked_instruments"] == 4
    assert health["tracked_session_cursors"] == 4
    assert health["instrument_evictions"] == 97


def test_os_process_lease_rejects_second_owner_and_recovers_after_exit(tmp_path):
    module_path = Path(__file__).resolve().parents[2] / "app/market_data/feed_owner_lease.py"
    script = (
        "import runpy, sys; "
        "runpy.run_path(sys.argv[2])['acquire_feed_owner_lease'](sys.argv[1]); "
        "print('ready', flush=True); sys.stdin.readline()"
    )
    path = str(tmp_path / "feed.lock")
    env = {**os.environ, "PYTHONPATH": str(Path(__file__).resolve().parents[2])}
    first = subprocess.Popen([sys.executable, "-c", script, path, str(module_path)], env=env,
                             stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    try:
        assert first.stdout.readline().strip() == "ready"
        second = subprocess.run([sys.executable, "-c", script, path, str(module_path)], env=env,
                                input="\n", capture_output=True, text=True, timeout=3)
        assert second.returncode != 0
        assert "another process owns" in second.stderr
    finally:
        first.communicate("\n", timeout=3)
    replacement = subprocess.run([sys.executable, "-c", script, path, str(module_path)], env=env,
                                 input="\n", capture_output=True, text=True, timeout=3)
    assert replacement.returncode == 0
    assert replacement.stdout.strip() == "ready"
