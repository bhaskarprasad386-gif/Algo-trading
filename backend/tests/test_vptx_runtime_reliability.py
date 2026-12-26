"""Fault-injection for the isolated worker and Telegram outbox."""
from copy import deepcopy
from pathlib import Path
import subprocess
import sys
import time

import pytest

from app.scanner import vptx_live_worker as worker
from app.scanner.vptx_live_mailbox import read_snapshot, write_snapshot
from app.scanner.vptx_live_worker import LiveScanner, WorkerRuntime
from app.scanner.vptx_telegram import Outbox
from tests.test_vptx_early_entry import IMPULSE, replay_frame
from tests.test_vptx_live_worker import NOW, frame, state, row
from tests.test_vptx_telegram import event, frame as notification_frame


def ring_frame(prices):
    f, now = replay_frame(prices)
    f["arrivals"] = {
        sym: {kind: [{**r, "ordinal": i+1} for i, r in enumerate(rows)]
              for kind, rows in lanes.items()}
        for sym, lanes in f["tapes"].items()
    }
    return f, now


@pytest.mark.parametrize("damage", [
    lambda f: f["arrivals"]["NIFTY"]["future"].__setitem__(-1, None),
    lambda f: f["arrivals"]["NIFTY"]["future"][-1].update(ordinal=999),
    lambda f: f["tapes"]["NIFTY"].update(future="corrupt"),
    lambda f: f["tapes"]["NIFTY"]["index"][-1].update(received_ns=[]),
])
def test_corrupt_symbol_does_not_advance_either_cursor_and_recovers_early_entry(damage):
    live, reference = LiveScanner(), LiveScanner()
    first, stamp = ring_frame(IMPULSE)
    for scanner in (live, reference):
        assert any(c["status"] == "ARMED" for c in state(scanner.step(first, stamp))["candidates"])
    final, stamp = ring_frame(IMPULSE+[IMPULSE[-1]+x for x in (.4, .8, 1.2)])
    # Advance the healthy symbol independently of the corrupt tape.
    final["tapes"]["BANKNIFTY"]["future"].append(row(stamp+10, 60100, symbol="BANKNIFTY"))
    final["arrivals"]["BANKNIFTY"]["future"].append({**final["tapes"]["BANKNIFTY"]["future"][-1], "ordinal": 32})
    broken = deepcopy(final)
    damage(broken)
    out = live.step(broken, stamp)
    assert state(out)["status"] == "DEGRADED" and not state(out)["candidates"]
    assert state(out)["arrival_recovery"]["future"]["last_ordinal"] == len(IMPULSE)
    assert state(out)["arrival_recovery"]["index"]["last_ordinal"] == len(IMPULSE)
    assert state(out, "BANKNIFTY")["futures_price"] == 60100
    assert out["runtime_health"]["symbol_faults"] == {"NIFTY": 1, "BANKNIFTY": 0}
    final["published_at_ms"] = stamp+180000
    recovered = live.step(final, stamp+180000)
    expected = reference.step(final, stamp+180000)
    assert state(recovered)["candidates"] == state(expected)["candidates"]
    assert recovered["notification_stream"]["events"] == expected["notification_stream"]["events"]
    assert any(e["status"] == "TRIGGERED" for e in recovered["notification_stream"]["events"])
    assert state(recovered)["arrival_recovery"]["future"]["delivered"] == 3
    assert state(recovered)["arrival_recovery"]["future"]["missed"] == 0


def test_atomic_read_and_write_fault_preserve_causal_state(tmp_path, monkeypatch):
    feed, result = tmp_path/"feed.json", tmp_path/"result.json"
    runtime = WorkerRuntime(feed, result)
    f, stamp = ring_frame(IMPULSE)
    write_snapshot(feed, f)
    watchdog = []
    monkeypatch.setattr(worker, "notify_systemd", watchdog.append)
    assert runtime.cycle(stamp)
    assert watchdog == ["READY=1\nWATCHDOG=1"]
    feed.write_text("{broken")
    assert runtime.cycle(stamp+90000)
    degraded = read_snapshot(result)
    assert state(degraded)["status"] == "DEGRADED"
    assert state(degraded)["futures_price"] == IMPULSE[-1]
    assert degraded["runtime_health"]["input_faults"] == 1
    f, stamp = ring_frame(IMPULSE+[IMPULSE[-1]+x for x in (.4, .8, 1.2)])
    f["published_at_ms"] = stamp+180000
    write_snapshot(feed, f)
    def failed(*args, **kwargs):
        raise OSError("simulated temporary disk error")
    monkeypatch.setattr(worker, "write_snapshot", failed)
    assert not runtime.cycle(stamp+180000)
    assert read_snapshot(result) == degraded
    assert len(watchdog) == 2
    monkeypatch.setattr(worker, "write_snapshot", write_snapshot)
    assert runtime.cycle(stamp+180001)
    out = read_snapshot(result)
    assert out["runtime_health"]["publication_failures"] == 1
    assert out["runtime_health"]["input_status"] == "OK"
    assert state(out)["arrival_recovery"]["future"]["delivered"] == 3
    assert any(e["status"] == "TRIGGERED" for e in out["notification_stream"]["events"])
    stream = out["notification_stream"]
    assert runtime.cycle(stamp+360000)
    assert read_snapshot(result)["notification_stream"] == stream


def test_generation_change_fences_even_corrupt_symbol():
    scanner = LiveScanner()
    f, now = ring_frame(IMPULSE)
    scanner.step(f, now)
    f["generation"] = "new:2"
    f["tapes"]["NIFTY"]["future"] = None
    out = scanner.step(f, now+1)
    assert state(out)["status"] == "DEGRADED" and "futures_price" not in state(out)
    assert "NIFTY" not in scanner.states
    assert ("NIFTY", "future") not in scanner.recovery.cursors


def test_failed_symbol_calculation_rolls_back_partial_notifications(monkeypatch):
    scanner = LiveScanner()
    original = scanner.evaluate_symbol
    def broken(symbol, bundle, f, now):
        if symbol == "NIFTY":
            scanner.notification_sequence += 1
            scanner.notification_events.append({"ordinal": scanner.notification_sequence})
            raise ValueError("simulated numeric failure")
        return original(symbol, bundle, f, now)
    monkeypatch.setattr(scanner, "evaluate_symbol", broken)
    out = scanner.step(frame(), NOW)
    assert state(out)["status"] == "DEGRADED"
    assert state(out, "BANKNIFTY")["status"] == "LIVE"
    assert out["notification_stream"]["last_ordinal"] == 0
    assert out["notification_stream"]["events"] == []


def test_worker_process_kill_and_relaunch_uses_new_stream_without_retro_alerts(tmp_path):
    feed, result = tmp_path/"feed.json", tmp_path/"result.json"
    f, now = ring_frame(IMPULSE)
    write_snapshot(feed, f)
    code = ("from pathlib import Path; from app.scanner import vptx_live_worker as worker; "
            "import sys; from types import SimpleNamespace; "
            "worker.time = SimpleNamespace(**{**vars(worker.time), 'time_ns': lambda: (int(sys.argv[3])+20000)*1000000}); "
            "worker.run(Path(sys.argv[1]), Path(sys.argv[2]))")
    def launch():
        return subprocess.Popen([sys.executable, "-c", code, str(feed), str(result), str(NOW)],
                                stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    def wait_for(predicate):
        deadline = time.monotonic()+8
        while time.monotonic() < deadline:
            try:
                view = read_snapshot(result)
                if predicate(view):
                    return view
            except (FileNotFoundError, ValueError):
                pass
            time.sleep(.025)
        pytest.fail("worker did not publish expected result")
    process = launch()
    try:
        initial = wait_for(lambda v: state(v)["status"] == "LIVE")
        assert not initial["notification_stream"]["events"]
        stream = initial["notification_stream"]["id"]
        f, now = ring_frame(IMPULSE+[IMPULSE[-1]+x for x in (.4,.8,1.2)])
        write_snapshot(feed, f)
        out = wait_for(lambda v: any(e["status"]=="TRIGGERED" for e in v["notification_stream"]["events"]))
        assert out["notification_stream"]["id"] == stream
    finally:
        process.kill()
        process.communicate(timeout=5)
    process = launch()
    try:
        restarted = wait_for(lambda v: v["notification_stream"]["id"] != stream)
        assert restarted["notification_stream"]["last_ordinal"] == 0
        assert not restarted["notification_stream"]["events"]
        assert not restarted["order_routing_enabled"]
    finally:
        process.kill()
        process.communicate(timeout=5)


def test_duplicate_and_stale_telegram_attempt_completion_is_idempotent(tmp_path):
    out = Outbox(tmp_path/"outbox.sqlite")
    try:
        out.ingest(notification_frame(), configured=True)
        out.ingest(notification_frame([event(1)]), configured=True)
        first = out.claim(1)
        out.finish(first, ("RATE_LIMIT", 1), 1)
        current = out.claim(2)
        out.finish(first, ("SENT", 0), 2) # previous attempt, cannot finish current
        assert out.status(True,True,NOW)["sent"] == 0
        out.finish(current, ("SENT", 0), 2)
        out.finish(current, ("SENT", 0), 3)
        out.ingest(notification_frame(stream="b"), configured=True)
        status = out.status(True,True,NOW)
        assert status["sent"] == 1 and status["rate_limited"] == 1
        assert status["stream_restarts"] == 1
        assert status["pending"] == 0
    finally:
        out.close()


def test_count_bounded_soak_and_recovery_after_corrupt_ring():
    from collections import deque
    import json
    from app.scanner.vptx_live_mailbox import MAX_BYTES
    from app.scanner.vptx_arrival_recovery import CONTEXT_COUNT, RING_CAPACITY
    from app.scanner.vptx_live_worker import SYMBOLS, MAX_NOTIFICATION_EVENTS
    from benchmarks.benchmark_vptx_incremental import record

    scanner = LiveScanner()
    lanes = {(sym, kind): deque(maxlen=RING_CAPACITY)
             for sym in SYMBOLS for kind in ("index", "future")}
    f = frame()
    f["arrivals"] = {}
    f["tapes"] = {}
    for batch in range(121):
        for sym in SYMBOLS:
            f["arrivals"][sym] = {}
            f["tapes"][sym] = {}
            for kind in ("index", "future"):
                lane = lanes[(sym, kind)]
                for n in range(batch*20, (batch+1)*20):
                    lane.append({**record(sym,kind,n), "ordinal": n+1})
                f["arrivals"][sym][kind] = list(lane)
                f["tapes"][sym][kind] = [{k:v for k,v in r.items() if k != "ordinal"}
                                         for r in list(lane)[-CONTEXT_COUNT:]]
        f["published_at_ms"] = NOW+batch*1_000
        if batch % 5 == 1:
            broken = deepcopy(f)
            broken["arrivals"]["NIFTY"]["future"][-1] = None
            assert state(scanner.step(broken, f["published_at_ms"]))["status"] == "DEGRADED"
            continue
        out = scanner.step(f, f["published_at_ms"])
        assert len(json.dumps(out, allow_nan=False).encode()) < MAX_BYTES
        assert len(out["notification_stream"]["events"]) <= MAX_NOTIFICATION_EVENTS
        assert len(scanner.seen) == 2
        for sym in SYMBOLS:
            assert len(scanner.seen[sym][0].rows) <= CONTEXT_COUNT
            assert len(scanner.seen[sym][1].rows) <= CONTEXT_COUNT
            assert len(scanner.states.get(sym, {})) <= 6
            for lane in state(out, sym)["arrival_recovery"].values():
                assert lane["missed"] == lane["calculation_failed"] == 0
                assert lane["delivered"] == batch*20
    assert out["runtime_health"]["symbol_faults"] == {"NIFTY":24,"BANKNIFTY":0}
