import asyncio

from app.core.event_loop_telemetry import EventLoopLagMonitor


def test_event_loop_lag_monitor_uses_bounded_histogram():
    monitor = EventLoopLagMonitor(interval_seconds=0.25)
    for lag in (0.001, 0.02, 0.08, 0.7):
        monitor.observe(lag)
    snapshot = monitor.snapshot()
    assert snapshot["sample_count"] == 4
    assert snapshot["lag_buckets"]["le_0.01s"] == 1
    assert snapshot["lag_buckets"]["le_0.025s"] == 1
    assert snapshot["lag_buckets"]["le_0.1s"] == 1
    assert snapshot["lag_buckets"]["gt_0.5s"] == 1
    assert snapshot["p95_lag_bucket"] == "gt_0.5s"


def test_event_loop_lag_monitor_task_cancels_cleanly():
    async def run():
        monitor = EventLoopLagMonitor(interval_seconds=0.005)
        task = asyncio.create_task(monitor.run())
        await asyncio.sleep(0.02)
        task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        assert monitor.snapshot()["sample_count"] >= 1

    asyncio.run(run())


def test_watchdog_detects_blocked_loop_even_when_histogram_lock_is_held(monkeypatch):
    import threading
    import time

    reports = []
    reported = threading.Event()
    monitor = EventLoopLagMonitor(
        interval_seconds=0.01,
        watchdog_timeout_seconds=0.08,
        watchdog_poll_seconds=0.01,
    )

    def capture(event):
        reports.append(event)
        reported.set()

    monkeypatch.setattr(monitor, "_write_watchdog_event", capture)

    def block_event_loop():
        # Hold the histogram lock while stalling the event loop. The watchdog
        # must not depend on that lock or on any scheduled asyncio coroutine.
        credential_local = "never-in-watchdog-output"
        with monitor._lock:
            assert reported.wait(timeout=2.0), "independent watchdog never reported"
            time.sleep(0.12)
        assert credential_local

    async def run():
        task = asyncio.create_task(monitor.run())
        try:
            await asyncio.sleep(0.03)
            block_event_loop()
            assert len(reports) == 1
            event = reports[0]
            assert event["event"] == "EVENT_LOOP_HEARTBEAT_TIMEOUT"
            assert event["thread_ident"] == threading.get_ident()
            assert event["age_seconds"] >= 0.08
            assert any(frame["function"] == "block_event_loop" for frame in event["stack"])
            assert "never-in-watchdog-output" not in repr(event)
            assert all(set(frame) == {"file", "line", "function"} for frame in event["stack"])
            deadline = time.monotonic() + 1.0
            while monitor.snapshot()["watchdog"]["stalled"] and time.monotonic() < deadline:
                await asyncio.sleep(0.01)
            state = monitor.snapshot()["watchdog"]
            assert state["stall_episodes"] == 1
            assert not state["stalled"]
            assert state["last_report_at_epoch_seconds"] is not None
        finally:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    asyncio.run(run())
    monitor._watchdog_thread.join(timeout=1.0)
    assert not monitor._watchdog_thread.is_alive()
    assert monitor.snapshot()["watchdog"]["heartbeat_age_seconds"] is None


def test_watchdog_uses_bounded_journal_compatible_record(monkeypatch):
    import json
    import app.core.event_loop_telemetry as module

    writes = []
    monkeypatch.setattr(module.os, "write", lambda fd, data: writes.append((fd, data)))
    monitor = EventLoopLagMonitor()
    monitor._write_watchdog_event({
        "event": "EVENT_LOOP_HEARTBEAT_TIMEOUT",
        "stack": [{"file": "x" * 100, "function": "y" * 100, "line": i}
                  for i in range(32)],
    })
    assert len(writes) == 1
    fd, raw = writes[0]
    assert fd == 2
    assert len(raw) <= 4000
    assert raw.endswith(bytes([10]))
    prefix = b" | ERROR | event_loop_watchdog | "
    assert raw.startswith(prefix)
    event = json.loads(raw[len(prefix):])
    assert event["event"] == "EVENT_LOOP_HEARTBEAT_TIMEOUT"
    assert 0 < len(event["stack"]) < 32
    assert event["stack"][0]["line"] == 0


def test_recent_window_does_not_carry_old_startup_spikes(monkeypatch):
    from app.core import event_loop_telemetry as module

    now = [100.]
    monkeypatch.setattr(module.time, "monotonic", lambda: now[0])
    monitor = EventLoopLagMonitor(interval_seconds=.1)
    monitor.observe(.9, missed_deadlines=9)
    now[0] += 61
    for _ in range(100):
        monitor.observe(.001)
        now[0] += .1
    snapshot = monitor.snapshot()
    assert snapshot["max_lag_seconds"] == .9
    assert snapshot["missed_deadlines"] == 9
    assert snapshot["recent"]["max_lag_seconds"] == .001
    assert snapshot["recent"]["missed_deadlines"] == 0
    assert snapshot["recent"]["p99_lag_bucket"] == "le_0.01s"
    assert snapshot["recent"]["sample_count"] == 100
    now[0] += 61
    assert monitor.snapshot()["recent"]["sample_count"] == 0
    assert monitor.snapshot()["recent"]["max_lag_seconds"] is None


def test_lag_rolling_window_has_hard_sample_cap():
    monitor = EventLoopLagMonitor(interval_seconds=.001)
    for _ in range(monitor.RECENT_CAPACITY + 1):
        monitor.observe(.01)
    snapshot = monitor.snapshot()
    assert snapshot["sample_count"] == monitor.RECENT_CAPACITY + 1
    assert snapshot["recent"]["sample_count"] == monitor.RECENT_CAPACITY


def test_subsecond_stall_counts_missed_deadlines():
    import time

    async def run():
        monitor = EventLoopLagMonitor(interval_seconds=.02)
        task = asyncio.create_task(monitor.run())
        try:
            await asyncio.sleep(.03)
            time.sleep(.1)
            await asyncio.sleep(.04)
            snapshot = monitor.snapshot()
            assert snapshot["max_lag_seconds"] >= .07
            assert snapshot["missed_deadlines"] >= 3
            assert snapshot["recent"]["missed_deadlines"] >= 3
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
    asyncio.run(run())
