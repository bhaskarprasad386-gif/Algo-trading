import asyncio

import pytest

from app import main


def test_iv_recovery_reads_saved_control_state_off_event_loop(monkeypatch):
    calls = []

    async def fake_run_blocking_daemon(function, *, thread_name):
        calls.append((function, thread_name))
        return False

    async def cancel_on_next_sleep(_seconds):
        raise asyncio.CancelledError

    monkeypatch.setattr(main, "run_blocking_daemon", fake_run_blocking_daemon)
    monkeypatch.setattr(main.asyncio, "sleep", cancel_on_next_sleep)

    async def run_once_then_cancel():
        with pytest.raises(asyncio.CancelledError):
            await main._iv_scanner_recovery_loop()

    asyncio.run(run_once_then_cancel())

    assert calls == [
        (main._get_iv_scanner_enabled, "iv-scanner-control-state-read")
    ]


def test_owned_recovery_step_runs_off_loop_and_cancellation_waits_for_completion():
    from threading import Event, get_ident

    entered = Event()
    release = Event()
    finished = Event()
    worker_ids = []

    def blocked_start():
        worker_ids.append(get_ident())
        entered.set()
        try:
            assert release.wait(timeout=4.0)
        finally:
            finished.set()
        return True

    async def scenario():
        loop_thread = get_ident()
        task = asyncio.create_task(main._await_owned_recovery_step(blocked_start))
        try:
            deadline = asyncio.get_running_loop().time() + 1.0
            while not entered.is_set() and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(0.005)
            assert entered.is_set()
            assert worker_ids != [loop_thread]
            # The actual liveness coroutine remains responsive while startup
            # is blocked, rather than waiting for the worker to release a lock.
            assert (await asyncio.wait_for(main.health_liveness_check(), 0.2))["status"] == "ok"
            task.cancel()
            await asyncio.sleep(0.02)
            assert not task.done()
            assert not finished.is_set()
        finally:
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await task
        assert finished.is_set()

    asyncio.run(scenario())


def test_iv_recovery_dispatches_mutating_step_through_owned_worker(monkeypatch):
    calls = []

    async def fake_daemon(function, *, thread_name):
        assert function is main._get_iv_scanner_enabled
        return True

    async def fake_owned(function, *args):
        calls.append((function, args))
        return True

    async def cancel_sleep(_seconds):
        raise asyncio.CancelledError

    monkeypatch.setattr(main, "run_blocking_daemon", fake_daemon)
    monkeypatch.setattr(main, "_await_owned_recovery_step", fake_owned)
    monkeypatch.setattr(main.asyncio, "sleep", cancel_sleep)

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(main._iv_scanner_recovery_loop())
    assert calls == [(main._iv_scanner_recovery_step, ())]


@pytest.mark.parametrize("states,retry_result,expected", [
    ([False], False, (False, False)),
    ([True, False], True, (False, True)),
    ([True, True], True, (True, True)),
    ([True, False], False, (False, False)),
    ([True, True], False, (True, False)),
])
def test_recorder_recovery_rechecks_latest_health_before_releasing_fence(states, retry_result, expected):
    class Journal:
        def __init__(self):
            self.states = iter(states)
            self.retries = 0
            self.reads = 0

        def snapshot(self):
            self.reads += 1
            failed = next(self.states)
            return {"recorder": {"failed": failed, "running": not failed}}

        def retry_spool_recorder(self):
            self.retries += 1
            return retry_result

    journal = Journal()
    assert main._recover_shared_index_recorder(journal) == expected
    assert journal.retries == int(states[0])
    assert journal.reads == len(states)


def test_running_iv_recovery_poll_does_not_build_full_snapshot(monkeypatch):
    class RunningRuntime:
        def lifecycle_status(self):
            return "RUNNING"

        def recover_dead_workers(self):
            return False

        def snapshot(self):
            raise AssertionError("recovery poll must not build full option/history snapshot")

    monkeypatch.setattr(main, "iv_skew_flip_runtime", RunningRuntime())
    assert main._iv_scanner_recovery_step() is False


def test_iv_lifecycle_status_preserves_existing_snapshot_flags():
    from threading import RLock
    from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime

    runtime = object.__new__(IVSkewFlipRuntime)
    runtime._lock = RLock()
    runtime._started = False
    runtime._stopping = False
    assert runtime.lifecycle_status() == "STOPPED"
    runtime._started = True
    assert runtime.lifecycle_status() == "RUNNING"
    runtime._stopping = True
    assert runtime.lifecycle_status() == "STOPPING"


def test_iv_recovery_never_replaces_pending_cleanup_owner(monkeypatch):
    class Runtime:
        def lifecycle_status(self):
            return "STOPPING"

        def stop(self):
            return {"status": "STOPPING"}

    runtime = Runtime()
    monkeypatch.setattr(main, "iv_skew_flip_runtime", runtime)
    monkeypatch.setattr(main, "_start_iv_skew_flip_runtime",
                        lambda: pytest.fail("must retain pending owner"))
    assert main._iv_scanner_recovery_step() is False
    assert main.iv_skew_flip_runtime is runtime


def test_iv_recovery_starts_after_confirmed_retirement(monkeypatch):
    class Runtime:
        def lifecycle_status(self):
            return "STOPPING"

        def stop(self):
            return {"status": "STOPPED"}

    def start():
        assert main.iv_skew_flip_runtime is None
        return {"status": "RUNNING"}

    monkeypatch.setattr(main, "iv_skew_flip_runtime", Runtime())
    monkeypatch.setattr(main.shared_index_market_data_runner, "readiness_snapshot",
                        lambda: {"enabled": True, "initial_option_bootstrap_done": True})
    monkeypatch.setattr(main, "_start_iv_skew_flip_runtime", start)
    assert main._iv_scanner_recovery_step()
