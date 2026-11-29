"""Tests for cancellation-safe Early Impulse recovery worker ownership."""
import asyncio
import threading

import pytest

from app.scanner.early_impulse_recovery import run_recovery_attempt


def test_recovery_cancellation_waits_for_worker_before_propagating():
    entered = threading.Event()
    release = threading.Event()
    finished = threading.Event()

    class Adapter:
        def recover(self, _attempts):
            entered.set()
            assert release.wait(timeout=2.0)
            finished.set()
            return {"status": "RUNNING"}

    async def scenario():
        task = asyncio.create_task(run_recovery_attempt(Adapter()))
        assert await asyncio.to_thread(entered.wait, 1.0)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        assert not finished.is_set()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert finished.is_set()

    asyncio.run(scenario())


def test_recovery_result_is_returned_without_cancellation():
    class Adapter:
        def recover(self, attempts):
            assert attempts == 1
            return {"status": "RUNNING"}

    assert asyncio.run(run_recovery_attempt(Adapter())) == {"status": "RUNNING"}


def test_repeated_cancellation_still_joins_recovery_worker():
    entered = threading.Event()
    release = threading.Event()
    finished = threading.Event()

    class Adapter:
        def recover(self, _attempts):
            entered.set()
            assert release.wait(timeout=2.0)
            finished.set()
            return {"status": "RUNNING"}

    async def scenario():
        task = asyncio.create_task(run_recovery_attempt(Adapter()))
        assert await asyncio.to_thread(entered.wait, 1.0)
        task.cancel()
        await asyncio.sleep(0)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert finished.is_set()

    asyncio.run(scenario())

def test_universe_reconcile_cancellation_waits_for_worker_before_propagating():
    from app.scanner.early_impulse_recovery import run_universe_reconcile

    entered = threading.Event()
    release = threading.Event()
    finished = threading.Event()

    class Adapter:
        def reconcile_active_universe(self):
            entered.set()
            assert release.wait(timeout=2.0)
            finished.set()
            return {"status": "RECONCILED"}

    async def scenario():
        task = asyncio.create_task(run_universe_reconcile(Adapter()))
        assert await asyncio.to_thread(entered.wait, 1.0)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        assert not finished.is_set()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert finished.is_set()

    asyncio.run(scenario())


def test_repeated_cancellation_still_joins_universe_reconcile_worker():
    from app.scanner.early_impulse_recovery import run_universe_reconcile

    entered = threading.Event()
    release = threading.Event()
    finished = threading.Event()

    class Adapter:
        def reconcile_active_universe(self):
            entered.set()
            assert release.wait(timeout=2.0)
            finished.set()
            return {"status": "RECONCILED"}

    async def scenario():
        task = asyncio.create_task(run_universe_reconcile(Adapter()))
        assert await asyncio.to_thread(entered.wait, 1.0)
        task.cancel()
        await asyncio.sleep(0)
        task.cancel()
        await asyncio.sleep(0)
        assert not task.done()
        release.set()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert finished.is_set()

    asyncio.run(scenario())


def test_universe_reconcile_result_is_returned_without_cancellation():
    from app.scanner.early_impulse_recovery import run_universe_reconcile

    class Adapter:
        def reconcile_active_universe(self):
            return {"status": "RECONCILED"}

    assert asyncio.run(run_universe_reconcile(Adapter())) == {"status": "RECONCILED"}
