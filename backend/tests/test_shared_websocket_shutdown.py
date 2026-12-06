from threading import Event, Thread
import time

import pytest

from app.market_data.common_websocket import CommonWebSocketManager, SocketGroup
from app.market_data.contracts import InstrumentKey
from app.market_data.registry import InstrumentDescriptor, InstrumentRegistry


class BlockingSocket:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


def test_recovery_supervisor_does_not_lose_shutdown_wakeup_during_clear():
    manager = CommonWebSocketManager()
    manager._recovery_interval_seconds = 5.0

    class ShutdownDuringClearEvent(Event):
        def clear(self):
            super().clear()
            # Reproduce close() setting stop+wakeup immediately before the
            # supervisor clears its event. The post-clear stop check must win.
            manager._recovery_stop.set()

    manager._recovery_wakeup = ShutdownDuringClearEvent()
    worker = Thread(target=manager._recovery_loop, name="test-recovery-shutdown-wakeup")
    worker.start()
    worker.join(timeout=0.5)

    assert not worker.is_alive()


def test_shutdown_fence_prevents_socket_created_during_reconcile_from_being_admitted():
    registry = InstrumentRegistry()
    key = InstrumentKey("NSE", "EQ", "shutdown-race-991")
    registry.register(InstrumentDescriptor(
        key=key, symbol="SHUTDOWN-RACE", instrument_type="equity",
        exchange="NSE", segment="EQ",
    ))
    entered_factory = Event()
    release_factory = Event()
    created = []

    def socket_factory():
        entered_factory.set()
        assert release_factory.wait(timeout=2.0)
        socket = BlockingSocket()
        created.append(socket)
        return socket

    manager = CommonWebSocketManager(registry, socket_factory=socket_factory)
    errors = []

    def subscribe():
        try:
            manager.subscribe("shutdown-race", [key])
        except Exception as exc:
            errors.append(exc)

    subscribe_thread = Thread(target=subscribe)
    subscribe_thread.start()
    assert entered_factory.wait(timeout=1.0)

    close_thread = Thread(target=manager.close)
    close_thread.start()
    deadline = time.monotonic() + 1.0
    while time.monotonic() < deadline:
        with manager._lock:
            if manager._closed:
                break
        time.sleep(0.005)
    with manager._lock:
        assert manager._closed

    release_factory.set()
    subscribe_thread.join(timeout=2.0)
    close_thread.join(timeout=3.0)
    assert not subscribe_thread.is_alive()
    assert not close_thread.is_alive()
    assert created
    deadline = time.monotonic() + 1.0
    while not created[0].closed and time.monotonic() < deadline:
        time.sleep(0.005)
    assert created[0].closed
    assert manager.snapshot()["socket_groups"] == 0



def test_shutdown_bounds_wait_for_reconcile_lock_and_allows_safe_retry():
    manager = CommonWebSocketManager()
    manager._shutdown_reconcile_lock_timeout_seconds = 0.05
    lock_entered = Event()
    release_lock = Event()

    def hold_reconcile_lock():
        with manager._reconcile_lock:
            lock_entered.set()
            release_lock.wait(timeout=2.0)

    holder = Thread(target=hold_reconcile_lock)
    holder.start()
    assert lock_entered.wait(timeout=1.0)

    started_at = time.monotonic()
    try:
        with pytest.raises(TimeoutError, match="reconcile lock deadline expired"):
            manager.close()
        elapsed = time.monotonic() - started_at
        assert elapsed < 0.5
        with manager._lock:
            assert manager._closed is True
        # The shutdown fence remains observable, and the singleton helper
        # retains this manager for retry because close() raises on timeout.
        assert manager.snapshot()["socket_groups"] == 0
    finally:
        release_lock.set()
        holder.join(timeout=1.0)

    assert not holder.is_alive()
    # Once the in-flight reconcile owner exits, a later shutdown attempt can
    # complete cleanup instead of leaving the singleton permanently wedged.
    manager.close()
    assert manager.snapshot()["socket_groups"] == 0



def test_three_shard_shutdown_uses_one_total_deadline(monkeypatch):
    manager = CommonWebSocketManager()
    manager._shutdown_total_timeout_seconds = 0.12
    groups = [SocketGroup(1, shard) for shard in range(3)]
    stopped = []
    closed = []

    class SlowAdapter:
        def stop(self, *, timeout, drain):
            assert drain is False
            stopped.append(timeout)
            time.sleep(timeout)
            raise TimeoutError("simulated callback drain timeout")

    for index, group in enumerate(groups, start=1):
        manager._sockets[group] = BlockingSocket()
        manager._socket_generation[group] = index
        manager._callback_adapters[group] = (index, SlowAdapter())

    def close_socket(socket, *, group, **kwargs):
        closed.append(group)
        socket.closed = True
        return Thread()

    monkeypatch.setattr(manager, "_close_socket_tracked", close_socket)

    started = time.monotonic()
    manager.close()
    elapsed = time.monotonic() - started

    # Three independent one-second waits would take about three seconds.
    # All callback stops instead consume the same total shutdown budget.
    assert len(stopped) == 3
    assert sum(stopped) <= 0.15
    assert elapsed < 0.35
    # Even after the callback budget is exhausted, every shard receives a
    # close request so transport retirement remains tracked/fenced.
    assert set(closed) == set(groups)
    assert manager._closed is True
