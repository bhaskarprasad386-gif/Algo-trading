"""Late SDK completion must hand off recovery without recursive reconcile."""
from threading import Event

import pytest

import app.market_data.common_websocket as common
from app.market_data.common_websocket import CommonWebSocketManager, SocketGroup
from app.market_data.tests.test_common_websocket import FakeSocket


@pytest.mark.parametrize("late_error", [False, True])
def test_timeout_completion_boundary_queues_once_without_recursive_reconcile(
    monkeypatch, late_error
):
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    group = SocketGroup(1, 0)
    socket = FakeSocket()
    socket.connected = True

    class BoundaryEvent:
        """Force the SDK completion to win the state lock after wait times out."""

        def __init__(self):
            self.actual = Event()

        def wait(self, timeout=None):
            assert self.actual.wait(timeout=2.0)
            return False

        def set(self):
            self.actual.set()

        def is_set(self):
            return self.actual.is_set()

    original_event = common.Event
    boundary = BoundaryEvent()
    events = iter([boundary])

    def event_factory():
        return next(events, None) or original_event()

    def no_recursive_reconcile():
        pytest.fail("timed-out operation must not reconcile recursively")

    def operation():
        if late_error:
            raise RuntimeError("late SDK error")

    try:
        with manager._lock:
            manager._sockets[group] = socket
            manager._socket_generation[group] = 1
            manager._socket_generation_counter[group] = 1
        monkeypatch.setattr(common, "Event", event_factory)
        monkeypatch.setattr(manager, "_reconcile", no_recursive_reconcile)
        with manager._reconcile_lock:
            with pytest.raises(TimeoutError):
                manager._run_socket_operation_bounded(
                    socket=socket, group=group, operation=operation,
                    operation_name="subscribe",
                )
        with manager._lock:
            assert group not in manager._sockets
            assert manager._socket_operation_workers == {}
            assert manager._socket_operation_worker_timeouts == 1
            assert manager._socket_operation_worker_late_completions == 1
            assert manager._socket_operation_worker_late_failures == int(late_error)
            assert manager._late_operation_reconcile_pending == {group: 1}
        assert socket.closed
    finally:
        monkeypatch.undo()
        manager.close()


def test_late_worker_completion_only_queues_supervisor_handoff(monkeypatch):
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    group = SocketGroup(1, 0)
    socket = FakeSocket()
    release = Event()
    entered = Event()
    manager._socket_call_wait_seconds = 0.05

    def operation():
        entered.set()
        release.wait(timeout=5.0)

    def no_recursive_reconcile():
        pytest.fail("SDK worker must not reconcile directly")

    try:
        monkeypatch.setattr(manager, "_reconcile", no_recursive_reconcile)
        with manager._reconcile_lock:
            with pytest.raises(TimeoutError):
                manager._run_socket_operation_bounded(
                    socket=socket, group=group, operation=operation,
                    operation_name="subscribe",
                )
            assert entered.is_set()
            with manager._lock:
                assert manager._late_operation_reconcile_pending == {}
                completed = next(iter(manager._socket_operation_events.values()))
            release.set()
            assert completed.wait(timeout=2.0)
            with manager._lock:
                assert manager._late_operation_reconcile_pending == {group: 1}
                assert manager._socket_operation_workers == {}
                assert manager._socket_operation_worker_timeouts == 1
                assert manager._socket_operation_worker_late_completions == 1
    finally:
        release.set()
        monkeypatch.undo()
        manager.close()


def test_late_handoff_coalesces_sequences_and_respects_retirement_and_shutdown(monkeypatch):
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    group = SocketGroup(1, 0)
    sibling = SocketGroup(1, 1)
    monkeypatch.setattr(manager, "_broker_cooldown_remaining", lambda: 0.0)
    try:
        with manager._lock:
            manager._queue_late_operation_reconcile_locked(group, 10)
            manager._queue_late_operation_reconcile_locked(group, 12)
            manager._queue_late_operation_reconcile_locked(group, 11)
            manager._queue_late_operation_reconcile_locked(sibling, 13)
            manager._failure_recovery_groups.add(group)
            assert manager._ready_late_operation_reconciles_locked() == {sibling: 13}
            manager._failure_recovery_groups.clear()
            assert manager._ready_late_operation_reconciles_locked() == {group: 12, sibling: 13}
        manager.close()
        with manager._lock:
            manager._queue_late_operation_reconcile_locked(group, 14)
            assert manager._late_operation_reconcile_pending == {}
            assert manager._ready_late_operation_reconciles_locked() == {}
    finally:
        manager.close()
