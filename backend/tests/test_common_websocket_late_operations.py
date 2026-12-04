from threading import Event
from time import monotonic, sleep

import pytest

import app.market_data.common_websocket as common_websocket_module
from app.market_data.common_websocket import CommonWebSocketManager, SocketGroup


class _Socket:
    connected = True
    connecting = False

    def close(self):
        self.connected = False


def test_late_broker_operation_completion_triggers_registry_reconcile():
    manager = CommonWebSocketManager(socket_factory=lambda: _Socket())
    group = SocketGroup(mode=1, shard=0)
    socket = _Socket()
    with manager._lock:
        manager._sockets[group] = socket
        manager._socket_tokens[group] = {(1, "123")}
        manager._socket_generation[group] = 4
        manager._socket_generation_counter[group] = 4

    operation_entered = Event()
    release_operation = Event()
    reconciled = Event()
    calls = []

    def late_operation():
        operation_entered.set()
        assert release_operation.wait(2.0)

    def reconcile():
        calls.append(monotonic())
        reconciled.set()

    manager._reconcile = reconcile
    manager._socket_call_wait_seconds = 0.15

    with pytest.raises(TimeoutError, match="exceeded"):
        manager._run_socket_operation_bounded(
            socket=socket,
            group=group,
            operation=late_operation,
            operation_name="subscribe",
        )

    assert operation_entered.is_set()
    assert group not in manager._sockets
    assert manager.snapshot()["socket_operation_worker_count"] == 1
    with manager._lock:
        assert manager._has_pending_socket_operation_locked(group)
        assert not manager._has_pending_socket_operation_locked(SocketGroup(mode=1, shard=1))

    release_operation.set()
    assert reconciled.wait(1.0), "late worker completion should promptly trigger reconciliation"
    deadline = monotonic() + 1.0
    while manager.snapshot()["socket_operation_worker_count"] and monotonic() < deadline:
        sleep(0.01)
    assert manager.snapshot()["socket_operation_worker_count"] == 0
    with manager._lock:
        assert not manager._has_pending_socket_operation_locked(group)
    assert calls
    manager.close()


def test_timeout_wait_completion_race_still_reconciles(monkeypatch):
    manager = CommonWebSocketManager(socket_factory=lambda: _Socket())
    group = SocketGroup(mode=1, shard=0)
    socket = _Socket()
    with manager._lock:
        manager._sockets[group] = socket
        manager._socket_tokens[group] = {(1, "123")}
        manager._socket_generation[group] = 2
        manager._socket_generation_counter[group] = 2

    release_operation = Event()
    reconcile_called = Event()

    class _CompletionEvent:
        def __init__(self):
            self._event = Event()

        def set(self):
            self._event.set()

        def is_set(self):
            return self._event.is_set()

        def wait(self, timeout=None):
            # Force the edge case: the worker finishes before the caller
            # marks its tracked operation as timed out, but wait reports
            # that the bounded wait expired.
            release_operation.set()
            assert self._event.wait(1.0)
            return False

    monkeypatch.setattr(common_websocket_module, "Event", _CompletionEvent)
    manager._reconcile = reconcile_called.set

    with pytest.raises(TimeoutError, match="exceeded"):
        manager._run_socket_operation_bounded(
            socket=socket,
            group=group,
            operation=lambda: release_operation.wait(1.0),
            operation_name="subscribe",
        )

    assert reconcile_called.is_set(), "timeout/completion race must not miss reconcile"
    assert manager.snapshot()["socket_operation_worker_count"] == 0
    manager.close()


def test_late_operation_completion_after_shutdown_does_not_reconcile():
    manager = CommonWebSocketManager(socket_factory=lambda: _Socket())
    group = SocketGroup(mode=1, shard=0)
    socket = _Socket()
    with manager._lock:
        manager._sockets[group] = socket
        manager._socket_tokens[group] = {(1, "123")}
        manager._socket_generation[group] = 3
        manager._socket_generation_counter[group] = 3


    operation_entered = Event()
    release_operation = Event()
    reconciled = Event()


    def late_operation():
        operation_entered.set()
        assert release_operation.wait(2.0)


    manager._reconcile = reconciled.set
    manager._socket_call_wait_seconds = 0.1
    with pytest.raises(TimeoutError, match="exceeded"):
        manager._run_socket_operation_bounded(
            socket=socket,
            group=group,
            operation=late_operation,
            operation_name="unsubscribe",
        )
    assert operation_entered.is_set()
    assert manager.snapshot()["socket_operation_worker_count"] == 1


    manager.close()
    release_operation.set()
    deadline = monotonic() + 1.0
    while manager.snapshot()["socket_operation_worker_count"] and monotonic() < deadline:
        sleep(0.01)
    assert manager.snapshot()["socket_operation_worker_count"] == 0
    assert not reconciled.is_set(), "shutdown is terminal; late SDK completion must not restart reconcile"


def test_late_operation_failure_after_shutdown_is_diagnostic_only():
    manager = CommonWebSocketManager(socket_factory=lambda: _Socket())
    group = SocketGroup(mode=1, shard=1)
    socket = _Socket()
    with manager._lock:
        manager._sockets[group] = socket
        manager._socket_tokens[group] = {(1, "456")}
        manager._socket_generation[group] = 5
        manager._socket_generation_counter[group] = 5

    entered = Event()
    release = Event()
    reconciled = Event()


    def late_failure():
        entered.set()
        assert release.wait(2.0)
        raise RuntimeError("late broker failure")


    manager._reconcile = reconciled.set
    manager._socket_call_wait_seconds = 0.1
    with pytest.raises(TimeoutError, match="exceeded"):
        manager._run_socket_operation_bounded(
            socket=socket,
            group=group,
            operation=late_failure,
            operation_name="subscribe",
        )
    assert entered.is_set()
    manager.close()
    release.set()
    deadline = monotonic() + 1.0
    while manager.snapshot()["socket_operation_worker_count"] and monotonic() < deadline:
        sleep(0.01)
    snapshot = manager.snapshot()
    assert snapshot["socket_operation_worker_count"] == 0
    assert snapshot["socket_operation_worker_late_completions"] >= 1
    assert snapshot["socket_operation_worker_late_failures"] >= 1
    assert not reconciled.is_set(), "late failure after shutdown must not trigger recovery"


def test_closed_manager_rejects_new_broker_operation_without_worker_admission():
    manager = CommonWebSocketManager(socket_factory=lambda: _Socket())
    group = SocketGroup(mode=1, shard=0)
    socket = _Socket()
    operation_called = Event()
    manager.close()

    with pytest.raises(RuntimeError, match="manager is closed"):
        manager._run_socket_operation_bounded(
            socket=socket,
            group=group,
            operation=operation_called.set,
            operation_name="subscribe",
        )

    assert not operation_called.is_set()
    assert manager.snapshot()["socket_operation_worker_count"] == 0
    assert manager.snapshot()["socket_operation_worker_admission_rejections"] == 0
    manager.close()


def test_timeout_completion_race_does_not_reconcile_if_shutdown_wins(monkeypatch):
    manager = CommonWebSocketManager(socket_factory=lambda: _Socket())
    group = SocketGroup(mode=1, shard=0)
    socket = _Socket()
    with manager._lock:
        manager._sockets[group] = socket
        manager._socket_tokens[group] = {(1, "123")}
        manager._socket_generation[group] = 6
        manager._socket_generation_counter[group] = 6


    reconcile_calls = []
    manager._reconcile = lambda: reconcile_calls.append("reconcile")
    release_operation = Event()
    original_event = Event
    shutdown_triggered = {"value": False}


    class _CompletionEvent:
        def __init__(self):
            self._event = original_event()
        def set(self):
            self._event.set()
        def is_set(self):
            return self._event.is_set()
        def wait(self, timeout=None):
            result = self._event.wait(timeout)
            if not shutdown_triggered["value"]:
                shutdown_triggered["value"] = True
                manager.close()
                # Mimic wait returning false even though completion raced in.
                return False
            return result


    monkeypatch.setattr(common_websocket_module, "Event", _CompletionEvent)
    with pytest.raises(TimeoutError, match="exceeded"):
        manager._run_socket_operation_bounded(
            socket=socket,
            group=group,
            operation=release_operation.set,
            operation_name="subscribe",
        )
    assert manager._closed
    assert reconcile_calls == [], "shutdown winning the completion race must not trigger reconcile"
    assert manager.snapshot()["socket_operation_worker_count"] == 0
    manager.close()


class _StopAfterOneSupervisorPass:
    def __init__(self):
        self.stopped = False
    def set(self):
        self.stopped = True
    def is_set(self):
        return self.stopped


class _WakeAfterOneSupervisorPass:
    def __init__(self, stop_event):
        self.calls = 0
        self.stop_event = stop_event
    def set(self):
        # Closing the manager must also release the supervisor test loop.
        self.stop_event.set()
    def clear(self):
        pass
    def wait(self, _timeout):
        self.calls += 1
        if self.calls > 1:
            self.stop_event.set()
        return False



def test_supervisor_acknowledges_only_pending_groups_from_reconcile_snapshot():
    manager = CommonWebSocketManager(socket_factory=lambda: _Socket())
    reconciled_group = SocketGroup(mode=1, shard=0)
    concurrent_failure_group = SocketGroup(mode=1, shard=1)
    with manager._lock:
        manager._failure_recovery_pending_groups.add(reconciled_group)
        manager._failure_recovery_pending_versions[reconciled_group] = 1



    reconcile_entered = Event()
    concurrent_failure_added = Event()

    def reconcile_with_concurrent_failure():
        # Deterministically model a failure callback adding a second group
        # after the supervisor's pending snapshot, during reconciliation.
        reconcile_entered.set()
        with manager._lock:
            manager._failure_recovery_pending_groups.add(concurrent_failure_group)
            manager._failure_recovery_pending_versions[concurrent_failure_group] = 1
        concurrent_failure_added.set()



    stop_after_pass = _StopAfterOneSupervisorPass()
    manager._recovery_stop = stop_after_pass
    manager._recovery_wakeup = _WakeAfterOneSupervisorPass(stop_after_pass)
    manager._recovery_interval_seconds = 0.01
    manager._recovery_backoff_max_seconds = 0.05
    manager.registry.subscriptions = lambda: [object()]
    manager.recover_disconnected = lambda **_kwargs: 0
    manager._broker_cooldown_remaining = lambda: 0.0
    manager._reconcile = reconcile_with_concurrent_failure

    try:
        manager._recovery_loop()
        assert reconcile_entered.is_set()
        assert concurrent_failure_added.is_set()
        pending = set(manager._failure_recovery_pending_groups)
        assert reconciled_group not in pending
        assert concurrent_failure_group in pending, (
            "a failure added during reconcile must remain pending for the next supervisor pass"
        )
    finally:
        manager.close()

def test_late_connect_success_after_retirement_watcher_cleanup_does_not_close_twice():
    manager = CommonWebSocketManager(socket_factory=lambda: _Socket())
    group = SocketGroup(mode=1, shard=0)
    socket = _Socket()
    socket.close_calls = 0
    original_close = socket.close

    def counted_close():
        socket.close_calls += 1
        original_close()

    socket.close = counted_close
    generation = 9
    with manager._lock:
        manager._connect_pending_generation[group] = generation

    first_completion = Event()
    manager._close_socket_tracked(
        socket, group=group, generation=generation,
        reason="recovery_retirement", on_finished=first_completion.set, timeout=0.1,
    )
    deadline = monotonic() + 1.0
    while manager.snapshot()["retired_transport_count"] and monotonic() < deadline:
        sleep(0.01)
    assert first_completion.wait(0.5)
    assert manager.snapshot()["retired_transport_count"] == 0
    assert socket.close_calls == 1

    second_completion = Event()
    duplicate_worker = manager._close_socket_tracked(
        socket, group=group, generation=generation,
        reason="late_connect_success", on_finished=second_completion.set, timeout=0.1,
    )
    assert not duplicate_worker.is_alive()
    assert socket.close_calls == 1
    assert not second_completion.is_set()
    with manager._lock:
        manager._connect_pending_generation.pop(group, None)
        manager._connect_retirement_claims.discard((group, generation))
    manager.close()


def test_concurrent_retirement_claims_close_pending_connect_generation_once():
    manager = CommonWebSocketManager(socket_factory=lambda: _Socket())
    group = SocketGroup(mode=1, shard=0)
    socket = _Socket()
    socket.close_calls = 0
    original_close = socket.close

    def counted_close():
        socket.close_calls += 1
        original_close()

    socket.close = counted_close
    generation = 10
    with manager._lock:
        manager._connect_pending_generation[group] = generation

    start = Event()
    completed = [Event(), Event()]
    from threading import Thread

    def retire(index):
        assert start.wait(1.0)
        manager._close_socket_tracked(
            socket, group=group, generation=generation,
            reason=f"concurrent_retirement_{index}",
            on_finished=completed[index].set, timeout=0.1,
        )

    workers = [Thread(target=retire, args=(index,)) for index in range(2)]
    for worker in workers:
        worker.start()
    start.set()
    for worker in workers:
        worker.join(1.0)

    deadline = monotonic() + 1.0
    while manager.snapshot()["retired_transport_count"] and monotonic() < deadline:
        sleep(0.01)
    assert sum(event.is_set() for event in completed) == 1
    assert socket.close_calls == 1
    with manager._lock:
        manager._connect_pending_generation.pop(group, None)
        manager._connect_retirement_claims.discard((group, generation))
    manager.close()



def test_established_socket_concurrent_retirement_closes_once_and_completes_all_callers():
    manager = CommonWebSocketManager(socket_factory=lambda: _Socket())
    manager._ensure_recovery_supervisor = lambda: None
    group = SocketGroup(mode=3, shard=2)
    release_close = Event()
    close_entered = Event()

    class BlockingSocket(_Socket):
        def __init__(self):
            self.close_calls = 0

        def close(self):
            self.close_calls += 1
            close_entered.set()
            assert release_close.wait(2.0)

    socket = BlockingSocket()
    first_finished, second_finished = Event(), Event()
    first_worker = manager._close_socket_tracked(
        socket,
        group=group,
        generation=81,
        reason="first_failure",
        on_finished=first_finished.set,
        timeout=0.05,
    )
    assert close_entered.wait(1.0)
    duplicate_worker = manager._close_socket_tracked(
        socket,
        group=group,
        generation=81,
        reason="coalesced_failure",
        on_finished=second_finished.set,
        timeout=0.05,
    )

    assert not duplicate_worker.is_alive()
    assert socket.close_calls == 1
    assert manager.snapshot()["retired_transport_count"] == 1

    release_close.set()
    first_worker.join(timeout=1.0)
    manager._poll_retired_transports()
    assert first_finished.is_set()
    assert second_finished.is_set()
    assert manager.snapshot()["retired_transport_count"] == 0
    manager.close()
