from threading import Event, get_ident
from time import monotonic, sleep

from app.market_data.common_websocket import CommonWebSocketManager, SocketGroup


class _Socket:
    connected = True
    connecting = False

    def close(self):
        self.connected = False


def _install_current(manager, group, socket, generation=1):
    with manager._lock:
        manager._sockets[group] = socket
        manager._socket_generation[group] = generation
        manager._socket_generation_counter[group] = generation


def test_callback_dispatch_is_synchronous_by_default():
    manager = CommonWebSocketManager()
    group = SocketGroup(mode=1, shard=0)
    socket = _Socket()
    _install_current(manager, group, socket)
    seen = []
    manager._on_data = lambda got_group, payload, generation, _ingress: seen.append(
        (got_group, payload, generation)
    )

    manager._dispatch_transport_data(group, socket, {"token": "123"}, 1)

    assert seen == [(group, {"token": "123"}, 1)]
    assert manager.snapshot()["async_callback_dispatch"] is False
    assert manager.snapshot()["callback_dispatch_by_group"] == {}
    manager.close()


def test_opt_in_callback_dispatch_runs_manager_delivery_on_shard_worker():
    manager = CommonWebSocketManager(async_callback_dispatch=True, callback_dispatch_capacity=8)
    group = SocketGroup(mode=1, shard=0)
    socket = _Socket()
    _install_current(manager, group, socket)
    delivered = Event()
    caller_thread = get_ident()
    seen = []

    def on_data(got_group, payload, generation, _ingress):
        seen.append((got_group, payload, generation, get_ident()))
        delivered.set()

    manager._on_data = on_data
    manager._install_callback_adapter(group, 1)
    manager._dispatch_transport_data(group, socket, {"token": "123"}, 1)

    assert delivered.wait(1.0)
    assert seen[0][:3] == (group, {"token": "123"}, 1)
    assert seen[0][3] != caller_thread
    state = manager.snapshot()
    assert state["async_callback_dispatch"] is True
    assert state["callback_dispatch_by_group"]["1:0"]["processed_batches"] == 1
    manager.close()


def test_callback_queue_overflow_requests_only_current_shard_recovery_off_transport_thread():
    manager = CommonWebSocketManager(async_callback_dispatch=True, callback_dispatch_capacity=1)
    group = SocketGroup(mode=1, shard=0)
    socket = _Socket()
    _install_current(manager, group, socket)
    entered = Event()
    release = Event()
    recovery_called = Event()
    recovery_threads = []

    def blocked_on_data(_group, _payload, _generation, _ingress):
        entered.set()
        release.wait(2.0)

    def record_recovery(_group, _socket, _generation, reason):
        recovery_threads.append((get_ident(), reason))
        recovery_called.set()

    manager._on_data = blocked_on_data
    manager._schedule_socket_failure_recovery = record_recovery
    manager._install_callback_adapter(group, 1)

    manager._dispatch_transport_data(group, socket, {"token": "inflight"}, 1)
    assert entered.wait(1.0)
    manager._dispatch_transport_data(group, socket, {"token": "queued"}, 1)
    transport_thread = get_ident()
    manager._dispatch_transport_data(group, socket, {"token": "overflow"}, 1)

    assert recovery_called.wait(1.0)
    assert recovery_threads[0][0] != transport_thread
    assert recovery_threads[0][1] == "callback_dispatch_integrity_fault"
    state = manager.snapshot()["callback_dispatch_by_group"]["1:0"]
    assert state["integrity_fault"] is True
    assert state["delivery_status"] == "DEGRADED"
    assert state["queue_depth"] == 0
    # Retired generation diagnostics remain visible after manager recovery
    # removes the active adapter from the current-generation map.
    with manager._lock:
        manager._retire_callback_adapter_locked(group)
    retired = manager.snapshot()["callback_dispatch_retired_faults"]["1:0"]
    assert retired["generation"] == 1
    assert retired["integrity_fault"] is True

    release.set()
    manager.close()


def test_retiring_adapter_does_not_join_worker_while_manager_lock_is_held():
    manager = CommonWebSocketManager(async_callback_dispatch=True, callback_dispatch_capacity=2)
    group = SocketGroup(mode=1, shard=0)
    socket = _Socket()
    _install_current(manager, group, socket)
    manager._install_callback_adapter(group, 1)

    stop_started = Event()
    allow_stop_to_finish = Event()
    stop_finished = Event()

    def blocked_stop(_adapter, _group, _generation):
        stop_started.set()
        allow_stop_to_finish.wait(2.0)
        stop_finished.set()

    manager._stop_retired_callback_adapter = blocked_stop
    with manager._lock:
        manager._retire_callback_adapter_locked(group)
        assert stop_started.wait(1.0)
        # The retirement worker is deliberately blocked. If retirement joined
        # it while holding the manager lock, this assertion would never pass.
        assert not stop_finished.is_set()

    assert group not in manager._callback_adapters
    allow_stop_to_finish.set()
    assert stop_finished.wait(1.0)
    manager.close()

def test_callback_dispatch_configuration_rejects_truthy_non_boolean_values():
    import pytest

    with pytest.raises(TypeError, match="async_callback_dispatch must be a bool"):
        CommonWebSocketManager(async_callback_dispatch="false")
    with pytest.raises(ValueError, match="callback_dispatch_capacity"):
        CommonWebSocketManager(callback_dispatch_capacity=0)

def test_overflow_reaches_generation_checked_manager_recovery_boundary():
    manager = CommonWebSocketManager(async_callback_dispatch=True, callback_dispatch_capacity=1)
    group = SocketGroup(mode=1, shard=0)
    socket = _Socket()
    _install_current(manager, group, socket, generation=7)
    manager._install_callback_adapter(group, 7)
    requested = Event()
    observed = []

    def record_recovery(got_group, got_socket, generation, reason):
        observed.append((got_group, got_socket, generation, reason, get_ident()))
        requested.set()

    manager._schedule_socket_failure_recovery = record_recovery
    adapter = manager._callback_adapters[group][1]
    with adapter._lock:
        adapter._fail_closed_locked("test_overflow")
    manager._dispatch_transport_data(group, socket, {"token": "late"}, 7)

    assert requested.wait(1.0)
    assert observed[0][:4] == (
        group, socket, 7, "callback_dispatch_integrity_fault"
    )
    assert observed[0][4] != get_ident()
    assert manager._callback_adapters[group][1] is adapter
    assert adapter.snapshot()["integrity_fault"] is True
    manager.close()


def test_retired_generation_callback_cannot_be_dispatched_after_replacement():
    manager = CommonWebSocketManager(async_callback_dispatch=True, callback_dispatch_capacity=4)
    group = SocketGroup(mode=1, shard=0)
    old_socket = _Socket()
    new_socket = _Socket()
    _install_current(manager, group, old_socket, generation=1)
    manager._install_callback_adapter(group, 1)
    manager._retire_callback_adapter_locked(group)
    _install_current(manager, group, new_socket, generation=2)
    manager._install_callback_adapter(group, 2)
    delivered = Event()
    manager._on_data = lambda *_args: delivered.set()

    manager._dispatch_transport_data(group, old_socket, {"token": "old"}, 1)
    assert not delivered.wait(0.05)
    manager._dispatch_transport_data(group, new_socket, {"token": "new"}, 2)
    assert delivered.wait(1.0)
    manager.close()

def test_faulted_shard_does_not_block_an_independent_shard():
    manager = CommonWebSocketManager(async_callback_dispatch=True, callback_dispatch_capacity=2)
    first = SocketGroup(mode=1, shard=0)
    second = SocketGroup(mode=1, shard=1)
    first_socket = _Socket()
    second_socket = _Socket()
    _install_current(manager, first, first_socket, generation=11)
    _install_current(manager, second, second_socket, generation=21)
    manager._install_callback_adapter(first, 11)
    manager._install_callback_adapter(second, 21)
    recovery_requests = []
    manager._schedule_socket_failure_recovery = lambda *args: recovery_requests.append(args)
    delivered_second = Event()
    manager._on_data = lambda group, *_args: delivered_second.set() if group == second else None

    first_adapter = manager._callback_adapters[first][1]
    with first_adapter._lock:
        first_adapter._fail_closed_locked("test_shard_fault")
    manager._dispatch_transport_data(first, first_socket, {"token": "fault"}, 11)
    manager._dispatch_transport_data(second, second_socket, {"token": "healthy"}, 21)

    assert delivered_second.wait(1.0)
    deadline = monotonic() + 1.0
    while not recovery_requests and monotonic() < deadline:
        sleep(0.01)
    assert len(recovery_requests) == 1
    assert recovery_requests[0][0] == first
    state = manager.snapshot()
    assert state["callback_dispatch_by_group"]["1:0"]["integrity_fault"] is True
    assert state["callback_dispatch_by_group"]["1:1"]["delivery_status"] == "HEALTHY"
    manager.close()


def test_manager_shutdown_uses_tracked_close_and_preserves_socket_group():
    manager = CommonWebSocketManager()
    group = SocketGroup(mode=3, shard=2)
    socket = _Socket()
    _install_current(manager, group, socket, generation=19)
    calls = []

    def tracked_close(candidate, **kwargs):
        calls.append((candidate, kwargs))

    manager._close_socket_tracked = tracked_close
    manager.close()

    assert calls == [(
        socket,
        {
            "group": group,
            "generation": None,
            "reason": "manager_shutdown",
            "timeout": 0.1,
        },
    )]


def test_timed_out_retired_close_remains_visible_until_worker_exits():
    manager = CommonWebSocketManager()
    group = SocketGroup(mode=2, shard=1)
    release = Event()

    class BlockingCloseSocket(_Socket):
        def close(self):
            release.wait(2.0)
            self.connected = False

    socket = BlockingCloseSocket()
    worker = manager._close_socket_tracked(
        socket,
        group=group,
        generation=44,
        reason="test_shutdown",
        timeout=0.05,
    )

    state = manager.snapshot()
    assert worker.is_alive()
    assert state["retired_transport_count"] == 1
    assert state["retired_transports"][0]["group"] == "2:1"
    assert state["retired_transports"][0]["generation"] == 44
    assert state["retired_transports"][0]["close_worker_alive"] is True

    release.set()
    deadline = monotonic() + 1.0
    while manager.snapshot()["retired_transport_count"] and monotonic() < deadline:
        sleep(0.01)
    assert manager.snapshot()["retired_transport_count"] == 0
    manager.close()


def test_coalesced_failure_close_callbacks_reconcile_each_group_and_release_worker():
    manager = CommonWebSocketManager(socket_factory=lambda: _Socket())
    first = SocketGroup(mode=1, shard=0)
    second = SocketGroup(mode=1, shard=1)
    first_socket, second_socket = _Socket(), _Socket()
    _install_current(manager, first, first_socket, generation=31)
    _install_current(manager, second, second_socket, generation=32)

    close_callbacks = []
    reconciles = []
    manager._close_socket_tracked = lambda _socket, **kwargs: close_callbacks.append(kwargs["on_finished"])
    manager._reconcile = lambda: reconciles.append("full-registry")
    manager.recover_disconnected = lambda **_kwargs: 0


    manager._schedule_socket_failure_recovery(first, first_socket, 31, "first-shard-failed")
    deadline = monotonic() + 1.0
    while len(close_callbacks) < 1 and monotonic() < deadline:
        sleep(0.01)
    assert len(close_callbacks) == 1
    assert manager.snapshot()["failure_recovery_worker_active"] is True


    manager._schedule_socket_failure_recovery(second, second_socket, 32, "second-shard-failed")
    assert len(close_callbacks) == 2, "coalesced failure must still retire its own socket"
    assert "1:1" in manager.snapshot()["failure_recovery_pending_groups"]


    # Finish the primary recovery, then the coalesced close callback. Both
    # callbacks must account for their failed groups and leave admission clear.
    close_callbacks[0]()
    close_callbacks[1]()
    state = manager.snapshot()
    assert reconciles == ["full-registry", "full-registry"]
    assert state["failure_recovery_worker_active"] is False
    assert state["failure_recovery_pending_groups"] == []
    assert state["failure_recovery_groups"] == []
    manager.close()


def test_primary_recovery_failure_keeps_coalesced_group_pending_for_supervisor():
    manager = CommonWebSocketManager(socket_factory=lambda: _Socket())
    first, second = SocketGroup(mode=1, shard=0), SocketGroup(mode=1, shard=1)
    first_socket, second_socket = _Socket(), _Socket()
    _install_current(manager, first, first_socket, generation=41)
    _install_current(manager, second, second_socket, generation=42)
    close_callbacks = []
    manager._close_socket_tracked = lambda _socket, **kwargs: close_callbacks.append(kwargs["on_finished"])
    manager._reconcile = lambda: None
    manager.recover_disconnected = lambda **_kwargs: (_ for _ in ()).throw(RuntimeError("recovery failed"))


    manager._schedule_socket_failure_recovery(first, first_socket, 41, "primary-failure")
    deadline = monotonic() + 1.0
    while len(close_callbacks) < 1 and monotonic() < deadline:
        sleep(0.01)
    assert len(close_callbacks) == 1
    manager._schedule_socket_failure_recovery(second, second_socket, 42, "coalesced-failure")
    assert len(close_callbacks) == 2
    assert "1:1" in manager.snapshot()["failure_recovery_pending_groups"]


    close_callbacks[0]()
    state = manager.snapshot()
    assert state["failure_recovery_worker_active"] is False
    assert "1:1" in state["failure_recovery_pending_groups"], (
        "failed primary recovery must not discard the coalesced shard before supervisor recovery"
    )
    close_callbacks[1]()
    state = manager.snapshot()
    assert state["failure_recovery_worker_active"] is False
    assert state["failure_recovery_pending_groups"] == []
    manager.close()


def test_coalesced_callback_reconcile_failure_keeps_pending_group_for_supervisor():
    manager = CommonWebSocketManager(socket_factory=lambda: _Socket())
    first, second = SocketGroup(mode=1, shard=0), SocketGroup(mode=1, shard=1)
    first_socket, second_socket = _Socket(), _Socket()
    _install_current(manager, first, first_socket, generation=51)
    _install_current(manager, second, second_socket, generation=52)
    close_callbacks = []
    reconciles = []
    manager._close_socket_tracked = lambda _socket, **kwargs: close_callbacks.append(kwargs["on_finished"])
    def reconcile():
        reconciles.append(1)
        if len(reconciles) == 2:
            raise RuntimeError("coalesced reconcile failed")
    manager._reconcile = reconcile
    manager.recover_disconnected = lambda **_kwargs: 0


    manager._schedule_socket_failure_recovery(first, first_socket, 51, "primary")
    deadline = monotonic() + 1.0
    while len(close_callbacks) < 1 and monotonic() < deadline:
        sleep(0.01)
    assert len(close_callbacks) == 1
    manager._schedule_socket_failure_recovery(second, second_socket, 52, "coalesced")
    assert len(close_callbacks) == 2
    close_callbacks[0]()
    close_callbacks[1]()
    state = manager.snapshot()
    assert reconciles == [1, 1]
    assert "1:1" in state["failure_recovery_pending_groups"], (
        "coalesced group must remain pending when its reconciliation fails"
    )
    manager.close()


class _StopAfterRecovery:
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
        # The supervisor clears its wakeup signal before each wait.
        pass
    def wait(self, _timeout):
        self.calls += 1
        # First wait permits one complete pass; second wait stops the loop.
        if self.calls > 1:
            self.stop_event.set()
        return False


def _run_one_recovery_supervisor_iteration(manager):
    stop_after_pass = _StopAfterRecovery()
    manager._recovery_stop = stop_after_pass
    manager._recovery_wakeup = _WakeAfterOneSupervisorPass(stop_after_pass)
    manager._recovery_interval_seconds = 0.01
    manager._recovery_backoff_max_seconds = 0.05
    manager.registry.subscriptions = lambda: [object()]
    manager.recover_disconnected = lambda **_kwargs: 0
    manager._broker_cooldown_remaining = lambda: 0.0
    manager._recovery_loop()


def test_supervisor_reconciles_pending_coalesced_failures_before_clearing():
    manager = CommonWebSocketManager()
    group = SocketGroup(mode=1, shard=2)
    manager._failure_recovery_pending_groups.add(group)
    manager._failure_recovery_pending_versions[group] = 1
    reconciles = []
    manager._reconcile = lambda: reconciles.append("full-registry")
    _run_one_recovery_supervisor_iteration(manager)
    assert reconciles == ["full-registry"]
    assert manager.snapshot()["failure_recovery_pending_groups"] == []
    manager.close()


def test_supervisor_keeps_pending_failures_when_reconcile_raises():
    manager = CommonWebSocketManager()
    group = SocketGroup(mode=1, shard=3)
    manager._failure_recovery_pending_groups.add(group)
    manager._failure_recovery_pending_versions[group] = 1
    manager._reconcile = lambda: (_ for _ in ()).throw(RuntimeError("reconcile failed"))
    _run_one_recovery_supervisor_iteration(manager)
    state = manager.snapshot()
    assert state["failure_recovery_pending_groups"] == ["1:3"]
    assert state["recovery_backoff_errors"] == 1
    manager.close()



def test_supervisor_does_not_acknowledge_same_group_failure_arriving_during_reconcile():
    manager = CommonWebSocketManager()
    group = SocketGroup(mode=1, shard=4)
    manager._failure_recovery_pending_groups.add(group)
    manager._failure_recovery_pending_versions[group] = 1
    reconciles = []

    def reconcile_with_new_failure():
        reconciles.append(1)
        if len(reconciles) == 1:
            # A second transport generation fails while this pass is reconciling.
            # The snapshot from the beginning of the pass must not acknowledge it.
            with manager._lock:
                manager._failure_recovery_pending_versions[group] = 2
                manager._failure_recovery_pending_groups.add(group)

    manager._reconcile = reconcile_with_new_failure
    _run_one_recovery_supervisor_iteration(manager)

    state = manager.snapshot()
    assert reconciles == [1]
    assert state["failure_recovery_pending_groups"] == ["1:4"]
    assert manager._failure_recovery_pending_versions[group] == 2
    manager.close()



def test_coalesced_reconcile_does_not_acknowledge_newer_same_group_failure():
    manager = CommonWebSocketManager(socket_factory=lambda: _Socket())
    primary = SocketGroup(mode=1, shard=0)
    failed = SocketGroup(mode=1, shard=1)
    primary_socket, failed_socket = _Socket(), _Socket()
    _install_current(manager, primary, primary_socket, generation=61)
    _install_current(manager, failed, failed_socket, generation=62)

    close_callbacks = []
    manager._close_socket_tracked = lambda _socket, **kwargs: close_callbacks.append(kwargs["on_finished"])
    manager.recover_disconnected = lambda **_kwargs: 0
    reconcile_calls = []

    def reconcile():
        reconcile_calls.append(True)
        if len(reconcile_calls) == 2:
            # A new socket generation fails on the same shard while this
            # coalesced completion is reconciling. Its newer version must live.
            with manager._lock:
                manager._failure_recovery_pending_versions[failed] = 2
                manager._failure_recovery_pending_groups.add(failed)

    manager._reconcile = reconcile
    manager._schedule_socket_failure_recovery(primary, primary_socket, 61, "primary")
    deadline = monotonic() + 1.0
    while len(close_callbacks) < 1 and monotonic() < deadline:
        sleep(0.005)
    assert len(close_callbacks) == 1

    manager._schedule_socket_failure_recovery(failed, failed_socket, 62, "coalesced")
    assert len(close_callbacks) == 2
    assert manager._failure_recovery_pending_versions[failed] == 1

    close_callbacks[0]()
    close_callbacks[1]()

    state = manager.snapshot()
    assert reconcile_calls == [True, True]
    assert state["failure_recovery_pending_groups"] == ["1:1"]
    assert manager._failure_recovery_pending_versions[failed] == 2
    manager.close()


def test_async_sdk_arrival_is_visible_while_callback_is_blocked():
    manager = CommonWebSocketManager(async_callback_dispatch=True, callback_dispatch_capacity=8)
    group = SocketGroup(mode=3, shard=0)
    peer = SocketGroup(mode=3, shard=1)
    socket, peer_socket = _Socket(), _Socket()
    _install_current(manager, group, socket, generation=7)
    _install_current(manager, peer, peer_socket, generation=9)
    manager._socket_tokens[group] = {(1, "123"), (2, "456")}
    manager._socket_tokens[peer] = {(1, "789")}
    entered, release, peer_delivered = Event(), Event(), Event()

    def blocked_delivery(got_group, _payload, _generation, _ingress):
        if got_group == group:
            entered.set()
            release.wait(5.0)
        else:
            peer_delivered.set()

    manager._on_data = blocked_delivery
    manager._install_callback_adapter(group, 7)
    manager._install_callback_adapter(peer, 9)
    try:
        before = monotonic()
        manager._dispatch_transport_data(group, socket, {"token": "123", "exchange_type": 1}, 7)
        assert entered.wait(1.0)
        # Second exchange arrives while the callback worker is still occupied.
        manager._dispatch_transport_data(group, socket, {"token": "456", "exchangeType": 2}, 7)
        manager._dispatch_transport_data(peer, peer_socket, {"token": "789", "exchange_type": 1}, 9)
        assert peer_delivered.wait(1.0)
        with manager._lock:
            assert manager._transport_activity_locked(group, 1, 0.0) >= before
            assert manager._transport_activity_locked(group, 2, 0.0) >= before
            assert manager._transport_activity_locked(peer, 1, 0.0) >= before
            assert group not in manager._last_raw_frame_at_by_group
            previous = manager._transport_activity_locked(group, 1, 0.0)
        # Invalid and foreign tokens cannot refresh a required exchange.
        manager._dispatch_transport_data(group, socket, {"token": "unknown", "exchange_type": 1}, 7)
        manager._dispatch_transport_data(group, socket, {"token": "123", "exchange_type": True}, 7)
        manager._dispatch_transport_data(group, _Socket(), {"token": "123", "exchange_type": 1}, 7)
        with manager._lock:
            assert manager._transport_activity_locked(group, 1, 0.0) == previous
            # Generation rollover cannot inherit ingress from the old socket.
            manager._socket_generation[group] = 8
            assert manager._transport_activity_locked(group, 1, 123.0) == 123.0
            assert manager._transport_activity_locked(group, None, 123.0) == 123.0
            assert manager._transport_activity_locked(peer, 1, 0.0) >= before
    finally:
        release.set()
        manager.close()


def test_coalesced_close_scheduling_failure_retains_owned_transport_for_retry():
    manager = CommonWebSocketManager(socket_factory=lambda: _Socket())
    first, second = SocketGroup(mode=1, shard=0), SocketGroup(mode=1, shard=1)
    first_socket, second_socket = _Socket(), _Socket()
    _install_current(manager, first, first_socket, generation=91)
    _install_current(manager, second, second_socket, generation=92)
    callbacks = {}
    manager._reconcile = lambda: None
    manager.recover_disconnected = lambda **_kwargs: 0

    def schedule_close(_socket, **kwargs):
        if kwargs["group"] == second and kwargs["reason"] == "coalesced_failure_callback":
            raise RuntimeError("injected close scheduler failure")
        callbacks[kwargs["group"]] = kwargs["on_finished"]

    manager._close_socket_tracked = schedule_close
    try:
        manager._schedule_socket_failure_recovery(first, first_socket, 91, "primary")
        deadline = monotonic() + 1.0
        while first not in callbacks and monotonic() < deadline:
            sleep(.01)
        assert first in callbacks
        manager._schedule_socket_failure_recovery(second, second_socket, 92, "coalesced")
        with manager._lock:
            pending = manager._failure_recovery_pending_transports[second]
            assert pending["socket"] is second_socket
            assert pending["close_scheduled"] is False
            assert manager._broker_session_occupancy_locked() == 2
        manager._retry_pending_failure_transport_closes()
        assert second in callbacks
        callbacks[first]()
        assert second in manager._failure_recovery_pending_groups
        callbacks[second]()
        assert not manager._failure_recovery_pending_transports
        assert not manager._failure_recovery_pending_groups
    finally:
        manager.close()



def test_health_probe_cannot_hold_sdk_ingress_lock():
    from threading import Thread

    manager = CommonWebSocketManager(async_callback_dispatch=True, callback_dispatch_capacity=8)
    group = SocketGroup(mode=3, shard=0)
    entered, release, delivered = Event(), Event(), Event()

    class SlowHealthSocket(_Socket):
        @property
        def health(self):
            entered.set()
            release.wait(5)
            return {"connected": self.connected}

    socket = SlowHealthSocket()
    _install_current(manager, group, socket)
    manager._socket_tokens[group] = {(1, "123")}
    manager._install_callback_adapter(group, 1)
    manager._on_data = lambda *_: delivered.set()
    result = []
    probe = Thread(target=lambda: result.append(manager.health_snapshot()))
    ingress = Thread(target=lambda: manager._dispatch_transport_data(
        group, socket, {"token": "123", "exchange_type": 1}, 1))
    try:
        probe.start()
        assert entered.wait(1)
        ingress.start()
        assert delivered.wait(1), "diagnostic SDK health blocked ingress"
        _install_current(manager, group, _Socket(), generation=2)
    finally:
        release.set()
        probe.join(5)
        if ingress.ident is not None:
            ingress.join(5)
        manager.close()
    assert result
    assert "3:0" not in result[0]["connected_groups"]
    assert result[0]["socket_health_by_group"]["3:0"]["health_read_error"] == "SOCKET_GENERATION_CHANGED_DURING_SAMPLE"
