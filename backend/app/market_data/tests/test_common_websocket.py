import pytest
import app.market_data.common_websocket as common_websocket_module
from datetime import datetime
from zoneinfo import ZoneInfo
from app.market_data.common_websocket import (
    CommonWebSocketManager, SocketGroup, SubscriptionPlanRejected,
)
from app.market_data.websocket import MarketDataWebSocket
from app.market_data.contracts import InstrumentKey, NormalizedCallbackDisposition
from app.market_data.registry import InstrumentDescriptor, InstrumentRegistry
from threading import Event, Thread, local
import time


class FakeSocket:
    instances = []

    def __init__(self):
        self.connect_calls = []
        self.subscribe_calls = []
        self.unsubscribe_calls = []
        self.closed = False
        self.connected = False
        self.connecting = False
        type(self).instances.append(self)

    def connect(self, **kwargs):
        self.connect_calls.append(kwargs)
        self.connecting = False
        self.connected = True

    def subscribe(self, tokens, mode=None):
        self.subscribe_calls.append((list(tokens), mode))

    def subscribe_groups(self, groups, mode=None):
        self.subscribe_calls.append((dict(groups), mode))

    def unsubscribe_groups(self, groups):
        self.unsubscribe_calls.append(dict(groups))

    def close(self):
        self.closed = True
        self.connected = False


def descriptor(token, exchange="NSE", segment="EQ"):
    key = InstrumentKey(exchange, segment, token)
    return InstrumentDescriptor(
        key=key,
        symbol=f"S{token}",
        instrument_type="equity",
        exchange=exchange,
        segment=segment,
    )


def setup_function():
    FakeSocket.instances.clear()
    # These tests assert manager behavior, not production pacing duration.
    with common_websocket_module._SHARED_BROKER_COOLDOWN_STATE_LOCK:
        common_websocket_module._SHARED_BROKER_COOLDOWN_UNTIL = 0.0
        common_websocket_module._SHARED_BROKER_LAST_CONNECT_STARTED_AT = 0.0
    common_websocket_module._SHARED_BROKER_MIN_CONNECT_INTERVAL_SECONDS = 0.0


def test_common_manager_deduplicates_shared_instrument_and_fans_out():
    registry = InstrumentRegistry()
    d = descriptor("101")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    seen = []
    manager.register_callback("cash", lambda m: seen.append(("cash", m["token"])))
    manager.register_callback("box", lambda m: seen.append(("box", m["token"])))

    manager.subscribe("cash", [d.key])
    manager.subscribe("box", [d.key])

    assert len(FakeSocket.instances) == 1
    socket = FakeSocket.instances[0]
    assert len(socket.connect_calls) == 1
    assert socket.connect_calls[0]["subscriptions"] == {1: ["101"]}
    assert registry.subscriptions()[0].ref_count == 2
    snapshot = manager.snapshot()
    assert snapshot["socket_groups"] == 1
    assert snapshot["disconnected_groups"] == []
    assert snapshot["connected_groups"] == ["1:0"]

    manager._on_data(SocketGroup(1, 0), {"token": "101", "ltp": 100})
    assert set(seen) == {("box", "101"), ("cash", "101")}


def test_normalized_common_feed_publishes_shared_snapshot():
    from app.market_data.shared_cache import get_shared_market_data_cache

    registry = InstrumentRegistry()
    item = descriptor("cachecentral991827", "NSE", "EQ")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    cache = get_shared_market_data_cache()
    cache.delete(item.key.value)
    received = []
    manager.register_normalized_callback("scanner", received.append)
    try:
        manager.subscribe("scanner", [item.key])
        manager._on_data(SocketGroup(1, 0), {
            "token": item.key.token,
            "exchange_type": 1,
            # Angel One wire prices are paise; the normalizer publishes rupees.
            "ltp": 12345,
            "timestamp_ns": "1792386000000000000",
        })
        snapshot = cache.get(item.key.value)
        assert len(received) == 1
        assert snapshot is not None
        assert snapshot["ltp"] == 123.45
        assert snapshot["timestamp_ns"] == 1792386000000000000
    finally:
        cache.delete(item.key.value)
        manager.close()


def test_targeted_resubscribe_reuses_existing_socket_and_preserves_single_owner():
    registry = InstrumentRegistry()
    item = descriptor("recover-101", "NFO", "NFO")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager.register_normalized_callback("shared-runner-options", lambda _record: None)
    manager.subscribe("shared-runner-options", [item.key], mode=3)
    socket = FakeSocket.instances[0]
    original_connects = len(socket.connect_calls)

    result = manager.resubscribe("shared-runner-options", [item.key], mode=3)

    assert len(FakeSocket.instances) == 1
    assert len(socket.connect_calls) == original_connects
    assert len(socket.unsubscribe_calls) == 1
    assert len(socket.subscribe_calls) == 1
    assert registry.subscriptions()[0].consumers == frozenset({"shared-runner-options"})
    assert result[0]["instrument_key"] == item.key.value
    manager.close()


def test_targeted_resubscribe_attempts_restore_if_subscribe_send_fails():
    registry = InstrumentRegistry()
    item = descriptor("recover-102", "NFO", "NFO")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager.register_normalized_callback("shared-runner-options", lambda _record: None)
    manager.subscribe("shared-runner-options", [item.key], mode=3)
    socket = FakeSocket.instances[0]
    original_subscribe = socket.subscribe_groups
    attempts = {"count": 0}

    def fail_once(groups, mode=None):
        attempts["count"] += 1
        if attempts["count"] == 1:
            raise OSError("injected subscribe send failure")
        original_subscribe(groups, mode=mode)

    socket.subscribe_groups = fail_once
    with pytest.raises(OSError, match="injected subscribe send failure"):
        manager.resubscribe("shared-runner-options", [item.key], mode=3)

    assert attempts["count"] == 2
    assert len(FakeSocket.instances) == 1
    assert registry.subscriptions()[0].consumers == frozenset({"shared-runner-options"})
    manager.close()


def test_mode_upgrade_rehomes_socket_group_without_duplicate_sockets():
    registry = InstrumentRegistry()
    d = descriptor("101")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)

    manager.subscribe("a", [d.key], mode=1)
    first = FakeSocket.instances[0]
    manager.subscribe("b", [d.key], mode=3)

    assert len(FakeSocket.instances) == 2
    assert first.closed is True
    assert FakeSocket.instances[1].connect_calls[0]["mode"] == 3
    assert registry.subscriptions()[0].mode == 3


def test_clear_consumer_closes_unused_socket_and_preserves_other_consumer():
    registry = InstrumentRegistry()
    d = descriptor("101")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager.register_callback("a", lambda m: None)
    manager.register_callback("b", lambda m: None)
    manager.subscribe("a", [d.key])
    manager.subscribe("b", [d.key])

    manager.clear_consumer("a")
    assert registry.subscriptions()[0].consumers == frozenset({"b"})
    assert FakeSocket.instances[0].closed is False

    manager.clear_consumer("b")
    assert manager.snapshot()["active_instruments"] == 0
    assert FakeSocket.instances[0].closed is True


def test_same_token_on_different_exchange_group_does_not_cross_fan_out():
    registry = InstrumentRegistry()
    nse = descriptor("101", "NSE", "EQ")
    nfo = descriptor("101", "NFO", "DERIVATIVES")
    registry.register_many([nse, nfo])
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    seen = []
    manager.register_callback("nse", lambda m: seen.append("nse"))
    manager.register_callback("nfo", lambda m: seen.append("nfo"))
    manager.subscribe("nse", [nse.key])
    manager.subscribe("nfo", [nfo.key])

    manager._on_data(SocketGroup(1, 0), {"token": "101", "exchange_type": 1})
    assert seen == ["nse"]


def test_recovery_rebuilds_missing_socket_shard():
    registry = InstrumentRegistry()
    descriptors = [descriptor(str(i)) for i in range(1001)]
    registry.register_many(descriptors)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager.subscribe("cash", [d.key for d in descriptors])

    assert len(FakeSocket.instances) == 2
    missing = SocketGroup(1, 1)
    with manager._lock:
        manager._sockets.pop(missing)
        manager._socket_tokens.pop(missing, None)
        manager._socket_created_at.pop(missing, None)

    # Required groups come from desired subscriptions, not only live socket objects.
    partial = manager.snapshot()
    assert partial["socket_groups"] == 1
    assert partial["required_socket_group_count"] == 2
    assert partial["required_socket_groups"] == ["1:0", "1:1"]
    assert partial["missing_socket_groups"] == ["1:1"]

    recovered = manager.recover_disconnected(min_age_seconds=10.0)

    assert recovered == 0
    assert len(FakeSocket.instances) == 3
    assert manager.snapshot()["socket_groups"] == 2
    assert manager.snapshot()["connected_groups"] == ["1:0", "1:1"]


class PartialFailureSocket(FakeSocket):
    created = 0

    def __init__(self):
        super().__init__()
        type(self).created += 1

    def connect(self, **kwargs):
        if type(self).created == 2:
            raise RuntimeError("simulated second-shard connect failure")
        return super().connect(**kwargs)


def test_partial_reconcile_failure_is_recovered_on_next_cycle():
    registry = InstrumentRegistry()
    descriptors = [descriptor(str(i)) for i in range(1001)]
    registry.register_many(descriptors)
    manager = CommonWebSocketManager(registry, socket_factory=PartialFailureSocket)
    manager._recovery_interval_seconds = 60.0
    try:
        try:
            manager.subscribe("cash", [d.key for d in descriptors])
        except RuntimeError as exc:
            assert "second-shard" in str(exc)
        else:
            raise AssertionError("expected partial shard connection failure")

        assert manager.snapshot()["socket_groups"] == 1
        assert len(registry.subscriptions()) == 1001

        PartialFailureSocket.created = 2
        recovered = manager.recover_disconnected(min_age_seconds=0.0)

        assert recovered == 0
        snapshot = manager.snapshot()
        assert snapshot["socket_groups"] == 2
        assert snapshot["connected_groups"] == ["1:0", "1:1"]
    finally:
        manager.close()
        PartialFailureSocket.created = 0


def test_partial_connect_failure_does_not_prevent_later_required_shard_attempts():
    registry = InstrumentRegistry()
    descriptors = [descriptor(str(i)) for i in range(2001)]
    registry.register_many(descriptors)
    manager = CommonWebSocketManager(registry, socket_factory=PartialFailureSocket)
    manager._recovery_interval_seconds = 60.0
    try:
        try:
            manager.subscribe("cash", [d.key for d in descriptors])
        except RuntimeError as exc:
            assert "second-shard" in str(exc)
        else:
            raise AssertionError("expected the failed middle shard to remain visible")

        snapshot = manager.snapshot()
        # Shard 1 fails, but shard 2 must still be attempted and connected.
        assert snapshot["required_socket_groups"] == ["1:0", "1:1", "1:2"]
        assert snapshot["connected_groups"] == ["1:0", "1:2"]
        assert snapshot["missing_socket_groups"] == ["1:1"]
        assert len(PartialFailureSocket.instances) >= 3
    finally:
        manager.close()
        PartialFailureSocket.created = 0


def test_recovery_supervisor_rebuilds_missing_socket_without_strategy_runner():
    registry = InstrumentRegistry()
    descriptors = [descriptor(str(i)) for i in range(1001)]
    registry.register_many(descriptors)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 0.01
    try:
        manager.subscribe("cash", [d.key for d in descriptors])
        assert manager.snapshot()["socket_groups"] == 2
        missing = SocketGroup(1, 1)
        with manager._lock:
            manager._sockets.pop(missing)
            manager._socket_tokens.pop(missing, None)
            manager._socket_created_at.pop(missing, None)
        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline and manager.snapshot()["socket_groups"] < 2:
            time.sleep(0.02)
        assert manager.snapshot()["socket_groups"] == 2
    finally:
        manager.close()


class AlwaysFailThenRecoverSocket(FakeSocket):
    attempts = 0

    def connect(self, **kwargs):
        type(self).attempts += 1
        if type(self).attempts == 1:
            raise ConnectionError("simulated broker connect failure")
        return super().connect(**kwargs)


def test_connect_failure_telemetry_and_recovery_restores_socket():
    registry = InstrumentRegistry()
    d = descriptor("101")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=AlwaysFailThenRecoverSocket)
    manager._recovery_interval_seconds = 60.0
    try:
        try:
            manager.subscribe("cash", [d.key])
        except ConnectionError:
            pass
        else:
            raise AssertionError("expected simulated broker connect failure")

        failed = manager.snapshot()
        assert failed["socket_groups"] == 0
        assert failed["connect_failures"] == 1
        assert failed["last_connect_failure"]["group"] == "1:0"
        assert failed["last_connect_failure"]["error_type"] == "ConnectionError"
        assert "simulated broker connect failure" in failed["last_connect_failure"]["error"]

        manager.recover_disconnected(min_age_seconds=0.0)

        recovered = manager.snapshot()
        assert recovered["socket_groups"] == 1
        assert recovered["connected_groups"] == ["1:0"]
        assert recovered["recovery_attempts"] == 1
        assert recovered["last_recovery_at"] is not None
    finally:
        manager.close()
        AlwaysFailThenRecoverSocket.attempts = 0



def test_recovery_replaces_connected_silent_socket():
    registry = InstrumentRegistry()
    d = descriptor("101")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._silent_feed_timeout_seconds = 0.0
    try:
        manager.subscribe("cash", [d.key])
        original = FakeSocket.instances[0]
        # Recovery keeps a one-second minimum socket age even when callers pass
        # min_age_seconds=0.0; age the fake socket so the test targets silence.
        with manager._lock:
            manager._socket_created_at[SocketGroup(1, 0)] -= 2.0

        recovered = manager.recover_disconnected(
            min_age_seconds=0.0,
            silent_age_seconds=0.0,
        )

        assert recovered == 1
        assert original.closed is True
        assert len(FakeSocket.instances) == 2
        assert manager.snapshot()["socket_groups"] == 1
        assert manager.snapshot()["connected_groups"] == ["1:0"]
    finally:
        manager.close()

class ConnectingSocket(FakeSocket):
    def connect(self, **kwargs):
        self.connect_calls.append(kwargs)
        self.connecting = True
        self.connected = False


def test_recovery_does_not_reap_async_connecting_socket():
    registry = InstrumentRegistry()
    d = descriptor("101")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=ConnectingSocket)
    manager.subscribe("cash", [d.key])

    recovered = manager.recover_disconnected(min_age_seconds=0.0)

    assert recovered == 0
    assert len(ConnectingSocket.instances) == 1
    assert manager.snapshot()["socket_groups"] == 1
    manager.close()


def test_stale_socket_callback_is_ignored_after_recovery_replaces_socket():
    registry = InstrumentRegistry()
    d = descriptor("101")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    seen = []
    manager.register_callback("cash", lambda m: seen.append(m["token"]))
    manager._silent_feed_timeout_seconds = 0.0
    try:
        manager.subscribe("cash", [d.key])
        original = FakeSocket.instances[0]
        old_callback = original.connect_calls[0]["on_data"]
        with manager._lock:
            manager._socket_created_at[SocketGroup(1, 0)] -= 2.0

        manager.recover_disconnected(min_age_seconds=0.0, silent_age_seconds=0.0)
        replacement = FakeSocket.instances[1]
        new_callback = replacement.connect_calls[0]["on_data"]

        old_callback({"token": "101"})
        assert seen == []
        assert manager.snapshot()["ticks_received"] == 0

        new_callback({"token": "101"})
        assert seen == ["101"]
        assert manager.snapshot()["ticks_received"] == 1
    finally:
        manager.close()


def test_late_old_generation_connect_failure_cannot_invalidate_replacement():
    class LateFailFirstConnectSocket(FakeSocket):
        attempts = 0
        release_first_connect = Event()

        def connect(self, **kwargs):
            type(self).attempts += 1
            if type(self).attempts == 1:
                self.connect_calls.append(kwargs)
                self.connecting = True
                type(self).release_first_connect.wait(timeout=3.0)
                raise RuntimeError("late old generation handshake failure")
            super().connect(**kwargs)

    registry = InstrumentRegistry()
    item = descriptor("late-connect-failure-777")
    registry.register(item)
    LateFailFirstConnectSocket.instances.clear()
    LateFailFirstConnectSocket.attempts = 0
    LateFailFirstConnectSocket.release_first_connect.clear()
    manager = CommonWebSocketManager(registry, socket_factory=LateFailFirstConnectSocket)
    manager._connect_call_wait_seconds = 0.05
    manager._connect_timeout_seconds = 1.0
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("late-connect-failure", [item.key])
        old_socket = LateFailFirstConnectSocket.instances[0]
        group = SocketGroup(1, 0)
        with manager._lock:
            manager._socket_created_at[group] -= 2.0

        assert manager.recover_disconnected(min_age_seconds=0.0) == 1
        replacement = LateFailFirstConnectSocket.instances[1]
        assert replacement.connect_calls == []

        LateFailFirstConnectSocket.release_first_connect.set()
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            with manager._lock:
                if manager._sockets.get(group) is replacement and replacement.connected:
                    break
            time.sleep(0.01)

        with manager._lock:
            assert manager._sockets.get(group) is replacement
            assert manager._socket_generation.get(group) != 1
        assert old_socket.closed is True
        assert replacement.connected is True
        assert manager.snapshot()["socket_groups"] == 1
    finally:
        LateFailFirstConnectSocket.release_first_connect.set()
        manager.close()


def test_recovery_replaces_socket_stuck_in_connecting_state_after_timeout():
    registry = InstrumentRegistry()
    d = descriptor("101")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=ConnectingSocket)
    manager._connect_timeout_seconds = 1.0
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [d.key])
        original = ConnectingSocket.instances[0]
        with manager._lock:
            manager._socket_created_at[SocketGroup(1, 0)] -= 2.0

        recovered = manager.recover_disconnected(min_age_seconds=0.0)

        assert recovered == 1
        assert original.closed is True
        assert len(ConnectingSocket.instances) == 2
        assert manager.snapshot()["socket_groups"] == 1
        assert manager.snapshot()["disconnected_groups"] == ["1:0"]
    finally:
        manager.close()


class BlockingFirstSocket(FakeSocket):
    attempts = 0
    release_first_connect = Event()

    def connect(self, **kwargs):
        type(self).attempts += 1
        if type(self).attempts == 1:
            self.connect_calls.append(kwargs)
            self.connecting = True
            type(self).release_first_connect.wait(timeout=5.0)
            return
        super().connect(**kwargs)


def test_blocking_connect_does_not_hold_recovery_reconcile_lock():
    registry = InstrumentRegistry()
    d = descriptor("101")
    registry.register(d)
    BlockingFirstSocket.attempts = 0
    BlockingFirstSocket.release_first_connect.clear()
    manager = CommonWebSocketManager(registry, socket_factory=BlockingFirstSocket)
    manager._connect_call_wait_seconds = 0.05
    manager._connect_timeout_seconds = 1.0
    manager._recovery_interval_seconds = 60.0
    try:
        started = time.monotonic()
        manager.subscribe("cash", [d.key])
        assert time.monotonic() - started < 1.0

        original = BlockingFirstSocket.instances[0]
        with manager._lock:
            manager._socket_created_at[SocketGroup(1, 0)] -= 2.0

        recovered = manager.recover_disconnected(min_age_seconds=0.0)

        assert recovered == 1
        assert original.closed is True
        assert len(BlockingFirstSocket.instances) == 2
        assert manager.snapshot()["socket_groups"] == 1
        # Recovery/reconciliation must complete even though the stale SDK call
        # is blocked, but the replacement must not overlap that broker handshake.
        replacement = BlockingFirstSocket.instances[1]
        assert replacement.connect_calls == []
        BlockingFirstSocket.release_first_connect.set()
        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline:
            if manager.snapshot()["connected_groups"] == ["1:0"]:
                break
            time.sleep(0.01)
        assert manager.snapshot()["connected_groups"] == ["1:0"]
        assert len(replacement.connect_calls) == 1
    finally:
        BlockingFirstSocket.release_first_connect.set()
        manager.close()


class BlockingSubscribeSocket(FakeSocket):
    subscribe_attempts = 0
    release_first_subscribe = Event()

    def subscribe_groups(self, groups, mode=None):
        self.subscribe_calls.append((dict(groups), mode))
        type(self).subscribe_attempts += 1
        if type(self).subscribe_attempts == 1:
            type(self).release_first_subscribe.wait(timeout=5.0)


def test_blocking_subscription_call_is_bounded_and_socket_is_recovered():
    registry = InstrumentRegistry()
    first = descriptor("101")
    second = descriptor("102")
    registry.register_many([first, second])
    BlockingSubscribeSocket.subscribe_attempts = 0
    BlockingSubscribeSocket.release_first_subscribe.clear()
    manager = CommonWebSocketManager(registry, socket_factory=BlockingSubscribeSocket)
    manager._socket_call_wait_seconds = 0.05
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [first.key])
        original = BlockingSubscribeSocket.instances[0]

        started = time.monotonic()
        try:
            manager.subscribe("cash", [second.key])
        except TimeoutError as exc:
            assert "subscribe call exceeded" in str(exc)
        else:
            raise AssertionError("expected blocked subscription call to time out")
        assert time.monotonic() - started < 1.0
        assert original.closed is True
        assert manager.snapshot()["socket_groups"] == 0

        # A timed-out SDK worker must finish before recovery admission. Release
        # the blocked broker call and let its late-completion reconciliation
        # rebuild the authoritative subscription set.
        BlockingSubscribeSocket.release_first_subscribe.set()
        deadline = time.monotonic() + 2.0
        snapshot = manager.snapshot()
        while time.monotonic() < deadline:
            snapshot = manager.snapshot()
            if snapshot["connected_groups"] == ["1:0"]:
                break
            time.sleep(0.01)
        assert snapshot["socket_groups"] == 1
        assert snapshot["connected_groups"] == ["1:0"]
        assert len(BlockingSubscribeSocket.instances) == 2
    finally:
        BlockingSubscribeSocket.release_first_subscribe.set()
        manager.close()
        BlockingSubscribeSocket.subscribe_attempts = 0


def test_stale_failure_callback_cannot_trigger_broker_cooldown():
    registry = InstrumentRegistry()
    d = descriptor("101")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager.subscribe("cash", [d.key])

    group = SocketGroup(1, 0)
    socket = FakeSocket.instances[0]
    generation = manager._socket_generation[group]
    # Simulate the callback arriving after a newer generation has been recorded.
    with manager._lock:
        manager._socket_generation[group] = generation + 1

    manager._handle_socket_failure(
        group, socket, generation, "429 Connection Limit Exceeded"
    )

    with common_websocket_module._SHARED_BROKER_COOLDOWN_STATE_LOCK:
        assert common_websocket_module._SHARED_BROKER_COOLDOWN_UNTIL == 0.0
    assert manager._sockets[group] is socket
    assert manager.snapshot()["socket_groups"] == 1


def test_angel_failure_callback_triggers_immediate_recovery_and_rejects_old_generation_ticks():
    registry = InstrumentRegistry()
    d = descriptor("101")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    seen = []
    manager.register_callback("cash", lambda message: seen.append(message["token"]))
    try:
        manager.subscribe("cash", [d.key])
        original = FakeSocket.instances[0]
        old_connect = original.connect_calls[0]
        old_data = old_connect["on_data"]
        old_generation = manager._socket_generation[SocketGroup(1, 0)]

        old_connect["on_failure"]("simulated Angel disconnect")

        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline and len(FakeSocket.instances) < 2:
            time.sleep(0.01)
        assert len(FakeSocket.instances) == 2
        replacement = FakeSocket.instances[1]
        new_connect = replacement.connect_calls[0]
        new_generation = manager._socket_generation[SocketGroup(1, 0)]
        assert new_generation > old_generation
        assert original.closed is True

        old_data({"token": "101", "exchange_type": 1})
        assert seen == []
        new_connect["on_data"]({"token": "101", "exchange_type": 1})
        assert seen == ["101"]
        snapshot = manager.snapshot()
        assert snapshot["socket_failure_events"] == 1
        assert snapshot["last_socket_failure"]["reason"] == "simulated Angel disconnect"
    finally:
        manager.close()


def test_recovery_rebuilds_missing_expected_group_when_socket_count_looks_complete():
    registry = InstrumentRegistry()
    first = descriptor("101")
    second = descriptor("102")
    registry.register_many([first, second])
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._max_tokens_per_socket = 1
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [first.key, second.key])
        expected = {SocketGroup(1, 0), SocketGroup(1, 1)}
        assert set(manager._sockets) == expected

        # Simulate an unexpected stale group masking the missing shard while
        # leaving the total socket count equal to the expected count.
        with manager._lock:
            socket = manager._sockets.pop(SocketGroup(1, 1))
            manager._sockets[SocketGroup(1, 9)] = socket
            manager._socket_tokens[SocketGroup(1, 9)] = manager._socket_tokens.pop(SocketGroup(1, 1))
            manager._socket_created_at[SocketGroup(1, 9)] = manager._socket_created_at.pop(SocketGroup(1, 1))
            manager._last_data_at[SocketGroup(1, 9)] = manager._last_data_at.pop(SocketGroup(1, 1))
            manager._socket_generation[SocketGroup(1, 9)] = manager._socket_generation.pop(SocketGroup(1, 1))

        assert len(manager._sockets) == len(expected)
        manager.recover_disconnected(min_age_seconds=0.0)

        assert set(manager._sockets) == expected
        assert SocketGroup(1, 9) not in manager._sockets
        assert manager.snapshot()["socket_groups"] == 2
    finally:
        manager.close()


def test_common_manager_disables_nested_socket_reconnect_supervisor():
    manager = CommonWebSocketManager()
    socket = manager._create_socket()
    captured = {}
    group = SocketGroup(1, 0)
    socket.connect = lambda **kwargs: captured.update(kwargs)
    with manager._lock:
        manager._sockets[group] = socket
        manager._socket_tokens[group] = {(1, "101")}
        manager._socket_created_at[group] = time.monotonic()
        manager._last_data_at[group] = time.monotonic()
        manager._socket_generation[group] = 1
    try:
        assert isinstance(socket, MarketDataWebSocket)
        assert socket._auto_reconnect is False
        manager._start_socket_connect(
            socket=socket,
            group=group,
            pairs={(1, "101")},
            subscriptions={1: ["101"]},
            generation=1,
        )
        assert captured["reconnect_attempts"] == 0
        assert captured["reconnect_delay_seconds"] == 0.0
    finally:
        manager.close()


class LateSuccessfulConnectSocket(FakeSocket):
    attempts = 0
    release_first_connect = Event()
    late_connect_finished = Event()
    late_close_finished = Event()

    def close(self):
        super().close()
        if self is type(self).instances[0] and type(self).late_connect_finished.is_set():
            type(self).late_close_finished.set()

    def connect(self, **kwargs):
        self.connect_calls.append(kwargs)
        type(self).attempts += 1
        if type(self).attempts == 1:
            self.connecting = True
            type(self).release_first_connect.wait(timeout=5.0)
            super().connect(**kwargs)
            type(self).late_connect_finished.set()
            return
        super().connect(**kwargs)


def test_late_successful_connect_is_closed_after_recovery_replaces_socket():
    registry = InstrumentRegistry()
    d = descriptor("101")
    registry.register(d)
    LateSuccessfulConnectSocket.attempts = 0
    LateSuccessfulConnectSocket.release_first_connect.clear()
    LateSuccessfulConnectSocket.late_connect_finished.clear()
    LateSuccessfulConnectSocket.late_close_finished.clear()
    manager = CommonWebSocketManager(registry, socket_factory=LateSuccessfulConnectSocket)
    manager._connect_call_wait_seconds = 0.05
    manager._connect_timeout_seconds = 1.0
    manager._recovery_interval_seconds = 60.0
    # A stale-close watcher and a late-handshake-close watcher can each
    # request reconciliation. Measure effective reconciliation inside the
    # production generation deduplication, not wrapper invocation attempts.
    effective_reconciles = []
    handoffs = {"stale_recovery": Event(), "late_connect_success": Event()}
    context = local()
    original_reconcile_after_retirement = manager._reconcile_after_retirement
    original_reconcile = manager._reconcile
    original_close_tracked = manager._close_socket_tracked

    def track_close(socket, **kwargs):
        event = handoffs.get(kwargs.get("reason"))
        callback = kwargs.get("on_finished")
        if event is not None and callback is not None:
            def finish():
                try:
                    callback()
                finally:
                    event.set()
            kwargs["on_finished"] = finish
        return original_close_tracked(socket, **kwargs)

    def track_reconcile(group, generation=None):
        context.retirement = (group, generation)
        try:
            original_reconcile_after_retirement(group, generation)
        finally:
            context.retirement = None

    def track_effective_reconcile(*args, **kwargs):
        retirement = getattr(context, "retirement", None)
        if retirement is not None:
            effective_reconciles.append(retirement)
        return original_reconcile(*args, **kwargs)

    manager._reconcile_after_retirement = track_reconcile
    manager._reconcile = track_effective_reconcile
    manager._close_socket_tracked = track_close
    try:
        manager.subscribe("cash", [d.key])
        original = LateSuccessfulConnectSocket.instances[0]
        with manager._lock:
            generation = manager._socket_generation[SocketGroup(1, 0)]
            manager._socket_created_at[SocketGroup(1, 0)] -= 2.0
        assert manager.recover_disconnected(min_age_seconds=0.0) == 1
        replacement = manager._sockets[SocketGroup(1, 0)]
        assert replacement is not original

        LateSuccessfulConnectSocket.release_first_connect.set()
        assert LateSuccessfulConnectSocket.late_connect_finished.wait(timeout=1.0)
        assert LateSuccessfulConnectSocket.late_close_finished.wait(timeout=1.0), (
            "a late successful handshake must be physically closed again"
        )
        assert handoffs["late_connect_success"].wait(timeout=1.0), (
            "late retirement must complete its reconciliation handoff without "
            "waiting for the periodic recovery supervisor"
        )
        assert handoffs["stale_recovery"].wait(timeout=1.0), (
            "initial stale retirement must also finish"
        )
        assert effective_reconciles == [(SocketGroup(1, 0), generation)], (
            "retirement reconciliation must execute exactly once per generation"
        )
        assert original.closed is True
        assert original.connected is False
        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline and not replacement.connected:
            time.sleep(0.01)
        assert replacement.connected is True
        assert len([item for item in LateSuccessfulConnectSocket.instances if not item.closed]) == 1
    finally:
        LateSuccessfulConnectSocket.release_first_connect.set()
        manager.close()
        LateSuccessfulConnectSocket.attempts = 0


def test_failure_callback_handoff_returns_while_reconcile_lock_is_held():
    registry = InstrumentRegistry()
    d = descriptor("101")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [d.key])
        original = FakeSocket.instances[0]
        callback = original.connect_calls[0]["on_failure"]
        callback_finished = Event()
        with manager._reconcile_lock:
            worker = Thread(
                target=lambda: (callback("concurrent failure"), callback_finished.set()),
                daemon=True,
            )
            worker.start()
            assert callback_finished.wait(timeout=0.5), "transport callback must not wait for reconcile"
            assert manager._sockets[SocketGroup(1, 0)] is original
            with manager._lock:
                assert manager._socket_failure_callback_pending[SocketGroup(1, 0)][0:2] == (
                    original, manager._socket_generation[SocketGroup(1, 0)]
                )

        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and len(FakeSocket.instances) < 2:
            time.sleep(0.01)
        assert len(FakeSocket.instances) == 2
        assert manager._sockets[SocketGroup(1, 0)] is FakeSocket.instances[1]
        assert original.closed is True
    finally:
        manager.close()



class GuardedSocket(FakeSocket):
    forbidden_socket = None
    created_while_forbidden_open = False

    def __init__(self):
        if self.forbidden_socket is not None and not self.forbidden_socket.closed:
            type(self).created_while_forbidden_open = True
        super().__init__()


def test_recovery_closes_unexpected_group_before_opening_missing_shard():
    registry = InstrumentRegistry()
    descriptors = [descriptor(str(i)) for i in range(3)]
    registry.register_many(descriptors)
    GuardedSocket.forbidden_socket = None
    GuardedSocket.created_while_forbidden_open = False
    manager = CommonWebSocketManager(registry, socket_factory=GuardedSocket)
    manager._max_tokens_per_socket = 1
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [item.key for item in descriptors])
        expected = {SocketGroup(1, 0), SocketGroup(1, 1), SocketGroup(1, 2)}
        assert set(manager._sockets) == expected
        unexpected_socket = manager._sockets.pop(SocketGroup(1, 2))
        manager._sockets[SocketGroup(1, 9)] = unexpected_socket
        manager._socket_tokens[SocketGroup(1, 9)] = manager._socket_tokens.pop(SocketGroup(1, 2))
        manager._socket_created_at[SocketGroup(1, 9)] = manager._socket_created_at.pop(SocketGroup(1, 2))
        manager._last_data_at[SocketGroup(1, 9)] = manager._last_data_at.pop(SocketGroup(1, 2))
        manager._socket_generation[SocketGroup(1, 9)] = manager._socket_generation.pop(SocketGroup(1, 2))
        GuardedSocket.forbidden_socket = unexpected_socket

        manager.recover_disconnected(min_age_seconds=0.0)

        assert unexpected_socket.closed is True
        assert GuardedSocket.created_while_forbidden_open is False
        assert set(manager._sockets) == expected
        assert len([s for s in GuardedSocket.instances if not s.closed]) == 3
    finally:
        manager.close()
        GuardedSocket.forbidden_socket = None



def test_closed_manager_does_not_reopen_sockets_from_late_recovery():
    registry = InstrumentRegistry()
    d = descriptor("101")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    manager.subscribe("cash", [d.key])
    assert len(FakeSocket.instances) == 1

    manager.close()
    assert manager.snapshot()["socket_groups"] == 0
    assert manager.recover_disconnected(min_age_seconds=0.0) == 0
    time.sleep(0.05)
    assert manager.snapshot()["socket_groups"] == 0
    assert len([item for item in FakeSocket.instances if not item.closed]) == 0

    try:
        manager.subscribe("cash", [d.key])
    except RuntimeError as exc:
        assert "closed" in str(exc)
    else:
        raise AssertionError("closed manager must reject new subscriptions")

class FailTwiceThenRecoverSocket(FakeSocket):
    attempts = 0

    def connect(self, **kwargs):
        type(self).attempts += 1
        if type(self).attempts <= 2:
            raise ConnectionError(f"temporary broker failure {type(self).attempts}")
        return super().connect(**kwargs)


def test_recovery_supervisor_retries_repeated_connect_failures_until_success():
    registry = InstrumentRegistry()
    item = descriptor("991")
    registry.register(item)
    FailTwiceThenRecoverSocket.attempts = 0
    manager = CommonWebSocketManager(registry, socket_factory=FailTwiceThenRecoverSocket)
    manager._connect_call_wait_seconds = 0.02
    manager._recovery_interval_seconds = 0.01
    try:
        try:
            manager.subscribe("cash", [item.key])
        except ConnectionError:
            pass

        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            snapshot = manager.snapshot()
            if snapshot["connected_groups"] == ["1:0"]:
                break
            time.sleep(0.01)

        snapshot = manager.snapshot()
        assert FailTwiceThenRecoverSocket.attempts >= 3
        assert snapshot["socket_groups"] == 1
        assert snapshot["connected_groups"] == ["1:0"]
        assert snapshot["connect_failures"] >= 2
    finally:
        manager.close()
        FailTwiceThenRecoverSocket.attempts = 0


def test_socket_capacity_configuration_fails_fast_without_opening_partial_feed():
    registry = InstrumentRegistry()
    items = [descriptor("992"), descriptor("993")]
    registry.register_many(items)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._max_tokens_per_socket = 1
    manager._max_sockets = 1
    manager._recovery_interval_seconds = 0.01
    try:
        try:
            manager.subscribe("cash", [item.key for item in items])
        except ValueError as exc:
            assert "global WebSocket limit exceeded" in str(exc)
        else:
            raise AssertionError("socket capacity overflow must fail fast")

        assert manager.snapshot()["socket_groups"] == 0
        assert FakeSocket.instances == []
        assert manager.registry.subscriptions() == ()
        assert registry.snapshot_consumer("cash") == {}
    finally:
        manager.close()


def test_feed_telemetry_distinguishes_raw_frames_from_routing_failures():
    registry = InstrumentRegistry()
    d = descriptor("101", "NSE", "EQ")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    seen = []
    manager.register_callback("cash", lambda message: seen.append(message))
    try:
        manager.subscribe("cash", [d.key])
        group = SocketGroup(1, 0)

        # Current socket receives frames, but several cannot be routed.
        manager._on_data(group, ["not", "a", "dict"])
        manager._on_data(group, {"ltp": 100})
        manager._on_data(group, {"token": "101", "exchange_type": "bad"})
        manager._on_data(group, {"token": "999", "exchange_type": 1})
        manager._on_data(group, {"token": "101", "exchange_type": 2})
        manager._on_data(group, {"token": "101", "exchange_type": 1, "ltp": 100})

        snapshot = manager.snapshot()
        assert snapshot["raw_frames_received"] == 6
        assert snapshot["invalid_frame_types"] == 1
        assert snapshot["missing_token_frames"] == 1
        assert snapshot["invalid_exchange_type_frames"] == 1
        assert snapshot["unmatched_frames"] == 2
        assert snapshot["exchange_mismatch_frames"] == 1
        assert snapshot["ticks_received"] == 1
        assert snapshot["last_raw_frame_age_seconds"] is not None
        assert len(seen) == 1
    finally:
        manager.close()


def test_stale_socket_generation_does_not_increment_raw_frame_telemetry():
    registry = InstrumentRegistry()
    d = descriptor("101")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [d.key])
        group = SocketGroup(1, 0)
        old_callback = FakeSocket.instances[0].connect_calls[0]["on_data"]
        with manager._lock:
            old_generation = manager._socket_generation[group]
            manager._socket_generation[group] = old_generation + 1

        old_callback({"token": "101", "exchange_type": 1})
        snapshot = manager.snapshot()
        assert snapshot["raw_frames_received"] == 0
        assert snapshot["ticks_received"] == 0
    finally:
        manager.close()




def test_matched_tick_without_consumer_callback_is_counted_as_a_delivery_gap():
    registry = InstrumentRegistry()
    d = descriptor("909")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    try:
        manager.subscribe("consumer-not-registered", [d.key])
        manager._on_data(SocketGroup(1, 0), {"token": "909", "ltp": 12345})

        snapshot = manager.snapshot()
        assert snapshot["ticks_received"] == 1
        assert snapshot["missing_callback_routes"] == 1
        assert snapshot["normalized_records_emitted"] == 0
        assert snapshot["delivery_errors"] == 0
    finally:
        manager.close()


def test_normalized_record_delivery_failure_is_counted_separately():
    registry = InstrumentRegistry()
    d = descriptor("910")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)

    def fail_delivery(record):
        raise RuntimeError("consumer intentionally failed")

    try:
        manager.register_normalized_callback("consumer", fail_delivery)
        manager.subscribe("consumer", [d.key])
        manager._on_data(SocketGroup(1, 0), {"token": "910", "ltp": 12345})

        snapshot = manager.snapshot()
        assert snapshot["normalized_records_emitted"] == 1
        assert snapshot["normalized_delivery_errors"] == 1
        assert snapshot["delivery_errors"] == 1
        assert "consumer intentionally failed" in snapshot["last_delivery_error"]
    finally:
        manager.close()



def test_missing_exchange_type_routes_only_when_token_is_unambiguous():
    registry = InstrumentRegistry()
    nse = descriptor("777", "NSE", "EQ")
    nfo = descriptor("777", "NFO", "DERIVATIVES")
    registry.register_many([nse, nfo])
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    seen = []
    manager.register_callback("nse", lambda message: seen.append("nse"))
    manager.register_callback("nfo", lambda message: seen.append("nfo"))
    try:
        manager.subscribe("nse", [nse.key])
        manager.subscribe("nfo", [nfo.key])
        manager._on_data(SocketGroup(1, 0), {"token": "777", "ltp": 100})
        snapshot = manager.snapshot()
        assert seen == []
        assert snapshot["missing_exchange_type_frames"] == 1
        assert snapshot["ambiguous_token_frames"] == 1
        assert snapshot["ticks_received"] == 0
    finally:
        manager.close()


def test_missing_exchange_type_still_routes_unique_token():
    registry = InstrumentRegistry()
    item = descriptor("778")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    seen = []
    manager.register_callback("cash", lambda message: seen.append(message["token"]))
    try:
        manager.subscribe("cash", [item.key])
        group = SocketGroup(1, 0)
        manager._on_data(group, {"token": "778", "ltp": 100})
        snapshot = manager.snapshot()
        assert seen == ["778"]
        assert snapshot["missing_exchange_type_frames"] == 1
        assert snapshot["ambiguous_token_frames"] == 0
        assert snapshot["ticks_received"] == 1
        assert snapshot["ticks_by_exchange_type"] == {"1": 1}
        # A uniquely mapped token still proves that its exchange transport is
        # active, even when the provider omitted exchange_type in the frame.
        assert manager._last_raw_frame_at_by_exchange_type[(group, 1)] > 0
        original = manager._sockets[group]
        with manager._lock:
            manager._socket_created_at[group] -= 60.0
        recovered = manager.recover_disconnected(
            min_age_seconds=0.0, silent_age_seconds=30.0
        )
        assert recovered == 0
        assert manager._sockets[group] is original
        assert original.closed is False
    finally:
        manager.close()


def test_normalized_delivery_counter_only_increments_after_consumer_success():
    registry = InstrumentRegistry()
    item = descriptor("779")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    try:
        manager.register_normalized_callback(
            "consumer", lambda record: (_ for _ in ()).throw(RuntimeError("consumer failed"))
        )
        manager.subscribe("consumer", [item.key])
        manager._on_data(SocketGroup(1, 0), {"token": "779", "ltp": 12345})
        snapshot = manager.snapshot()
        assert snapshot["normalized_records_emitted"] == 1
        assert snapshot["normalized_records_delivered"] == 0
        assert snapshot["normalized_delivery_errors"] == 1
    finally:
        manager.close()


def test_invalid_subscription_mode_is_rejected_before_broker_io():
    registry = InstrumentRegistry()
    item = descriptor("780")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    try:
        try:
            manager.subscribe("consumer", [item.key], mode=5)
        except ValueError as exc:
            assert "mode must be one" in str(exc)
        else:
            raise AssertionError("unsupported mode must be rejected")
        assert FakeSocket.instances == []
        assert registry.subscriptions() == ()
    finally:
        manager.close()


def test_mode_four_is_accepted_consistently_by_common_manager():
    registry = InstrumentRegistry()
    item = descriptor("781")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    try:
        manager.subscribe("depth-consumer", [item.key], mode=4)
        assert manager.snapshot()["connected_groups"] == ["4:0"]
        assert FakeSocket.instances[0].connect_calls[0]["mode"] == 4
    finally:
        manager.close()


def test_missing_exchange_type_rejects_ambiguous_token_across_socket_groups():
    registry = InstrumentRegistry()
    nse = descriptor("777", "NSE", "EQ")
    nfo = descriptor("777", "NFO", "DERIVATIVES")
    registry.register_many([nse, nfo])
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._max_tokens_per_socket = 1
    seen = []
    manager.register_callback("nse", lambda message: seen.append("nse"))
    manager.register_callback("nfo", lambda message: seen.append("nfo"))
    try:
        manager.subscribe("nse", [nse.key])
        manager.subscribe("nfo", [nfo.key])
        assert manager.snapshot()["socket_groups"] == 2
        manager._on_data(SocketGroup(1, 0), {"token": "777", "ltp": 100})
        snapshot = manager.snapshot()
        assert seen == []
        assert snapshot["ambiguous_token_frames"] == 1
        assert snapshot["ticks_received"] == 0
    finally:
        manager.close()


def test_matched_frame_only_refreshes_silence_timer_after_successful_delivery():
    registry = InstrumentRegistry()
    item = descriptor("782")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)

    def fail_delivery(_message):
        raise RuntimeError("consumer delivery failed")

    manager.register_callback("consumer", fail_delivery)
    try:
        manager.subscribe("consumer", [item.key])
        group = SocketGroup(1, 0)
        before = manager._last_data_at[group]
        manager._on_data(group, {"token": "782", "exchange_type": 1, "ltp": 100})
        snapshot = manager.snapshot()
        assert manager._last_data_at[group] == before
        assert snapshot["ticks_received"] == 1
        assert snapshot["raw_callback_attempts"] == 1
        assert snapshot["raw_callback_successes"] == 0
        assert snapshot["last_successful_delivery_age_seconds_by_group"]["1:0"] is None
    finally:
        manager.close()


def test_raw_unmatched_frames_prevent_transport_silence_reconnect():
    registry = InstrumentRegistry()
    item = descriptor("782")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("consumer", [item.key])
        group = SocketGroup(1, 0)
        original = manager._sockets[group]
        with manager._lock:
            manager._socket_created_at[group] -= 2.0
            manager._last_data_at[group] -= 120.0
        before_attempts = manager.snapshot()["recovery_attempts"]

        # The transport is active, but this token cannot be routed to the
        # subscription. This is a mapping/data-path problem, not socket silence.
        manager._on_data(group, {"token": "unregistered", "exchange_type": 1})
        assert manager.snapshot()["unmatched_frames"] == 1
        assert manager.recover_disconnected(
            min_age_seconds=0.0, silent_age_seconds=1.0
        ) == 0

        assert manager._sockets[group] is original
        assert len(FakeSocket.instances) == 1
        assert manager.snapshot()["recovery_attempts"] == before_attempts
    finally:
        manager.close()


def test_non_integer_subscription_mode_is_rejected_before_broker_io():
    registry = InstrumentRegistry()
    item = descriptor("783")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    try:
        try:
            manager.subscribe("consumer", [item.key], mode=1.0)
        except ValueError as exc:
            assert "mode must be one" in str(exc)
        else:
            raise AssertionError("float mode must be rejected rather than reaching the broker SDK")
        assert FakeSocket.instances == []
        assert registry.subscriptions() == ()
    finally:
        manager.close()


def test_missing_exchange_type_uses_mode_scope_not_other_mode_routes():
    registry = InstrumentRegistry()
    nse = descriptor("777", "NSE", "EQ")
    nfo = descriptor("777", "NFO", "DERIVATIVES")
    registry.register_many([nse, nfo])
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    seen = []
    manager.register_callback("nse", lambda message: seen.append("nse"))
    manager.register_callback("nfo", lambda message: seen.append("nfo"))
    try:
        manager.subscribe("nse", [nse.key], mode=1)
        manager.subscribe("nfo", [nfo.key], mode=3)
        manager._on_data(SocketGroup(1, 0), {"token": "777", "ltp": 100})
        assert seen == ["nse"]
        snapshot = manager.snapshot()
        assert snapshot["ambiguous_token_frames"] == 0
        assert snapshot["ticks_received"] == 1
    finally:
        manager.close()


def test_exchange_type_alias_is_used_when_primary_field_is_null():
    registry = InstrumentRegistry()
    item = descriptor("784")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    seen = []
    manager.register_callback("cash", lambda message: seen.append(message["token"]))
    try:
        manager.subscribe("cash", [item.key])
        manager._on_data(
            SocketGroup(1, 0),
            {"token": "784", "exchange_type": None, "exchangeType": 1, "ltp": 100},
        )
        snapshot = manager.snapshot()
        assert seen == ["784"]
        assert snapshot["invalid_exchange_type_frames"] == 0
        assert snapshot["missing_exchange_type_frames"] == 0
    finally:
        manager.close()


def test_boolean_and_fractional_exchange_types_are_rejected():
    registry = InstrumentRegistry()
    item = descriptor("785")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    seen = []
    manager.register_callback("cash", lambda message: seen.append(message["token"]))
    try:
        manager.subscribe("cash", [item.key])
        manager._on_data(SocketGroup(1, 0), {"token": "785", "exchange_type": True})
        manager._on_data(SocketGroup(1, 0), {"token": "785", "exchange_type": 1.5})
        snapshot = manager.snapshot()
        assert seen == []
        assert snapshot["invalid_exchange_type_frames"] == 2
        assert snapshot["ticks_received"] == 0
    finally:
        manager.close()



def test_single_socket_transport_failure_preserves_other_healthy_shard():
    registry = InstrumentRegistry()
    descriptors = [descriptor("101"), descriptor("102")]
    registry.register_many(descriptors)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._max_tokens_per_socket = 1
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [item.key for item in descriptors])
        assert len(FakeSocket.instances) == 2
        original_by_group = {
            group: socket for group, socket in manager._sockets.items()
        }
        failed_group = SocketGroup(1, 0)
        healthy_group = SocketGroup(1, 1)
        failed_socket = original_by_group[failed_group]
        healthy_socket = original_by_group[healthy_group]

        failed_socket.connect_calls[0]["on_failure"]("transport reset")

        deadline = time.monotonic() + 1.5
        while time.monotonic() < deadline:
            current = manager.snapshot()
            if current["socket_groups"] == 2 and failed_socket.closed:
                break
            time.sleep(0.01)

        assert failed_socket.closed is True
        assert manager._sockets[healthy_group] is healthy_socket
        assert healthy_socket.closed is False
        assert healthy_socket.connected is True
        assert sorted(manager.snapshot()["connected_groups"]) == ["1:0", "1:1"]
        assert len(FakeSocket.instances) == 3  # only the failed shard was replaced
        assert manager._recovery_thread is not None
        assert manager._recovery_thread.is_alive()
    finally:
        manager.close()


def test_reconcile_replaces_known_disconnected_socket_before_subscription_update():
    registry = InstrumentRegistry()
    first = descriptor("101")
    second = descriptor("102")
    registry.register_many([first, second])
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [first.key])
        original = FakeSocket.instances[0]
        original.connected = False
        manager.subscribe("cash", [second.key])
        assert original.closed is True
        assert len(FakeSocket.instances) == 2
        assert manager.snapshot()["connected_groups"] == ["1:0"]
        assert set(manager._socket_tokens[SocketGroup(1, 0)]) == {(1, "101"), (1, "102")}
    finally:
        manager.close()


class BlockingConnectAcrossShardsSocket(FakeSocket):
    first_started = Event()
    release_first = Event()
    connect_order = []

    def connect(self, **kwargs):
        type(self).connect_order.append(len(type(self).connect_order))
        super().connect(**kwargs)
        if len(type(self).connect_order) == 1:
            # Model a successfully opened socket whose long-lived transport loop
            # remains active. connect() itself must return after handshake.
            type(self).first_started.set()
            Thread(
                target=lambda: type(self).release_first.wait(timeout=3.0),
                name="fake-blocked-transport",
                daemon=True,
            ).start()


def test_blocking_transport_does_not_hold_global_admission_for_other_shard():
    registry = InstrumentRegistry()
    items = [descriptor("601"), descriptor("602")]
    registry.register_many(items)
    BlockingConnectAcrossShardsSocket.first_started.clear()
    BlockingConnectAcrossShardsSocket.release_first.clear()
    BlockingConnectAcrossShardsSocket.connect_order.clear()
    manager = CommonWebSocketManager(registry, socket_factory=BlockingConnectAcrossShardsSocket)
    manager._max_tokens_per_socket = 1
    manager._connect_call_wait_seconds = 0.05
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [item.key for item in items])
        assert BlockingConnectAcrossShardsSocket.first_started.wait(timeout=1.0)
        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline:
            if len(BlockingConnectAcrossShardsSocket.connect_order) >= 2:
                break
            time.sleep(0.01)
        assert len(BlockingConnectAcrossShardsSocket.connect_order) >= 2, (
            "a blocked first shard must not hold broker admission and starve the next shard"
        )
    finally:
        BlockingConnectAcrossShardsSocket.release_first.set()
        manager.close()


def test_snapshot_separates_raw_route_and_delivery_clocks():
    registry = InstrumentRegistry()
    item = descriptor("786")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager.register_callback("cash", lambda message: None)
    try:
        manager.subscribe("cash", [item.key])
        manager._on_data(SocketGroup(1, 0), {"token": "786", "exchange_type": 1, "ltp": 100})
        snapshot = manager.snapshot()
        assert "1:0" in snapshot["last_raw_frame_age_seconds_by_group"]
        assert "1:0" in snapshot["last_successful_route_age_seconds_by_group"]
        assert "1:0" in snapshot["last_successful_delivery_age_seconds_by_group"]
    finally:
        manager.close()


def test_failed_shard_replacement_waits_for_old_socket_close():
    class BlockingCloseSocket(FakeSocket):
        release_close = Event()

        def close(self):
            type(self).release_close.wait(timeout=2.0)
            self.closed = True
            self.connected = False

    registry = InstrumentRegistry()
    item = descriptor("787")
    registry.register(item)
    BlockingCloseSocket.instances.clear()
    BlockingCloseSocket.release_close.clear()
    manager = CommonWebSocketManager(registry, socket_factory=BlockingCloseSocket)
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [item.key])
        original = BlockingCloseSocket.instances[0]
        original.connect_calls[0]["on_failure"]("transport reset")

        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline:
            if "1:0" in manager.snapshot()["failure_recovery_groups"]:
                break
            time.sleep(0.01)
        assert "1:0" in manager.snapshot()["failure_recovery_groups"]

        manager._reconcile()
        assert len(BlockingCloseSocket.instances) == 1, (
            "replacement must wait until the retired transport close completes"
        )

        BlockingCloseSocket.release_close.set()
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            if len(BlockingCloseSocket.instances) == 2:
                break
            time.sleep(0.01)
        assert len(BlockingCloseSocket.instances) == 2
        assert manager.snapshot()["connected_groups"] == ["1:0"]
    finally:
        BlockingCloseSocket.release_close.set()
        manager.close()


def test_reconcile_disconnected_socket_blocks_replacement_until_close_finishes():
    class BlockingRetireSocket(FakeSocket):
        release_close = Event()

        def close(self):
            type(self).release_close.wait(timeout=4.0)
            self.closed = True
            self.connected = False

    registry = InstrumentRegistry()
    first = descriptor("788")
    second = descriptor("789")
    registry.register_many([first, second])
    BlockingRetireSocket.instances.clear()
    BlockingRetireSocket.release_close.clear()
    manager = CommonWebSocketManager(registry, socket_factory=BlockingRetireSocket)
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [first.key])
        original = BlockingRetireSocket.instances[0]
        original.connected = False
        manager.subscribe("cash", [second.key])

        assert len(BlockingRetireSocket.instances) == 1
        assert "1:0" in manager.snapshot()["failure_recovery_groups"]

        BlockingRetireSocket.release_close.set()
        deadline = time.monotonic() + 3.0
        while time.monotonic() < deadline:
            if len(BlockingRetireSocket.instances) == 2:
                break
            time.sleep(0.01)
        assert len(BlockingRetireSocket.instances) == 2
        assert manager.snapshot()["connected_groups"] == ["1:0"]
    finally:
        BlockingRetireSocket.release_close.set()
        manager.close()



def test_sibling_shard_can_reconnect_while_other_retirement_is_pending():
    registry = InstrumentRegistry()
    first = descriptor("801")
    second = descriptor("802")
    registry.register_many([first, second])
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._max_tokens_per_socket = 1
    manager._recovery_interval_seconds = 60.0
    release = Event()
    try:
        manager.subscribe("cash", [first.key])
        assert len(FakeSocket.instances) == 1

        blocked_close = Thread(
            target=lambda: release.wait(timeout=4.0),
            name="test-retired-sibling-transport",
            daemon=True,
        )
        blocked_close.start()
        manager._watch_retired_transport(
            blocked_close,
            group=SocketGroup(9, 9),
            generation=99,
            reason="test_blocked_sibling_close",
            on_finished=manager._reconcile,
        )

        manager.subscribe("cash", [second.key])
        snapshot = manager.snapshot()
        assert snapshot["retired_transport_count"] == 1
        assert snapshot["retired_transport_groups"] == ["9:9"]
        assert len(FakeSocket.instances) == 2, (
            "a sibling retirement must not block admission when global capacity remains"
        )
        sibling_socket = FakeSocket.instances[-1]
        connect_deadline = time.monotonic() + 1.0
        while time.monotonic() < connect_deadline and not sibling_socket.connected:
            time.sleep(0.01)
        assert sibling_socket.connected is True, (
            "sibling broker handshake must complete before unrelated retirement exits"
        )
        assert not release.is_set()
        accounting = manager.health_snapshot()["broker_session_accounting"]
        assert accounting["active_or_connecting"] == 2
        assert accounting["retired_or_closing"] == 1
        assert accounting["occupied_upper_bound"] == 3
        assert accounting["capacity_remaining"] == 0

        release.set()
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and manager.snapshot()["retired_transport_count"]:
            time.sleep(0.01)
        assert manager.snapshot()["retired_transport_count"] == 0
    finally:
        release.set()
        manager.close()


def test_global_session_capacity_blocks_new_shard_while_retirement_is_pending():
    registry = InstrumentRegistry()
    items = [descriptor("803"), descriptor("804"), descriptor("805")]
    registry.register_many(items)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._max_tokens_per_socket = 1
    manager._recovery_interval_seconds = 60.0
    release = Event()
    try:
        manager.subscribe("cash", [items[0].key, items[1].key])
        assert len(FakeSocket.instances) == 2

        blocked_close = Thread(
            target=lambda: release.wait(timeout=4.0),
            name="test-global-cap-retired-transport",
            daemon=True,
        )
        blocked_close.start()
        manager._watch_retired_transport(
            blocked_close,
            group=SocketGroup(9, 9),
            generation=100,
            reason="test_global_capacity",
            on_finished=manager._reconcile,
        )

        manager.subscribe("cash", [items[2].key])
        snapshot = manager.snapshot()
        assert len(FakeSocket.instances) == 2
        health = manager.health_snapshot()
        assert health["broker_session_accounting"]["occupied_upper_bound"] == 3
        assert manager.health_snapshot()["broker_session_accounting"]["capacity_remaining"] == 0

        release.set()
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and len(FakeSocket.instances) < 3:
            time.sleep(0.01)
        assert len(FakeSocket.instances) == 3
        assert manager.health_snapshot()["broker_session_accounting"]["occupied_upper_bound"] == 3
    finally:
        release.set()
        manager.close()



def test_broker_session_accounting_counts_connect_retirement_handoff_once():
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    group = SocketGroup(3, 1)
    try:
        with manager._lock:
            manager._connect_pending_generation[group] = 7
            # Connect worker invalidated its placeholder, but has not yet
            # registered the tracked retired transport.
            assert manager._broker_session_occupancy_locked() == 1

            # Failure-callback recovery has an independent hand-off registry.
            # Its invalidated socket must consume a session slot until tracked
            # retirement is published, even after connect bookkeeping cleared.
            manager._connect_pending_generation.pop(group)
            manager._failure_recovery_pending_transports[group] = {
                "socket": FakeSocket(),
                "generation": 8,
                "reason": "test_failure_handoff",
                "on_finished": None,
                "close_scheduled": False,
            }
            assert manager._broker_session_occupancy_locked() == 1
            manager._retired_transports["3:1:8:failure_callback:test"] = {
                "group": "3:1",
                "generation": 8,
                "reason": "failure_callback",
            }
            assert manager._broker_session_occupancy_locked() == 1
            manager._failure_recovery_pending_transports.clear()
            manager._retired_transports.clear()

            manager._connect_pending_generation[group] = 7
            manager._retired_transports["3:1:7:connect_failure:test"] = {
                "group": "3:1",
                "generation": 7,
                "reason": "connect_failure",
            }
            # Once retirement is visible, the same pending connect generation
            # must not be counted twice.
            assert manager._broker_session_occupancy_locked() == 1

            manager._connect_pending_generation.pop(group)
            assert manager._broker_session_occupancy_locked() == 1
    finally:
        manager.close()


def test_snapshot_exposes_safe_per_socket_lifecycle_health():
    class DiagnosticSocket(FakeSocket):
        @property
        def health(self):
            return {
                "connected": self.connected,
                "last_error": "ConnectionResetError: simulated",
                "transport_thread_alive": True,
                "transport_close_timed_out": True,
                "heartbeat_state": "RESPONSIVE",
                "last_pong_age_seconds": 0.25,
                "ping_interval_seconds": 20,
                "ping_timeout_seconds": 10,
                "auth_token": "must-not-leak",
            }

    registry = InstrumentRegistry()
    item = descriptor("990")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=DiagnosticSocket)
    try:
        manager.subscribe("cash", [item.key])
        health = manager.snapshot()["socket_health_by_group"]["1:0"]
        assert health["connected"] is True
        assert health["last_error"] == "ConnectionResetError: simulated"
        assert health["transport_thread_alive"] is True
        assert health["transport_close_timed_out"] is True
        assert health["heartbeat_state"] == "RESPONSIVE"
        assert health["last_pong_age_seconds"] == 0.25
        assert health["ping_interval_seconds"] == 20
        assert health["ping_timeout_seconds"] == 10
        assert "auth_token" not in health
    finally:
        manager.close()


def test_silent_feed_recovery_is_limited_to_regular_market_window():
    ist = ZoneInfo("Asia/Kolkata")

    assert common_websocket_module._is_regular_trading_window(
        datetime(2026, 10, 16, 5, 45, tzinfo=ist)
    ) is False
    assert common_websocket_module._is_regular_trading_window(
        datetime(2026, 10, 16, 10, 0, tzinfo=ist)
    ) is True
    assert common_websocket_module._is_regular_trading_window(
        datetime(2026, 10, 17, 10, 0, tzinfo=ist)
    ) is False



def test_missing_shard_does_not_repeat_recovery_while_retired_transport_is_alive():
    registry = InstrumentRegistry()
    items = [descriptor("991"), descriptor("992")]
    registry.register_many(items)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._max_tokens_per_socket = 1
    manager._recovery_interval_seconds = 60.0
    release = Event()
    try:
        manager.subscribe("cash", [item.key for item in items])
        assert len(FakeSocket.instances) == 2

        missing = SocketGroup(1, 1)
        with manager._lock:
            retired_socket = manager._sockets.pop(missing)
            manager._socket_tokens.pop(missing, None)
            manager._socket_created_at.pop(missing, None)
            manager._last_data_at.pop(missing, None)
            manager._socket_generation.pop(missing, None)

        blocked_close = Thread(
            target=lambda: release.wait(timeout=4.0),
            name="test-missing-shard-retired-transport",
            daemon=True,
        )
        blocked_close.start()
        manager._watch_retired_transport(
            blocked_close,
            group=missing,
            generation=99,
            reason="test_missing_shard_wait",
            on_finished=manager._reconcile,
        )

        before = manager.snapshot()["recovery_attempts"]
        assert manager.recover_disconnected(min_age_seconds=0.0) == 0
        assert manager.recover_disconnected(min_age_seconds=0.0) == 0
        snapshot = manager.snapshot()
        assert snapshot["retired_transport_count"] == 1
        assert snapshot["recovery_attempts"] == before
        assert len(FakeSocket.instances) == 2
        health = manager.health_snapshot()
        assert health["broker_session_accounting"]["capacity_remaining"] == 1

        # The missing group is the same group as the pending retirement, so
        # its own replacement remains fenced even though global capacity exists.
        release.set()
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            if manager.snapshot()["socket_groups"] == 2 and manager.snapshot()["retired_transport_count"] == 0:
                break
            time.sleep(0.01)
        assert manager.snapshot()["socket_groups"] == 2
        assert manager.snapshot()["retired_transport_count"] == 0
    finally:
        release.set()
        manager.close()



def test_stale_connect_exception_cannot_trigger_broker_cooldown():
    started = Event()
    release = Event()
    failed = Event()

    class Late429Socket(FakeSocket):
        def connect(self, **kwargs):
            self.connect_calls.append(kwargs)
            self.connecting = True
            started.set()
            release.wait(timeout=3.0)
            self.connecting = False
            failed.set()
            raise RuntimeError("429 Connection Limit Exceeded")

    registry = InstrumentRegistry()
    item = descriptor("993")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=Late429Socket)
    manager._connect_call_wait_seconds = 0.02
    try:
        manager.subscribe("cash", [item.key])
        assert started.wait(timeout=1.0)
        group = SocketGroup(1, 0)
        with manager._lock:
            old_generation = manager._socket_generation[group]
            manager._socket_generation[group] = old_generation + 1

        release.set()
        assert failed.wait(timeout=1.0)
        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline and manager.snapshot()["broker_cooldown_remaining_seconds"] > 0:
            time.sleep(0.01)

        assert manager.snapshot()["broker_cooldown_remaining_seconds"] == 0
        assert manager.snapshot()["socket_groups"] == 1
    finally:
        release.set()
        manager.close()



def test_consumer_refresh_removes_old_token_and_activates_new_token():
    registry = InstrumentRegistry()
    old = descriptor("101", "NFO", "DERIVATIVES")
    new = descriptor("202", "NFO", "DERIVATIVES")
    registry.register_many([old, new])
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)

    manager.subscribe("synthetic-options", [old.key], mode=3)
    old_socket = FakeSocket.instances[0]
    assert old_socket.connect_calls[0]["subscriptions"] == {2: ["101"]}

    manager.clear_consumer("synthetic-options")
    assert manager.snapshot()["active_instruments"] == 0
    assert old_socket.closed is True

    manager.subscribe("synthetic-options", [new.key], mode=3)
    new_socket = FakeSocket.instances[-1]
    assert new_socket is not old_socket
    assert new_socket.connect_calls[0]["subscriptions"] == {2: ["202"]}
    assert [sub.key.token for sub in registry.subscriptions()] == ["202"]


def test_latest_exchange_timestamp_never_regresses_on_out_of_order_ticks():
    registry = InstrumentRegistry()
    d = descriptor("101", "NSE", "EQ")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    manager.register_normalized_callback("cash", lambda record: None)
    try:
        manager.subscribe("cash", [d.key])
        group = SocketGroup(1, 0)
        manager._on_data(group, {
            "token": "101", "exchange_type": 1, "ltp": 100,
            "timestamp_ns": "1792386000000000000",
        })
        manager._on_data(group, {
            "token": "101", "exchange_type": 1, "ltp": 99,
            "timestamp_ns": "1792385990000000000",
        })
        snapshot = manager.snapshot()
        assert snapshot["ticks_received"] == 2
        assert snapshot["last_tick"]["timestamp_ns"] == 1792386000000000000
        assert snapshot["latest_tick_timestamp_ns"] == 1792386000000000000
    finally:
        manager.close()

def test_local_timestamp_fallback_does_not_count_as_exchange_source_freshness():
    registry = InstrumentRegistry()
    item = descriptor("414", "NSE", "EQ")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    manager.register_normalized_callback("cash", lambda record: None)
    try:
        manager.subscribe("cash", [item.key])
        manager._on_data(SocketGroup(1, 0), {
            "token": "414", "exchange_type": 1, "ltp": 100,
        })
        snapshot = manager.snapshot()
        assert snapshot["ticks_received"] == 1
        assert snapshot["latest_tick_timestamp_ns_by_exchange_type"] == {}
    finally:
        manager.close()



def test_recovery_does_not_recycle_connected_socket_when_primary_frames_arrive_with_stale_quotes():
    registry = InstrumentRegistry()
    item = descriptor("101", "NSE", "EQ")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [item.key])
        group = SocketGroup(1, 0)
        original = manager._sockets[group]
        now = time.monotonic()
        # The broker is delivering frames for this exchange, but their exchange
        # timestamps are stale. Keep the quote stale for strategy freshness while
        # proving that transport recovery must not churn the live socket.
        manager._last_raw_frame_at_by_group[group] = now
        manager._last_raw_frame_at_by_exchange_type[(group, 1)] = now
        stale_timestamp_ns = time.time_ns() - 60_000_000_000
        manager._latest_tick_timestamp_ns_by_group_exchange[(group, 1)] = (
            stale_timestamp_ns
        )
        # The public exchange-age diagnostic is aggregated across groups.
        manager._latest_tick_timestamp_ns_by_exchange_type[1] = stale_timestamp_ns
        manager._socket_created_at[group] -= 60.0

        recovered = manager.recover_disconnected(
            min_age_seconds=0.0, silent_age_seconds=30.0
        )

        assert recovered == 0
        assert manager._sockets[group] is original
        assert original.closed is False
        assert len(FakeSocket.instances) == 1
        # Data freshness diagnostics remain stale; this change affects recovery only.
        ages = manager.snapshot()["last_exchange_tick_age_seconds_by_exchange_type"]
        assert ages["1"] >= 59
    finally:
        manager.close()


def test_exchange_freshness_snapshot_does_not_hide_stale_nse_nfo_behind_mcx():
    registry = InstrumentRegistry()
    items = [
        descriptor("101", "NSE", "EQ"),
        descriptor("202", "NFO", "DERIVATIVES"),
        descriptor("303", "MCX", "COMMODITY"),
    ]
    registry.register_many(items)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    manager.register_normalized_callback("quotes", lambda record: None)
    try:
        manager.subscribe("quotes", [item.key for item in items], mode=3)
        group = SocketGroup(3, 0)
        now_ns = time.time_ns()
        manager._latest_tick_timestamp_ns_by_exchange_type.update({
            1: now_ns - 60_000_000_000,
            2: now_ns - 60_000_000_000,
            5: now_ns,
        })
        manager._latest_tick_timestamp_ns_by_group_exchange.update({
            (group, 1): now_ns - 60_000_000_000,
            (group, 2): now_ns - 60_000_000_000,
            (group, 5): now_ns,
        })
        # Model per-exchange transport silence explicitly: the shared shard
        # still receives MCX frames, while its NSE/NFO subscriptions are silent.
        now = time.monotonic()
        manager._last_raw_frame_at_by_exchange_type.update({
            (group, 1): now - 60.0,
            (group, 2): now - 60.0,
            (group, 5): now,
        })
        manager._last_raw_frame_at_by_group[group] = now
        manager._socket_created_at[group] -= 60.0
        snapshot = manager.snapshot()
        ages = snapshot["last_exchange_tick_age_seconds_by_exchange_type"]
        assert ages["1"] >= 59
        assert ages["2"] >= 59
        assert ages["5"] < 5

        # Recent raw frames from MCX must not prevent recovery of a shard whose
        # subscribed NSE/NFO exchanges have both stopped producing fresh ticks.
        manager._silent_feed_timeout_seconds = 30.0
        recovered = manager.recover_disconnected(
            min_age_seconds=0.0, silent_age_seconds=30.0
        )
        assert recovered == 1
        assert FakeSocket.instances[0].closed is True
        assert manager.snapshot()["socket_groups"] == 1
    finally:
        manager.close()




def test_new_lexicographically_earlier_token_does_not_rehome_active_shard():
    registry = InstrumentRegistry()
    first = descriptor("101")
    second = descriptor("102")
    earlier = descriptor("050")
    registry.register_many([first, second, earlier])
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._max_tokens_per_socket = 2
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [first.key, second.key])
        original_socket = manager._sockets[SocketGroup(1, 0)]
        original_tokens = set(manager._socket_tokens[SocketGroup(1, 0)])

        manager.subscribe("box", [earlier.key])

        assert manager._sockets[SocketGroup(1, 0)] is original_socket
        assert manager._socket_tokens[SocketGroup(1, 0)] == original_tokens
        assert manager._socket_tokens[SocketGroup(1, 1)] == {(1, "050")}
        assert manager.snapshot()["required_socket_groups"] == ["1:0", "1:1"]
        assert original_socket.closed is False
    finally:
        manager.close()


def test_socket_capacity_rejection_does_not_commit_new_shard_assignments():
    registry = InstrumentRegistry()
    first = descriptor("101")
    second = descriptor("102")
    registry.register_many([first, second])
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._max_tokens_per_socket = 1
    manager._max_sockets = 1
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [first.key])
        original_socket = manager._sockets[SocketGroup(1, 0)]
        original_assignments = dict(manager._shard_assignments[1])

        try:
            manager.subscribe("box", [second.key])
        except ValueError as exc:
            assert "global WebSocket limit exceeded" in str(exc)
        else:
            raise AssertionError("socket capacity overflow must be rejected")

        assert manager._shard_assignments[1] == original_assignments
        assert manager._sockets[SocketGroup(1, 0)] is original_socket
        assert original_socket.closed is False
        assert manager.snapshot()["socket_groups"] == 1
    finally:
        manager.close()


def test_snapshot_exposes_per_instrument_subscription_roster_and_raw_frames():
    registry = InstrumentRegistry()
    spot = descriptor("99926000", "NSE", "NSE")
    registry.register(spot)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("iv-skew-flip-spot", [spot.key], mode=3)
        manager._on_data(SocketGroup(3, 0), {
            "token": "99926000", "exchange_type": 1, "ltp": 25000,
        })
        snapshot = manager.snapshot()
        roster = snapshot["subscription_roster"]
        assert roster == [{
            "consumer": ["iv-skew-flip-spot"],
            "mode": 3,
            "exchange": "NSE",
            "segment": "NSE",
            "exchange_type": 1,
            "token": "99926000",
            "symbol": "S99926000",
            "instrument_type": "equity",
            "underlying": None,
            "expiry": None,
            "strike": None,
            "option_type": None,
            "socket_group": "3:0",
            "raw_frames": 1,
        }]
        assert snapshot["raw_frames_by_instrument"] == {"3:1:99926000": 1}
        assert snapshot["raw_frames_by_socket_instrument"] == {"3:0:1:99926000": 1}
    finally:
        manager.close()


def test_transport_observer_receives_current_open_and_retiring_close_only():
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    group = SocketGroup(3, 1)
    manager._sockets[group] = object()
    manager._socket_generation[group] = 7
    manager._socket_generation_counter[group] = 7
    events = []
    manager.register_transport_observer(
        "readiness", lambda *args: events.append(args)
    )

    manager._notify_transport_observers("OPEN", group, 7, 100)
    manager._sockets.pop(group)
    manager._socket_generation.pop(group)
    manager._notify_transport_observers("CLOSED", group, 7, 200)
    manager._notify_transport_observers("ERROR", group, 7, 300)
    manager._notify_transport_observers("CLOSED", group, 6, 400)

    assert [(event, generation, received) for event, _group, generation, received in events] == [
        ("OPEN", 7, 100), ("CLOSED", 7, 200)
    ]


def test_transport_observer_failure_isolated_from_other_observers():
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    group = SocketGroup(1, 0)
    manager._sockets[group] = object()
    manager._socket_generation[group] = 3
    manager._socket_generation_counter[group] = 3
    received = []
    manager.register_transport_observer(
        "broken", lambda *_: (_ for _ in ()).throw(RuntimeError("observer failure"))
    )
    manager.register_transport_observer("healthy", lambda *args: received.append(args))
    manager._notify_transport_observers("OPEN", group, 3, 123)

    assert len(received) == 1
    assert manager._delivery_errors == 1



def test_late_connect_failure_after_manager_shutdown_does_not_pollute_health():
    started = Event()
    release = Event()
    failed = Event()

    class LateFailureSocket(FakeSocket):
        def connect(self, **kwargs):
            self.connect_calls.append(kwargs)
            self.connecting = True
            started.set()
            release.wait(timeout=4.0)
            failed.set()
            raise RuntimeError("late retired handshake failure")

    registry = InstrumentRegistry()
    item = descriptor("994")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=LateFailureSocket)
    manager._connect_call_wait_seconds = 0.02
    try:
        manager.subscribe("cash", [item.key])
        assert started.wait(timeout=1.0)
        before = manager.snapshot()
        assert before["connect_failures"] == 0

        manager.close()
        release.set()
        assert failed.wait(timeout=1.0)
        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline:
            if not any(
                thread.name.startswith("common-ws-connect-") and thread.is_alive()
                for thread in __import__("threading").enumerate()
            ):
                break
            time.sleep(0.01)

        after = manager.snapshot()
        assert after["connect_failures"] == 0
        assert after["last_connect_failure"] is None
        assert after["socket_groups"] == 0
    finally:
        release.set()
        manager.close()



def test_shared_broker_admission_serializes_connects_across_manager_instances():
    started = Event()
    release = Event()
    second_started = Event()

    class FirstBlockingSocket(FakeSocket):
        # Keep this subclass's instance accounting isolated from sibling
        # FakeSocket subclasses that inherit the base class list.
        instances = []

        def connect(self, **kwargs):
            self.connect_calls.append(kwargs)
            self.connecting = True
            started.set()
            release.wait(timeout=4.0)
            self.connecting = False
            self.connected = True

    class SecondSocket(FakeSocket):
        # FakeSocket.instances is inherited by subclasses; keep this test's
        # instance accounting isolated from FirstBlockingSocket.
        instances = []

        def connect(self, **kwargs):
            self.connect_calls.append(kwargs)
            self.connecting = False
            self.connected = True
            second_started.set()

    first_registry = InstrumentRegistry()
    second_registry = InstrumentRegistry()
    first_item = descriptor("801")
    second_item = descriptor("802")
    first_registry.register(first_item)
    second_registry.register(second_item)
    first_manager = CommonWebSocketManager(
        first_registry, socket_factory=FirstBlockingSocket
    )
    second_manager = CommonWebSocketManager(
        second_registry, socket_factory=SecondSocket
    )
    first_manager._connect_call_wait_seconds = 0.02
    second_manager._connect_call_wait_seconds = 0.02
    first_manager._recovery_interval_seconds = 60.0
    second_manager._recovery_interval_seconds = 60.0
    try:
        first_manager.subscribe("first", [first_item.key])
        assert started.wait(timeout=1.0)

        second_manager.subscribe("second", [second_item.key])
        assert not second_started.is_set(), (
            "a second manager must not start a broker handshake while the "
            "first manager's handshake is still unresolved"
        )

        # The second manager may defer socket construction itself until the
        # process-wide admission slot is free. Assert handshake serialization,
        # not eager placeholder allocation.
        release.set()
        assert second_started.wait(timeout=2.0)
        assert len(FirstBlockingSocket.instances) == 1
        assert FirstBlockingSocket.instances[0].connected is True
        assert len(SecondSocket.instances) == 1
        second_socket = SecondSocket.instances[0]
        assert second_socket.connected is True
    finally:
        release.set()
        first_manager.close()
        second_manager.close()



def test_retired_slot_waits_for_actual_transport_thread_after_close_returns():
    class LingeringTransportSocket(FakeSocket):
        release_transport = Event()

        def connect(self, **kwargs):
            super().connect(**kwargs)
            self._transport_thread = Thread(
                target=lambda: type(self).release_transport.wait(timeout=5.0),
                name="test-lingering-angel-transport",
                daemon=True,
            )
            self._transport_thread.start()

        @property
        def health(self):
            return {
                "connected": self.connected,
                "transport_thread_alive": bool(
                    getattr(self, "_transport_thread", None)
                    and self._transport_thread.is_alive()
                ),
            }

    LingeringTransportSocket.release_transport.clear()
    registry = InstrumentRegistry()
    item = descriptor("805")
    registry.register(item)
    manager = CommonWebSocketManager(
        registry, socket_factory=LingeringTransportSocket
    )
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [item.key])
        original = LingeringTransportSocket.instances[0]
        group = SocketGroup(1, 0)
        with manager._lock:
            generation = manager._socket_generation[group]
            manager._sockets.pop(group)
            manager._socket_tokens.pop(group, None)
            manager._socket_created_at.pop(group, None)
            manager._socket_generation.pop(group, None)

        close_worker = manager._close_socket_tracked(
            original,
            group=group,
            generation=generation,
            reason="test_transport_still_alive",
            on_finished=lambda: manager._reconcile_after_retirement(group),
            timeout=0.05,
        )
        assert close_worker.is_alive(), (
            "close() returning must not mark the broker transport retired while "
            "its run_forever thread is still alive"
        )
        manager._reconcile()
        assert len(LingeringTransportSocket.instances) == 1
        assert manager.snapshot()["retired_transport_count"] == 1

        LingeringTransportSocket.release_transport.set()
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            if len(LingeringTransportSocket.instances) == 2 and manager.snapshot()["retired_transport_count"] == 0:
                break
            time.sleep(0.01)
        assert len(LingeringTransportSocket.instances) == 2
        assert manager.snapshot()["retired_transport_count"] == 0
        assert manager.snapshot()["connected_groups"] == ["1:0"]
    finally:
        LingeringTransportSocket.release_transport.set()
        manager.close()

def test_clear_consumer_removes_transport_observer_route_with_subscription_owner():
    registry = InstrumentRegistry()
    d = descriptor("102")
    registry.register(d)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    events = []
    manager.register_transport_observer("owner", lambda *args: events.append(args))
    manager.subscribe("owner", [d.key])

    assert "owner" in manager._transport_observers
    manager.clear_consumer("owner")

    assert "owner" not in manager._transport_observers
    assert registry.active_keys() == ()
    assert manager.snapshot()["active_instruments"] == 0
    manager.close()




def test_coalesced_failure_callback_still_retires_its_socket():
    registry = InstrumentRegistry()
    item = descriptor("777")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [item.key])
        group = SocketGroup(1, 0)
        socket = manager._sockets[group]
        generation = manager._socket_generation[group]
        with manager._lock:
            manager._failure_recovery_worker_active = True
        manager._schedule_socket_failure_recovery(
            group, socket, generation, "coalesced test failure"
        )
        deadline = time.monotonic() + 1.0
        while time.monotonic() < deadline:
            with manager._lock:
                cleared = (
                    group not in manager._failure_recovery_groups
                    and group not in manager._failure_recovery_pending_groups
                )
            if socket.closed and cleared:
                break
            time.sleep(0.01)
        assert socket.closed is True
        with manager._lock:
            assert group not in manager._failure_recovery_groups
            assert group not in manager._failure_recovery_pending_groups
    finally:
        with manager._lock:
            manager._failure_recovery_worker_active = False
        manager.close()


def test_tracked_socket_retirement_completion_callback_runs_once_on_fast_close():
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    socket = FakeSocket()
    callbacks = []
    callback_done = Event()
    try:
        worker = manager._close_socket_tracked(
            socket,
            group=SocketGroup(1, 0),
            generation=1,
            reason="fast_close_callback_once",
            on_finished=lambda: (callbacks.append("finished"), callback_done.set()),
            timeout=0.2,
        )
        if worker.is_alive():
            worker.join(timeout=1.0)
        assert socket.closed is True
        assert callback_done.wait(timeout=1.0)
        assert callbacks == ["finished"]
    finally:
        manager.close()


def test_clear_consumer_during_inflight_tick_allows_admitted_callback_but_blocks_next_tick():
    registry = InstrumentRegistry()
    item = descriptor("consumer-race-777")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    entered = Event()
    release = Event()
    removed_consumer_received = []
    surviving_consumer_received = []

    def removed_callback(message):
        removed_consumer_received.append(message["token"])
        entered.set()
        release.wait(timeout=2.0)

    manager.register_callback("race-consumer", removed_callback)
    manager.register_callback(
        "surviving-consumer", lambda message: surviving_consumer_received.append(message["token"])
    )
    manager.subscribe("race-consumer", [item.key])
    manager.subscribe("surviving-consumer", [item.key])
    group = SocketGroup(1, 0)
    try:
        delivery = Thread(
            target=lambda: manager._on_data(group, {"token": item.key.token, "exchange_type": 1}),
            daemon=True,
        )
        delivery.start()
        assert entered.wait(timeout=1.0), "first tick should enter admitted callback"

        # Clearing one owner must leave the shared socket and the other owner
        # intact. In-flight delivery may complete, but subsequent frames
        # must route only to the surviving consumer.
        manager.clear_consumer("race-consumer")
        assert group in manager._sockets
        assert registry.active_keys() == (item.key,)
        release.set()
        delivery.join(timeout=1.0)
        assert not delivery.is_alive()
        assert removed_consumer_received == [item.key.token]
        assert surviving_consumer_received == [item.key.token]

        manager._on_data(group, {"token": item.key.token, "exchange_type": 1})
        assert removed_consumer_received == [item.key.token]
        assert surviving_consumer_received == [item.key.token, item.key.token]
    finally:
        release.set()
        manager.close()


def test_clear_higher_mode_consumer_downgrades_shared_subscription_without_losing_owner():
    registry = InstrumentRegistry()
    item = descriptor("shared-mode-downgrade-1")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("low-mode-owner", [item.key], mode=1)
        manager.subscribe("high-mode-owner", [item.key], mode=3)
        assert registry.subscriptions()[0].mode == 3

        manager.clear_consumer("high-mode-owner")

        remaining = registry.subscriptions()
        assert len(remaining) == 1
        assert remaining[0].consumers == frozenset({"low-mode-owner"})
        assert remaining[0].mode == 1
        snapshot = manager.snapshot()
        assert snapshot["socket_token_set_mismatches"] == []
        assert snapshot["missing_socket_groups"] == []
        assert snapshot["connected_groups"] == ["1:0"]
        socket = manager._sockets[SocketGroup(1, 0)]
        assert socket.connect_calls[-1]["mode"] == 1
    finally:
        manager.close()


def test_clear_normalized_consumer_during_tick_keeps_shared_owner_delivery():
    registry = InstrumentRegistry()
    item = descriptor("shared-normalized-race-1")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    entered = Event()
    release = Event()
    removed_received = []
    survivor_received = []

    def removed_callback(record):
        removed_received.append(record.instrument.token)
        entered.set()
        release.wait(timeout=2.0)

    manager.register_normalized_callback("removed-normalized", removed_callback)
    manager.register_normalized_callback(
        "surviving-normalized", lambda record: survivor_received.append(record.instrument.token)
    )
    manager.subscribe("removed-normalized", [item.key])
    manager.subscribe("surviving-normalized", [item.key])
    group = SocketGroup(1, 0)
    payload = {"token": item.key.token, "exchange_type": 1, "ltp": 10000}
    try:
        delivery = Thread(target=lambda: manager._on_data(group, payload), daemon=True)
        delivery.start()
        assert entered.wait(timeout=1.0), "normalized callback should start"

        manager.clear_consumer("removed-normalized")
        assert group in manager._sockets
        assert registry.subscriptions()[0].consumers == frozenset({"surviving-normalized"})
        release.set()
        delivery.join(timeout=1.0)
        assert not delivery.is_alive()
        assert removed_received == [item.key.token]
        assert survivor_received == [item.key.token]

        manager._on_data(group, payload)
        assert removed_received == [item.key.token]
        assert survivor_received == [item.key.token, item.key.token]
    finally:
        release.set()
        manager.close()


def test_retired_generation_cannot_publish_normalized_tick_after_slow_normalization(monkeypatch):
    """A callback admitted before retirement must not overwrite the replacement cache."""
    registry = InstrumentRegistry()
    item = descriptor("retired-normalize-991")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    entered = Event()
    release = Event()
    delivered = []
    cache_writes = []
    manager.register_normalized_callback("slow-normalizer-race", delivered.append)
    original_normalize = manager._normalizer.normalize

    def blocked_normalize(instrument, payload):
        record = original_normalize(instrument, payload)
        entered.set()
        assert release.wait(timeout=2.0), "test must release blocked normalization"
        return record

    manager._normalizer.normalize = blocked_normalize
    monkeypatch.setattr(common_websocket_module, "put_market_data_record", cache_writes.append)
    try:
        manager.subscribe("slow-normalizer-race", [item.key])
        group = SocketGroup(1, 0)
        old_generation = manager._socket_generation[group]
        delivery = Thread(
            target=lambda: manager._on_data(group, {
                "token": item.key.token,
                "exchange_type": 1,
                "ltp": 12345,
                "timestamp_ns": "1792386000000000000",
            }, old_generation),
            daemon=True,
        )
        delivery.start()
        assert entered.wait(timeout=1.0), "normalization should be blocked after admission"

        replacement = FakeSocket()
        with manager._lock:
            manager._sockets[group] = replacement
            manager._socket_generation[group] = old_generation + 1

        release.set()
        delivery.join(timeout=1.0)
        assert not delivery.is_alive()
        assert cache_writes == []
        assert delivered == []
        assert manager.snapshot()["normalized_records_emitted"] == 0
    finally:
        release.set()
        manager.close()


def test_out_of_order_provider_tick_is_rejected_before_cache_and_consumer_fanout(monkeypatch):
    registry = InstrumentRegistry()
    item = descriptor("out-of-order-provider-991")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    received = []
    cache_writes = []
    manager.register_normalized_callback("ordered-owner", received.append)
    monkeypatch.setattr(common_websocket_module, "put_market_data_record", cache_writes.append)
    group = SocketGroup(1, 0)
    try:
        manager.subscribe("ordered-owner", [item.key])
        generation = manager._socket_generation[group]
        newer = {
            "token": item.key.token,
            "exchange_type": 1,
            "ltp": 12000,
            "timestamp_ns": "1792386002000000000",
        }
        older = {
            "token": item.key.token,
            "exchange_type": 1,
            "ltp": 9000,
            "timestamp_ns": "1792386001000000000",
        }

        manager._on_data(group, newer, generation)
        manager._on_data(group, older, generation)

        assert len(received) == 1
        assert received[0].ltp == 120.0
        assert len(cache_writes) == 1
        assert manager._last_tick["ltp"] == 120.0
        assert manager._last_tick["timestamp_ns"] == 1792386002000000000
        assert manager.snapshot()["normalized_records_emitted"] == 1

        manager.unsubscribe("ordered-owner", [item.key])
        assert item.key not in manager._latest_provider_timestamp_ns_by_instrument
    finally:
        manager.close()


def test_retirement_during_normalized_callback_stops_remaining_fanout():
    registry = InstrumentRegistry()
    item = descriptor("retire-during-fanout-991")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    entered = Event()
    release = Event()
    first_received = []
    second_received = []

    def blocking_consumer(record):
        first_received.append(record.instrument.token)
        entered.set()
        assert release.wait(timeout=2.0), "release first consumer after retiring socket"

    manager.register_normalized_callback("first-owner", blocking_consumer)
    manager.register_normalized_callback(
        "second-owner", lambda record: second_received.append(record.instrument.token)
    )
    manager.subscribe("first-owner", [item.key])
    manager.subscribe("second-owner", [item.key])
    group = SocketGroup(1, 0)
    try:
        generation = manager._socket_generation[group]
        delivery = Thread(
            target=lambda: manager._on_data(group, {
                "token": item.key.token,
                "exchange_type": 1,
                "ltp": 10000,
                "timestamp_ns": "1792386003000000000",
            }),
            daemon=True,
        )
        delivery.start()
        assert entered.wait(timeout=1.0), "first normalized consumer should be in flight"

        replacement = FakeSocket()
        with manager._lock:
            manager._sockets[group] = replacement
            manager._socket_generation[group] = generation + 1

        release.set()
        delivery.join(timeout=1.0)
        assert not delivery.is_alive()
        assert first_received == [item.key.token]
        assert second_received == []
        assert manager.snapshot()["normalized_records_delivered"] == 0
    finally:
        release.set()
        manager.close()


def test_old_recovery_ack_cannot_clear_newer_failure_for_same_socket_lane():
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    group = SocketGroup(3, 1)
    try:
        with manager._lock:
            manager._failure_recovery_pending_groups.add(group)
            manager._failure_recovery_pending_versions[group] = 12

            # A recovery pass that captured version 11 must not acknowledge
            # version 12, even though the set contains the same SocketGroup.
            manager._acknowledge_pending_failure_locked(group, 11)

            assert manager._failure_recovery_pending_groups == {group}
            assert manager._failure_recovery_pending_versions == {group: 12}

            manager._acknowledge_pending_failure_locked(group, 12)
            assert manager._failure_recovery_pending_groups == set()
            assert manager._failure_recovery_pending_versions == {}
    finally:
        manager.close()


def test_old_generation_completion_cannot_clear_newer_same_lane_failure():
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    group = SocketGroup(3, 2)
    try:
        with manager._lock:
            manager._failure_recovery_groups.add(group)
            manager._failure_recovery_generation_by_group[group] = 40

            # The lane has already been recreated and failed again. A delayed
            # completion for generation 40 must not clear generation 41.
            manager._failure_recovery_generation_by_group[group] = 41
            manager._clear_failure_recovery_group_locked(group, 40)

            assert manager._failure_recovery_groups == {group}
            assert manager._failure_recovery_generation_by_group == {group: 41}

            manager._clear_failure_recovery_group_locked(group, 41)
            assert manager._failure_recovery_groups == set()
            assert manager._failure_recovery_generation_by_group == {}
    finally:
        manager.close()


def test_new_generation_failure_is_not_suppressed_by_prior_lane_recovery_marker():
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    callbacks = []
    captured = Event()

    def capture_close(_socket, **kwargs):
        callbacks.append(kwargs["on_finished"])
        captured.set()
        return Thread()

    manager._close_socket_tracked = capture_close
    item = descriptor("same-lane-successive-failures")
    manager.registry.register(item)
    manager.register_callback("successive-failure-owner", lambda _message: None)
    manager.subscribe("successive-failure-owner", [item.key])
    group = SocketGroup(1, 0)
    try:
        first_socket = manager._sockets[group]
        first_generation = manager._socket_generation[group]
        manager._schedule_socket_failure_recovery(
            group, first_socket, first_generation, "first generation failure"
        )
        assert captured.wait(timeout=1.0), "first failed transport should be retired"

        replacement = FakeSocket()
        with manager._lock:
            manager._sockets[group] = replacement
            manager._socket_generation[group] = first_generation + 1
            manager._socket_tokens[group] = {(1, item.key.token)}

        manager._schedule_socket_failure_recovery(
            group, replacement, first_generation + 1, "replacement generation failed"
        )

        assert len(callbacks) == 2, "the replacement generation must get its own close completion"
        assert manager._failure_recovery_generation_by_group[group] == first_generation + 1
        assert manager._failure_recovery_pending_groups == {group}
        assert manager._failure_recovery_pending_versions[group] == 1
    finally:
        manager.close()

def test_rejected_affinity_subscribe_rolls_back_only_the_attempted_consumer():
    registry = InstrumentRegistry()
    item = descriptor("capacity-rollback-991")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._ensure_recovery_supervisor = lambda: None
    manager._reconcile = lambda: None

    manager.subscribe("existing-owner", [item.key], mode=1)
    manager.subscribe("other-owner", [item.key], mode=3)
    before = registry.snapshot_consumer("existing-owner")

    def reject_reconcile():
        raise SubscriptionPlanRejected("global WebSocket limit exceeded")

    manager._reconcile = reject_reconcile
    try:
        manager.subscribe("existing-owner", [item.key], mode=2)
    except ValueError as exc:
        assert "global WebSocket limit" in str(exc)
    else:
        raise AssertionError("capacity rejection must propagate")

    assert registry.snapshot_consumer("existing-owner") == before == {item.key: 1}
    shared = registry.subscriptions()[0]
    assert shared.consumers == frozenset({"existing-owner", "other-owner"})
    assert shared.mode == 3


def test_raw_callback_latency_metrics_preserve_shared_callable_deduplication():
    registry = InstrumentRegistry()
    item = descriptor("callback-metrics-raw-991")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    seen = []

    def shared_callback(message):
        seen.append(message["token"])

    manager.register_callback("consumer-a", shared_callback)
    manager.register_callback("consumer-b", shared_callback)
    try:
        manager.subscribe("consumer-a", [item.key])
        manager.subscribe("consumer-b", [item.key])
        manager._on_data(SocketGroup(1, 0), {"token": item.key.token, "exchange_type": 1, "ltp": 10000})

        snapshot = manager.snapshot()
        assert seen == [item.key.token]
        metrics = snapshot["consumer_callback_metrics"]["consumer-a|consumer-b"]["raw"]
        assert metrics["attempts"] == 1
        assert metrics["successes"] == 1
        assert metrics["errors"] == 0
        assert metrics["duration_total_ns"] >= metrics["duration_max_ns"] >= 0
    finally:
        manager.close()


def test_connect_worker_start_failure_releases_generation_admission(monkeypatch):
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    group = SocketGroup(1, 0)
    socket = FakeSocket()
    generation = 7
    with manager._lock:
        manager._sockets[group] = socket
        manager._socket_tokens[group] = {(1, "101")}
        manager._socket_generation[group] = generation
        manager._socket_generation_counter[group] = generation

    original_thread = common_websocket_module.Thread

    class BrokenThread:
        def __init__(self, *args, **kwargs):
            self.name = kwargs.get("name", "broken-thread")

        def start(self):
            raise RuntimeError("thread quota exhausted")

    monkeypatch.setattr(common_websocket_module, "Thread", BrokenThread)
    try:
        try:
            manager._start_socket_connect(
                socket=socket,
                group=group,
                pairs={(1, "101")},
                subscriptions={1: ["101"]},
                generation=generation,
            )
        except RuntimeError as exc:
            assert "connect worker" in str(exc)
            assert "thread quota exhausted" in str(exc)
        else:
            raise AssertionError("connect worker start failure must propagate")
    finally:
        monkeypatch.setattr(common_websocket_module, "Thread", original_thread)

    with manager._lock:
        assert manager._connect_pending_generation.get(group) is None
        assert manager._connect_started_generation.get(group) is None
        assert (group, generation) not in manager._connect_retirement_claims
        assert manager._sockets[group] is socket
        assert manager._last_connect_failure["error_type"] == "RuntimeError"
        assert "thread quota exhausted" in manager._last_connect_failure["error"]
    manager.close()


def test_socket_operation_worker_start_failure_releases_inflight_reservation(monkeypatch):
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    group = SocketGroup(1, 0)
    socket = FakeSocket()
    called = []
    original_thread = common_websocket_module.Thread

    class BrokenThread:
        def __init__(self, *args, **kwargs):
            self.name = kwargs.get("name", "broken-thread")

        def start(self):
            raise RuntimeError("thread quota exhausted")

    monkeypatch.setattr(common_websocket_module, "Thread", BrokenThread)
    try:
        try:
            manager._run_socket_operation_bounded(
                socket=socket,
                group=group,
                operation=lambda: called.append("sent"),
                operation_name="subscribe",
            )
        except RuntimeError as exc:
            assert "subscribe worker" in str(exc)
            assert "thread quota exhausted" in str(exc)
        else:
            raise AssertionError("operation worker start failure must propagate")
    finally:
        monkeypatch.setattr(common_websocket_module, "Thread", original_thread)

    assert called == [], "the broker operation must not run without its worker"
    assert manager._socket_operation_workers == {}
    assert manager._socket_operation_events == {}
    assert manager._socket_operation_worker_failures == 1
    assert manager._failure_recovery_pending_groups == {group}
    assert manager._failure_recovery_pending_versions[group] == 1

    # The failed spawn must not poison the shard's next operation admission.
    manager._run_socket_operation_bounded(
        socket=socket,
        group=group,
        operation=lambda: called.append("retry"),
        operation_name="subscribe",
    )
    assert called == ["retry"]
    assert manager._socket_operation_workers == {}
    manager.close()


def test_recovery_supervisor_worker_start_failure_releases_retry_slot(monkeypatch):
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    original_thread = common_websocket_module.Thread

    class BrokenThread:
        def __init__(self, *args, **kwargs):
            self.name = kwargs.get("name", "broken-recovery")

        def start(self):
            raise RuntimeError("thread quota exhausted")

    monkeypatch.setattr(common_websocket_module, "Thread", BrokenThread)
    manager._ensure_recovery_supervisor()

    assert manager._recovery_thread is None
    assert manager._recovery_stop.is_set()
    assert manager._recovery_backoff_errors == 1
    assert "recovery supervisor start failed" in manager._recovery_backoff_last_error

    # Once thread capacity returns, the same manager can start its supervisor.
    monkeypatch.setattr(common_websocket_module, "Thread", original_thread)
    manager._ensure_recovery_supervisor()
    assert manager._recovery_thread is not None
    assert manager._recovery_thread.is_alive()
    recovery_thread = manager._recovery_thread
    manager.close()
    assert not recovery_thread.is_alive()


def test_failure_recovery_worker_start_failure_is_retried_by_supervisor(monkeypatch):
    registry = InstrumentRegistry()
    item = descriptor("failure-recovery-worker-start")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._ensure_recovery_supervisor = lambda: None
    original_thread = common_websocket_module.Thread
    try:
        manager.subscribe("failure-recovery-test", [item.key])
        group = SocketGroup(1, 0)
        socket = manager._sockets[group]
        generation = manager._socket_generation[group]

        class BrokenWorker:
            def start(self):
                raise RuntimeError("thread quota exhausted")

        def selective_thread(*args, **kwargs):
            if str(kwargs.get("name", "")).startswith("common-ws-failure-recovery-"):
                return BrokenWorker()
            return original_thread(*args, **kwargs)

        monkeypatch.setattr(common_websocket_module, "Thread", selective_thread)
        manager._schedule_socket_failure_recovery(
            group, socket, generation, "simulated failure under thread pressure"
        )

        with manager._lock:
            assert manager._failure_recovery_worker_active is False
            assert group in manager._failure_recovery_pending_groups
            assert group in manager._failure_recovery_pending_transports
            assert manager._failure_recovery_pending_transports[group]["close_scheduled"] is False
        assert socket.closed is False, "the failed worker must not pretend the socket was retired"

        # Once worker creation is available again, the supervisor retry path
        # must close the retained socket and run the normal recovery completion.
        monkeypatch.setattr(common_websocket_module, "Thread", original_thread)
        manager._retry_pending_failure_transport_closes()
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            with manager._lock:
                pending = group in manager._failure_recovery_pending_transports
            if socket.closed and not pending:
                break
            time.sleep(0.01)

        assert socket.closed is True
        with manager._lock:
            assert group not in manager._failure_recovery_pending_transports
            assert manager._failure_recovery_worker_active is False
    finally:
        monkeypatch.setattr(common_websocket_module, "Thread", original_thread)
        manager.close()


def test_retired_transport_watcher_start_failure_is_retried(monkeypatch):
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    socket = FakeSocket()
    group = SocketGroup(1, 0)
    finished = Event()
    original_thread = common_websocket_module.Thread
    try:
        class BrokenWatcher:
            def start(self):
                raise RuntimeError("thread quota exhausted")

        def selective_thread(*args, **kwargs):
            if str(kwargs.get("name", "")).startswith("common-ws-retire-watch-"):
                return BrokenWatcher()
            return original_thread(*args, **kwargs)

        monkeypatch.setattr(common_websocket_module, "Thread", selective_thread)
        manager._close_socket_tracked(
            socket,
            group=group,
            generation=17,
            reason="watcher_spawn_failure",
            on_finished=finished.set,
            timeout=0.2,
        )

        with manager._lock:
            assert len(manager._retired_transports) == 1
            assert len(manager._retired_transport_watch_pending) == 1
        assert finished.is_set() is False

        # The close worker can finish, but its retired-session fence is not
        # released until a watcher is successfully started and observes exit.
        monkeypatch.setattr(common_websocket_module, "Thread", original_thread)
        manager._retry_pending_retired_transport_watchers()
        assert finished.wait(timeout=1.0)
        with manager._lock:
            assert manager._retired_transports == {}
            assert manager._retired_transport_watch_pending == {}
    finally:
        monkeypatch.setattr(common_websocket_module, "Thread", original_thread)
        manager.close()


def test_retired_socket_close_worker_start_failure_keeps_fence_and_retries(monkeypatch):
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    group = SocketGroup(1, 0)
    socket = FakeSocket()
    generation = 23
    finished = Event()
    original_thread = common_websocket_module.Thread
    with manager._lock:
        manager._connect_pending_generation[group] = generation

    class BrokenCloseWorker:
        def __init__(self, *args, **kwargs):
            self.name = kwargs.get("name", "broken-close")

        def start(self):
            raise RuntimeError("thread quota exhausted")

    def selective_thread(*args, **kwargs):
        if str(kwargs.get("name", "")).startswith("common-ws-close"):
            return BrokenCloseWorker(*args, **kwargs)
        return original_thread(*args, **kwargs)

    try:
        monkeypatch.setattr(common_websocket_module, "Thread", selective_thread)
        manager._close_socket_tracked(
            socket,
            group=group,
            generation=generation,
            reason="close_worker_spawn_failure",
            on_finished=finished.set,
            timeout=0.1,
        )

        with manager._lock:
            identity = (group, generation)
            assert identity in manager._connect_retirement_claims
            assert len(manager._retired_transports) == 1
            assert len(manager._retired_transport_close_pending) == 1
            assert manager._retired_transports[next(iter(manager._retired_transports))][
                "close_start_pending"
            ] is True
        assert socket.closed is False
        assert finished.is_set() is False

        # Restore worker creation and exercise the same supervisor retry path.
        monkeypatch.setattr(common_websocket_module, "Thread", original_thread)
        manager._retry_pending_retired_transport_closes()
        assert finished.wait(timeout=1.0)
        with manager._lock:
            assert manager._retired_transport_close_pending == {}
            assert manager._retired_transports == {}
        assert socket.closed is True
        assert finished.is_set() is True
    finally:
        monkeypatch.setattr(common_websocket_module, "Thread", original_thread)
        manager.close()


def test_obsolete_socket_close_completion_skips_reconcile_after_shutdown(monkeypatch):
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    manager.close()

    def unexpected_reconcile():
        raise AssertionError("shutdown completion must not reconcile")

    monkeypatch.setattr(manager, "_reconcile", unexpected_reconcile)
    manager._reconcile_after_obsolete_close(SocketGroup(3, 1))



def test_shared_index_manager_does_not_publish_cache_before_durable_admission(monkeypatch):
    from app.market_data.common_strategy_feed import SharedIndexOnlyWebSocketManager
    import app.market_data.shared_index_market_data_state as state_module
    from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState

    registry = InstrumentRegistry()
    item = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "999001"),
        symbol="NIFTY",
        instrument_type="index",
        exchange="NSE",
        segment="NSE",
        underlying="NIFTY",
    )
    registry.register(item)
    manager = SharedIndexOnlyWebSocketManager(registry, socket_factory=FakeSocket)
    writes = []
    monkeypatch.setattr(common_websocket_module, "put_market_data_record", lambda record: writes.append(("manager", record)))
    monkeypatch.setattr(state_module, "put_market_data_record", lambda record: writes.append(("state", record)))
    state = SharedIndexMarketDataState(admit=lambda record: False)
    manager.register_normalized_callback("shared-index-market-data:spot", state.on_record)
    try:
        manager.subscribe("shared-index-market-data:spot", [item.key])
        manager._on_data(SocketGroup(1, 0), {
            "token": item.key.token,
            "exchange_type": 1,
            "ltp": 2450000,
            "timestamp_ns": "1792386000000000000",
        })
        assert writes == []
        assert state.snapshot()["durable_admission_rejected"] == 1
    finally:
        manager.close()


def test_shared_index_manager_publishes_cache_only_after_durable_admission(monkeypatch):
    from app.market_data.common_strategy_feed import SharedIndexOnlyWebSocketManager
    import app.market_data.shared_index_market_data_state as state_module
    from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState

    registry = InstrumentRegistry()
    item = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "999002"),
        symbol="NIFTY",
        instrument_type="index",
        exchange="NSE",
        segment="NSE",
        underlying="NIFTY",
    )
    registry.register(item)
    manager = SharedIndexOnlyWebSocketManager(registry, socket_factory=FakeSocket)
    writes = []
    monkeypatch.setattr(common_websocket_module, "put_market_data_record", lambda record: writes.append(("manager", record)))
    monkeypatch.setattr(state_module, "put_market_data_record", lambda record: writes.append(("state", record)))
    state = SharedIndexMarketDataState(admit=lambda record: True)
    manager.register_normalized_callback("shared-index-market-data:spot", state.on_record)
    try:
        manager.subscribe("shared-index-market-data:spot", [item.key])
        manager._on_data(SocketGroup(1, 0), {
            "token": item.key.token,
            "exchange_type": 1,
            "ltp": 2450000,
            "timestamp_ns": "1792386000000000000",
        })
        assert [owner for owner, _ in writes] == ["state"]
        assert state.snapshot()["accepted_ticks"] == 1
    finally:
        manager.close()


def test_retirement_handoff_counts_established_socket_until_tracked_record_exists():
    manager = CommonWebSocketManager(socket_factory=FakeSocket)
    group = SocketGroup(3, 1)
    release = Event()

    class BlockingCloseSocket(FakeSocket):
        def close(self):
            release.wait(timeout=3.0)
            super().close()

    socket = BlockingCloseSocket()
    generation = 17
    try:
        with manager._lock:
            manager._sockets[group] = socket
            manager._socket_generation[group] = generation
            manager._socket_generation_counter[group] = generation
            manager._retirement_handoff_pending.add(("3:1", generation))
            manager._sockets.pop(group)
            assert manager._broker_session_occupancy_locked() == 1

        worker = manager._close_socket_tracked(
            socket,
            group=group,
            generation=generation,
            reason="established_socket_handoff",
            timeout=0.1,
        )
        with manager._lock:
            assert ("3:1", generation) not in manager._retirement_handoff_pending
            assert any(
                record.get("group") == "3:1" and record.get("generation") == generation
                for record in manager._retired_transports.values()
            )
            assert manager._broker_session_occupancy_locked() == 1
        assert worker.is_alive()
    finally:
        release.set()
        manager.close()


def test_raw_frame_socket_attribution_distinguishes_nifty_and_banknifty_shards():
    registry = InstrumentRegistry()
    nifty = descriptor("99926000", "NSE", "NSE")
    banknifty = descriptor("99926009", "NSE", "NSE")
    registry.register_many([nifty, banknifty])
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._max_tokens_per_socket = 1
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe(
            "iv-skew-flip-spot", [nifty.key, banknifty.key], mode=3,
        )
        manager._on_data(SocketGroup(3, 0), {
            "token": "99926000", "exchange_type": 1, "ltp": 25000,
        })
        manager._on_data(SocketGroup(3, 1), {
            "token": "99926009", "exchange_type": 1, "ltp": 65000,
        })

        snapshot = manager.snapshot()
        assert snapshot["raw_frames_by_socket_instrument"] == {
            "3:0:1:99926000": 1,
            "3:1:1:99926009": 1,
        }
    finally:
        manager.close()


def test_blocked_retired_callback_fences_only_its_own_shard_until_exit():
    registry = InstrumentRegistry()
    items = [descriptor("9101"), descriptor("9102"), descriptor("9103")]
    registry.register_many(items)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket,
                                     async_callback_dispatch=True)
    manager._max_tokens_per_socket = 1
    manager._recovery_interval_seconds = 60.0
    manager._silent_feed_timeout_seconds = 3600.0
    release, entered = Event(), Event()
    first = SocketGroup(1, 0)
    peer = SocketGroup(1, 1)
    third = SocketGroup(1, 2)
    try:
        manager.subscribe("cash", [item.key for item in items])
        assert len(FakeSocket.instances) == 3
        with manager._lock:
            old = manager._sockets[first]
            old_peer = manager._sockets[peer]
            healthy = manager._sockets[third]
            generation = manager._socket_generation[first]
            token = next(iter(manager._socket_tokens[first]))[1]

        def blocked_callback(*_args):
            entered.set()
            release.wait(8.0)

        manager._on_data = blocked_callback
        manager._dispatch_transport_data(first, old, {"token": token, "exchange_type": 1}, generation)
        assert entered.wait(1.0)

        # Model both transports failing together. The first callback cannot
        # retire yet; a sibling callback has no work and must retire normally.
        old.connected = False
        old_peer.connected = False
        manager._reconcile()

        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            manager._reconcile()
            with manager._lock:
                if peer in manager._sockets and manager._sockets[peer] is not old_peer:
                    break
            time.sleep(0.01)

        with manager._lock:
            assert first not in manager._sockets
            assert manager._sockets[peer] is not old_peer
            assert manager._sockets[third] is healthy
            assert manager._has_callback_retirement_for_group_locked(first)
        assert len(FakeSocket.instances) == 4
        # Even repeated recovery passes cannot create another callback
        # generation while the same shard's previous callback is blocked.
        for _ in range(5):
            manager._reconcile()
        assert len(FakeSocket.instances) == 4
        assert manager.snapshot()["callback_retirement_fenced_groups"] == ["1:0"]

        release.set()
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            manager._reconcile()
            with manager._lock:
                if first in manager._sockets:
                    break
            time.sleep(0.01)
        with manager._lock:
            assert manager._sockets[first] is not old
            assert manager._sockets[third] is healthy
        assert len(FakeSocket.instances) == 5
        assert manager.snapshot()["callback_retirement_fenced_groups"] == []
    finally:
        release.set()
        manager.close()


def test_exact_duplicate_rejection_is_neither_delivery_nor_callback_error():
    registry = InstrumentRegistry()
    item = descriptor("callback-duplicate-991")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)

    def callback(record):
        return NormalizedCallbackDisposition.EXACT_DUPLICATE_REJECTED

    try:
        manager.register_normalized_callback("consumer", callback)
        manager.subscribe("consumer", [item.key])
        group = SocketGroup(1, 0)
        before = manager._last_successful_delivery_at.get(group)
        manager._on_data(group, {"token": item.key.token, "exchange_type": 1, "ltp": 10000})
        snapshot = manager.snapshot()
        assert snapshot["normalized_records_emitted"] == 1
        assert snapshot["normalized_records_delivered"] == 0
        assert snapshot["normalized_exact_duplicate_rejections"] == 1
        assert snapshot["normalized_delivery_errors"] == 0
        assert snapshot["delivery_errors"] == 0
        assert manager._last_successful_delivery_at.get(group) == before
        metrics = snapshot["consumer_callback_metrics"]["consumer"]["normalized"]
        assert metrics["attempts"] == 1
        assert metrics["exact_duplicate_rejections"] == 1
        assert metrics["successes"] == metrics["errors"] == 0
    finally:
        manager.close()


def test_explicit_lane_fence_rejection_counts_loss_without_delivery_or_diagnostic_flood(monkeypatch):
    registry = InstrumentRegistry()
    item = descriptor("callback-fence-992")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    events = []
    monkeypatch.setattr("app.market_data.common_websocket.runtime_diagnostics.record", lambda **kwargs: events.append(kwargs))
    try:
        manager.register_normalized_callback("consumer", lambda _record: NormalizedCallbackDisposition.LANE_FENCED_REJECTED)
        manager.subscribe("consumer", [item.key])
        group = SocketGroup(1, 0)
        before = manager._last_successful_delivery_at.get(group)
        for _ in range(5):
            manager._on_data(group, {"token": item.key.token, "exchange_type": 1, "ltp": 10000})
        snapshot = manager.snapshot()
        assert snapshot["normalized_records_delivered"] == 0
        assert snapshot["normalized_lane_fenced_rejections"] == 5
        assert snapshot["normalized_delivery_errors"] == 5
        assert manager._last_successful_delivery_at.get(group) == before
        metrics = snapshot["consumer_callback_metrics"]["consumer"]["normalized"]
        assert metrics["lane_fenced_rejections"] == 5
        assert metrics["errors"] == metrics["successes"] == 0
        assert not [e for e in events if e.get("context", {}).get("event") == "normalized_delivery"]
    finally:
        manager.close()


def test_async_callback_preserves_actual_sdk_ingress_clocks_after_queue_delay():
    registry = InstrumentRegistry()
    item = descriptor("queued-ingress-clock", "NSE", "EQ")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket,
                                     async_callback_dispatch=True)
    manager._recovery_interval_seconds = 60.0
    entered, release, delivered = Event(), Event(), Event()
    received = []
    group = SocketGroup(1, 0)

    def raw_callback(payload):
        if payload["ltp"] == 10000:
            entered.set()
            assert release.wait(2.0)

    def normalized_callback(record):
        received.append(record)
        if len(received) == 2:
            delivered.set()

    manager.register_callback("scanner", raw_callback)
    manager.register_normalized_callback("scanner", normalized_callback)
    try:
        manager.subscribe("scanner", [item.key])
        socket = manager._sockets[group]
        generation = manager._socket_generation[group]
        first = {"token": item.key.token, "exchange_type": 1, "ltp": 10000,
                 "timestamp_ns": "1792386001000000000"}
        second = {**first, "ltp": 10100, "timestamp_ns": "1792386002000000000"}
        manager._dispatch_transport_data(group, socket, first, generation)
        assert entered.wait(1.0)
        start_mono, start_wall = time.monotonic_ns(), time.time_ns()
        manager._dispatch_transport_data(group, socket, second, generation)
        end_mono, end_wall = time.monotonic_ns(), time.time_ns()
        assert len(received) == 0
        release.set()
        assert delivered.wait(2.0)
        assert [record.ltp for record in received] == [100.0, 101.0]
        assert start_mono <= received[1].received_at_monotonic_ns <= end_mono
        assert start_wall <= received[1].received_at_wall_ns <= end_wall
        assert received[1].timestamp_ns == 1792386002000000000
        assert received[1].provider_session_id.endswith(f":1:0:{generation}")
    finally:
        release.set()
        manager.close()



def test_shared_owner_journals_delayed_advancing_sequence_without_regressing_latest(tmp_path):
    from app.market_data.common_strategy_feed import SharedIndexOnlyWebSocketManager
    from app.market_data.shared_index_event_transport import SharedIndexEventTransport, TransportAdmission
    from app.market_data.shared_index_market_data_state import SharedIndexMarketDataState
    from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
    from app.market_data.shared_cache import get_shared_market_data_cache

    registry = InstrumentRegistry()
    item = InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", "delayed-source-481"),
        symbol="NIFTY-FUT", instrument_type="future", exchange="NFO", segment="NFO",
        underlying="NIFTY", expiry="2026-12-29",
    )
    registry.register(item)
    manager = SharedIndexOnlyWebSocketManager(registry, socket_factory=FakeSocket)
    manager._recovery_interval_seconds = 60.0
    journal = SharedIndexObservationJournal(str(tmp_path / "delayed.sqlite3"),
                                             spool_path=str(tmp_path / "delayed.spool"))
    state = SharedIndexMarketDataState(admit=journal.admit_with_sequence)
    transport = SharedIndexEventTransport(lambda event: state.begin_record(event.record), keyed_dispatch=True)
    cache = get_shared_market_data_cache()
    cache.delete(item.key.value)
    outcomes = []
    consumer = "shared-index-market-data:futures"

    def sink(record):
        outcome = transport.enqueue_result(record)
        outcomes.append(outcome)
        if outcome is TransportAdmission.EXACT_DUPLICATE_REJECTED:
            return NormalizedCallbackDisposition.EXACT_DUPLICATE_REJECTED
        if outcome is not TransportAdmission.ACCEPTED:
            raise RuntimeError("sequence or lane rejected")

    manager.register_normalized_callback(consumer, sink)
    journal.start()
    transport.start()
    try:
        manager.subscribe(consumer, [item.key], mode=3)
        group = next(group for group, tokens in manager._socket_tokens.items() if (2, item.key.token) in tokens)
        generation = manager._socket_generation[group]
        newer = {"token": item.key.token, "exchange_type": 2, "ltp": 12000,
                 "timestamp_ns": "1792386002000000000", "sequence_number": 10}
        delayed = {**newer, "ltp": 11000, "timestamp_ns": "1792386001000000000",
                   "sequence_number": 11}
        manager._on_data(group, newer, generation)
        manager._on_data(group, delayed, generation)
        manager._on_data(group, delayed.copy(), generation)
        manager._on_data(group, {**delayed, "sequence_number": 9}, generation)
        assert outcomes == [TransportAdmission.ACCEPTED, TransportAdmission.ACCEPTED,
                            TransportAdmission.EXACT_DUPLICATE_REJECTED, TransportAdmission.REJECTED]
        deadline = time.monotonic() + 3
        while journal.recorder_snapshot()["sqlite_committed"] != 2 and time.monotonic() < deadline:
            time.sleep(.005)
        assert journal.recorder_snapshot()["sqlite_committed"] == 2
        assert state.snapshot()["delayed_ticks_processed"] == 1
        assert state.latest(item.key.value).timestamp_ns == 1792386002000000000
        assert cache.get(item.key.value)["timestamp_ns"] == 1792386002000000000
        assert manager._last_tick["timestamp_ns"] == 1792386002000000000
        rows = journal.replay_arrivals_page(instrument=item.key.value, after_sequence=0)["events"]
        assert [row.timestamp_ns for row in rows] == [1792386002000000000, 1792386001000000000]
        assert manager.snapshot()["normalized_delayed_source_records"] == 3
        assert transport.snapshot()["lanes"]["futures"]["provider_sequence_out_of_order_rejected"] == 1
    finally:
        manager.close()
        transport.stop(timeout=2.0)
        journal.close()
        cache.delete(item.key.value)


def test_queued_connect_waiting_for_shared_admission_is_not_evicted_before_admission():
    registry = InstrumentRegistry()
    item = descriptor("101")
    registry.register(item)
    FakeSocket.instances.clear()
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._connect_call_wait_seconds = 0.05
    manager._connect_timeout_seconds = 1.0
    manager._recovery_interval_seconds = 60.0
    hold_admission = Event()
    release_admission = Event()

    def blocker():
        with common_websocket_module._SHARED_BROKER_CONNECT_ADMISSION_LOCK:
            hold_admission.set()
            release_admission.wait(timeout=3.0)

    blocker_thread = Thread(target=blocker, daemon=True)
    blocker_thread.start()
    assert hold_admission.wait(timeout=2.0)
    try:
        manager.subscribe("cash", [item.key])
        assert len(FakeSocket.instances) == 1
        queued_socket = FakeSocket.instances[0]
        group = SocketGroup(1, 0)
        with manager._lock:
            manager._socket_created_at[group] -= 2.0
            assert (group, manager._socket_generation[group]) not in manager._connect_admission_granted_at

        # Exceeded _connect_timeout_seconds while still queued for shared admission: must NOT evict.
        assert manager.recover_disconnected(min_age_seconds=0.0) == 0
        assert queued_socket.closed is False

        release_admission.set()
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not queued_socket.connected:
            time.sleep(0.02)
        assert queued_socket.connected is True
        with manager._lock:
            assert (group, manager._socket_generation[group]) in manager._connect_admission_granted_at
    finally:
        release_admission.set()
        blocker_thread.join(timeout=3.0)
        manager.close()


def test_control_rejection_frame_triggers_socket_failure_recovery(monkeypatch):
    registry = InstrumentRegistry()
    item = descriptor("101")
    registry.register(item)

    class ControlMarketSocket(MarketDataWebSocket):
        def __init__(self):
            super().__init__(auth=None, auto_reconnect=False)
            self.closed_calls = 0

        def connect(self, **kwargs):
            with self._lock:
                self.on_data = kwargs.get("on_data")
                self.on_failure = kwargs.get("on_failure")
                self.on_control_message = kwargs.get("on_control_message")
                self._connected = True
                self._connecting = False

        def close(self):
            with self._lock:
                self._connected = False
                self._connecting = False
                self.closed_calls += 1

    manager = CommonWebSocketManager(registry, socket_factory=ControlMarketSocket)
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("cash", [item.key])
        group = SocketGroup(1, 0)
        with manager._lock:
            sock = manager._sockets[group]
            gen = manager._socket_generation[group]
        assert sock.on_control_message is not None

        sock.on_control_message({
            "correlationID": "abc1234567",
            "errorCode": "E1002",
            "errorMessage": "Subscription Limit Exceeded",
        })

        with manager._lock:
            pending = manager._socket_failure_callback_pending.get(group)
        assert pending is not None
        assert pending[0] is sock
        assert pending[1] == gen
        assert "BROKER_SUBSCRIPTION_REJECTED:E1002" in pending[2]
    finally:
        manager.close()


def test_futures_shard_3_2_silent_recovery_isolates_spot_shards_and_recovers_futures():
    registry = InstrumentRegistry()
    nifty_spot = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "26000"),
        symbol="NIFTY",
        instrument_type="index",
        exchange="NSE",
        segment="NSE",
        underlying="NIFTY",
    )
    bank_spot = InstrumentDescriptor(
        key=InstrumentKey("NSE", "NSE", "26009"),
        symbol="BANKNIFTY",
        instrument_type="index",
        exchange="NSE",
        segment="NSE",
        underlying="BANKNIFTY",
    )
    nifty_fut = InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", "55001"),
        symbol="NIFTY30DEC26FUT",
        instrument_type="future",
        exchange="NFO",
        segment="NFO",
        expiry="2026-12-30",
        underlying="NIFTY",
    )
    bank_fut = InstrumentDescriptor(
        key=InstrumentKey("NFO", "NFO", "55002"),
        symbol="BANKNIFTY30DEC26FUT",
        instrument_type="future",
        exchange="NFO",
        segment="NFO",
        expiry="2026-12-30",
        underlying="BANKNIFTY",
    )
    registry.register_many([nifty_spot, bank_spot, nifty_fut, bank_fut])

    class ShardSocket:
        def __init__(self):
            self.connected = False
            self.connecting = False
            self.on_data = None
            self.on_failure = None
            self.closed = False

        def connect(self, **kwargs):
            self.on_data = kwargs.get("on_data")
            self.on_failure = kwargs.get("on_failure")
            self.connected = True
            self.connecting = False

        def subscribe_groups(self, *_args, **_kwargs):
            return None

        def unsubscribe_groups(self, *_args, **_kwargs):
            return None

        def close(self):
            self.connected = False
            self.closed = True

    manager = CommonWebSocketManager(registry, socket_factory=ShardSocket)
    manager._recovery_interval_seconds = 60.0
    try:
        manager.subscribe("spot", [nifty_spot.key, bank_spot.key], mode=3)
        manager.subscribe("futures", [nifty_fut.key, bank_fut.key], mode=3)
        g0, g1, g2 = SocketGroup(3, 0), SocketGroup(3, 1), SocketGroup(3, 2)
        with manager._lock:
            s0, s1, s2 = manager._sockets[g0], manager._sockets[g1], manager._sockets[g2]
            gen0, gen1, gen2 = manager._socket_generation[g0], manager._socket_generation[g1], manager._socket_generation[g2]
            now = time.monotonic()
            # Keep Spot shards 3:0 and 3:1 fresh while Futures shard 3:2 is silent.
            manager._socket_created_at[g0] = now - 20.0
            manager._socket_created_at[g1] = now - 20.0
            manager._socket_created_at[g2] = now - 20.0
            manager._last_raw_frame_at_by_group[g0] = now
            manager._last_raw_frame_at_by_group[g1] = now
            manager._last_raw_frame_at_by_exchange_type[(g0, 1)] = now
            manager._last_raw_frame_at_by_exchange_type[(g1, 1)] = now
            manager._last_raw_frame_at_by_group[g2] = now - 20.0
            manager._last_raw_frame_at_by_exchange_type[(g2, 2)] = now - 20.0
            if manager._async_callback_dispatch:
                manager._async_ingress_by_group[g0] = (gen0, now)
                manager._async_ingress_by_group[g1] = (gen1, now)
                manager._async_ingress_by_exchange[(g0, 1)] = (gen0, now)
                manager._async_ingress_by_exchange[(g1, 1)] = (gen1, now)
                manager._async_ingress_by_group[g2] = (gen2, now - 20.0)
                manager._async_ingress_by_exchange[(g2, 2)] = (gen2, now - 20.0)

        recovered = manager.recover_disconnected(min_age_seconds=0.0, silent_age_seconds=5.0)
        assert recovered == 1
        assert s2.closed is True
        assert s0.closed is False and s1.closed is False

        with manager._lock:
            assert manager._sockets[g0] is s0 and manager._socket_generation[g0] == gen0
            assert manager._sockets[g1] is s1 and manager._socket_generation[g1] == gen1
            assert manager._sockets[g2] is not s2 and manager._socket_generation[g2] > gen2
    finally:
        manager.close()


def test_token_only_frame_cannot_cross_socket_shard_or_refresh_exchange_liveness():
    registry = InstrumentRegistry()
    first, second = descriptor("1001"), descriptor("1002")
    registry.register_many([first, second])
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    manager._max_tokens_per_socket = 1
    seen = []
    manager.register_callback("first", lambda message: seen.append("first"))
    manager.register_callback("second", lambda message: seen.append("second"))
    try:
        manager.subscribe("first", [first.key])
        manager.subscribe("second", [second.key])
        group = next(g for g, routes in manager._route_index.items() if (1, first.key.token) in routes)
        sibling = next(g for g, routes in manager._route_index.items() if (1, second.key.token) in routes)
        assert group != sibling
        before = manager._last_raw_frame_at_by_exchange_type.get((group, 1))
        before_delivery = manager._last_successful_delivery_at.get(group)
        manager._on_data(group, {"token": second.key.token, "ltp": 100})
        assert manager._last_raw_frame_at_by_exchange_type.get((group, 1)) == before
        manager._on_data(group, {"token": second.key.token, "exchange_type": 1, "ltp": 100})
        assert not seen
        # Explicit exchange identity proves raw transport only, not routing.
        assert manager._last_raw_frame_at_by_exchange_type.get((group, 1)) is not None
        assert manager._last_successful_delivery_at.get(group) == before_delivery
        snapshot = manager.snapshot()
        assert snapshot["wrong_group_token_frames"] == 1
        assert snapshot["unmatched_frames"] == 2
        manager._on_data(sibling, {"token": second.key.token, "ltp": 100})
        assert seen == ["second"]
    finally:
        manager.close()


def test_inactive_owner_rejection_does_not_report_success_or_notify_observers():
    registry = InstrumentRegistry()
    item = descriptor("inactive-owner-993")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    observed = []
    try:
        manager.register_normalized_callback(
            "consumer", lambda record: NormalizedCallbackDisposition.OWNER_INACTIVE_REJECTED
        )
        manager.register_normalized_observer("consumer", lambda *args: observed.append(args))
        manager.subscribe("consumer", [item.key])
        group = SocketGroup(1, 0)
        before = manager._last_successful_delivery_at.get(group)
        manager._on_data(group, {"token": item.key.token, "exchange_type": 1, "ltp": 10000})
        snapshot = manager.snapshot()
        assert snapshot["normalized_records_emitted"] == 1
        assert snapshot["normalized_records_delivered"] == 0
        assert snapshot["normalized_owner_inactive_rejections"] == 1
        assert snapshot["delivery_errors"] == 0
        assert manager._last_successful_delivery_at.get(group) == before
        assert not observed
        metrics = snapshot["consumer_callback_metrics"]["consumer"]["normalized"]
        assert metrics["owner_inactive_rejections"] == 1
        assert metrics["successes"] == metrics["errors"] == 0
    finally:
        manager.close()


def test_delivery_progress_does_not_treat_socket_creation_as_a_frame():
    registry = InstrumentRegistry()
    item = descriptor("progress-1")
    registry.register(item)
    manager = CommonWebSocketManager(registry, socket_factory=FakeSocket)
    try:
        manager.register_normalized_callback("consumer", lambda record: NormalizedCallbackDisposition.OWNER_INACTIVE_REJECTED)
        manager.subscribe("consumer", [item.key])
        group = SocketGroup(1, 0)
        first = manager.health_snapshot()["socket_delivery_progress_by_group"]["1:0"]
        assert first["raw_frame_age_seconds"] is None
        assert first["callback_delivery_age_seconds"] is None
        manager._on_data(group, {"token": item.key.token, "exchange_type": 1, "ltp": 10000})
        for snapshot in (manager.health_snapshot(), manager.snapshot()):
            rejected = snapshot["socket_delivery_progress_by_group"]["1:0"]
            assert rejected["generation"] == first["generation"]
            assert rejected["raw_frame_age_seconds"] is not None
            assert rejected["routed_frame_age_seconds"] is not None
            assert rejected["callback_delivery_age_seconds"] is None
        manager.register_normalized_callback("consumer", lambda record: None)
        manager._on_data(group, {"token": item.key.token, "exchange_type": 1, "ltp": 10000})
        assert manager.health_snapshot()["socket_delivery_progress_by_group"]["1:0"]["callback_delivery_age_seconds"] is not None
    finally:
        manager.close()
