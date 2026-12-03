import os
import socket
import threading
import time

import pytest

from app.analytics.service import AnalyticsUnixService
from app.analytics.unix_ipc import UnixAnalyticsClient, UnixAnalyticsServer


pytestmark = pytest.mark.skipif(
    not hasattr(socket, "SOCK_SEQPACKET") or not hasattr(socket, "SO_PEERCRED"),
    reason="Linux AF_UNIX SOCK_SEQPACKET/SO_PEERCRED required",
)


def _wait_for(predicate, timeout=2.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.005)
    return bool(predicate())


def _start_service(tmp_path, handler, *, capacity=8, shutdown_timeout=2):
    socket_path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(
        str(socket_path),
        allowed_client_uid=os.getuid(),
        max_message_bytes=4096,
    )
    service = AnalyticsUnixService(
        server,
        handler,
        queue_capacity=capacity,
        shutdown_timeout_seconds=shutdown_timeout,
    )
    stop_event = threading.Event()
    errors = []

    def run():
        try:
            service.serve(stop_event)
        except BaseException as exc:
            errors.append(exc)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    assert _wait_for(socket_path.exists), "service did not create its socket"
    client = UnixAnalyticsClient(
        str(socket_path),
        expected_server_uid=os.getuid(),
        max_message_bytes=4096,
    )
    return service, stop_event, thread, client, errors


def test_standalone_service_executes_handler_and_gracefully_drains(tmp_path):
    handled = []
    service, stop_event, thread, client, errors = _start_service(
        tmp_path, lambda payload: handled.append(payload)
    )
    try:
        job_id = client.submit({"contract": "NIFTY-WEEKLY-CE", "sequence": 9})
        assert job_id is not None
        assert _wait_for(lambda: service.snapshot()["processed"] == 1)
        assert handled == [{"contract": "NIFTY-WEEKLY-CE", "sequence": 9}]
    finally:
        stop_event.set()
        thread.join(timeout=3)

    assert not thread.is_alive()
    assert errors == []
    snapshot = service.snapshot()
    assert snapshot["processed"] == 1
    assert snapshot["handler_failures"] == 0
    assert snapshot["queue_depth"] == 0


def test_standalone_service_rejects_full_queue_without_producer_ack(tmp_path):
    handler_started = threading.Event()
    release_handler = threading.Event()
    handled = []

    def blocking_handler(payload):
        handler_started.set()
        release_handler.wait(timeout=3)
        handled.append(payload)

    service, stop_event, thread, client, errors = _start_service(
        tmp_path, blocking_handler, capacity=1
    )
    try:
        # The first packet enters the handler, which is deliberately held.
        first = client.submit({"n": 1})
        assert first is not None
        assert handler_started.wait(timeout=2)

        # One additional packet occupies the sole waiting queue slot.
        second = client.submit({"n": 2})
        assert second is not None
        assert _wait_for(lambda: service.snapshot()["queue_depth"] == 1)

        # The producer only knows the kernel accepted this packet. The service
        # later rejects it because its bounded application queue is full.
        third = client.submit({"n": 3})
        assert third is not None
        assert _wait_for(lambda: service.snapshot()["rejected_full"] == 1)
        assert service.snapshot()["admitted"] == 2
    finally:
        release_handler.set()
        assert _wait_for(lambda: service.snapshot()["processed"] == 2)
        stop_event.set()
        thread.join(timeout=3)

    assert not thread.is_alive()
    assert errors == []
    assert handled == [{"n": 1}, {"n": 2}]
    snapshot = service.snapshot()
    assert snapshot["received"] == 3
    assert snapshot["admitted"] == 2
    assert snapshot["rejected_full"] == 1
    assert snapshot["queue_high_watermark"] == 1
    assert snapshot["processed"] == 2
    assert snapshot["handler_duration_ns_total"] >= snapshot["handler_duration_ns_max"] > 0


def test_standalone_service_counts_handler_failures_and_keeps_worker_alive(tmp_path):
    handled = []

    def handler(payload):
        if payload["n"] == 1:
            raise RuntimeError("synthetic handler failure")
        handled.append(payload["n"])

    service, stop_event, thread, client, errors = _start_service(tmp_path, handler)
    try:
        assert client.submit({"n": 1}) is not None
        assert client.submit({"n": 2}) is not None
        assert _wait_for(
            lambda: service.snapshot()["handler_failures"] == 1
            and service.snapshot()["processed"] == 1
        )
    finally:
        stop_event.set()
        thread.join(timeout=3)

    assert not thread.is_alive()
    assert errors == []
    assert handled == [2]
    snapshot = service.snapshot()
    assert snapshot["handler_failures"] == 1
    assert snapshot["handler_duration_ns_total"] >= snapshot["handler_duration_ns_max"] > 0



def test_standalone_service_shutdown_deadline_is_bounded_for_stuck_handler(tmp_path):
    handler_started = threading.Event()
    release_handler = threading.Event()

    def stuck_handler(payload):
        handler_started.set()
        release_handler.wait(timeout=3)

    service, stop_event, thread, client, errors = _start_service(
        tmp_path, stuck_handler, shutdown_timeout=0.05
    )
    assert client.submit({"job": "stuck"}) is not None
    assert handler_started.wait(timeout=2)

    started = time.monotonic()
    stop_event.set()
    thread.join(timeout=1)
    elapsed = time.monotonic() - started

    try:
        assert not thread.is_alive()
        assert errors == []
        assert elapsed < 0.5
        assert service.snapshot()["processed"] == 0
    finally:
        release_handler.set()


def test_service_configuration_requires_explicit_allowed_producer_uid(monkeypatch):
    from app.analytics.service import build_service_from_environment

    monkeypatch.setenv("ANALYTICS_SOCKET_PATH", "/tmp/analytics-test.sock")
    monkeypatch.setenv("ANALYTICS_HANDLER", "builtins:len")
    monkeypatch.delenv("ANALYTICS_ALLOWED_CLIENT_UID", raising=False)
    with pytest.raises(ValueError, match="ANALYTICS_ALLOWED_CLIENT_UID"):
        build_service_from_environment()


def test_service_configuration_parses_restrictive_socket_and_queue_budgets(monkeypatch):
    from app.analytics.service import build_service_from_environment

    monkeypatch.setenv("ANALYTICS_SOCKET_PATH", "/tmp/analytics-test.sock")
    monkeypatch.setenv("ANALYTICS_HANDLER", "builtins:len")
    monkeypatch.setenv("ANALYTICS_ALLOWED_CLIENT_UID", str(os.getuid()))
    monkeypatch.setenv("ANALYTICS_MAX_MESSAGE_BYTES", "4096")
    monkeypatch.setenv("ANALYTICS_QUEUE_CAPACITY", "3")
    monkeypatch.setenv("ANALYTICS_SOCKET_MODE", "660")
    monkeypatch.setenv("ANALYTICS_SHUTDOWN_TIMEOUT_SECONDS", "2.5")

    service = build_service_from_environment()
    assert service.server.allowed_client_uid == os.getuid()
    assert service.server.max_message_bytes == 4096
    assert service.server.socket_mode == 0o660
    assert service.ingress.snapshot()["queue_capacity"] == 3
    assert service.shutdown_timeout_seconds == 2.5


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf"), True])
def test_service_rejects_invalid_graceful_shutdown_timeout(tmp_path, timeout):
    server = UnixAnalyticsServer(
        str(tmp_path / "analytics.sock"),
        allowed_client_uid=os.getuid(),
    )
    with pytest.raises(ValueError, match="finite and positive"):
        AnalyticsUnixService(server, lambda payload: None, shutdown_timeout_seconds=timeout)


def test_read_only_host_verifier_script_is_valid_python():
    from pathlib import Path

    script = Path(__file__).resolve().parents[2] / "scripts" / "verify_analytics_service_isolation.py"
    source = script.read_text(encoding="utf-8")
    compile(source, str(script), "exec")
    assert "systemctl" in source
    assert "SO_PEERCRED" in source
    assert "cpu.max" in source
    assert "memory.max" in source
    assert "os.geteuid() != 0" in source
    assert "producer_groups" in source
    assert "private network namespace differs from host" in source
