from __future__ import annotations

import os
import socket
import threading
import time

import pytest

from app.analytics.isolated_process_supervisor import (
    AnalyticsProcessBudget,
    IsolatedAnalyticsProcessSupervisor,
)
from app.analytics.service import AnalyticsUnixService
from app.analytics.unix_ipc import UnixAnalyticsClient, UnixAnalyticsServer


pytestmark = pytest.mark.skipif(
    not hasattr(socket, "SOCK_SEQPACKET") or not hasattr(socket, "SO_PEERCRED"),
    reason="Linux AF_UNIX SOCK_SEQPACKET/SO_PEERCRED required",
)


def _wait_for(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return bool(predicate())


def _start_service(tmp_path, *, capacity=8, shutdown_timeout=2):
    socket_path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(
        str(socket_path),
        allowed_client_uid=os.getuid(),
        max_message_bytes=4096,
    )
    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:len",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=capacity,
            result_capacity=capacity,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=10,
            restart_limit=0,
            shutdown_timeout_seconds=shutdown_timeout,
            max_payload_bytes=2048,
            max_result_bytes=4096,
        ),
    )
    service = AnalyticsUnixService(
        server, supervisor, shutdown_timeout_seconds=shutdown_timeout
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
        str(socket_path), expected_server_uid=os.getuid(), max_message_bytes=4096
    )
    return service, stop_event, thread, client, errors


def test_unix_service_routes_ingress_to_supervised_child_and_drains(tmp_path):
    service, stop_event, thread, client, errors = _start_service(tmp_path)
    try:
        job_id = client.submit({"contract": "NIFTY-WEEKLY-CE", "sequence": 9})
        assert job_id is not None
        assert _wait_for(lambda: service.snapshot()["results_ok"] == 1)
    finally:
        stop_event.set()
        thread.join(timeout=5)

    assert not thread.is_alive()
    assert errors == []
    snapshot = service.snapshot()
    assert snapshot["received"] == 1
    assert snapshot["admitted"] == 1
    assert snapshot["rejected"] == 0
    assert snapshot["results_ok"] == 1
    assert snapshot["supervisor"]["worker_alive"] is False


def test_unix_service_uses_supervisor_queue_as_only_application_admission_queue(tmp_path):
    service, stop_event, thread, client, errors = _start_service(tmp_path, capacity=1)
    try:
        assert client.submit({"one": 1}) is not None
        assert _wait_for(
            lambda: service.snapshot()["admitted"] == 1
            and service.snapshot()["results_ok"] == 1
        )
        # The supervisor is the single bounded admission queue. Its queue is
        # exposed directly; no second service-side queue exists.
        assert not hasattr(service, "ingress")
        assert service.supervisor.snapshot()["queue_capacity"] == 1
    finally:
        stop_event.set()
        thread.join(timeout=5)

    assert not thread.is_alive()
    assert errors == []


def test_unix_service_rejects_when_supervisor_admission_is_unavailable(tmp_path, monkeypatch):
    service, stop_event, thread, client, errors = _start_service(tmp_path)
    try:
        monkeypatch.setattr(service.supervisor, "submit", lambda payload: None)
        assert client.submit({"analytics": "best-effort"}) is not None
        assert _wait_for(lambda: service.snapshot()["rejected"] == 1)
        assert service.snapshot()["admitted"] == 0
    finally:
        stop_event.set()
        thread.join(timeout=5)

    assert not thread.is_alive()
    assert errors == []


def test_service_configuration_requires_explicit_producer_uid(monkeypatch):
    from app.analytics.service import build_service_from_environment

    monkeypatch.setenv("ANALYTICS_SOCKET_PATH", "/tmp/analytics-test.sock")
    monkeypatch.setenv("ANALYTICS_HANDLER", "builtins:len")
    monkeypatch.delenv("ANALYTICS_ALLOWED_CLIENT_UID", raising=False)
    with pytest.raises(ValueError, match="ANALYTICS_ALLOWED_CLIENT_UID"):
        build_service_from_environment()


def test_service_configuration_builds_supervised_worker_and_hard_cgroup_policy(monkeypatch):
    from app.analytics.service import build_service_from_environment

    monkeypatch.setenv("ANALYTICS_SOCKET_PATH", "/tmp/analytics-test.sock")
    monkeypatch.setenv("ANALYTICS_HANDLER", "builtins:len")
    monkeypatch.setenv("ANALYTICS_ALLOWED_CLIENT_UID", str(os.getuid()))
    monkeypatch.setenv("ANALYTICS_MAX_MESSAGE_BYTES", "4096")
    monkeypatch.setenv("ANALYTICS_QUEUE_CAPACITY", "3")
    monkeypatch.setenv("ANALYTICS_RESULT_CAPACITY", "2")
    monkeypatch.setenv("ANALYTICS_SOCKET_MODE", "660")
    monkeypatch.setenv("ANALYTICS_REQUIRE_CGROUP", "true")
    monkeypatch.setenv("ANALYTICS_CGROUP_PATH", "/sys/fs/cgroup/algo-analytics")
    monkeypatch.setenv("ANALYTICS_SHUTDOWN_TIMEOUT_SECONDS", "2.5")

    service = build_service_from_environment()
    assert service.server.allowed_client_uid == os.getuid()
    assert service.server.max_message_bytes == 4096
    assert service.server.socket_mode == 0o660
    assert service.supervisor.budget.queue_capacity == 3
    assert service.supervisor.budget.result_capacity == 2
    assert service.supervisor.require_cgroup is True
    assert service.supervisor.cgroup_path == "/sys/fs/cgroup/algo-analytics"
    assert service.shutdown_timeout_seconds == 2.5
    service.supervisor.stop()


@pytest.mark.parametrize("timeout", [0, -1, float("nan"), float("inf"), True])
def test_service_rejects_invalid_shutdown_timeout(tmp_path, timeout):
    server = UnixAnalyticsServer(
        str(tmp_path / "analytics.sock"), allowed_client_uid=os.getuid()
    )
    supervisor = IsolatedAnalyticsProcessSupervisor("builtins:len", enabled=False)
    with pytest.raises(ValueError, match="finite and positive"):
        AnalyticsUnixService(server, supervisor, shutdown_timeout_seconds=timeout)
    supervisor.stop()


def test_read_only_host_verifier_script_is_valid_python():
    from pathlib import Path

    script = (
        Path(__file__).resolve().parents[2]
        / "scripts"
        / "verify_analytics_service_isolation.py"
    )
    source = script.read_text(encoding="utf-8")
    compile(source, str(script), "exec")
    assert "systemctl" in source
    assert "SO_PEERCRED" in source
    assert "cpu.max" in source
    assert "memory.max" in source
    assert "os.geteuid() != 0" in source
    assert "producer_groups" in source
    assert "private network namespace differs from host" in source



def test_invalid_cgroup_policy_boolean_fails_closed(monkeypatch):
    from app.analytics.service import build_service_from_environment

    monkeypatch.setenv("ANALYTICS_SOCKET_PATH", "/tmp/analytics-test.sock")
    monkeypatch.setenv("ANALYTICS_HANDLER", "builtins:len")
    monkeypatch.setenv("ANALYTICS_ALLOWED_CLIENT_UID", str(os.getuid()))
    monkeypatch.setenv("ANALYTICS_REQUIRE_CGROUP", "treu")
    with pytest.raises(ValueError, match="ANALYTICS_REQUIRE_CGROUP"):
        build_service_from_environment()
