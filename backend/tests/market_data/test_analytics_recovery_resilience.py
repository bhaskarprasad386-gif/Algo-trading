from __future__ import annotations

import os
import socket
import threading
import time

import pytest

import app.analytics.isolated_process_supervisor as supervisor_module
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


def _blocking_handler(payload):
    time.sleep(float(payload.get("delay_seconds", 0.4)))
    return {"done": True}


def _wait_for(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return bool(predicate())


def test_worker_restart_failure_is_contained_and_ingress_stays_reject_only(tmp_path, monkeypatch):
    socket_path = tmp_path / "analytics-recovery.sock"
    server = UnixAnalyticsServer(
        str(socket_path), allowed_client_uid=os.getuid(), max_message_bytes=4096
    )
    supervisor = IsolatedAnalyticsProcessSupervisor(
        f"{__name__}:_blocking_handler",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=2,
            result_capacity=2,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=10,
            restart_limit=1,
            restart_backoff_seconds=0,
            shutdown_timeout_seconds=0.2,
            startup_timeout_seconds=3,
            max_payload_bytes=2048,
            max_result_bytes=4096,
        ),
    )
    service = AnalyticsUnixService(
        server, supervisor, shutdown_timeout_seconds=0.2, recovery_poll_seconds=0.02
    )
    stop_event = threading.Event()
    listener_ready = threading.Event()
    original_open = server.open

    def open_and_signal(*args, **kwargs):
        original_open(*args, **kwargs)
        # bind() creates the filesystem entry before listen(). Only the
        # completed open() proves the nonblocking client can connect.
        listener_ready.set()

    monkeypatch.setattr(server, "open", open_and_signal)
    errors = []

    def run_service():
        try:
            service.serve(stop_event)
        except BaseException as exc:
            errors.append(exc)

    thread = threading.Thread(target=run_service, daemon=True)
    thread.start()
    try:
        assert listener_ready.wait(timeout=5), "analytics listener did not finish opening"
        assert socket_path.exists()
        client = UnixAnalyticsClient(
            str(socket_path), expected_server_uid=os.getuid(), max_message_bytes=4096
        )
        assert client.submit({"delay_seconds": 5.0}) is not None
        assert _wait_for(
            lambda: service.snapshot()["admitted"] == 1
            and supervisor.snapshot()["outstanding_jobs"] == 1
        )

        worker = supervisor._process
        assert worker is not None
        def fail_worker_cgroup_placement(*args, **kwargs):
            raise RuntimeError("injected cgroup placement failure")

        monkeypatch.setattr(
            supervisor_module, "_place_child_in_cgroup_v2", fail_worker_cgroup_placement
        )
        # Force only the recovery start through the injected failure. Initial
        # service startup ran without a cgroup path.
        supervisor.cgroup_path = str(tmp_path / "worker")
        # Install the fault before the worker exits. The service's recovery
        # poll can otherwise win the race and start a replacement first.
        worker.terminate()
        assert _wait_for(lambda: not worker.is_alive())

        # Recovery increments the error counter before logging and draining
        # fenced jobs. A snapshot between those operations is transient.
        def recovery_accounted():
            state = service.snapshot()
            return state["recovery_errors"] == 1 and state["results_unknown"] == 1

        assert _wait_for(recovery_accounted)
        assert thread.is_alive(), "isolated restart failure must not kill ingress service"
        snapshot = service.snapshot()
        assert snapshot["supervisor"]["restart_count"] == 1
        assert snapshot["supervisor"]["worker_alive"] is False
        assert snapshot["results_unknown"] == 1
        assert snapshot["supervisor"]["outstanding_jobs"] == 0

        # The listener remains alive but must fail closed: no new analytics
        # job can be admitted while its worker is unavailable.
        assert client.submit({"delay_seconds": 0}) is not None
        assert _wait_for(lambda: service.snapshot()["rejected"] >= 1)
        assert service.snapshot()["admitted"] == 1
        assert service.snapshot()["recovery_errors"] == 1
    finally:
        stop_event.set()
        thread.join(timeout=5)
        if thread.is_alive():
            pytest.fail("analytics ingress service did not stop within bounded timeout")
    assert errors == []
