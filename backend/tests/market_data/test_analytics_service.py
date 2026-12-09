from __future__ import annotations

import os
import socket
import subprocess
import sys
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


def slow_service_analytics_handler(payload):
    """Spawn-importable slow handler for service saturation/recovery tests."""
    time.sleep(float(payload.get("delay_seconds", 0.5)))
    return {"completed": True, "value": payload.get("value")}


def _wait_for(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        time.sleep(0.01)
    return bool(predicate())


def _start_service(
    tmp_path, *, capacity=8, shutdown_timeout=2, handler_path="builtins:len",
    restart_limit=0,
):
    socket_path = tmp_path / "analytics.sock"
    server = UnixAnalyticsServer(
        str(socket_path),
        allowed_client_uid=os.getuid(),
        max_message_bytes=4096,
    )
    supervisor = IsolatedAnalyticsProcessSupervisor(
        handler_path,
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=capacity,
            result_capacity=capacity,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=10,
            restart_limit=restart_limit,
            restart_backoff_seconds=0,
            shutdown_timeout_seconds=shutdown_timeout,
            max_payload_bytes=2048,
            max_result_bytes=4096,
        ),
    )
    service = AnalyticsUnixService(
        server, supervisor, shutdown_timeout_seconds=shutdown_timeout,
        recovery_poll_seconds=0.02,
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

    # Path creation happens at bind(), just before listen(). The non-blocking
    # producer intentionally rejects EINPROGRESS, so wait for the listener to
    # become connectable before exercising admission semantics.
    def listener_ready():
        probe = socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET)
        probe.settimeout(0.1)
        try:
            probe.connect(str(socket_path))
            return True
        except OSError:
            return False
        finally:
            probe.close()

    assert _wait_for(listener_ready), "service socket did not become ready"
    client = UnixAnalyticsClient(
        str(socket_path), expected_server_uid=os.getuid(), max_message_bytes=4096
    )
    return service, stop_event, thread, client, errors


def _stop_service(stop_event, thread, errors):
    stop_event.set()
    thread.join(timeout=5)
    assert not thread.is_alive()
    assert errors == []


def test_unix_service_routes_ingress_to_supervised_child_and_drains(tmp_path):
    service, stop_event, thread, client, errors = _start_service(tmp_path)
    try:
        job_id = client.submit({"contract": "NIFTY-WEEKLY-CE", "sequence": 9})
        assert job_id is not None
        assert _wait_for(lambda: service.snapshot()["results_ok"] == 1)
    finally:
        _stop_service(stop_event, thread, errors)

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
        assert not hasattr(service, "ingress")
        assert service.supervisor.snapshot()["queue_capacity"] == 1
    finally:
        _stop_service(stop_event, thread, errors)


def test_unix_service_rejects_when_supervisor_admission_is_unavailable(tmp_path, monkeypatch):
    service, stop_event, thread, client, errors = _start_service(tmp_path)
    try:
        monkeypatch.setattr(service.supervisor, "submit", lambda payload: None)
        assert client.submit({"analytics": "best-effort"}) is not None
        assert _wait_for(lambda: service.snapshot()["rejected"] == 1)
        assert service.snapshot()["admitted"] == 0
    finally:
        _stop_service(stop_event, thread, errors)


def test_unix_service_saturation_is_bounded_and_rejects_excess_jobs(tmp_path):
    service, stop_event, thread, client, errors = _start_service(
        tmp_path,
        capacity=1,
        handler_path=f"{__name__}:slow_service_analytics_handler",
    )
    accepted_by_kernel = 0
    producer_submit_ms = []
    try:
        # Keep the worker busy long enough for the service to fill its one
        # waiting slot. The service must reject overflow instead of growing
        # another in-process queue. Measure the producer-side call itself:
        # kernel backlog and application queue pressure must not turn this
        # best-effort analytics path into a blocking callback.
        for number in range(20):
            started_ns = time.perf_counter_ns()
            accepted = client.submit({"value": number, "delay_seconds": 0.8})
            producer_submit_ms.append((time.perf_counter_ns() - started_ns) / 1_000_000)
            if accepted is not None:
                accepted_by_kernel += 1
        assert accepted_by_kernel > 0
        assert _wait_for(
            lambda: service.snapshot()["admitted"] >= 1
            and service.snapshot()["rejected"] >= 1,
            timeout=5,
        )
        snapshot = service.snapshot()
        assert snapshot["admitted"] <= 2  # one running + one queued
        assert snapshot["rejected"] >= 1
        assert snapshot["supervisor"]["queue_capacity"] == 1
        ordered = sorted(producer_submit_ms)
        p99_index = min(len(ordered) - 1, int(round((len(ordered) - 1) * 0.99)))
        # This is a generous local regression ceiling, not a production SLO.
        # Target-VPS callback latency still requires a separate correlated run.
        assert ordered[p99_index] < 50.0
        assert max(producer_submit_ms) < 100.0
    finally:
        _stop_service(stop_event, thread, errors)


def test_unix_service_recovers_worker_crash_and_surfaces_unknown_outcome(tmp_path):
    service, stop_event, thread, client, errors = _start_service(
        tmp_path,
        capacity=2,
        handler_path=f"{__name__}:slow_service_analytics_handler",
        restart_limit=1,
    )
    try:
        assert client.submit({"value": "held", "delay_seconds": 5.0}) is not None
        assert _wait_for(
            lambda: service.snapshot()["admitted"] == 1
            and service.snapshot()["supervisor"]["outstanding_jobs"] == 1
        )
        process = service.supervisor._process
        assert process is not None
        process.terminate()
        process.join(timeout=2)
        assert not process.is_alive()

        assert _wait_for(
            lambda: service.snapshot()["supervisor"]["restart_count"] == 1
            and service.snapshot()["supervisor"]["worker_alive"],
            timeout=5,
        )
        assert _wait_for(lambda: service.snapshot()["results_failed"] >= 1)
        snapshot = service.snapshot()
        assert snapshot["supervisor"]["outstanding_jobs"] == 0
        assert snapshot["supervisor"]["restart_count"] == 1
        assert snapshot["results_unknown"] == 1
    finally:
        _stop_service(stop_event, thread, errors)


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
    monkeypatch.setenv("ANALYTICS_ALLOWED_CLIENT_CGROUP", "/system.slice/test-producer.service")
    monkeypatch.setenv("ANALYTICS_MAX_MESSAGE_BYTES", "4096")
    monkeypatch.setenv("ANALYTICS_QUEUE_CAPACITY", "3")
    monkeypatch.setenv("ANALYTICS_RESULT_CAPACITY", "2")
    monkeypatch.setenv("ANALYTICS_SOCKET_MODE", "660")
    monkeypatch.setenv("ANALYTICS_REQUIRE_CGROUP", "true")
    monkeypatch.setenv("ANALYTICS_CGROUP_PATH", "/sys/fs/cgroup/algo-analytics/worker")
    monkeypatch.setenv("ANALYTICS_SHUTDOWN_TIMEOUT_SECONDS", "2.5")

    service = build_service_from_environment()
    assert service.server.allowed_client_uid == os.getuid()
    assert service.server.allowed_client_cgroup == "/system.slice/test-producer.service"
    assert service.server.max_message_bytes == 4096
    assert service.server.socket_mode == 0o660
    assert service.supervisor.budget.queue_capacity == 3
    assert service.supervisor.budget.result_capacity == 2
    assert service.supervisor.require_cgroup is True
    assert service.supervisor.cgroup_path == "/sys/fs/cgroup/algo-analytics/worker"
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
    assert '"ProtectControlGroups": "no"' in source
    assert "cgroup.subtree_control" in source
    assert "dedicated worker cgroup leaf exists" in source
    assert "service PID is in manager leaf" in source
    assert "delegated parent has no internal processes" in source
    assert "direct child of analytics service" in source
    assert "os.geteuid() != 0" in source
    assert "configured_client_cgroup" in source
    assert '"ProtectProc": "default"' in source
    assert "private network namespace differs from host" in source
    assert "service real/effective/saved/filesystem UIDs match analytics identity" in source
    assert "service real/effective/saved/filesystem GIDs match IPC primary group" in source
    assert "worker real/effective/saved/filesystem UIDs match analytics identity" in source
    assert "worker real/effective/saved/filesystem GIDs match IPC primary group" in source
    assert "worker kernel no_new_privs" in source
    assert "worker has no effective Linux capabilities" in source
    assert "worker shares analytics private network namespace" in source
    assert '"PrivateDevices": "yes"' in source
    assert '"CapabilityBoundingSet": ""' in source
    assert 'choices=("prototype", "production")' in source
    assert 'CERTIFICATION STATUS: PROTOTYPE_ONLY_NOT_PRODUCTION_CERTIFIED' in source
    assert 'if args.mode == "production"' in source


def test_isolation_verifier_exposes_explicit_non_mutating_modes():
    from pathlib import Path

    script = (
        Path(__file__).resolve().parents[2]
        / "scripts"
        / "verify_analytics_service_isolation.py"
    )
    completed = subprocess.run(
        [sys.executable, str(script), "--help"],
        capture_output=True,
        text=True,
        timeout=5,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr
    assert "--mode {prototype,production}" in completed.stdout
    assert "prototype verifies service/worker isolation only" in completed.stdout


def test_invalid_cgroup_policy_boolean_fails_closed(monkeypatch):
    from app.analytics.service import build_service_from_environment

    monkeypatch.setenv("ANALYTICS_SOCKET_PATH", "/tmp/analytics-test.sock")
    monkeypatch.setenv("ANALYTICS_HANDLER", "builtins:len")
    monkeypatch.setenv("ANALYTICS_ALLOWED_CLIENT_UID", str(os.getuid()))
    monkeypatch.setenv("ANALYTICS_ALLOWED_CLIENT_CGROUP", "/system.slice/test-producer.service")
    monkeypatch.setenv("ANALYTICS_REQUIRE_CGROUP", "treu")
    with pytest.raises(ValueError, match="ANALYTICS_REQUIRE_CGROUP"):
        build_service_from_environment()



def test_service_shutdown_counts_interrupted_job_as_unknown_not_success(tmp_path):
    service, stop_event, thread, client, errors = _start_service(
        tmp_path,
        capacity=2,
        shutdown_timeout=0.1,
        handler_path=f"{__name__}:slow_service_analytics_handler",
    )
    try:
        accepted = client.submit({"value": "shutdown-fence", "delay_seconds": 5.0})
        assert accepted is not None
        assert _wait_for(
            lambda: service.snapshot()["admitted"] == 1
            and service.snapshot()["supervisor"]["outstanding_jobs"] == 1
        )
        started = time.monotonic()
        _stop_service(stop_event, thread, errors)
        elapsed = time.monotonic() - started

        snapshot = service.snapshot()
        assert snapshot["results_ok"] == 0
        assert snapshot["results_failed"] == 1
        assert snapshot["results_unknown"] == 1
        assert snapshot["supervisor"]["outstanding_jobs"] == 0
        assert snapshot["supervisor"]["worker_alive"] is False
        # Worker termination has a bounded one-second reap allowance after
        # the configured graceful-shutdown window.
        assert elapsed < 2.0
    finally:
        if thread.is_alive():
            stop_event.set()
            thread.join(timeout=5)



def test_ingress_pressure_benchmark_is_synthetic_and_explicitly_uncertified():
    from pathlib import Path

    script = (
        Path(__file__).resolve().parents[2]
        / "scripts"
        / "benchmark_analytics_ingress.py"
    )
    source = script.read_text(encoding="utf-8")
    compile(source, str(script), "exec")
    assert "AF_UNIX_INGRESS_SYNTHETIC_BENCHMARK_NOT_MARKET_DATA_CERTIFICATION" in source
    assert "cpu_stress_workers" in source
    assert "producer_submit_latency_ms" in source
    assert "all_kernel_accepted_packets_received" in source
    assert "production_latency_certified" in source
    assert "Shared Runner callbacks" in source



def test_ingress_pressure_benchmark_smoke_runs_end_to_end(tmp_path):
    from pathlib import Path

    backend_root = Path(__file__).resolve().parents[2]
    script = backend_root / "scripts" / "benchmark_analytics_ingress.py"
    completed = subprocess.run(
        [
            sys.executable,
            str(script),
            "--duration", "0.5",
            "--rate", "20",
            "--max-submissions", "20",
            "--iterations", "100",
            "--queue-capacity", "16",
            "--result-capacity", "16",
            "--drain-timeout", "8",
            "--local-p99-limit-ms", "250",
            "--output", str(tmp_path / "ingress-report.json"),
        ],
        cwd=backend_root,
        capture_output=True,
        text=True,
        timeout=25,
        check=False,
    )
    assert completed.returncode == 0, completed.stderr + "\n" + completed.stdout
    report = __import__("json").loads(completed.stdout)
    assert report["classification"] == (
        "AF_UNIX_INGRESS_SYNTHETIC_BENCHMARK_NOT_MARKET_DATA_CERTIFICATION"
    )
    assert report["acceptance"]["all_kernel_accepted_packets_received"] is True
    assert report["acceptance"]["all_admitted_jobs_terminal_before_shutdown"] is True
    assert report["production_latency_certified"] is False



def test_unix_service_contains_unexpected_admission_failure_and_keeps_ingress_alive(tmp_path, monkeypatch):
    service, stop_event, thread, client, errors = _start_service(tmp_path)

    def fail_admission(_payload):
        raise RuntimeError("simulated queue transport failure")

    try:
        monkeypatch.setattr(service.supervisor, "submit", fail_admission)
        assert client.submit({"analytics": "best-effort"}) is not None
        assert _wait_for(
            lambda: service.snapshot()["admission_errors"] == 1
            and service.snapshot()["rejected"] == 1
        )
        assert thread.is_alive()
        assert errors == []
    finally:
        _stop_service(stop_event, thread, errors)


def test_service_does_not_count_foreign_worker_envelope_as_accepted_job_result(tmp_path, monkeypatch):
    service, stop_event, thread, client, errors = _start_service(tmp_path)
    try:
        foreign_results = [{
            "job_id": "foreign-job-id",
            "ok": False,
            "outcome": "unknown",
            "protocol_error": True,
            "accepted_job": False,
        }]
        monkeypatch.setattr(
            service.supervisor,
            "poll_results",
            lambda limit=256: [foreign_results.pop(0)] if foreign_results else [],
        )
        service._drain_results()
        snapshot = service.snapshot()
        assert snapshot["results_ok"] == 0
        assert snapshot["results_failed"] == 0
        assert snapshot["results_unknown"] == 0
        assert snapshot["result_protocol_errors"] == 1
        assert snapshot["admitted"] == 0
    finally:
        _stop_service(stop_event, thread, errors)


def test_unix_service_contains_result_poll_transport_failure_and_keeps_ingress_alive(tmp_path, monkeypatch):
    service, stop_event, thread, client, errors = _start_service(tmp_path)

    def fail_result_poll(*, limit=256):
        raise RuntimeError("simulated result queue transport failure")

    try:
        monkeypatch.setattr(service.supervisor, "poll_results", fail_result_poll)
        assert _wait_for(lambda: service.snapshot()["result_poll_errors"] >= 1)
        assert thread.is_alive()
        assert service.snapshot()["results_ok"] == 0
        assert service.snapshot()["results_failed"] == 0
        assert errors == []
        # Ingress remains usable even while result polling is failing.
        assert client.submit({"analytics": "best-effort"}) is not None
    finally:
        _stop_service(stop_event, thread, errors)

    snapshot = service.snapshot()
    assert snapshot["result_poll_errors"] >= 1
    assert snapshot["results_ok"] == 0
    assert snapshot["results_failed"] == 0
    assert snapshot["supervisor"]["outstanding_jobs"] == 0


def test_service_counts_non_mapping_result_envelopes_as_protocol_errors(tmp_path, monkeypatch):
    service, stop_event, thread, client, errors = _start_service(tmp_path)
    try:
        envelopes = ["malformed-envelope"]
        monkeypatch.setattr(
            service.supervisor,
            "poll_results",
            lambda limit=256: [envelopes.pop(0)] if envelopes else [],
        )
        service._drain_results()
        snapshot = service.snapshot()
        assert snapshot["results_ok"] == 0
        assert snapshot["results_failed"] == 0
        assert snapshot["results_unknown"] == 0
        assert snapshot["result_protocol_errors"] == 1
    finally:
        _stop_service(stop_event, thread, errors)



def test_root_producer_configuration_requires_exact_cgroup(monkeypatch):
    from app.analytics.service import build_service_from_environment

    monkeypatch.setenv("ANALYTICS_SOCKET_PATH", "/tmp/analytics-root-test.sock")
    monkeypatch.setenv("ANALYTICS_HANDLER", "builtins:len")
    monkeypatch.setenv("ANALYTICS_ALLOWED_CLIENT_UID", "0")
    monkeypatch.delenv("ANALYTICS_ALLOWED_CLIENT_CGROUP", raising=False)
    with pytest.raises(ValueError, match="ANALYTICS_ALLOWED_CLIENT_CGROUP"):
        build_service_from_environment()


@pytest.mark.parametrize("service_uid,client_uid,peer_group,worker_path,required,accepted", [
    (123,456,"/system.slice/runner.service","/sys/fs/cgroup/analytics/worker","true",True),
    (0,456,"/system.slice/runner.service","/sys/fs/cgroup/analytics/worker","true",False),
    (123,123,"/system.slice/runner.service","/sys/fs/cgroup/analytics/worker","true",False),
    (123,456,"","/sys/fs/cgroup/analytics/worker","true",False),
    (123,456,"/system.slice/runner.service","","true",False),
    (123,456,"/system.slice/runner.service","/sys/fs/cgroup/analytics/worker","false",False),
])
def test_result_delivery_configuration_requires_isolated_peer_identity(
    monkeypatch,service_uid,client_uid,peer_group,worker_path,required,accepted,
):
    from app.analytics.service import build_service_from_environment

    monkeypatch.setattr(os, "geteuid", lambda: service_uid)
    for key, value in {
        "ANALYTICS_SOCKET_PATH": "/tmp/model.sock",
        "ANALYTICS_HANDLER": "app.analytics.model_iv_worker:run_model_iv",
        "ANALYTICS_ALLOWED_CLIENT_UID": str(client_uid),
        "ANALYTICS_ALLOWED_CLIENT_CGROUP": peer_group,
        "ANALYTICS_REQUIRE_CGROUP": required,
        "ANALYTICS_CGROUP_PATH": worker_path,
        "ANALYTICS_RESULT_DELIVERY_ENABLED": "true",
    }.items():
        monkeypatch.setenv(key,value)
    if accepted:
        service = build_service_from_environment()
        assert service.result_delivery_enabled and service.supervisor.require_cgroup
        assert service.supervisor.handler_path == "app.analytics.model_iv_worker:run_model_iv"
        assert service.supervisor.budget.cpu_time_limit_seconds == 900
        assert service.supervisor.budget.job_wall_timeout_seconds == 5
        assert service.supervisor.budget.queue_capacity == 1
        assert service.supervisor.budget.max_result_bytes == 65536
    else:
        with pytest.raises(ValueError, match="distinct non-root service identity"):
            build_service_from_environment()


@pytest.mark.parametrize("key,value", [
    ("ANALYTICS_CPU_QUOTA_US", "50001"),
    ("ANALYTICS_MEMORY_LIMIT_BYTES", "536870913"),
])
def test_live_model_hard_worker_resource_limits(monkeypatch, key, value):
    from app.analytics.service import build_service_from_environment
    monkeypatch.setattr(os, "geteuid", lambda: 1002)
    for name, setting in {
        "ANALYTICS_SOCKET_PATH": "/tmp/model.sock",
        "ANALYTICS_HANDLER": "app.analytics.model_iv_worker:run_model_iv",
        "ANALYTICS_ALLOWED_CLIENT_UID": "1001",
        "ANALYTICS_ALLOWED_CLIENT_CGROUP": "/system.slice/algo-trading.service",
        "ANALYTICS_REQUIRE_CGROUP": "true",
        "ANALYTICS_CGROUP_PATH": "/sys/fs/cgroup/system.slice/algo-analytics.service/worker",
        "ANALYTICS_RESULT_DELIVERY_ENABLED": "true",
        "ANALYTICS_CPU_QUOTA_US": "50000",
        "ANALYTICS_CPU_PERIOD_US": "100000",
        "ANALYTICS_MEMORY_LIMIT_BYTES": "536870912",
        key: value,
    }.items():
        monkeypatch.setenv(name, setting)
    with pytest.raises(ValueError, match="live Model IV worker requires CPU"):
        build_service_from_environment()


@pytest.mark.parametrize("key,value,match", [
    ("ANALYTICS_CPU_TIME_LIMIT_SECONDS", "1801", "cumulative CPU limit"),
    ("ANALYTICS_MODEL_IV_JOB_WALL_TIMEOUT_SECONDS", "0", "wall timeout"),
    ("ANALYTICS_MODEL_IV_JOB_WALL_TIMEOUT_SECONDS", "nan", "wall timeout"),
    ("ANALYTICS_MODEL_IV_JOB_WALL_TIMEOUT_SECONDS", "11", "wall timeout"),
])
def test_live_model_rejects_unbounded_session_budgets(monkeypatch, key, value, match):
    from app.analytics.service import build_service_from_environment
    monkeypatch.setattr(os, "geteuid", lambda: 1002)
    for name, setting in {
        "ANALYTICS_SOCKET_PATH": "/tmp/model.sock",
        "ANALYTICS_HANDLER": "app.analytics.model_iv_worker:run_model_iv",
        "ANALYTICS_ALLOWED_CLIENT_UID": "1001",
        "ANALYTICS_ALLOWED_CLIENT_CGROUP": "/system.slice/algo-trading.service",
        "ANALYTICS_REQUIRE_CGROUP": "true",
        "ANALYTICS_CGROUP_PATH": "/sys/fs/cgroup/system.slice/algo-analytics.service/worker",
        "ANALYTICS_RESULT_DELIVERY_ENABLED": "true",
        key: value,
    }.items():
        monkeypatch.setenv(name, setting)
    with pytest.raises(ValueError, match=match):
        build_service_from_environment()
