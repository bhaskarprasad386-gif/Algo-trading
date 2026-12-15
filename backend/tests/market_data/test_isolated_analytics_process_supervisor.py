from __future__ import annotations

import time
import queue
import os
from pathlib import Path

import pytest

import app.analytics.isolated_process_supervisor as supervisor_module

from app.analytics.isolated_process_supervisor import (
    AnalyticsProcessBudget,
    IsolatedAnalyticsProcessSupervisor,
    _terminate_process_bounded,
)





def delayed_analytics_handler(payload):
    """Deterministic slow handler for shutdown lifecycle tests."""
    time.sleep(payload.get("delay_seconds", 0.0))
    return {"completed": True, "value": payload.get("value")}

def cpu_bound_analytics_handler(payload):
    """Spawn-importable CPU workload used only by process-isolation tests."""
    value = 0
    for number in range(payload["iterations"]):
        value = (value * 1664525 + number + 1013904223) & 0xFFFFFFFF
    return value


def test_budget_rejects_unbounded_or_invalid_values():
    with pytest.raises(ValueError):
        AnalyticsProcessBudget(queue_capacity=0)
    with pytest.raises(ValueError):
        AnalyticsProcessBudget(memory_limit_bytes=True)
    with pytest.raises(ValueError):
        AnalyticsProcessBudget(cpu_time_limit_seconds=0)
    with pytest.raises(ValueError):
        AnalyticsProcessBudget(restart_backoff_seconds=-1)


@pytest.mark.parametrize("value", [float("nan"), float("inf"), float("-inf")])
def test_budget_rejects_non_finite_time_values(value):
    with pytest.raises(ValueError, match="finite"):
        AnalyticsProcessBudget(restart_backoff_seconds=value)
    with pytest.raises(ValueError, match="finite"):
        AnalyticsProcessBudget(startup_timeout_seconds=value)


def test_disabled_supervisor_never_starts_or_accepts_jobs():
    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:len", enabled=False,
    )
    try:
        assert supervisor.start() is False
        assert supervisor.submit({"a": 1}) is None
        snapshot = supervisor.snapshot()
        assert snapshot["enabled"] is False
        assert snapshot["submitted"] == 0
        assert snapshot["rejected_disabled_or_unhealthy"] == 1
    finally:
        supervisor.stop()


def test_spawned_worker_processes_serializable_job_and_returns_result():
    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:len",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=4,
            result_capacity=4,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=5,
            restart_limit=0,
            shutdown_timeout_seconds=2,
        ),
    )
    try:
        assert supervisor.start() is True
        job_id = supervisor.submit({"one": 1, "two": 2})
        assert job_id is not None
        deadline = time.monotonic() + 5
        results = []
        while time.monotonic() < deadline and not results:
            results = supervisor.poll_results()
            if not results:
                time.sleep(0.01)
        assert results == [{
            "job_id": job_id,
            "ok": True,
            "value": 2,
            "duration_ns": results[0]["duration_ns"],
        }]
        assert results[0]["duration_ns"] >= 0
        snapshot = supervisor.snapshot()
        assert snapshot["worker_alive"] is True
        assert snapshot["submitted"] == 1
        assert snapshot["queue_capacity"] == 4
        assert snapshot["memory_limit_bytes"] == 1024 * 1024 * 1024
    finally:
        supervisor.stop()


def test_payload_must_be_bounded_json_data():
    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:len",
        enabled=False,
        budget=AnalyticsProcessBudget(max_payload_bytes=8),
    )
    with pytest.raises(ValueError, match="max_payload_bytes"):
        supervisor.submit({"large": "payload"})
    with pytest.raises(TypeError):
        supervisor.submit(["not", "a", "dict"])
    supervisor.stop()


def test_worker_handler_error_is_reported_without_crashing_worker():
    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:int",
        enabled=True,
        budget=AnalyticsProcessBudget(
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=5,
            shutdown_timeout_seconds=2,
        ),
    )
    try:
        assert supervisor.start()
        job_id = supervisor.submit({"not": "an integer"})
        assert job_id is not None
        deadline = time.monotonic() + 5
        results = []
        while time.monotonic() < deadline and not results:
            results = supervisor.poll_results()
            if not results:
                time.sleep(0.01)
        assert len(results) == 1
        assert results[0]["job_id"] == job_id
        assert results[0]["ok"] is False
        assert results[0]["error"].startswith("TypeError:")
        assert supervisor.snapshot()["worker_alive"] is True
    finally:
        supervisor.stop()



def test_worker_crash_surfaces_unknown_outcome_without_silent_replay():
    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:len",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=4,
            result_capacity=4,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=5,
            restart_limit=0,
            restart_backoff_seconds=0,
            shutdown_timeout_seconds=0.1,
        ),
    )
    try:
        assert supervisor.start()
        job_id = supervisor.submit({"queued": "job"})
        assert job_id is not None
        process = supervisor._process
        assert process is not None
        process.terminate()
        process.join(timeout=2)
        assert not process.is_alive()
        assert supervisor.recover_if_needed() is False
        outcomes = supervisor.poll_results()
        assert len(outcomes) == 1
        assert outcomes[0]["job_id"] == job_id
        assert outcomes[0]["ok"] is False
        assert outcomes[0]["outcome"] == "unknown"
        assert "not replayed" in outcomes[0]["error"]
        assert supervisor.snapshot()["outstanding_jobs"] == 0
    finally:
        supervisor.stop()


def test_worker_handler_signature_error_is_reported_without_losing_job_identity():
    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:object",
        enabled=True,
        budget=AnalyticsProcessBudget(
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=5,
            shutdown_timeout_seconds=2,
        ),
    )
    try:
        assert supervisor.start()
        job_id = supervisor.submit({})
        assert job_id is not None
        deadline = time.monotonic() + 5
        results = []
        while time.monotonic() < deadline and not results:
            results = supervisor.poll_results()
            if not results:
                time.sleep(0.01)
        assert len(results) == 1
        assert results[0]["job_id"] == job_id
        assert results[0]["ok"] is False
        assert results[0]["error"].startswith("TypeError:")
    finally:
        supervisor.stop()


def test_worker_must_complete_startup_handshake_before_admission():
    supervisor = IsolatedAnalyticsProcessSupervisor(
        "module_that_does_not_exist:handler",
        enabled=True,
        budget=AnalyticsProcessBudget(
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=5,
            startup_timeout_seconds=0.2,
            shutdown_timeout_seconds=0.2,
        ),
    )
    with pytest.raises(RuntimeError, match="did not become ready"):
        supervisor.start()
    snapshot = supervisor.snapshot()
    assert snapshot["started"] is False
    assert snapshot["worker_alive"] is False
    supervisor.stop()


def test_production_supervisor_requires_explicit_cgroup_path():
    with pytest.raises(ValueError, match="cgroup_path is required"):
        IsolatedAnalyticsProcessSupervisor(
            "builtins:len",
            enabled=True,
            require_cgroup=True,
        )


def test_worker_rejects_result_exceeding_configured_output_limit():
    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:repr",
        enabled=True,
        budget=AnalyticsProcessBudget(
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=5,
            max_result_bytes=512,
            shutdown_timeout_seconds=2,
        ),
    )
    try:
        assert supervisor.start()
        job_id = supervisor.submit({"payload": "x" * 2000})
        assert job_id is not None
        deadline = time.monotonic() + 5
        results = []
        while time.monotonic() < deadline and not results:
            results = supervisor.poll_results()
            if not results:
                time.sleep(0.01)
        assert len(results) == 1
        assert results[0]["job_id"] == job_id
        assert results[0]["ok"] is False
        assert "max_result_bytes" in results[0]["error"]
    finally:
        supervisor.stop()



def test_worker_restart_budget_cannot_be_bypassed_by_direct_start():
    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:len",
        enabled=True,
        budget=AnalyticsProcessBudget(
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=5,
            restart_limit=1,
            restart_backoff_seconds=0,
            shutdown_timeout_seconds=1,
        ),
    )
    try:
        assert supervisor.start()
        first = supervisor._process
        assert first is not None
        first.terminate()
        first.join(timeout=2)
        # A caller cannot bypass restart accounting by invoking start() directly.
        assert supervisor.start() is False
        # The recovery path consumes exactly one authorized restart.
        assert supervisor.recover_if_needed() is True
        assert supervisor.snapshot()["restart_count"] == 1
        second = supervisor._process
        assert second is not None
        second.terminate()
        second.join(timeout=2)
        assert supervisor.start() is False
        assert supervisor.recover_if_needed() is False
    finally:
        supervisor.stop()


@pytest.mark.parametrize("controllers, populated, message", [
    ("cpu", "", "parent must enable cpu and memory"),
    ("+cpu +memory", "1234", "must be empty"),
])
def test_cgroup_leaf_must_be_dedicated_and_have_required_controllers(
    tmp_path, monkeypatch, controllers, populated, message
):
    root = tmp_path / "cgroup-root"
    leaf = root / "worker"
    leaf.mkdir(parents=True)
    (root / "cgroup.subtree_control").write_text(controllers, encoding="ascii")
    (leaf / "cgroup.procs").write_text(populated, encoding="ascii")
    (leaf / "memory.max").write_text("max", encoding="ascii")
    (leaf / "cpu.max").write_text("max 100000", encoding="ascii")
    original_resolve = Path.resolve

    def fake_resolve(path, *args, **kwargs):
        if str(path) == "/sys/fs/cgroup":
            return root
        if str(path) == "/sys/fs/cgroup/worker":
            return leaf
        return original_resolve(path, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", fake_resolve)
    with pytest.raises(RuntimeError, match=message):
        supervisor_module._place_child_in_cgroup_v2(
            4321, "/sys/fs/cgroup/worker",
            memory_limit_bytes=128 * 1024 * 1024,
            cpu_quota_us=25000,
            cpu_period_us=100000,
        )


def test_cgroup_leaf_applies_limits_and_places_only_worker_pid(tmp_path, monkeypatch):
    root = tmp_path / "cgroup-root"
    leaf = root / "worker"
    leaf.mkdir(parents=True)
    (root / "cgroup.subtree_control").write_text("+cpu +memory", encoding="ascii")
    (leaf / "cgroup.procs").write_text("", encoding="ascii")
    (leaf / "memory.max").write_text("max", encoding="ascii")
    (leaf / "cpu.max").write_text("max 100000", encoding="ascii")
    original_resolve = Path.resolve

    def fake_resolve(path, *args, **kwargs):
        if str(path) == "/sys/fs/cgroup":
            return root
        if str(path) == "/sys/fs/cgroup/worker":
            return leaf
        return original_resolve(path, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", fake_resolve)
    supervisor_module._place_child_in_cgroup_v2(
        4321, "/sys/fs/cgroup/worker",
        memory_limit_bytes=128 * 1024 * 1024,
        cpu_quota_us=25000,
        cpu_period_us=100000,
    )
    assert (leaf / "memory.max").read_text(encoding="ascii") == str(128 * 1024 * 1024)
    assert (leaf / "cpu.max").read_text(encoding="ascii") == "25000 100000"
    assert (leaf / "cgroup.procs").read_text(encoding="ascii") == "4321"


def test_full_analytics_queue_rejects_immediately_without_waiting(monkeypatch):
    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:len",
        enabled=True,
        budget=AnalyticsProcessBudget(
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=5,
            queue_capacity=1,
            shutdown_timeout_seconds=1,
        ),
    )
    try:
        assert supervisor.start()
        jobs = supervisor._jobs
        assert jobs is not None

        def reject_full(_item):
            raise queue.Full

        monkeypatch.setattr(jobs, "put_nowait", reject_full)
        started = time.monotonic()
        assert supervisor.submit({"analytics": "load"}) is None
        elapsed = time.monotonic() - started
        assert elapsed < 0.05
        snapshot = supervisor.snapshot()
        assert snapshot["rejected_full"] == 1
        assert snapshot["submitted"] == 0
    finally:
        supervisor.stop()



def test_queue_cleanup_never_waits_for_feeder_thread():
    class QueueStub:
        def __init__(self):
            self.cancelled = False
            self.closed = False
            self.joined = False

        def cancel_join_thread(self):
            self.cancelled = True

        def close(self):
            self.closed = True

        def join_thread(self):
            self.joined = True

    channel = QueueStub()
    supervisor_module._close_queue_without_waiting(channel)
    assert channel.cancelled is True
    assert channel.closed is True
    assert channel.joined is False



def test_analytics_child_environment_strips_database_and_credential_configuration(monkeypatch):
    monkeypatch.setenv("DATABASE_URL", "postgresql://critical-pool")
    monkeypatch.setenv("SHARED_INDEX_OBSERVATION_JOURNAL_DB", "/srv/critical.sqlite3")
    monkeypatch.setenv("PROVIDER_QUOTE_PARITY_DB", "/srv/parity.sqlite3")
    monkeypatch.setenv("BACKTEST_DATA_DB", "/srv/backtest.sqlite3")
    monkeypatch.setenv("ANGELONE_API_KEY", "broker-secret")
    monkeypatch.setenv("SHOONYA_PASSWORD", "broker-password")
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "telegram-secret")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "cloud-secret")
    monkeypatch.setenv("REDIS_URL", "redis://market-data-cache")
    monkeypatch.setenv("REDIS_PASSWORD", "cache-secret")
    monkeypatch.setenv("CACHE_ENDPOINT", "redis://cache.internal")
    monkeypatch.setenv("ANALYTICS_WORKER_MODE", "isolated")

    removed = supervisor_module._strip_inherited_database_environment()

    assert {
        "DATABASE_URL",
        "SHARED_INDEX_OBSERVATION_JOURNAL_DB",
        "PROVIDER_QUOTE_PARITY_DB",
        "BACKTEST_DATA_DB",
        "ANGELONE_API_KEY",
        "SHOONYA_PASSWORD",
        "TELEGRAM_BOT_TOKEN",
        "AWS_SECRET_ACCESS_KEY",
        "REDIS_URL",
        "REDIS_PASSWORD",
        "CACHE_ENDPOINT",
    }.issubset(set(removed))
    assert all(key not in os.environ for key in removed)
    for key in (
        "DATABASE_URL", "SHARED_INDEX_OBSERVATION_JOURNAL_DB",
        "PROVIDER_QUOTE_PARITY_DB", "BACKTEST_DATA_DB",
        "ANGELONE_API_KEY", "SHOONYA_PASSWORD",
        "TELEGRAM_BOT_TOKEN", "AWS_SECRET_ACCESS_KEY",
        "REDIS_URL", "REDIS_PASSWORD", "CACHE_ENDPOINT",
    ):
        assert key not in os.environ
    # Only explicit non-sensitive analytics runtime settings remain available.
    assert "ANALYTICS_WORKER_MODE" in os.environ
    assert "REDIS_URL" not in os.environ



def test_child_resource_limits_are_applied_as_hard_per_process_ceilings(monkeypatch):
    calls = []

    def record_limit(which, limits):
        calls.append((which, limits))

    monkeypatch.setattr(supervisor_module.resource, "setrlimit", record_limit)
    supervisor_module._apply_child_limits(
        memory_limit_bytes=384 * 1024 * 1024,
        cpu_time_limit_seconds=17,
    )

    assert calls == [
        (
            supervisor_module.resource.RLIMIT_AS,
            (384 * 1024 * 1024, 384 * 1024 * 1024),
        ),
        (
            supervisor_module.resource.RLIMIT_CPU,
            (17, 18),
        ),
    ]



def test_result_backpressure_never_blocks_parent_admission():
    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:repr",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=2,
            result_capacity=1,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=10,
            max_payload_bytes=64 * 1024,
            max_result_bytes=64 * 1024,
            shutdown_timeout_seconds=0.2,
        ),
    )
    try:
        assert supervisor.start()
        first = supervisor.submit({"payload": "x" * 4000})
        assert first is not None

        # Wait until the single result slot is occupied. The child may then
        # block publishing its next result, which must not block this parent.
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline:
            if supervisor.snapshot()["result_depth"] == 1:
                break
            time.sleep(0.01)
        assert supervisor.snapshot()["result_depth"] == 1

        # Queue feeder/consumer scheduling is asynchronous: the worker may
        # consume one or more jobs while the parent is submitting. Do not assume
        # an exact number of admissions from a single qsize observation. Keep
        # submitting until the bounded queue reports saturation, then verify
        # that rejection is immediate and never waits for result consumption.
        elapsed_samples = []
        accepted_count = 0
        rejected = None
        for _ in range(16):
            started = time.monotonic()
            job_id = supervisor.submit({"payload": "y" * 4000})
            elapsed_samples.append(time.monotonic() - started)
            if job_id is None:
                rejected = job_id
                break
            accepted_count += 1

        assert accepted_count >= 1
        assert rejected is None
        assert max(elapsed_samples) < 0.05
        assert supervisor.snapshot()["rejected_full"] >= 1
    finally:
        supervisor.stop(timeout=0.1)



def test_cpu_bound_worker_cannot_block_parent_job_admission():
    supervisor = IsolatedAnalyticsProcessSupervisor(
        f"{__name__}:cpu_bound_analytics_handler",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=2,
            result_capacity=1,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=5,
            restart_limit=0,
            max_payload_bytes=1024,
            max_result_bytes=1024,
            shutdown_timeout_seconds=0.1,
        ),
    )
    try:
        assert supervisor.start()
        elapsed_samples = []
        accepted = 0
        rejected = 0
        # The child executes a CPU-bound workload. Its single result slot is
        # intentionally not drained, so it eventually blocks on result output
        # and the bounded job queue fills. Parent admission must remain prompt.
        for _ in range(64):
            started = time.monotonic()
            job_id = supervisor.submit({"iterations": 1_500_000})
            elapsed_samples.append(time.monotonic() - started)
            if job_id is None:
                rejected += 1
            else:
                accepted += 1

        assert accepted >= 1
        assert rejected >= 1
        assert max(elapsed_samples) < 0.1
        snapshot = supervisor.snapshot()
        assert snapshot["worker_alive"] is True
        assert snapshot["submitted"] == accepted
        assert snapshot["rejected_full"] == rejected
    finally:
        supervisor.stop(timeout=0.1)


def memory_pressure_analytics_handler(payload):
    """Attempt an allocation above RLIMIT_AS; report whether the limit contained it."""
    try:
        block = bytearray(payload["allocation_bytes"])
    except MemoryError:
        return {"memory_limit_enforced": True}
    return {"memory_limit_enforced": False, "allocated_bytes": len(block)}


def test_memory_pressure_is_contained_inside_analytics_child():
    supervisor = IsolatedAnalyticsProcessSupervisor(
        f"{__name__}:memory_pressure_analytics_handler",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=2,
            result_capacity=2,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=10,
            restart_limit=0,
            max_payload_bytes=1024,
            max_result_bytes=1024,
            shutdown_timeout_seconds=1,
        ),
    )
    try:
        assert supervisor.start()
        job_id = supervisor.submit({"allocation_bytes": 2 * 1024 * 1024 * 1024})
        assert job_id is not None
        deadline = time.monotonic() + 10
        results = []
        while time.monotonic() < deadline and not results:
            results = supervisor.poll_results()
            if not results:
                time.sleep(0.01)

        assert len(results) == 1
        assert results[0]["job_id"] == job_id
        assert results[0]["ok"] is True
        assert results[0]["value"] == {"memory_limit_enforced": True}
        snapshot = supervisor.snapshot()
        assert snapshot["worker_alive"] is True
        assert snapshot["worker_errors"] == 0
    finally:
        supervisor.stop(timeout=1)


def test_graceful_shutdown_preserves_completed_results_for_caller():
    supervisor = IsolatedAnalyticsProcessSupervisor(
        f"{__name__}:delayed_analytics_handler",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=4,
            result_capacity=4,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=10,
            restart_limit=0,
            shutdown_timeout_seconds=2,
        ),
    )
    assert supervisor.start()
    first = supervisor.submit({"value": "first"})
    second = supervisor.submit({"value": "second"})
    assert first is not None and second is not None

    # stop() sends a FIFO sentinel, waits for the worker to finish accepted
    # work, and must retain the completed results instead of discarding them.
    supervisor.stop(timeout=2)
    results = supervisor.poll_results()
    assert [item["job_id"] for item in results] == [first, second]
    assert [item["value"] for item in results] == [
        {"completed": True, "value": "first"},
        {"completed": True, "value": "second"},
    ]
    assert all(item["ok"] is True for item in results)
    assert supervisor.snapshot()["terminal_results_pending"] == 0


def test_forced_shutdown_fences_inflight_job_as_unknown_without_replay():
    supervisor = IsolatedAnalyticsProcessSupervisor(
        f"{__name__}:delayed_analytics_handler",
        enabled=True,
        budget=AnalyticsProcessBudget(
            queue_capacity=2,
            result_capacity=2,
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=10,
            restart_limit=0,
            shutdown_timeout_seconds=0.05,
        ),
    )
    assert supervisor.start()
    job_id = supervisor.submit({"delay_seconds": 5, "value": "uncertain"})
    assert job_id is not None
    # Allow the spawned worker to dequeue and enter the slow handler.
    time.sleep(0.2)

    supervisor.stop(timeout=0.05)
    outcomes = supervisor.poll_results()
    assert len(outcomes) == 1
    assert outcomes[0]["job_id"] == job_id
    assert outcomes[0]["ok"] is False
    assert outcomes[0]["outcome"] == "unknown"
    assert "not replayed" in outcomes[0]["error"]
    assert supervisor.snapshot()["outstanding_jobs"] == 0
    assert supervisor.snapshot()["worker_alive"] is False



def test_recovery_poll_preserves_completed_results_for_service_accounting():
    import json
    import queue
    from types import SimpleNamespace

    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:len",
        enabled=True,
        budget=AnalyticsProcessBudget(restart_limit=0),
    )
    accepted_job = "completed-before-recovery"
    channel = queue.Queue()
    channel.put(json.dumps({"job_id": accepted_job, "ok": True, "value": 7}))
    supervisor._results = channel
    supervisor._process = SimpleNamespace(is_alive=lambda: False)
    supervisor._outstanding[accepted_job] = time.monotonic()
    supervisor._started = True

    # Recovery's internal poll must not consume a result that the service has
    # not yet accounted for, even when restart budget is already exhausted.
    assert supervisor.recover_if_needed() is False
    results = supervisor.poll_results()

    assert results == [{"job_id": accepted_job, "ok": True, "value": 7}]
    assert supervisor.snapshot()["outstanding_jobs"] == 0
    assert supervisor.snapshot()["terminal_results_pending"] == 0
    supervisor.stop()





def test_recovery_fences_accepted_jobs_when_dead_workers_result_channel_is_broken():
    import queue
    from types import SimpleNamespace

    class BrokenResultChannel:
        def __init__(self):
            self.closed = False

        def get_nowait(self):
            raise OSError("simulated broken result pipe")

        def close(self):
            self.closed = True

    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:len",
        enabled=True,
        budget=AnalyticsProcessBudget(restart_limit=0),
    )
    accepted_job = "accepted-before-result-ipc-failure"
    jobs = queue.Queue()
    results = BrokenResultChannel()
    supervisor._jobs = jobs
    supervisor._results = results
    supervisor._process = SimpleNamespace(is_alive=lambda: False)
    supervisor._outstanding[accepted_job] = time.monotonic()
    supervisor._started = True

    assert supervisor.recover_if_needed() is False

    terminal = supervisor.poll_results()
    assert terminal == [{
        "job_id": accepted_job,
        "ok": False,
        "outcome": "unknown",
        "error": "analytics worker result channel failed after worker exit; outcome unknown; job was not replayed",
    }]
    snapshot = supervisor.snapshot()
    assert snapshot["outstanding_jobs"] == 0
    assert snapshot["terminal_results_pending"] == 0
    assert snapshot["worker_errors"] == 1
    assert snapshot["started"] is False
    assert supervisor._jobs is None
    assert supervisor._results is None
    assert results.closed is True
    supervisor.stop()



def test_poll_preserves_valid_results_consumed_before_result_channel_failure():
    import json

    class OneResultThenBrokenChannel:
        def __init__(self):
            self.reads = 0
            self.closed = False

        def get_nowait(self):
            self.reads += 1
            if self.reads == 1:
                return json.dumps({"job_id": "completed-job", "ok": True, "value": 42})
            raise OSError("simulated result pipe failure")

        def close(self):
            self.closed = True

    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:len",
        enabled=True,
        budget=AnalyticsProcessBudget(restart_limit=0),
    )
    channel = OneResultThenBrokenChannel()
    supervisor._results = channel
    supervisor._process = type("DeadProcess", (), {"is_alive": lambda self: False})()
    supervisor._outstanding["completed-job"] = time.monotonic()
    supervisor._outstanding["inflight-job"] = time.monotonic()
    supervisor._started = True

    assert supervisor.recover_if_needed() is False
    # Completed evidence is returned first; only the still-unresolved job is
    # fenced unknown. No successfully consumed terminal result is discarded.
    results = supervisor.poll_results()
    assert results == [
        {"job_id": "completed-job", "ok": True, "value": 42},
        {
            "job_id": "inflight-job",
            "ok": False,
            "outcome": "unknown",
            "error": "analytics worker result channel failed after worker exit; outcome unknown; job was not replayed",
        },
    ]
    assert supervisor.snapshot()["outstanding_jobs"] == 0
    assert supervisor.snapshot()["terminal_results_pending"] == 0
    assert supervisor._results is None
    assert channel.closed is True
    supervisor.stop()


def test_recovery_poll_failure_does_not_kill_or_fence_a_still_live_worker():
    import queue
    from types import SimpleNamespace

    class BrokenResultChannel:
        def get_nowait(self):
            raise OSError("temporary result read failure")

    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:len",
        enabled=True,
        budget=AnalyticsProcessBudget(restart_limit=1),
    )
    process = SimpleNamespace(pid=4242, is_alive=lambda: True)
    channel = BrokenResultChannel()
    supervisor._process = process
    supervisor._results = channel
    supervisor._outstanding["accepted-live-job"] = time.monotonic()
    supervisor._started = True

    with pytest.raises(OSError, match="temporary result read failure"):
        supervisor.recover_if_needed()

    assert supervisor._process is process
    assert supervisor._results is channel
    assert supervisor.snapshot()["outstanding_jobs"] == 1
    assert supervisor.snapshot()["restart_count"] == 0
    # This test uses a live-process double rather than a real child. Release
    # the synthetic ownership explicitly; stop() is tested separately against
    # concrete multiprocessing processes.
    supervisor._process = None
    supervisor._started = False
    supervisor.stop()



def test_repeated_worker_crashes_consume_restart_budget_without_leaking_processes():
    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:len",
        enabled=True,
        budget=AnalyticsProcessBudget(
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=5,
            restart_limit=2,
            restart_backoff_seconds=0,
            shutdown_timeout_seconds=1,
        ),
    )
    try:
        assert supervisor.start()
        for expected_restarts in (1, 2):
            process = supervisor._process
            assert process is not None and process.is_alive()
            process.terminate()
            process.join(timeout=2)
            assert not process.is_alive()

            assert supervisor.recover_if_needed() is True
            snapshot = supervisor.snapshot()
            assert snapshot["restart_count"] == expected_restarts
            assert snapshot["worker_alive"] is True

        final_process = supervisor._process
        assert final_process is not None and final_process.is_alive()
        final_process.terminate()
        final_process.join(timeout=2)
        assert not final_process.is_alive()

        # Exhaustion is terminal: neither direct start nor recovery may bypass it.
        assert supervisor.start() is False
        assert supervisor.recover_if_needed() is False
        snapshot = supervisor.snapshot()
        assert snapshot["restart_count"] == 2
        assert snapshot["worker_alive"] is False
        assert snapshot["started"] is False
    finally:
        supervisor.stop()


def test_cgroup_placement_failure_fails_closed_and_cleans_worker_ipc(monkeypatch):
    """Never release an analytics child when mandatory cgroup placement fails."""
    placement_attempts = []

    def reject_placement(pid, cgroup_path, **limits):
        placement_attempts.append((pid, cgroup_path, limits))
        raise RuntimeError("simulated cgroup controller placement failure")

    monkeypatch.setattr(
        supervisor_module,
        "_place_child_in_cgroup_v2",
        reject_placement,
    )
    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:len",
        enabled=True,
        cgroup_path="/sys/fs/cgroup/worker",
        require_cgroup=True,
        budget=AnalyticsProcessBudget(
            memory_limit_bytes=1024 * 1024 * 1024,
            cpu_time_limit_seconds=5,
            startup_timeout_seconds=2,
            shutdown_timeout_seconds=0.2,
        ),
    )

    with pytest.raises(RuntimeError, match="simulated cgroup controller placement failure"):
        supervisor.start()

    snapshot = supervisor.snapshot()
    assert len(placement_attempts) == 1
    pid, path, limits = placement_attempts[0]
    assert pid > 0
    assert path == "/sys/fs/cgroup/worker"
    assert limits["memory_limit_bytes"] == 1024 * 1024 * 1024
    assert snapshot["started"] is False
    assert snapshot["worker_alive"] is False
    assert supervisor._process is None
    assert supervisor._jobs is None
    assert supervisor._results is None
    supervisor.stop()


def test_cgroup_delegation_moves_manager_before_enabling_controllers(tmp_path, monkeypatch):
    root = tmp_path / "service"
    root.mkdir()
    (root / "cgroup.controllers").write_text("cpu memory", encoding="ascii")
    (root / "cgroup.subtree_control").write_text("", encoding="ascii")
    (root / "cgroup.procs").write_text(str(os.getpid()), encoding="ascii")
    original_resolve = Path.resolve

    def fake_resolve(path, *args, **kwargs):
        if str(path) == "/sys/fs/cgroup":
            return tmp_path
        if str(path) == "/sys/fs/cgroup/service/worker":
            return root / "worker"
        return original_resolve(path, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", fake_resolve)
    original_mkdir = Path.mkdir

    def fake_cgroup_mkdir(path, *args, **kwargs):
        result = original_mkdir(path, *args, **kwargs)
        if path.parent == root and path.name in {"manager", "worker"}:
            (path / "cgroup.procs").write_text("", encoding="ascii")
        return result

    monkeypatch.setattr(Path, "mkdir", fake_cgroup_mkdir)
    original_write_text = Path.write_text

    def fake_cgroup_move(path, data, *args, **kwargs):
        result = original_write_text(path, data, *args, **kwargs)
        if path == root / "manager" / "cgroup.procs":
            original_write_text(root / "cgroup.procs", "", encoding="ascii")
        return result

    monkeypatch.setattr(Path, "write_text", fake_cgroup_move)
    supervisor_module._prepare_cgroup_v2_delegation("/sys/fs/cgroup/service/worker")
    assert (root / "cgroup.procs").read_text(encoding="ascii") == ""
    assert (root / "manager" / "cgroup.procs").read_text(encoding="ascii") == str(os.getpid())
    assert (root / "cgroup.subtree_control").read_text(encoding="ascii") == "+cpu +memory"
    assert (root / "worker" / "cgroup.procs").read_text(encoding="ascii") == ""


def test_cgroup_delegation_fails_closed_when_parent_has_unexpected_process(tmp_path, monkeypatch):
    root = tmp_path / "service"
    root.mkdir()
    (root / "cgroup.controllers").write_text("cpu memory", encoding="ascii")
    (root / "cgroup.subtree_control").write_text("", encoding="ascii")
    (root / "cgroup.procs").write_text(f"{os.getpid()}\n999999", encoding="ascii")
    original_resolve = Path.resolve

    def fake_resolve(path, *args, **kwargs):
        if str(path) == "/sys/fs/cgroup":
            return tmp_path
        if str(path) == "/sys/fs/cgroup/service/worker":
            return root / "worker"
        return original_resolve(path, *args, **kwargs)

    monkeypatch.setattr(Path, "resolve", fake_resolve)
    original_mkdir = Path.mkdir

    def fake_cgroup_mkdir(path, *args, **kwargs):
        result = original_mkdir(path, *args, **kwargs)
        if path.parent == root and path.name in {"manager", "worker"}:
            (path / "cgroup.procs").write_text("", encoding="ascii")
        return result

    monkeypatch.setattr(Path, "mkdir", fake_cgroup_mkdir)
    with pytest.raises(RuntimeError, match="only the service PID"):
        supervisor_module._prepare_cgroup_v2_delegation("/sys/fs/cgroup/service/worker")
    assert (root / "cgroup.subtree_control").read_text(encoding="ascii") == ""


def test_bounded_process_cleanup_escalates_to_kill_when_term_is_ignored():
    class TermIgnoringProcess:
        def __init__(self):
            self.alive = True
            self.terminate_calls = 0
            self.kill_calls = 0
            self.join_timeouts = []

        def is_alive(self):
            return self.alive

        def terminate(self):
            self.terminate_calls += 1

        def kill(self):
            self.kill_calls += 1
            self.alive = False

        def join(self, timeout=None):
            self.join_timeouts.append(timeout)

    process = TermIgnoringProcess()
    _terminate_process_bounded(
        process,
        terminate_timeout_seconds=0,
        kill_timeout_seconds=0,
    )

    assert process.terminate_calls == 1
    assert process.kill_calls == 1
    assert process.alive is False
    assert process.join_timeouts == [0, 0]


def test_bounded_process_cleanup_retains_ownership_if_kill_does_not_reap():
    class UnreapableProcess:
        def is_alive(self):
            return True

        def terminate(self):
            pass

        def kill(self):
            pass

        def join(self, timeout=None):
            pass

    with pytest.raises(RuntimeError, match="retaining process ownership"):
        _terminate_process_bounded(
            UnreapableProcess(),
            terminate_timeout_seconds=0,
            kill_timeout_seconds=0,
        )



def test_malformed_worker_terminal_envelope_becomes_explicit_unknown(monkeypatch):
    import queue

    supervisor = IsolatedAnalyticsProcessSupervisor("builtins:len", enabled=False)
    channel = queue.Queue()
    channel.put('{"job_id":"accepted-job","ok":"true","value":1}')
    supervisor._results = channel
    supervisor._outstanding["accepted-job"] = time.monotonic()

    results = supervisor.poll_results()

    assert results == [{
        "job_id": "accepted-job",
        "ok": False,
        "outcome": "unknown",
        "error": "invalid analytics worker terminal envelope; outcome unknown",
        "protocol_error": True,
    }]
    assert supervisor.snapshot()["outstanding_jobs"] == 0
    assert supervisor.snapshot()["worker_errors"] == 1
    supervisor.stop()


def test_foreign_worker_result_does_not_retire_any_accepted_job():
    import queue

    supervisor = IsolatedAnalyticsProcessSupervisor("builtins:len", enabled=False)
    channel = queue.Queue()
    channel.put('{"job_id":"foreign-job","ok":true,"value":1}')
    supervisor._results = channel
    supervisor._outstanding["accepted-job"] = time.monotonic()

    results = supervisor.poll_results()

    assert results[0]["job_id"] == "foreign-job"
    assert results[0]["ok"] is False
    assert results[0]["outcome"] == "unknown"
    assert results[0]["protocol_error"] is True
    assert results[0]["accepted_job"] is False
    assert supervisor.snapshot()["outstanding_jobs"] == 1
    assert supervisor.snapshot()["worker_errors"] == 1
    supervisor.stop()


@pytest.mark.parametrize("value", [0, -1, True, float("nan"), float("inf")])
def test_watchdog_rejects_invalid_deadlines(value):
    with pytest.raises(ValueError, match="job_wall_timeout_seconds"):
        AnalyticsProcessBudget(job_wall_timeout_seconds=value, max_result_bytes=65536)


def test_watchdog_recovers_alive_hung_worker_without_replay():
    supervisor = IsolatedAnalyticsProcessSupervisor(
        f"{__name__}:delayed_analytics_handler",
        enabled=True,
        budget=AnalyticsProcessBudget(queue_capacity=1, result_capacity=4,
            memory_limit_bytes=1024*1024*1024, max_result_bytes=65536,
            job_wall_timeout_seconds=.5, restart_limit=1, restart_backoff_seconds=0),
    )
    try:
        assert supervisor.start()
        first = supervisor._process
        job = supervisor.submit({"delay_seconds": 30, "value": "wedged"})
        assert job and supervisor.submit({"value": "blocked"}) is None
        time.sleep(.55)
        assert first.is_alive()  # CPU limits alone cannot detect sleeping work
        assert supervisor.recover_if_needed()
        assert not first.is_alive()
        rows = supervisor.poll_results()
        assert len(rows) == 1 and rows[0]["job_id"] == job
        assert rows[0]["outcome"] == "unknown" and "not replayed" in rows[0]["error"]
        snap = supervisor.snapshot()
        assert snap["watchdog_timeouts"] == 1 and snap["restart_count"] == 1
        assert snap["result_transport"] == "UNIX_SEQPACKET"
        assert snap["outstanding_jobs"] == 0 and snap["worker_alive"]
        new_job = supervisor.submit({"value": "recovered"})
        assert new_job and new_job != job
        deadline = time.monotonic() + 5
        rows = []
        while not rows and time.monotonic() < deadline:
            rows = supervisor.poll_results()
            if not rows:
                time.sleep(.01)
        assert len(rows) == 1 and rows[0]["job_id"] == new_job
        assert rows[0]["ok"] and rows[0]["value"]["value"] == "recovered"
        assert supervisor.poll_results() == []
    finally:
        supervisor.stop(timeout=.1)


def test_watchdog_retains_ownership_after_failed_reap(monkeypatch):
    from types import SimpleNamespace
    supervisor = IsolatedAnalyticsProcessSupervisor("builtins:len", enabled=True,
        budget=AnalyticsProcessBudget(job_wall_timeout_seconds=1, max_result_bytes=65536,
            restart_limit=0, restart_backoff_seconds=0))
    process = SimpleNamespace(pid=1234, is_alive=lambda: True)
    supervisor._process = process
    supervisor._started = True
    supervisor._ever_started = True
    supervisor._jobs, supervisor._results = queue.Queue(), queue.Queue()
    supervisor._outstanding["old"] = time.monotonic()-2
    def unreaped(*args, **kwargs):
        raise RuntimeError("unreaped")
    monkeypatch.setattr(supervisor_module, "_terminate_process_bounded", unreaped)
    with pytest.raises(RuntimeError, match="unreaped"):
        supervisor.recover_if_needed()
    assert supervisor._process is process
    assert supervisor.snapshot()["watchdog_quarantined"]
    assert supervisor.start() is False and supervisor.submit({"new": 1}) is None
    assert supervisor.snapshot()["outstanding_jobs"] == 1
    monkeypatch.setattr(supervisor_module, "_terminate_process_bounded", lambda *a, **kw: None)
    # Fault injection represents a verified reap on the second attempt.
    process.is_alive = lambda: False
    assert supervisor.recover_if_needed() is False
    rows = supervisor.poll_results()
    assert len(rows) == 1 and rows[0]["job_id"] == "old"
    assert supervisor.snapshot()["watchdog_timeouts"] == 1
    assert supervisor.snapshot()["restart_count"] == 0
    assert not supervisor.snapshot()["watchdog_quarantined"]
    supervisor.stop()


def test_atomic_result_reader_never_waits_for_idle_or_dead_peer():
    import socket
    reader, sender = socket.socketpair(socket.AF_UNIX, socket.SOCK_SEQPACKET)
    packet_reader = supervisor_module._PacketResultReader(reader, 65536)
    try:
        with pytest.raises(queue.Empty):
            packet_reader.get_nowait()
        packet = b"x"*65536
        assert sender.send(packet) == len(packet)
        assert packet_reader.get_nowait() == packet
        assert sender.send(b"y"*65537) == 65537
        with pytest.raises(ValueError, match="oversized"):
            packet_reader.get_nowait()
        sender.close()
        with pytest.raises(queue.Empty):
            packet_reader.get_nowait()
    finally:
        sender.close()
        packet_reader.close()


@pytest.mark.parametrize("packet", [False, True])
def test_startup_placement_never_blocks_submit_or_snapshot(monkeypatch, packet):
    import concurrent.futures
    import threading

    entered = threading.Event()
    release = threading.Event()

    def place_child(*args, **kwargs):
        entered.set()
        assert release.wait(10)

    monkeypatch.setattr(supervisor_module, "_place_child_in_cgroup_v2", place_child)
    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:len", enabled=True, cgroup_path="/sys/fs/cgroup/worker",
        budget=AnalyticsProcessBudget(memory_limit_bytes=1024**3, startup_timeout_seconds=5,
            job_wall_timeout_seconds=10 if packet else None, max_result_bytes=65536),
    )
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as executor:
        startup = executor.submit(supervisor.start)
        try:
            assert entered.wait(5)
            snapshot = executor.submit(supervisor.snapshot).result(timeout=1)
            assert snapshot["starting"] is True
            assert snapshot["started"] is False
            assert snapshot["startup_stage"] == "cgroup_placement"
            assert executor.submit(supervisor.submit, {"a": 1}).result(timeout=1) is None
            # Concurrent start cannot allocate or publish another generation.
            second = executor.submit(supervisor.start)
            assert supervisor.snapshot()["startup_attempts"] == 1
            release.set()
            assert startup.result(timeout=5) is True
            assert second.result(timeout=5) is True
            snapshot = supervisor.snapshot()
            assert snapshot["startup_attempts"] == 1
            assert snapshot["startup_stage"] == "ready"
            assert snapshot["startup_last_ms"] > 0
            assert supervisor.submit({"a": 1}) is not None
        finally:
            release.set()
            supervisor.stop(timeout=8)


def test_unreaped_startup_generation_never_admits_work(monkeypatch):
    def reject_placement(*args, **kwargs):
        raise RuntimeError("placement failed")

    def fail_reap(*args, **kwargs):
        raise RuntimeError("simulated unreaped child")

    supervisor = IsolatedAnalyticsProcessSupervisor(
        "builtins:len", enabled=True, cgroup_path="/sys/fs/cgroup/worker",
        budget=AnalyticsProcessBudget(memory_limit_bytes=1024**3, startup_timeout_seconds=5),
    )
    try:
        with monkeypatch.context() as patcher:
            patcher.setattr(supervisor_module, "_place_child_in_cgroup_v2", reject_placement)
            patcher.setattr(supervisor_module, "_terminate_process_bounded", fail_reap)
            with pytest.raises(RuntimeError, match="could not be reaped"):
                supervisor.start()
            process = supervisor._process
            assert process is not None and process.is_alive()
            assert supervisor.start() is False
            assert supervisor.recover_if_needed() is False
            assert supervisor.submit({"a": 1}) is None
            snapshot = supervisor.snapshot()
            assert snapshot["started"] is False
            assert snapshot["starting"] is False
            assert snapshot["startup_stage"] == "cleanup_failed"
            assert snapshot["startup_failures"] == 1
            assert snapshot["startup_attempts"] == 1
            assert supervisor._process is process
    finally:
        supervisor.stop(timeout=0.1)
