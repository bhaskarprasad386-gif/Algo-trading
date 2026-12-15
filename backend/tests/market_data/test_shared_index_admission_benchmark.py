import pytest


@pytest.mark.parametrize("timeout", ["0", "-1", "nan", "inf", "-inf"])
def test_admission_benchmark_rejects_non_positive_or_non_finite_worker_timeout(
    monkeypatch, timeout
):
    import sys

    from benchmarks.benchmark_shared_index_admission import main

    monkeypatch.setattr(
        sys,
        "argv",
        ["benchmark_shared_index_admission", f"--worker-timeout-seconds={timeout}"],
    )
    with pytest.raises(SystemExit, match="worker-timeout-seconds must be finite and positive"):
        main()


class _FakeProcess:
    def __init__(self, pid, *, terminate_exits=False, kill_exits=True):
        self.pid = pid
        self.alive = True
        self.terminate_exits = terminate_exits
        self.kill_exits = kill_exits
        self.terminate_calls = 0
        self.kill_calls = 0
        self.join_calls = []

    def is_alive(self):
        return self.alive

    def terminate(self):
        self.terminate_calls += 1
        if self.terminate_exits:
            self.alive = False
            raise ProcessLookupError("process exited before TERM")

    def kill(self):
        self.kill_calls += 1
        if self.kill_exits:
            self.alive = False

    def join(self, timeout=None):
        self.join_calls.append(timeout)


def test_terminate_and_reap_handles_process_lookup_race():
    from benchmarks.benchmark_shared_index_admission import _terminate_and_reap

    process = _FakeProcess(101, terminate_exits=True)
    assert _terminate_and_reap([process], grace_seconds=0.01) == []
    assert process.terminate_calls == 1
    assert process.kill_calls == 0


def test_terminate_and_reap_escalates_to_kill_after_term_grace():
    from benchmarks.benchmark_shared_index_admission import _terminate_and_reap

    process = _FakeProcess(202, terminate_exits=False, kill_exits=True)
    assert _terminate_and_reap([process], grace_seconds=0.01) == []
    assert process.terminate_calls == 1
    assert process.kill_calls == 1
    assert len(process.join_calls) == 2


def test_terminate_and_reap_reports_unreaped_process():
    from benchmarks.benchmark_shared_index_admission import _terminate_and_reap

    process = _FakeProcess(303, terminate_exits=False, kill_exits=False)
    assert _terminate_and_reap([process], grace_seconds=0.01) == [303]



class _FakeStartEvent:
    def __init__(self):
        self.was_set = False

    def set(self):
        self.was_set = True


class _FakeStartableProcess(_FakeProcess):
    def __init__(self, pid, *, start_error=None):
        super().__init__(pid)
        self.start_error = start_error
        self.started = False

    def start(self):
        if self.start_error is not None:
            raise self.start_error
        self.started = True


def test_partial_worker_startup_releases_gate_reaps_and_preserves_error():
    from benchmarks.benchmark_shared_index_admission import _start_processes_or_cleanup

    first = _FakeStartableProcess(404)
    original_error = OSError("spawn failed")
    second = _FakeStartableProcess(405, start_error=original_error)
    start_event = _FakeStartEvent()

    with pytest.raises(OSError, match="spawn failed") as raised:
        _start_processes_or_cleanup([first, second], start_event)

    assert raised.value is original_error
    assert start_event.was_set is True
    assert first.started is True
    assert first.alive is False
    assert second.started is False


def test_partial_worker_startup_chains_error_when_worker_cannot_be_reaped():
    from benchmarks.benchmark_shared_index_admission import _start_processes_or_cleanup

    first = _FakeStartableProcess(406)
    first.terminate = lambda: None
    first.kill = lambda: None
    original_error = OSError("second spawn failed")
    second = _FakeStartableProcess(407, start_error=original_error)
    start_event = _FakeStartEvent()

    with pytest.raises(RuntimeError, match="could not be reaped") as raised:
        _start_processes_or_cleanup([first, second], start_event)

    assert raised.value.__cause__ is original_error
    assert start_event.was_set is True



def test_atomic_worker_result_collection_validates_worker_identity(tmp_path):
    from benchmarks.benchmark_shared_index_admission import _collect_worker_results, _publish_worker_result

    _publish_worker_result(tmp_path, 0, {"worker": 0, "accepted": 100})
    _publish_worker_result(tmp_path, 1, {"worker": 1, "accepted": 100})
    assert _collect_worker_results(tmp_path, 2) == [
        {"worker": 0, "accepted": 100}, {"worker": 1, "accepted": 100},
    ]
    assert not list(tmp_path.glob("*.tmp"))


def test_atomic_worker_result_collection_rejects_missing_and_partial_report(tmp_path):
    from benchmarks.benchmark_shared_index_admission import _collect_worker_results, _publish_worker_result

    _publish_worker_result(tmp_path, 0, {"worker": 0})
    (tmp_path / ".worker-1.tmp").write_text('{"worker":', encoding="utf-8")
    with pytest.raises(RuntimeError, match="missing or invalid for worker 1"):
        _collect_worker_results(tmp_path, 2)


def test_atomic_worker_result_collection_rejects_misattributed_or_extra_report(tmp_path):
    from benchmarks.benchmark_shared_index_admission import _collect_worker_results, _publish_worker_result

    _publish_worker_result(tmp_path, 0, {"worker": 1})
    with pytest.raises(RuntimeError, match="identity mismatch"):
        _collect_worker_results(tmp_path, 1)
    _publish_worker_result(tmp_path, 0, {"worker": 0})
    _publish_worker_result(tmp_path, 1, {"worker": 1})
    with pytest.raises(RuntimeError, match="unexpected benchmark worker result files"):
        _collect_worker_results(tmp_path, 1)


def _publish_large_report(directory, worker_id):
    from pathlib import Path
    from benchmarks.benchmark_shared_index_admission import _publish_worker_result

    # Larger than any ordinary multiprocessing pipe. Child exit must not
    # require the parent to drain a queue or consume this result first.
    _publish_worker_result(Path(directory), worker_id, {"worker": worker_id, "payload": "x" * 1_000_000})


def test_spawned_large_reports_exit_without_parent_consumption(tmp_path):
    import multiprocessing
    from benchmarks.benchmark_shared_index_admission import _collect_worker_results, _terminate_and_reap

    ctx = multiprocessing.get_context("spawn")
    workers = [ctx.Process(target=_publish_large_report, args=(str(tmp_path), i)) for i in range(4)]
    try:
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=5.0)
            assert worker.exitcode == 0
        reports = _collect_worker_results(tmp_path, 4)
        assert [len(report["payload"]) for report in reports] == [1_000_000] * 4
    finally:
        _terminate_and_reap([worker for worker in workers if worker.pid is not None])
