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


class _FakeQueue:
    def __init__(self):
        self.cancelled = False
        self.closed = False

    def cancel_join_thread(self):
        self.cancelled = True

    def close(self):
        self.closed = True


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
    results = _FakeQueue()

    with pytest.raises(OSError, match="spawn failed") as raised:
        _start_processes_or_cleanup([first, second], start_event, results)

    assert raised.value is original_error
    assert start_event.was_set is True
    assert first.started is True
    assert first.alive is False
    assert second.started is False
    assert results.cancelled is True
    assert results.closed is True


def test_partial_worker_startup_chains_error_when_worker_cannot_be_reaped():
    from benchmarks.benchmark_shared_index_admission import _start_processes_or_cleanup

    first = _FakeStartableProcess(406)
    first.terminate = lambda: None
    first.kill = lambda: None
    original_error = OSError("second spawn failed")
    second = _FakeStartableProcess(407, start_error=original_error)
    start_event = _FakeStartEvent()
    results = _FakeQueue()

    with pytest.raises(RuntimeError, match="could not be reaped") as raised:
        _start_processes_or_cleanup([first, second], start_event, results)

    assert raised.value.__cause__ is original_error
    assert start_event.was_set is True
    assert results.closed is True



def test_result_collection_closes_queue_after_successful_accounting():
    from benchmarks.benchmark_shared_index_admission import _collect_worker_results

    class ResultQueue:
        def __init__(self):
            self.values = [{"worker": 0}, {"worker": 1}]
            self.closed = False
            self.cancelled = False

        def get(self, timeout):
            return self.values.pop(0)

        def cancel_join_thread(self):
            self.cancelled = True

        def close(self):
            self.closed = True

    results = ResultQueue()
    assert _collect_worker_results(results, 2, timeout_seconds=0.01) == [
        {"worker": 0}, {"worker": 1}
    ]
    assert results.cancelled is True
    assert results.closed is True


def test_result_collection_closes_queue_when_worker_result_is_missing():
    import queue

    from benchmarks.benchmark_shared_index_admission import _collect_worker_results

    class MissingResultQueue:
        def __init__(self):
            self.calls = 0
            self.closed = False
            self.cancelled = False

        def get(self, timeout):
            self.calls += 1
            if self.calls == 1:
                return {"worker": 0}
            raise queue.Empty

        def cancel_join_thread(self):
            self.cancelled = True

        def close(self):
            self.closed = True

    results = MissingResultQueue()
    with pytest.raises(queue.Empty):
        _collect_worker_results(results, 2, timeout_seconds=0.01)
    assert results.calls == 2
    assert results.cancelled is True
    assert results.closed is True
