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
