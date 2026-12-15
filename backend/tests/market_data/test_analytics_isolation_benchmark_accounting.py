import pytest

from scripts.benchmark_analytics_isolation import summarize_job_results


def test_benchmark_job_accounting_separates_success_failure_unknown_and_outstanding():
    accepted = {"ok-1", "failed-1", "unknown-1", "pending-1"}
    results = [
        {"job_id": "ok-1", "ok": True},
        {"job_id": "failed-1", "ok": False, "outcome": "failed"},
        {"job_id": "unknown-1", "ok": False, "outcome": "unknown"},
    ]

    summary = summarize_job_results(accepted, results)

    assert summary == {
        "accepted": 4,
        "successful": 1,
        "failed": 1,
        "unknown": 1,
        "outstanding": 1,
        "accounting_complete": True,
        "all_accepted_jobs_terminal": False,
        "duplicate_results": 0,
        "foreign_results": 0,
        "malformed_results": 0,
    }


def test_benchmark_job_accounting_requires_all_accepted_jobs_to_be_terminal():
    accepted = {"ok-1", "ok-2"}
    results = [
        {"job_id": "ok-1", "ok": True},
        {"job_id": "ok-2", "ok": True},
    ]

    summary = summarize_job_results(accepted, results)

    assert summary["accounting_complete"] is True
    assert summary["all_accepted_jobs_terminal"] is True
    assert summary["successful"] == 2
    assert summary["outstanding"] == 0


def test_benchmark_job_accounting_ignores_results_for_unaccepted_ids():
    summary = summarize_job_results(
        {"accepted-1"},
        [
            {"job_id": "foreign", "ok": True},
            {"job_id": "accepted-1", "ok": True},
        ],
    )

    assert summary["accepted"] == 1
    assert summary["successful"] == 1
    assert summary["outstanding"] == 0
    assert summary["accounting_complete"] is False
    assert summary["foreign_results"] == 1


def test_benchmark_job_accounting_handles_zero_accepted_jobs():
    summary = summarize_job_results(set(), [])

    assert summary["accepted"] == 0
    assert summary["successful"] == 0
    assert summary["failed"] == 0
    assert summary["unknown"] == 0
    assert summary["outstanding"] == 0
    assert summary["accounting_complete"] is True
    assert summary["all_accepted_jobs_terminal"] is True


@pytest.mark.parametrize(
    ("argument", "value"),
    [
        ("--duration", "nan"),
        ("--duration", "inf"),
        ("--rate", "nan"),
        ("--rate", "inf"),
        ("--startup-timeout", "nan"),
        ("--shutdown-timeout", "inf"),
        ("--drain-timeout", "nan"),
    ],
)
def test_isolation_benchmark_rejects_non_finite_float_arguments(monkeypatch, argument, value):
    import sys
    import pytest

    from scripts import benchmark_analytics_isolation

    monkeypatch.setattr(sys, "argv", ["benchmark_analytics_isolation.py", argument, value])
    with pytest.raises(SystemExit) as exc_info:
        benchmark_analytics_isolation.parse_args()
    assert exc_info.value.code == 2



def test_ingress_benchmark_cpu_workers_are_reaped_after_graceful_stop():
    import threading

    from scripts.benchmark_analytics_ingress import _stop_cpu_workers

    class FakeProcess:
        pid = 123

        def __init__(self):
            self.alive = True
            self.terminated = False
            self.killed = False

        def join(self, timeout):
            # Model a cooperative child observing the stop event before the
            # graceful join deadline; escalation must remain unused.
            if stop_event.is_set() or self.terminated or self.killed:
                self.alive = False

        def is_alive(self):
            return self.alive

        def terminate(self):
            self.terminated = True

        def kill(self):
            self.killed = True

    process = FakeProcess()
    stop_event = threading.Event()
    _stop_cpu_workers([process], stop_event, graceful_timeout=0, terminate_timeout=0, kill_timeout=0)

    assert stop_event.is_set()
    assert process.terminated is False
    assert process.killed is False
    assert process.alive is False


def test_ingress_benchmark_cpu_workers_escalate_to_kill_and_fail_if_unreaped():
    import threading

    from scripts.benchmark_analytics_ingress import _stop_cpu_workers

    class StuckProcess:
        pid = 456

        def join(self, timeout):
            pass

        def is_alive(self):
            return True

        def terminate(self):
            pass

        def kill(self):
            pass

    with pytest.raises(RuntimeError, match="survived bounded TERM/KILL"):
        _stop_cpu_workers(
            [StuckProcess()],
            threading.Event(),
            graceful_timeout=0,
            terminate_timeout=0,
            kill_timeout=0,
        )



def test_duplicate_terminal_envelope_does_not_overwrite_first_outcome():
    summary = summarize_job_results(
        {"job-1"},
        [
            {"job_id": "job-1", "ok": False, "outcome": "failed"},
            {"job_id": "job-1", "ok": True},
        ],
    )
    assert summary["failed"] == 1
    assert summary["successful"] == 0
    assert summary["duplicate_results"] == 1
    assert summary["accounting_complete"] is False
    assert summary["all_accepted_jobs_terminal"] is False


@pytest.mark.parametrize(
    "bad_result",
    [None, [], {}, {"job_id": "job-1", "ok": "true"}, {"job_id": "job-1", "ok": False, "outcome": "mystery"}],
)
def test_malformed_result_envelopes_fail_benchmark_accounting(bad_result):
    summary = summarize_job_results({"job-1"}, [bad_result])
    assert summary["malformed_results"] == 1
    assert summary["outstanding"] == 1
    assert summary["accounting_complete"] is False
    assert summary["all_accepted_jobs_terminal"] is False


def test_benchmark_result_collection_preserves_duplicate_foreign_and_malformed_envelopes():
    from scripts.benchmark_analytics_isolation import collect_terminal_results
    accepted = {"job-1"}
    raw_results, terminal_seen, execution_ms = [], set(), []
    collect_terminal_results([
        {"job_id": "job-1", "ok": False, "outcome": "failed", "duration_ns": 2_000_000},
        {"job_id": "job-1", "ok": True, "duration_ns": 3_000_000},
        {"job_id": "foreign", "ok": True}, None,
    ], accepted, raw_results, terminal_seen, execution_ms)
    assert len(raw_results) == 4
    assert terminal_seen == {"job-1"}
    assert execution_ms == [2.0]
    summary = summarize_job_results(accepted, raw_results)
    assert summary["failed"] == 1
    assert summary["successful"] == 0
    assert summary["duplicate_results"] == 1
    assert summary["foreign_results"] == 1
    assert summary["malformed_results"] == 1
    assert summary["accounting_complete"] is False


def test_benchmark_result_collection_keeps_envelope_but_ignores_non_finite_duration():
    from scripts.benchmark_analytics_isolation import collect_terminal_results
    raw_results, terminal_seen, execution_ms = [], set(), []
    envelope = {"job_id": "job-1", "ok": True, "duration_ns": float("nan")}
    collect_terminal_results([envelope], {"job-1"}, raw_results, terminal_seen, execution_ms)
    assert raw_results == [envelope]
    assert terminal_seen == {"job-1"}
    assert execution_ms == []

def test_benchmark_result_collection_ignores_unrepresentable_latency_sample():
    from scripts.benchmark_analytics_isolation import collect_terminal_results
    raw_results, terminal_seen, execution_ms = [], set(), []
    envelope = {"job_id": "job-1", "ok": True, "duration_ns": 10 ** 1000}
    collect_terminal_results([envelope], {"job-1"}, raw_results, terminal_seen, execution_ms)
    assert raw_results == [envelope]
    assert terminal_seen == {"job-1"}
    assert execution_ms == []

def test_malformed_envelope_does_not_end_drain_before_valid_terminal_arrives():
    from scripts.benchmark_analytics_isolation import collect_terminal_results
    raw_results, terminal_seen, execution_ms = [], set(), []
    collect_terminal_results(
        [{"job_id": "job-1", "ok": False, "outcome": ["invalid"]}],
        {"job-1"}, raw_results, terminal_seen, execution_ms,
    )
    assert terminal_seen == set()
    collect_terminal_results(
        [{"job_id": "job-1", "ok": True}],
        {"job-1"}, raw_results, terminal_seen, execution_ms,
    )
    assert terminal_seen == {"job-1"}
    summary = summarize_job_results({"job-1"}, raw_results)
    assert summary["successful"] == 1
    assert summary["malformed_results"] == 1
    assert summary["accounting_complete"] is False


def test_unhashable_terminal_outcome_is_malformed_not_a_benchmark_crash():
    summary = summarize_job_results(
        {"job-1"}, [{"job_id": "job-1", "ok": False, "outcome": ["unknown"]}],
    )
    assert summary["malformed_results"] == 1
    assert summary["outstanding"] == 1
    assert summary["accounting_complete"] is False


def test_benchmark_latency_samples_only_first_valid_accepted_terminal_result():
    from scripts.benchmark_analytics_isolation import collect_terminal_results

    accepted = {"job-1"}
    raw_results, terminal_seen, execution_ms = [], set(), []
    collect_terminal_results([
        {"job_id": "foreign", "ok": True, "duration_ns": 1_000_000},
        {"job_id": "job-1", "ok": False, "outcome": ["invalid"], "duration_ns": 2_000_000},
        {"job_id": "job-1", "ok": False, "outcome": "failed", "duration_ns": 3_000_000},
        {"job_id": "job-1", "ok": True, "duration_ns": 4_000_000},
    ], accepted, raw_results, terminal_seen, execution_ms)

    assert len(raw_results) == 4
    assert terminal_seen == {"job-1"}
    assert execution_ms == [3.0]
    summary = summarize_job_results(accepted, raw_results)
    assert summary["failed"] == 1
    assert summary["duplicate_results"] == 1
    assert summary["foreign_results"] == 1
    assert summary["malformed_results"] == 1
    assert summary["accounting_complete"] is False
