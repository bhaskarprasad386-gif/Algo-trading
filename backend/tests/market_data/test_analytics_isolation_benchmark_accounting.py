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
    assert summary["accounting_complete"] is True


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
