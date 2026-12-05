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
