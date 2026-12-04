from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path


def test_lifespan_rolls_back_started_resources_when_later_startup_fails(tmp_path):
    backend_dir = Path(__file__).resolve().parents[1]
    code = r"""
from fastapi.testclient import TestClient
from app import main

main.settings.PROVIDER_QUOTE_PARITY_ENABLED = True
main.settings.PROVIDER_QUOTE_PARITY_DB = __import__("os").environ["PARITY_DB"]
main.settings.SHARED_INDEX_OBSERVATION_JOURNAL_ENABLED = True
main.settings.SHARED_INDEX_OBSERVATION_JOURNAL_DB = __import__("os").environ["JOURNAL_DB"]
main.settings.SHARED_INDEX_ANALYTICS_PROCESS_ISOLATION_ENABLED = True
main.settings.UNIVERSAL_BACKTEST_JOBS_ENABLED = True

class FailUniversalRuntime:
    def __init__(self, **kwargs):
        raise RuntimeError("injected late startup failure")

main.UniversalBacktestRuntime = FailUniversalRuntime

try:
    with TestClient(main.app):
        raise AssertionError("startup failure was not propagated")
except RuntimeError as exc:
    assert "injected late startup failure" in str(exc)
else:
    raise AssertionError("expected startup failure")

assert main.provider_quote_parity_worker is None
assert main.provider_quote_parity_store is None
assert main.shared_index_observation_journal is None
assert main.shared_index_analytics_executor is None
assert main.app.state.shared_index_analytics_executor is None
assert main.app.state.universal_backtest_runtime is None
# Executor configuration is also rolled back, allowing a clean later startup.
assert main.shared_index_market_data_runner._consumer_hub._analytics_executor is None
print("startup rollback ok")
"""

    env = os.environ.copy()
    env.update(
        {
            "SECRET_KEY": "ci-test-secret-key-not-for-production",
            "PYTHONPATH": str(backend_dir),
            "DATABASE_URL": f"sqlite:///{tmp_path / 'app.sqlite3'}",
            "PARITY_DB": str(tmp_path / "parity.sqlite3"),
            "JOURNAL_DB": str(tmp_path / "journal.sqlite3"),
            "BACKTESTING_ENABLED": "false",
        }
    )
    completed = subprocess.run(
        [sys.executable, "-c", code],
        cwd=backend_dir.parent,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=30,
    )
    assert completed.returncode == 0, (
        f"startup rollback subprocess failed: stdout={completed.stdout!r} "
        f"stderr={completed.stderr!r}"
    )
    assert "startup rollback ok" in completed.stdout
