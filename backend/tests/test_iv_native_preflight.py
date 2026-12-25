"""Read-only schema preflight regressions."""
import sqlite3

from app.scanner.iv_skew_flip.native_iv_preflight import inspect_database


def test_preflight_reports_missing_columns_without_mutating(tmp_path):
    path = tmp_path / "history.sqlite3"
    with sqlite3.connect(path) as db:
        db.execute("CREATE TABLE iv_option_observations (id INTEGER PRIMARY KEY)")
    before = path.read_bytes()
    result = inspect_database(path)
    assert result["table_exists"]
    assert result["column_count"] == 1
    assert result["missing_columns"] == [
        "native_iv_capture_digest", "iv_change_since_prev", "iv_interval_seconds"
    ]
    assert not result["ready"]
    assert path.read_bytes() == before


def test_preflight_accepts_complete_schema(tmp_path):
    path = tmp_path / "history.sqlite3"
    with sqlite3.connect(path) as db:
        db.execute(
            "CREATE TABLE iv_option_observations (id INTEGER PRIMARY KEY, "
            "native_iv_capture_digest VARCHAR(128), "
            "iv_change_since_prev FLOAT, iv_interval_seconds FLOAT)"
        )
    assert inspect_database(path)["ready"]


def test_preflight_does_not_create_missing_database(tmp_path):
    path = tmp_path / "missing.sqlite3"
    try:
        inspect_database(path)
    except FileNotFoundError:
        pass
    else:
        raise AssertionError("missing database should fail")
    assert not path.exists()


def test_cli_modules_run_without_optional_dependencies(tmp_path):
    import json
    import os
    import subprocess
    import sys
    from pathlib import Path

    backend_dir = Path(__file__).resolve().parents[1]
    blocker = tmp_path / "pyotp.py"
    blocker.write_text('raise ModuleNotFoundError("blocked pyotp")\n', encoding="utf-8")
    db_path = tmp_path / "history.sqlite3"
    with sqlite3.connect(db_path) as db:
        db.execute("CREATE TABLE iv_option_observations (id INTEGER PRIMARY KEY)")

    env = {
        **os.environ,
        "PYTHONPATH": f"{tmp_path}{os.pathsep}{backend_dir}",
    }
    preflight = subprocess.run(
        [sys.executable, "-m", "app.scanner.iv_skew_flip.native_iv_preflight", "--database", str(db_path)],
        cwd=backend_dir,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert preflight.returncode == 1, preflight.stderr
    payload = json.loads(preflight.stdout)
    assert payload["ready"] is False
    assert payload["missing_columns"] == [
        "native_iv_capture_digest",
        "iv_change_since_prev",
        "iv_interval_seconds",
    ]

