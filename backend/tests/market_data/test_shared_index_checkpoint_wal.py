import sqlite3

import pytest

from app.market_data.shared_index_observation_journal import _enable_sqlite_wal


class _Cursor:
    def fetchone(self):
        return ("wal",)


class _Connection:
    def __init__(self, failures=1, error="database is locked"):
        self.failures = failures
        self.error = error
        self.wal_attempts = 0
        self.statements = []

    def execute(self, statement):
        self.statements.append(statement)
        if statement.startswith("PRAGMA journal_mode=WAL"):
            self.wal_attempts += 1
            if self.wal_attempts <= self.failures:
                raise sqlite3.OperationalError(self.error)
            return _Cursor()
        return _Cursor()


def test_wal_initialization_retries_transient_lock_contention():
    connection = _Connection(failures=2)

    _enable_sqlite_wal(connection, timeout_seconds=1.0)

    assert connection.wal_attempts == 3
    assert connection.statements[0] == "PRAGMA busy_timeout=5000"


def test_wal_initialization_does_not_retry_non_lock_operational_errors():
    connection = _Connection(failures=1, error="disk I/O error")

    with pytest.raises(sqlite3.OperationalError, match="disk I/O error"):
        _enable_sqlite_wal(connection, timeout_seconds=1.0)

    assert connection.wal_attempts == 1


def test_wal_initialization_rejects_negative_retry_budget():
    with pytest.raises(ValueError, match="timeout_seconds"):
        _enable_sqlite_wal(_Connection(), timeout_seconds=-0.1)



def test_wal_initialization_stops_at_bounded_contention_deadline(monkeypatch):
    import app.market_data.shared_index_observation_journal as journal_module

    connection = _Connection(failures=10)
    clock = {"now": 0.0}

    def monotonic():
        return clock["now"]

    def sleep(seconds):
        clock["now"] += seconds

    monkeypatch.setattr(journal_module, "monotonic", monotonic)
    monkeypatch.setattr(journal_module, "sleep", sleep)

    with pytest.raises(sqlite3.OperationalError, match="database is locked"):
        _enable_sqlite_wal(connection, timeout_seconds=0.06)

    assert connection.wal_attempts == 4
    assert clock["now"] == pytest.approx(0.06)
