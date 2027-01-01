"""Test-only top-level SQLite call accounting.

sqlite3.set_trace_callback also emits the *outer SQL text* for statements
executing row-level triggers. Counting those trace callbacks as application
INSERT calls conflates two different kinds of work. Capture the actual Python
DB-API execution boundary without deduplicating identical statements or
suppressing triggers, and retain SQLite's row-change counter separately.
"""
from contextlib import contextmanager
from dataclasses import dataclass


@dataclass(frozen=True)
class SQLCall:
    sql: str
    bind_count: int
    method: str


class CatalogSQLProbe:
    def __init__(self, connection):
        self.connection = connection
        self.calls: list[SQLCall] = []
        self.commits = 0
        self.rollbacks = 0

    def execute(self, sql, parameters=()):
        self.calls.append(SQLCall(sql, len(parameters), "execute"))
        return self.connection.execute(sql, parameters)

    def executemany(self, sql, parameters):
        # Materialize only in tests; count every row-level DB-API execution,
        # so a regression to executemany cannot pass the bounded-batch gate.
        rows = list(parameters)
        self.calls.extend(SQLCall(sql, len(row), "executemany") for row in rows)
        return self.connection.executemany(sql, rows)

    def commit(self):
        self.commits += 1
        return self.connection.commit()

    def rollback(self):
        self.rollbacks += 1
        return self.connection.rollback()

    def cursor(self, *args, **kwargs):
        # Prevent an uninstrumented alternate path from silently passing.
        raise AssertionError("extend the SQL call probe before using a cursor")

    def executescript(self, sql):
        raise AssertionError("extend the SQL call probe before using executescript")

    def __getattr__(self, name):
        # Preserve real connection properties (e.g. in_transaction) and all
        # transaction/SQLite limit/trace behavior.
        return getattr(self.connection, name)

    def assert_single_immediate_transaction(self):
        assert [call.sql.strip().upper() for call in self.calls
                if call.sql.lstrip().upper().startswith("BEGIN")] == ["BEGIN IMMEDIATE"]
        assert not any(call.sql.lstrip().upper().startswith(("COMMIT", "END", "ROLLBACK"))
                       for call in self.calls)
        assert (self.commits, self.rollbacks) == (1, 0)

    def inserts(self, prefix):
        return [call for call in self.calls
                if call.sql.lstrip().upper().startswith(prefix.upper())]


@contextmanager
def capture_catalog_calls(catalog):
    connection = catalog._db
    probe = CatalogSQLProbe(connection)
    catalog._db = probe
    try:
        yield probe
    finally:
        catalog._db = connection


def assert_bounded_inserts(calls, *, expected, row_count, columns, variable_limit,
                           max_rows_per_statement=256):
    assert len(calls) == expected
    assert all(call.method == "execute" for call in calls)
    assert all(0 < call.bind_count <= variable_limit for call in calls)
    assert all(call.bind_count % columns == 0 for call in calls)
    assert all(call.bind_count // columns <= max_rows_per_statement for call in calls)
    assert sum(call.bind_count for call in calls) == row_count * columns
