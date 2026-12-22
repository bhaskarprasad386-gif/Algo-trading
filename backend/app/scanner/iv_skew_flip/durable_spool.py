"""Crash-recoverable, isolated SQLite spool for IV observation batches.

This module is opt-in: wiring it into the live sampler requires a separate
reviewed migration. The spool must reside in its own SQLite database, not the
scanner's shared application database.
"""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any


class SpoolCapacityError(RuntimeError):
    """No record was accepted because the durable spool is at capacity."""


class SpoolIdentityConflictError(RuntimeError):
    """A source identity was reused with different observation data."""


class DurableIVSpool:
    def __init__(self, path: str | Path, *, max_pending: int = 100_000) -> None:
        if max_pending < 1:
            raise ValueError("max_pending must be positive")
        self.path = str(path)
        self.max_pending = max_pending
        Path(self.path).parent.mkdir(parents=True, exist_ok=True)
        with self._connect() as db:
            db.execute("""CREATE TABLE IF NOT EXISTS pending (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                identity TEXT NOT NULL UNIQUE,
                payload TEXT NOT NULL
            )""")

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, timeout=0.5)
        db.execute("PRAGMA busy_timeout=500")
        db.execute("PRAGMA synchronous=FULL")
        db.execute("PRAGMA journal_mode=WAL")
        return db

    def append(self, identity: str, payload: dict[str, Any]) -> bool:
        """Return True only after durable commit; False for existing identity."""
        if not identity:
            raise ValueError("identity is required")
        encoded = json.dumps(payload, allow_nan=False, separators=(",", ":"), sort_keys=True)
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            existing = db.execute("SELECT payload FROM pending WHERE identity=?", (identity,)).fetchone()
            if existing is not None:
                if existing[0] != encoded:
                    raise SpoolIdentityConflictError("IV_SPOOL_SOURCE_IDENTITY_CONFLICT")
                return False
            count = db.execute("SELECT COUNT(*) FROM pending").fetchone()[0]
            if count >= self.max_pending:
                raise SpoolCapacityError("durable IV spool capacity reached")
            db.execute("INSERT INTO pending(identity,payload) VALUES (?,?)", (identity, encoded))
        return True

    def peek(self, limit: int = 2048) -> list[tuple[int, str, dict[str, Any]]]:
        if limit < 1:
            raise ValueError("limit must be positive")
        with self._connect() as db:
            rows = db.execute(
                "SELECT id,identity,payload FROM pending ORDER BY id LIMIT ?", (limit,)
            ).fetchall()
        return [(row_id, identity, json.loads(payload)) for row_id, identity, payload in rows]

    def acknowledge(self, row_ids: list[int]) -> int:
        """Call ONLY after the destination database transaction commits."""
        if not row_ids:
            return 0
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            return sum(
                db.execute("DELETE FROM pending WHERE id=?", (row_id,)).rowcount
                for row_id in dict.fromkeys(row_ids)
            )

    def pending_count(self) -> int:
        with self._connect() as db:
            return int(db.execute("SELECT COUNT(*) FROM pending").fetchone()[0])
