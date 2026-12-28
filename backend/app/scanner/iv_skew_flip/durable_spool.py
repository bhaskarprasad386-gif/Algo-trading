"""Crash-recoverable, isolated SQLite spool for IV observation batches.

This module is opt-in: wiring it into the live sampler requires a separate
reviewed migration. The spool must reside in its own SQLite database, not the
scanner's shared application database.
"""
from __future__ import annotations

import json
from contextlib import contextmanager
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

    @contextmanager
    def _connect(self):
        """Commit/rollback AND close every SQLite connection deterministically.

        sqlite3.Connection.__exit__ alone does not close the descriptor.
        Under a one-second sampler that can leak file descriptors indefinitely.
        """
        db = sqlite3.connect(self.path, timeout=0.5)
        try:
            db.execute("PRAGMA busy_timeout=500")
            db.execute("PRAGMA synchronous=FULL")
            db.execute("PRAGMA journal_mode=WAL")
            with db:
                yield db
        finally:
            db.close()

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

    def append_batch(self, entries: list[tuple[str, dict[str, Any]]], *,
                     preserve_first_source: bool = False) -> tuple[int, int]:
        """Atomically stage a projection, or stage none on any failure.

        Validate and serialize before taking the SQLite writer lock. A
        duplicate identity with different content is an integrity error.
        """
        encoded: dict[str, str] = {}
        for identity, payload in entries:
            if not isinstance(identity, str) or not identity:
                raise ValueError("identity is required")
            value = json.dumps(payload, allow_nan=False, separators=(",", ":"), sort_keys=True)
            previous = encoded.setdefault(identity, value)
            if previous != value:
                raise SpoolIdentityConflictError("IV_SPOOL_SOURCE_IDENTITY_CONFLICT")
        if not encoded:
            return (0, 0)
        with self._connect() as db:
            db.execute("BEGIN IMMEDIATE")
            existing = {}
            identities = list(encoded)
            for offset in range(0, len(identities), 400):
                page = identities[offset:offset + 400]
                placeholders = ",".join("?" for _ in page)
                existing.update(db.execute(
                    f"SELECT identity,payload FROM pending WHERE identity IN ({placeholders})", page
                ).fetchall())
            for identity, payload in existing.items():
                if payload != encoded[identity]:
                    # The sampler can rederive a page after a crash between
                    # durable stage and source ACK. Keep the first exact
                    # captured payload, but reject a conflicting raw quote.
                    # Generic callers retain strict whole-payload equality.
                    old, new = json.loads(payload), json.loads(encoded[identity])
                    raw_fields = ("token", "underlying", "expiry", "strike", "option_type",
                                  "source_timestamp_ns", "oi", "oi_timestamp_ns",
                                  "bid", "ask", "ltp", "mark", "volume")
                    if not preserve_first_source or any(
                        old.get(field) != new.get(field) for field in raw_fields
                    ):
                        raise SpoolIdentityConflictError("IV_SPOOL_SOURCE_IDENTITY_CONFLICT")
            missing = [(identity, value) for identity, value in encoded.items()
                       if identity not in existing]
            count = db.execute("SELECT COUNT(*) FROM pending").fetchone()[0]
            if count + len(missing) > self.max_pending:
                raise SpoolCapacityError("durable IV spool capacity reached")
            db.executemany("INSERT INTO pending(identity,payload) VALUES (?,?)", missing)
        return (len(missing), len(existing))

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

    def capacity_snapshot(self) -> dict[str, int | bool]:
        """Read-only backlog pressure snapshot for rollout health checks.

        No write transaction, pruning, or automatic data eviction is allowed.
        This count-based limit is not a disk-free-space guarantee.
        """
        pending = self.pending_count()
        return {
            "pending": pending,
            "max_pending": self.max_pending,
            "remaining": max(0, self.max_pending - pending),
            "at_capacity": pending >= self.max_pending,
        }

    def pending_count(self) -> int:
        with self._connect() as db:
            return int(db.execute("SELECT COUNT(*) FROM pending").fetchone()[0])
