"""Opt-in durable stateful strategy-worker foundation.

A trusted, side-effect-free reducer runs outside all source SQLite transactions.
The resulting bounded state and its exact replay cursor commit together in the
worker's private FULL-sync database. No broker, strategy or order wiring here.
"""
from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
import json
import math
from pathlib import Path
import re
import sqlite3
import stat
from time import monotonic
from typing import Any

from .shared_index_external_replay import (
    ExternalConsumerCheckpoint, ExternalDurableConsumer, ExternalReplayUnavailable,
    _NAME, _readonly, _sequence,
)

_PROJECTION_APPLICATION_ID = 0x53495050  # SIPP; cannot be opened by validation-only workers.
MAX_STATE_BYTES = 256 * 1024
MAX_STATE_DEPTH = 32
MAX_STATE_NODES = 16384


def _contract(value: str) -> str:
    if not isinstance(value, str) or not _NAME.fullmatch(value):
        raise ValueError("projection requires a versioned safe reducer contract")
    return value


def _encode_state(value: dict) -> str:
    """Bound the JSON state before serialization; no custom encoders or NaN."""
    if type(value) is not dict:
        raise ExternalReplayUnavailable("projection state must be a JSON object")
    nodes = 0

    def visit(item, depth):
        nonlocal nodes
        nodes += 1
        if depth > MAX_STATE_DEPTH or nodes > MAX_STATE_NODES:
            raise ExternalReplayUnavailable("projection state structure exceeds bound")
        kind = type(item)
        if kind is dict:
            for key, child in item.items():
                if type(key) is not str or len(key) > MAX_STATE_BYTES:
                    raise ExternalReplayUnavailable("invalid projection state key")
                visit(child, depth + 1)
        elif kind is list:
            for child in item:
                visit(child, depth + 1)
        elif kind is str:
            if len(item) > MAX_STATE_BYTES:
                raise ExternalReplayUnavailable("projection state string exceeds bound")
        elif kind is int:
            if not -(2**63) <= item < 2**63:
                raise ExternalReplayUnavailable("projection state integer outside signed 64-bit range")
        elif kind is float:
            if not math.isfinite(item):
                raise ExternalReplayUnavailable("non-finite projection state")
        elif item is not None and kind is not bool:
            raise ExternalReplayUnavailable("projection state contains a non-JSON value")

    visit(value, 0)
    try:
        # Incremental canonical encoding enforces the aggregate byte limit
        # before joining all chunks, even when Unicode escapes expand strings.
        chunks = []
        size = 0
        for chunk in json.JSONEncoder(sort_keys=True, separators=(",", ":"), ensure_ascii=True,
                                      allow_nan=False).iterencode(value):
            size += len(chunk)  # ensure_ascii guarantees ASCII byte length
            if size > MAX_STATE_BYTES:
                raise ExternalReplayUnavailable("projection state exceeds byte bound")
            chunks.append(chunk)
        return "".join(chunks)
    except (ValueError, TypeError, RecursionError, UnicodeError) as exc:
        raise ExternalReplayUnavailable("invalid projection state") from exc


@dataclass(frozen=True)
class ProjectionSnapshot:
    contract: str
    stream_id: str
    sequence: int
    updated_at_ns: int
    state: dict[str, Any]


def _validate_contract(db, contract):
    if db.execute("SELECT reducer_contract FROM projection_contract WHERE singleton=1").fetchone() != (contract,):
        raise ExternalReplayUnavailable("projection reducer contract mismatch")


def _load_snapshot(db, contract: str) -> ProjectionSnapshot | None:
    _validate_contract(db, contract)
    cursor = db.execute("SELECT stream_id,sequence,updated_at_ns FROM checkpoint WHERE singleton=1").fetchone()
    # Never materialize an arbitrarily large corrupted SQL TEXT into Python.
    row = db.execute(
        "SELECT stream_id,sequence,updated_at_ns,state_hash,"
        "CASE WHEN length(CAST(state_json AS BLOB))<=? THEN state_json ELSE NULL END "
        "FROM projection_state WHERE singleton=1", (MAX_STATE_BYTES,),
    ).fetchone()
    if cursor is None and row is None:
        return None
    if cursor is None or row is None or tuple(row[:3]) != tuple(cursor):
        raise ExternalReplayUnavailable("projection state and replay cursor disagree")
    stream, sequence, updated, digest, encoded = row
    if (not isinstance(stream, str) or not re.fullmatch(r"[0-9a-f]{32}", stream)
            or _sequence(sequence) == 0 or type(updated) is not int or updated <= 0
            or type(encoded) is not str or type(digest) is not str or len(digest) != 64):
        raise ExternalReplayUnavailable("invalid projection snapshot metadata")
    try:
        if sha256(encoded.encode("ascii")).hexdigest() != digest:
            raise ExternalReplayUnavailable("projection state checksum mismatch")
        state = json.loads(encoded)
        if _encode_state(state) != encoded:
            raise ExternalReplayUnavailable("non-canonical projection state")
    except (ValueError, UnicodeError, RecursionError) as exc:
        raise ExternalReplayUnavailable("invalid projection state encoding") from exc
    return ProjectionSnapshot(contract, stream, sequence, updated, state)


class ExternalProjectionCheckpoint(ExternalConsumerCheckpoint):
    """Separate application identity prevents reusing an ack-only cursor."""

    APPLICATION_ID = _PROJECTION_APPLICATION_ID

    def __init__(self, directory, name, *, reducer_contract: str):
        self.reducer_contract = _contract(reducer_contract)
        super().__init__(directory, name)
        try:
            self.load_projection()
        except BaseException:
            self.close()
            raise

    def _initialize_schema(self, db):
        super()._initialize_schema(db)
        db.execute("CREATE TABLE projection_contract (singleton INTEGER PRIMARY KEY CHECK(singleton=1), "
                   "reducer_contract TEXT NOT NULL)")
        db.execute("INSERT INTO projection_contract VALUES(1,?)", (self.reducer_contract,))
        db.execute("CREATE TABLE projection_state (singleton INTEGER PRIMARY KEY CHECK(singleton=1), "
                   "stream_id TEXT NOT NULL, sequence INTEGER NOT NULL CHECK(sequence>0), "
                   "updated_at_ns INTEGER NOT NULL, state_hash TEXT NOT NULL, state_json TEXT NOT NULL)")

    def _validate_schema(self, db):
        super()._validate_schema(db)
        _validate_contract(db, self.reducer_contract)
        db.execute("SELECT stream_id,sequence,updated_at_ns,state_hash,state_json FROM projection_state LIMIT 0")

    def load_projection(self):
        # Exclusive worker lease excludes all other supported writers.
        stream, cursor, shards = self.load()
        snapshot = _load_snapshot(self._connection(), self.reducer_contract)
        if snapshot is None:
            if stream is not None or cursor != 0:
                raise ExternalReplayUnavailable("projection checkpoint has no state")
            state = {}
        else:
            if snapshot.stream_id != stream or snapshot.sequence != cursor:
                raise ExternalReplayUnavailable("projection snapshot cursor mismatch")
            state = snapshot.state
        return stream, cursor, shards, state

    def commit(self, page):
        raise ExternalReplayUnavailable("projection requires atomic state and cursor commit")

    @staticmethod
    def _write_projection(db, values):
        db.execute(
            "INSERT INTO projection_state VALUES(1,?,?,?,?,?) ON CONFLICT(singleton) DO UPDATE SET "
            "stream_id=excluded.stream_id,sequence=excluded.sequence,updated_at_ns=excluded.updated_at_ns,"
            "state_hash=excluded.state_hash,state_json=excluded.state_json", values,
        )

    def commit_projection(self, page, state):
        encoded = _encode_state(state)
        self.load_projection()  # refuse a corrupt or incomplete predecessor
        values = self._checkpoint_values(page)
        stream, seq, _shards, updated = values
        db = self._connection()
        with db:
            self._write_checkpoint(db, values)
            self._write_projection(db, (stream, seq, updated, sha256(encoded.encode("ascii")).hexdigest(), encoded))


class ExternalProjectionConsumer(ExternalDurableConsumer):
    """Trusted reducer(page, prior_state) -> JSON object; no external side effects."""

    CHECKPOINT_APPLICATION_ID = _PROJECTION_APPLICATION_ID

    def __init__(self, reader, checkpoint: ExternalProjectionCheckpoint, *, page_size=128):
        if not isinstance(checkpoint, ExternalProjectionCheckpoint):
            raise TypeError("atomic projection checkpoint required")
        super().__init__(reader, checkpoint, page_size=page_size)
        self._prior_state = {}
        self.checkpoint.load_projection()

    def _load_replay_cursor(self):
        stream, cursor, shards, self._prior_state = self.checkpoint.load_projection()
        return stream, cursor, shards

    def _materialize(self, page, handler):
        # No source or private writer transaction is held during computation.
        # Every retry starts from freshly decoded durable predecessor state.
        return handler(page, self._prior_state)

    def _acknowledge(self, page, materialized):
        self.checkpoint.commit_projection(page, materialized)

    def snapshot(self):
        return {**super().snapshot(), "checkpoint_mode": "ATOMIC_PRIVATE_PROJECTION",
                "reducer_contract": self.checkpoint.reducer_contract}


def read_projection_snapshot(path: str | Path, *, reducer_contract: str) -> ProjectionSnapshot | None:
    """Read one transactional cursor/state pair without a writer lease or broker."""
    contract = _contract(reducer_contract)
    path = Path(path).absolute()
    try:
        info = path.lstat()
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ExternalReplayUnavailable("unsafe projection database")
        with _readonly(path, monotonic() + .5) as db:
            if db.execute("PRAGMA application_id").fetchone()[0] != _PROJECTION_APPLICATION_ID:
                raise ExternalReplayUnavailable("not an atomic projection database")
            return _load_snapshot(db, contract)
    except (OSError, ValueError, sqlite3.Error) as exc:
        raise ExternalReplayUnavailable("projection snapshot unavailable") from exc
