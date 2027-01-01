""""Process-safe arrival sequence allocation for shared SQLite market-data journals.

A small coordination database is deliberately separate from daily event shards:
reservations survive shard rotation and can be committed before the event write.
A crash may leave a sequence gap, but can never make that sequence reusable.
The advisory lock is held through the caller's event commit so concurrent
processes cannot publish a later sequence before an earlier event is durable.
"""

from __future__ import annotations

from contextlib import closing, contextmanager
import fcntl
from os import getpid
from pathlib import Path
import sqlite3
from threading import Lock
from time import perf_counter
from typing import Callable, Iterator, TypeVar
from uuid import uuid4

T = TypeVar("T")


class SQLiteArrivalSequenceCoordinator:
    """Serialize durable sequence reservation + event commit across processes."""

    def __init__(self, base_path: str | Path, *, profile_callback: Callable[[str, float], None] | None = None, synchronous: str = "FULL") -> None:
        synchronous = str(synchronous).upper()
        if synchronous not in {"NORMAL", "FULL"}:
            raise ValueError("synchronous must be NORMAL or FULL")
        self.synchronous = synchronous
        self._profile_callback = profile_callback
        base = Path(base_path)
        base.parent.mkdir(parents=True, exist_ok=True)
        self.database_path = base.with_name(f"{base.stem}_arrival_sequence.sqlite3")
        self.lock_path = base.with_name(f"{base.stem}_arrival_sequence.lock")
        # Receive identities are a distinct, never-reused namespace, not journal
        # arrival positions. They share the existing durable ledger (including
        # its migration watermark), but must not wait for ordered shard I/O.
        self.receive_identity_lock_path = base.with_name(f"{base.stem}_receive_identity.lock")
        # A connection belongs to this process, with one short in-process
        # transaction mutex. Keep it open across batches: reconnecting on
        # every reservation repeats WAL/statement setup and can force costly
        # last-connection checkpoints. Each reservation still commits FULL
        # before the event operation while the ordered process lock is held.
        self._owner_pid = getpid()
        self._ledger_lock = Lock()
        self._connection: sqlite3.Connection | None = None
        # Keep receive-ID reservations on their own WAL connection. A FULL
        # fsync of that namespace must not hold the event allocator's Python
        # mutex while it validates a previously reserved ordered range.
        # SQLite still serializes actual writes to the same durable ledger.
        self._receive_ledger_lock = Lock()
        self._receive_connection: sqlite3.Connection | None = None
        # Only accessed under the ordered interprocess lock. A competing
        # allocator invalidates the cached range via its durable high watermark.
        self._ordered_reservations: dict[tuple[str, str], tuple[int, int]] = {}
        with self.lock_path.open("a+b") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            try:
                connection = sqlite3.connect(
                    self.database_path, timeout=30.0, check_same_thread=False
                )
                try:
                    mode = connection.execute("PRAGMA journal_mode=WAL").fetchone()
                    if mode is None or str(mode[0]).lower() != "wal":
                        raise RuntimeError("SQLite refused WAL for arrival sequence ledger")
                    connection.execute(f"PRAGMA synchronous={self.synchronous}")
                    connection.execute("PRAGMA busy_timeout=30000")
                    connection.execute(
                        """CREATE TABLE IF NOT EXISTS arrival_sequence (
                            source TEXT NOT NULL,
                            timeframe TEXT NOT NULL,
                            last_sequence INTEGER NOT NULL,
                            PRIMARY KEY(source, timeframe)
                        )"""
                    )
                    # Durable stream identity survives ordinary owner restarts.
                    # A recreated ledger gets a new identity, fencing old external checkpoints.
                    connection.execute(
                        "CREATE TABLE IF NOT EXISTS arrival_stream_identity "
                        "(singleton INTEGER PRIMARY KEY CHECK(singleton=1), stream_id TEXT NOT NULL)"
                    )
                    connection.execute(
                        "INSERT OR IGNORE INTO arrival_stream_identity VALUES(1, ?)", (uuid4().hex,)
                    )
                    self.stream_identity = str(connection.execute(
                        "SELECT stream_id FROM arrival_stream_identity WHERE singleton=1"
                    ).fetchone()[0])
                    connection.execute(
                        """CREATE TABLE IF NOT EXISTS recorder_shard_verifications (
                            shard_name TEXT NOT NULL,
                            source TEXT NOT NULL,
                            timeframe TEXT NOT NULL,
                            stream_identity TEXT NOT NULL,
                            schema_version INTEGER NOT NULL,
                            shard_identity TEXT NOT NULL,
                            file_dev INTEGER NOT NULL,
                            file_ino INTEGER NOT NULL,
                            file_size INTEGER NOT NULL,
                            file_mtime_ns INTEGER NOT NULL,
                            file_ctime_ns INTEGER NOT NULL DEFAULT 0,
                            committed_sequence INTEGER NOT NULL CHECK(committed_sequence >= 0),
                            receive_identity_ns INTEGER NOT NULL CHECK(receive_identity_ns >= 0),
                            verified_at_ns INTEGER NOT NULL,
                            PRIMARY KEY(shard_name, source, timeframe)
                        )"""
                    )
                    if "file_ctime_ns" not in {row[1] for row in connection.execute(
                        "PRAGMA table_info(recorder_shard_verifications)"
                    )}:
                        connection.execute("ALTER TABLE recorder_shard_verifications ADD COLUMN file_ctime_ns INTEGER NOT NULL DEFAULT 0")
                    connection.commit()
                except BaseException:
                    connection.close()
                    raise
                self._connection = connection
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)

    def _assert_owner(self) -> None:
        if getpid() != self._owner_pid:
            # An inherited SQLite handle and mutex are not safe after fork.
            # Child processes must construct their own coordinator.
            raise RuntimeError("arrival sequence coordinator belongs to another process")

    @contextmanager
    def _ledger_transaction(self) -> Iterator[sqlite3.Connection]:
        self._assert_owner()
        with self._ledger_lock:
            connection = self._connection
            if connection is None:
                raise RuntimeError("arrival sequence coordinator is closed")
            # Context manager rolls back on failure; it does not close the
            # connection. Release the mutex before any shard operation so
            # independent receive-ID reservations do not wait on replay I/O.
            with connection:
                yield connection

    @contextmanager
    def _receive_ledger_transaction(self) -> Iterator[sqlite3.Connection]:
        """Separate receive namespace connection, with unchanged FULL-sync durability."""
        self._assert_owner()
        with self._receive_ledger_lock:
            if self._connection is None:
                raise RuntimeError("arrival sequence coordinator is closed")
            if self._receive_connection is None:
                # The ledger was initialized in WAL mode by the owner. Do not
                # change its journal mode or create a replacement on reopen.
                connection = sqlite3.connect(
                    self.database_path.resolve().as_uri() + "?mode=rw",
                    uri=True, timeout=30.0, check_same_thread=False,
                )
                try:
                    mode = connection.execute("PRAGMA journal_mode").fetchone()
                    if mode is None or str(mode[0]).lower() != "wal":
                        raise RuntimeError("arrival sequence ledger is not in WAL mode")
                    connection.execute(f"PRAGMA synchronous={self.synchronous}")
                    connection.execute("PRAGMA busy_timeout=30000")
                except BaseException:
                    connection.close()
                    raise
                self._receive_connection = connection
            with self._receive_connection as connection:
                yield connection

    def initialize_replay_roster(self, baseline, *, valid):
        from .shared_replay_roster import initialize
        with self._ledger_transaction() as db:
            return initialize(db, self.stream_identity, baseline, valid=valid)

    def register_replay_shards(self, additions):
        from .shared_replay_roster import register
        with self._ledger_transaction() as db:
            return register(db, self.stream_identity, additions)

    def poison_replay_roster(self):
        from .shared_replay_roster import poison
        with self._ledger_transaction() as db:
            poison(db)

    def close(self) -> None:
        """Close this process's ledger after the caller has drained writers."""
        self._assert_owner()
        # Close after append, prefetch and event workers have drained.
        # Never permit a lazy receive connection to reopen a closed ledger.
        with self._receive_ledger_lock, self._ledger_lock:
            if self._receive_connection is not None:
                self._receive_connection.close()
                self._receive_connection = None
            if self._connection is not None:
                self._connection.close()
                self._connection = None

    def _record_profile(self, phase: str, elapsed_seconds: float) -> None:
        """Emit optional diagnostics without allowing them to affect admission.

        Profiling is observational only: callback failures must never interrupt
        sequence reservation, durable event commit, or release of the file lock.
        """
        callback = self._profile_callback
        if callback is None:
            return
        try:
            callback(phase, elapsed_seconds * 1000.0)
        except Exception:
            # Diagnostics are deliberately best-effort and fail-open.
            return

    def ensure_at_least(self, *, source: str, timeframe: str, minimum: int) -> None:
        """Seed the durable allocator from event shards during legacy migration."""
        self._assert_owner()
        if isinstance(minimum, bool) or not isinstance(minimum, int) or minimum < 0:
            raise ValueError("minimum must be a non-negative integer")
        with self.lock_path.open("a+b") as lock_file:
            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
            try:
                with self._ledger_transaction() as connection:
                    connection.execute("BEGIN IMMEDIATE")
                    connection.execute(
                        """INSERT INTO arrival_sequence(source,timeframe,last_sequence)
                           VALUES(?,?,?)
                           ON CONFLICT(source,timeframe)
                           DO UPDATE SET last_sequence=MAX(last_sequence, excluded.last_sequence)
                           WHERE arrival_sequence.last_sequence < excluded.last_sequence""",
                        (source, timeframe, minimum),
                    )
                    connection.commit()
            finally:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)

    def latest_reserved_sequence(self, *, source: str, timeframe: str) -> int:
        """Read the durable reservation watermark without taking the writer lock.

        This is a conservative replay hint, not proof that every reserved event
        has committed. A value above a consumer checkpoint requires a normal
        journal scan; a value at or below the checkpoint proves no later
        sequence can have been committed.
        """
        if not source.strip() or not timeframe.strip():
            raise ValueError("source and timeframe are required")
        self._assert_owner()
        with closing(sqlite3.connect(
            f"file:{self.database_path.resolve()}?mode=ro",
            uri=True,
            timeout=0.25,
        )) as connection:
            connection.execute("PRAGMA query_only=ON")
            row = connection.execute(
                "SELECT last_sequence FROM arrival_sequence WHERE source=? AND timeframe=?",
                (source, timeframe),
            ).fetchone()
        return int(row[0]) if row is not None else 0

    def get_verified_shard_checkpoint(
        self, *, shard_name: str, source: str, timeframe: str,
    ) -> dict[str, int | str] | None:
        """Read a previously verified historical shard record without taking the writer lock."""
        if not shard_name.strip() or not source.strip() or not timeframe.strip():
            raise ValueError("shard_name, source and timeframe are required")
        self._assert_owner()
        with closing(sqlite3.connect(
            f"file:{self.database_path.resolve()}?mode=ro",
            uri=True,
            timeout=0.5,
        )) as connection:
            connection.execute("PRAGMA query_only=ON")
            row = connection.execute(
                """SELECT stream_identity, schema_version, shard_identity,
                          file_dev, file_ino, file_size, file_mtime_ns, file_ctime_ns,
                          committed_sequence, receive_identity_ns, verified_at_ns
                   FROM recorder_shard_verifications
                   WHERE shard_name=? AND source=? AND timeframe=?""",
                (shard_name, source, timeframe),
            ).fetchone()
        if row is None:
            return None
        return {
            "stream_identity": str(row[0]),
            "schema_version": int(row[1]),
            "shard_identity": str(row[2]),
            "file_dev": int(row[3]),
            "file_ino": int(row[4]),
            "file_size": int(row[5]),
            "file_mtime_ns": int(row[6]),
            "file_ctime_ns": int(row[7]),
            "committed_sequence": int(row[8]),
            "receive_identity_ns": int(row[9]),
            "verified_at_ns": int(row[10]),
        }

    def record_verified_shard_checkpoint(
        self, *, shard_name: str, source: str, timeframe: str,
        schema_version: int, shard_identity: str,
        file_dev: int, file_ino: int, file_size: int, file_mtime_ns: int,
        committed_sequence: int, receive_identity_ns: int, file_ctime_ns: int = 0,
    ) -> None:
        """Persist a verified historical shard checkpoint bound to stream, schema, and file stat."""
        from time import time_ns
        if not shard_name.strip() or not source.strip() or not timeframe.strip():
            raise ValueError("shard_name, source and timeframe are required")
        self._assert_owner()
        with self._ledger_transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                """INSERT INTO recorder_shard_verifications
                   (shard_name, source, timeframe, stream_identity, schema_version,
                    shard_identity, file_dev, file_ino, file_size, file_mtime_ns, file_ctime_ns,
                    committed_sequence, receive_identity_ns, verified_at_ns)
                   VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)
                   ON CONFLICT(shard_name, source, timeframe) DO UPDATE SET
                   stream_identity=excluded.stream_identity,
                   schema_version=excluded.schema_version,
                   shard_identity=excluded.shard_identity,
                   file_dev=excluded.file_dev,
                   file_ino=excluded.file_ino,
                   file_size=excluded.file_size,
                   file_mtime_ns=excluded.file_mtime_ns,
                   committed_sequence=excluded.committed_sequence,
                   receive_identity_ns=excluded.receive_identity_ns,
                   verified_at_ns=excluded.verified_at_ns""",
                (
                    shard_name, source, timeframe, self.stream_identity, int(schema_version),
                    str(shard_identity), int(file_dev), int(file_ino), int(file_size), int(file_mtime_ns), int(file_ctime_ns),
                    int(committed_sequence), int(receive_identity_ns), time_ns(),
                ),
            )
            connection.commit()

    def invalidate_verified_shard_checkpoint(
        self, *, shard_name: str, source: str, timeframe: str,
    ) -> None:
        """Remove a cached historical shard verification when its state is invalidated."""
        self._assert_owner()
        with self._ledger_transaction() as connection:
            connection.execute("BEGIN IMMEDIATE")
            connection.execute(
                "DELETE FROM recorder_shard_verifications WHERE shard_name=? AND source=? AND timeframe=?",
                (shard_name, source, timeframe),
            )
            connection.commit()

    def _reserve_durable_end(self, source: str, timeframe: str, count: int,
                             *, phases: dict[str, float] | None = None) -> int:
        """Advance one ledger namespace, committing before returning its end."""
        maximum = (1 << 63) - 1
        if count > maximum:
            raise OverflowError("arrival sequence range exceeds SQLite integer limit")
        # Only batch callers opt into this detail. Collect elapsed clocks
        # locally; never invoke profiling callbacks inside either writer lock.
        mutex_started = perf_counter() if phases is not None else None
        transaction = (self._receive_ledger_transaction
                       if (source, timeframe) == ("shared-index-receive-identity", "tick")
                       else self._ledger_transaction)
        with transaction() as connection:
            if phases is not None:
                phases["sequence_ledger_mutex_wait"] = perf_counter() - mutex_started
                phase_started = perf_counter()
            try:
                connection.execute("BEGIN IMMEDIATE")
            finally:
                if phases is not None:
                    phases["sequence_ledger_begin"] = perf_counter() - phase_started
            if phases is not None:
                phase_started = perf_counter()
            if sqlite3.sqlite_version_info >= (3, 35, 0):
                # SQLite arithmetic otherwise promotes overflowing INTEGER
                # values to REAL. Reject overflow rather than reuse a rounded ID.
                with closing(connection.execute(
                    """INSERT INTO arrival_sequence(source,timeframe,last_sequence)
                       VALUES(?,?,?)
                       ON CONFLICT(source,timeframe) DO UPDATE
                       SET last_sequence=arrival_sequence.last_sequence+excluded.last_sequence
                       WHERE typeof(arrival_sequence.last_sequence)='integer'
                         AND arrival_sequence.last_sequence BETWEEN 0 AND ?
                       RETURNING last_sequence""",
                    (source, timeframe, count, maximum - count),
                )) as cursor:
                    row = cursor.fetchone()
                if row is None:
                    raise OverflowError("arrival sequence ledger exhausted or invalid")
                last_sequence = row[0]
            else:
                # Keep compatibility with pre-RETURNING SQLite deployments.
                row = connection.execute(
                    "SELECT last_sequence FROM arrival_sequence WHERE source=? AND timeframe=?",
                    (source, timeframe),
                ).fetchone()
                previous = row[0] if row is not None else 0
                if type(previous) is not int or not 0 <= previous <= maximum - count:
                    raise OverflowError("arrival sequence ledger exhausted or invalid")
                last_sequence = previous + count
                connection.execute(
                    """INSERT INTO arrival_sequence(source,timeframe,last_sequence)
                       VALUES(?,?,?)
                       ON CONFLICT(source,timeframe)
                       DO UPDATE SET last_sequence=excluded.last_sequence""",
                    (source, timeframe, last_sequence),
                )
            if type(last_sequence) is not int or not count <= last_sequence <= maximum:
                raise OverflowError("arrival sequence ledger returned an invalid integer")
            if phases is not None:
                phases["sequence_ledger_statement"] = perf_counter() - phase_started
                phase_started = perf_counter()
            try:
                connection.commit()
            finally:
                if phases is not None:
                    phases["sequence_ledger_commit"] = perf_counter() - phase_started
        return last_sequence

    def reserve_range(
        self,
        *,
        source: str,
        timeframe: str,
        count: int,
    ) -> tuple[int, ...]:
        """Durably reserve a globally unique contiguous range without an event write.

        This is intended for background batch allocators. The process-shared
        advisory lock and SQLite transaction make ranges disjoint across
        processes. A crash after reservation may leave a gap; reserved values
        are never returned to the allocator. The lock is released before any
        caller-side spool I/O, so slow fsync work cannot hold the ledger lock.
        """
        self._assert_owner()
        if not source.strip() or not timeframe.strip():
            raise ValueError("source and timeframe are required")
        if isinstance(count, bool) or not isinstance(count, int) or count < 1:
            raise ValueError("count must be a positive integer")

        # Only the spool receive-ID namespace may bypass the ordered event
        # commit lock. BEGIN IMMEDIATE still serializes ledger transactions,
        # including with older versions using the original lock.
        lock_path = (
            self.receive_identity_lock_path
            if (source, timeframe) == ("shared-index-receive-identity", "tick")
            else self.lock_path
        )
        lock_started = perf_counter()
        lock_wait_seconds: float | None = None
        allocator_seconds: float | None = None
        reserved: tuple[int, ...] | None = None
        try:
            with lock_path.open("a+b") as lock_file:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
                lock_acquired_at = perf_counter()
                lock_wait_seconds = lock_acquired_at - lock_started
                try:
                    allocator_started = perf_counter()
                    last_sequence = self._reserve_durable_end(source, timeframe, count)
                    first_sequence = last_sequence - count + 1
                    allocator_seconds = perf_counter() - allocator_started
                    reserved = tuple(range(first_sequence, last_sequence + 1))
                finally:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        finally:
            # Profiling callbacks execute after releasing the process-shared lock.
            if lock_wait_seconds is not None:
                self._record_profile("lock_wait", lock_wait_seconds)
            if allocator_seconds is not None:
                self._record_profile("sequence_ledger", allocator_seconds)
        if reserved is None:
            raise RuntimeError("durable range reservation did not complete")
        return reserved

    def run_serialized(
        self,
        *,
        source: str,
        timeframe: str,
        operation: Callable[[int], T],
    ) -> T:
        """Reserve a never-reused sequence and run its durable event operation.

        The reservation commits first. If the process crashes before the event
        transaction commits, the reserved value is intentionally a gap. The
        lock remains held until operation returns, preserving commit order
        across processes even though reservation and event live in separate DBs.
        """
        self._assert_owner()
        if not source.strip() or not timeframe.strip():
            raise ValueError("source and timeframe are required")
        if not callable(operation):
            raise TypeError("operation must be callable")

        lock_started = perf_counter()
        lock_wait_seconds = allocator_seconds = event_seconds = None
        try:
            with self.lock_path.open("a+b") as lock_file:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
                lock_wait_seconds = perf_counter() - lock_started
                try:
                    allocator_started = perf_counter()
                    sequence = self._reserve_durable_end(source, timeframe, 1)
                    allocator_seconds = perf_counter() - allocator_started
                    event_started = perf_counter()
                    try:
                        return operation(sequence)
                    finally:
                        event_seconds = perf_counter() - event_started
                finally:
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        finally:
            # Match batch/range reservation: metrics must not extend the
            # process-wide commit lock, including when an operation fails.
            if lock_wait_seconds is not None:
                self._record_profile("lock_wait", lock_wait_seconds)
            if allocator_seconds is not None:
                self._record_profile("sequence_ledger", allocator_seconds)
            if event_seconds is not None:
                self._record_profile("event_operation", event_seconds)

    def _reserve_ordered_batch(
        self, source: str, timeframe: str, count: int, block_size: int,
        *, phases: dict[str, float] | None = None,
    ) -> tuple[int, int]:
        """Reuse only a previously FULL-synced range under the ordered lock.

        Check the durable high watermark before reuse. If another writer has
        reserved any newer sequence (including an older software version),
        abandon the old tail: no later commit may publish a lower sequence.
        A restart also abandons the tail. Gaps are legal, reuse is not.
        """
        key = (source, timeframe)
        cached = self._ordered_reservations.pop(key, None)
        if block_size > 1 and cached is not None:
            next_sequence, reserved_end = cached
            with self._ledger_transaction() as connection:
                row = connection.execute(
                    "SELECT last_sequence FROM arrival_sequence WHERE source=? AND timeframe=?",
                    key,
                ).fetchone()
            if row is not None and type(row[0]) is int and row[0] == reserved_end:
                if next_sequence + count - 1 > reserved_end:
                    # Extend the same range before using its remaining tail.
                    # The ordered lock prevents another writer intervening.
                    extra = max(block_size, next_sequence + count - 1 - reserved_end)
                    reserved_end = self._reserve_durable_end(source, timeframe, extra, phases=phases)
                last = next_sequence + count - 1
                if last < reserved_end:
                    self._ordered_reservations[key] = (last + 1, reserved_end)
                return next_sequence, last
        reserved_count = max(count, block_size)
        reserved_end = self._reserve_durable_end(source, timeframe, reserved_count, phases=phases)
        first = reserved_end - reserved_count + 1
        last = first + count - 1
        if last < reserved_end:
            self._ordered_reservations[key] = (last + 1, reserved_end)
        return first, last

    def run_serialized_batch(
        self,
        *,
        source: str,
        timeframe: str,
        count: int,
        operation: Callable[[tuple[int, ...]], T],
        reservation_block_size: int = 1,
    ) -> T:
        """Reserve a contiguous sequence range and durably commit its batch.

        The advisory lock spans the complete ordered batch commit. A crash may
        leave a range gap, but no later process can commit a higher sequence
        while an earlier batch is still being written. Profiling callbacks are
        deliberately deferred until after unlocking so diagnostics never extend
        the cross-process critical section.
        """
        self._assert_owner()
        if not source.strip() or not timeframe.strip():
            raise ValueError("source and timeframe are required")
        if isinstance(count, bool) or not isinstance(count, int) or count < 1:
            raise ValueError("count must be a positive integer")
        if (type(reservation_block_size) is not int
                or not 1 <= reservation_block_size <= 4096):
            raise ValueError("reservation block size must be between 1 and 4096")
        if not callable(operation):
            raise TypeError("operation must be callable")

        lock_started = perf_counter()
        lock_acquired_at: float | None = None
        lock_wait_seconds: float | None = None
        allocator_seconds: float | None = None
        event_seconds: float | None = None
        lock_hold_seconds: float | None = None
        ledger_phases: dict[str, float] | None = {} if self._profile_callback is not None else None
        try:
            with self.lock_path.open("a+b") as lock_file:
                fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
                lock_acquired_at = perf_counter()
                lock_wait_seconds = lock_acquired_at - lock_started
                try:
                    allocator_started = perf_counter()
                    first_sequence, last_sequence = self._reserve_ordered_batch(
                        source, timeframe, count, reservation_block_size, phases=ledger_phases)
                    allocator_seconds = perf_counter() - allocator_started

                    event_started = perf_counter()
                    try:
                        return operation(tuple(range(first_sequence, last_sequence + 1)))
                    except BaseException:
                        # Never reuse the tail of a batch with uncertain commit status.
                        self._ordered_reservations.pop((source, timeframe), None)
                        raise
                    finally:
                        event_seconds = perf_counter() - event_started
                finally:
                    if lock_acquired_at is not None:
                        lock_hold_seconds = perf_counter() - lock_acquired_at
                    fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        finally:
            # Metrics locks and optional external profilers must not be part
            # of the process-shared sequence/commit critical section.
            if lock_wait_seconds is not None:
                self._record_profile("lock_wait", lock_wait_seconds)
            if allocator_seconds is not None:
                self._record_profile("sequence_ledger", allocator_seconds)
            if event_seconds is not None:
                self._record_profile("event_operation", event_seconds)
            if lock_hold_seconds is not None:
                self._record_profile("lock_hold", lock_hold_seconds)
            if ledger_phases is not None:
                for phase, elapsed in ledger_phases.items():
                    self._record_profile(phase, elapsed)

