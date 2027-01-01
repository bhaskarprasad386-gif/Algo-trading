"""Persistent historical market-data catalog with incremental deduplication and gap detection."""

from __future__ import annotations

import hashlib
import json
import sqlite3
from dataclasses import dataclass
from typing import Any, Iterable, Mapping

from .high_resolution import is_event_timeframe
from .trading_calendar import TradingCalendar


@dataclass(frozen=True)
class HistoricalRecord:
    source: str
    instrument: str
    timeframe: str
    timestamp_ns: int
    payload: Mapping[str, Any]
    sequence: int | None = None

    def identity(self) -> tuple[str, str, str, int, int | None]:
        return (self.source, self.instrument, self.timeframe, self.timestamp_ns, self.sequence)


@dataclass(frozen=True)
class Gap:
    instrument: str
    timeframe: str
    start_ns: int
    end_ns: int


class HistoricalCatalog:
    """SQLite catalog that appends new market data and repairs gaps without replacing prior data."""

    _SQLITE_INT_MIN = -(1 << 63)
    _SQLITE_INT_MAX = (1 << 63) - 1

    @classmethod
    def _sqlite_timestamp_bound(cls, value: int) -> int:
        """Clamp a Python timestamp bound to SQLite INTEGER's signed 64-bit range."""
        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError("timestamp bounds must be integers")
        return max(cls._SQLITE_INT_MIN, min(value, cls._SQLITE_INT_MAX))

    def __init__(self, path: str = ":memory:", *, synchronous: str = "NORMAL",
                 shared_replay_receipts: bool = False, read_only: bool = False,
                 wal_autocheckpoint: int = 1000,
                 new_database_page_size: int | None = None,
                 new_callback_receive_floor_index: bool = False) -> None:
        if type(new_callback_receive_floor_index) is not bool:
            raise ValueError("new_callback_receive_floor_index must be boolean")
        self.path = path
        self.read_only = bool(read_only)
        from pathlib import Path
        self._shard_identity = Path(path).name if path != ":memory:" else ":memory:"
        self._checkpoint_stream_identity = ""
        synchronous = str(synchronous).upper()
        if synchronous not in {"NORMAL", "FULL"}:
            raise ValueError("synchronous must be NORMAL or FULL")
        if isinstance(wal_autocheckpoint, bool) or not isinstance(wal_autocheckpoint, int) or wal_autocheckpoint < 0:
            raise ValueError("wal_autocheckpoint must be a non-negative integer")
        if new_database_page_size is not None and (
            type(new_database_page_size) is not int
            or not 512 <= new_database_page_size <= 65536
            or new_database_page_size & (new_database_page_size - 1)
        ):
            raise ValueError("new database page size must be a SQLite power of two (512..65536)")
        self.synchronous = synchronous
        self.wal_autocheckpoint = wal_autocheckpoint
        if self.read_only and path != ":memory:":
            from pathlib import Path
            uri = f"{Path(path).resolve().as_uri()}?mode=ro"
            self._db = sqlite3.connect(uri, uri=True, check_same_thread=False)
            try:
                self._db.execute("PRAGMA busy_timeout=5000")
                self._db.execute("PRAGMA query_only=ON")
            except BaseException:
                self._db.close()
                raise
            self.shared_replay_proof_floor = None
            return
        self._db = sqlite3.connect(path, check_same_thread=False)
        self._db.execute("PRAGMA foreign_keys=ON")
        self._db.execute("PRAGMA busy_timeout=5000")
        # Page size is a creation-time layout choice. An existing shard,
        # including one opened concurrently, keeps its on-disk format. In
        # particular, never VACUUM, rewrite or switch an existing live WAL
        # to rollback-journal mode just to change page size.
        if new_database_page_size is not None and self._db.execute(
            "PRAGMA page_count"
        ).fetchone() == (0,):
            self._db.execute(f"PRAGMA page_size={new_database_page_size}")
        from time import monotonic, sleep
        deadline = monotonic() + 5.0
        while True:
            try:
                self._db.execute("PRAGMA journal_mode=WAL")
                break
            except sqlite3.OperationalError as exc:
                msg = str(exc).lower()
                if not any(t in msg for t in ("database is locked", "database table is locked", "database schema is locked")):
                    raise
                remaining = deadline - monotonic()
                if remaining <= 0:
                    raise
                sleep(min(0.025, remaining))
        # SQLite's synchronous setting is connection-local. Keep it on the
        # long-lived catalog connection used for every subsequent write.
        self._db.execute(f"PRAGMA synchronous={synchronous}")
        self._db.execute(f"PRAGMA wal_autocheckpoint={wal_autocheckpoint}")
        if wal_autocheckpoint == 0:
            # A managed live WAL is periodically checkpointed on an independent
            # connection. Limit *recycled* WAL allocation on the next reset;
            # this never truncates uncheckpointed frames or pinned readers.
            self._db.execute("PRAGMA journal_size_limit=67108864")
        self._db.execute("PRAGMA cache_size=-16384")
        self._db.execute("PRAGMA temp_store=MEMORY")
        self._db.execute("""CREATE TABLE IF NOT EXISTS data_catalog (
            source TEXT NOT NULL, instrument TEXT NOT NULL, timeframe TEXT NOT NULL,
            timestamp_ns INTEGER NOT NULL, sequence INTEGER, payload_json TEXT NOT NULL,
            payload_hash TEXT NOT NULL, ingested_at_ns INTEGER NOT NULL DEFAULT 0,
            PRIMARY KEY(source, instrument, timeframe, timestamp_ns, sequence)
        )""")
        self._db.execute("""CREATE TABLE IF NOT EXISTS source_watermarks (
            source TEXT NOT NULL, instrument TEXT NOT NULL, timeframe TEXT NOT NULL,
            max_timestamp_ns INTEGER NOT NULL,
            PRIMARY KEY(source, instrument, timeframe)
        )""")
        # Query paths include source/timeframe ranges with optional instrument and timestamp bounds.
        # The PRIMARY KEY starts with source,instrument,timeframe, so range-wide scans by
        # source+timeframe would otherwise walk the primary-key index inefficiently.
        self._db.execute("CREATE INDEX IF NOT EXISTS idx_data_catalog_source_timeframe_ts ON data_catalog(source, timeframe, timestamp_ns, instrument, sequence)")
        # The normal composite PRIMARY KEY already provides exactly the same
        # ordered B-tree (including the sequence suffix). Do not create a
        # second copy: it costs index writes and WAL pages on every tick.
        # Preserve existing named indexes; reopening a large shard must not
        # trigger an index drop/rebuild. Keep the old creation fallback for
        # legacy schemas without the expected composite primary key.
        pk_columns = tuple(row[1] for row in sorted(
            (row for row in self._db.execute("PRAGMA table_info(data_catalog)") if row[5]),
            key=lambda row: row[5],
        ))
        if pk_columns != ("source", "instrument", "timeframe", "timestamp_ns", "sequence"):
            self._db.execute("CREATE INDEX IF NOT EXISTS idx_data_catalog_source_instrument_timeframe_ts ON data_catalog(source, instrument, timeframe, timestamp_ns, sequence)")
        self._db.execute("CREATE INDEX IF NOT EXISTS idx_data_catalog_source_instrument_timeframe_sequence ON data_catalog(source, instrument, timeframe, sequence)")
        # Live fixed-second identities must be unique even when sequence is NULL (SQLite PRIMARY KEY permits multiple NULLs).
        self._db.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_data_catalog_live_identity ON data_catalog(source, instrument, timeframe, timestamp_ns, COALESCE(sequence, -1)) WHERE source='angelone-live-1s'")
        # Callback identity and observation share this SQLite database so both
        # can be committed or rolled back in one transaction.
        self._db.execute("""CREATE TABLE IF NOT EXISTS callback_observation_identity (
            source TEXT NOT NULL, instrument TEXT NOT NULL, timeframe TEXT NOT NULL,
            timestamp_ns INTEGER NOT NULL, receive_identity_ns INTEGER NOT NULL,
            provider_session_id TEXT, provider_sequence_number INTEGER,
            payload_hash TEXT NOT NULL, committed_at_ns INTEGER NOT NULL,
            PRIMARY KEY(source, instrument, timeframe, timestamp_ns, receive_identity_ns)
        )""")
        if new_callback_receive_floor_index:
            # Serialize the empty-table check against another writer. An
            # existing populated shard must NEVER build this index in a
            # live writer's constructor, even if restored or newly discovered.
            from app.market_data.recorder_startup_watermarks import (
                RECEIVE_FLOOR_INDEX_SQL, has_receive_floor_index,
            )
            if (not has_receive_floor_index(self._db)
                    and self._db.execute("SELECT 1 FROM callback_observation_identity LIMIT 1").fetchone() is None):
                self._db.execute("BEGIN IMMEDIATE")
                try:
                    if (not has_receive_floor_index(self._db)
                            and self._db.execute("SELECT 1 FROM callback_observation_identity LIMIT 1").fetchone() is None):
                        self._db.execute(RECEIVE_FLOOR_INDEX_SQL)
                    self._db.commit()
                except BaseException:
                    self._db.rollback()
                    self._db.close()
                    raise
        # Brand-new empty shards get recorder_committed_checkpoints from birth
        # with zero migration overhead. Populated legacy shards are never
        # migrated during live initialization.
        if (self._db.execute("SELECT 1 FROM data_catalog LIMIT 1").fetchone() is None
                and self._db.execute("SELECT 1 FROM callback_observation_identity LIMIT 1").fetchone() is None):
            from app.market_data.recorder_committed_checkpoint import (
                ensure_committed_checkpoint_table, initialize_checkpoint_witness,
            )
            self._db.execute("BEGIN IMMEDIATE")
            try:
                # Recheck under the writer lock: a concurrent first writer
                # cannot race an empty-shard proof initialization.
                if (self._db.execute("SELECT 1 FROM data_catalog LIMIT 1").fetchone() is None
                        and self._db.execute("SELECT 1 FROM callback_observation_identity LIMIT 1").fetchone() is None):
                    ensure_committed_checkpoint_table(self._db)
                    initialize_checkpoint_witness(self._db, empty=True)
                self._db.commit()
            except BaseException:
                self._db.rollback()
                self._db.close()
                raise
        # Upgrade shards created by earlier builds without changing their
        # existing receive-identity primary key or deleting journal history.
        identity_columns = {
            row[1] for row in self._db.execute(
                "PRAGMA table_info(callback_observation_identity)"
            ).fetchall()
        }
        if "provider_session_id" not in identity_columns:
            self._db.execute(
                "ALTER TABLE callback_observation_identity ADD COLUMN provider_session_id TEXT"
            )
        if "provider_sequence_number" not in identity_columns:
            self._db.execute(
                "ALTER TABLE callback_observation_identity ADD COLUMN provider_sequence_number INTEGER"
            )
        # Provider sequence identifies a callback within its socket session;
        # source timestamps are payload metadata and may be normalized or corrected
        # on a retransmission. Do not let a timestamp change bypass deduplication.
        # Upgrade only when the existing index has the old shape. Rebuilding
        # this index on every shard open would add avoidable startup I/O on large
        # journals.
        provider_index_columns = tuple(
            row[2] for row in self._db.execute(
                "PRAGMA index_info(idx_callback_provider_identity)"
            ).fetchall()
        )
        expected_provider_index_columns = (
            "source", "instrument", "timeframe",
            "provider_session_id", "provider_sequence_number",
        )
        if provider_index_columns != expected_provider_index_columns:
            self._db.execute("DROP INDEX IF EXISTS idx_callback_provider_identity")
            self._db.execute(
                """CREATE UNIQUE INDEX idx_callback_provider_identity
                   ON callback_observation_identity(
                       source,instrument,timeframe,
                       provider_session_id,provider_sequence_number
                   )
                   WHERE provider_session_id IS NOT NULL
                     AND provider_sequence_number IS NOT NULL"""
            )
        self._db.commit()
        self.shared_replay_proof_floor = None
        if shared_replay_receipts:
            from .shared_replay_receipts import install
            try:
                self.shared_replay_proof_floor = install(self._db)
            except (sqlite3.Error, ValueError):
                # Optional proof publication fails closed; legacy admission
                # is not blocked by an inability to initialize receipts.
                self._db.rollback()

    def close(self) -> None:
        self._db.close()

    _JOURNAL_RECORD_KEYS = (
        "ask", "ask_qty", "bid", "bid_qty", "close", "exchange",
        "exchange_timestamp_ns", "expiry", "expiry_type", "high",
        "instrument_type", "journal_received_at_ns", "lot_size", "low", "ltp",
        "oi", "open", "option_type", "payload", "provider_sequence_number",
        "provider_session_id", "received_at_monotonic_ns",
        "received_at_wall_ns", "segment", "strike", "symbol", "tick_size",
        "timeframe", "timestamp_ns", "token", "underlying", "volume",
    )

    @classmethod
    def _payload_json(cls, payload: Mapping[str, Any]) -> str:
        if (
            type(payload) is dict
            and tuple(payload.keys()) == cls._JOURNAL_RECORD_KEYS
        ):
            inner = payload.get("payload")
            if not inner or (
                type(inner) is dict
                and (len(inner) <= 1 or tuple(inner.keys()) == tuple(sorted(inner.keys())))
                and not any(type(v) is dict for v in inner.values())
            ):
                return json.dumps(payload, sort_keys=False, separators=(",", ":"), default=str)
        target = payload if type(payload) is dict else dict(payload)
        return json.dumps(target, sort_keys=True, separators=(",", ":"), default=str)

    @staticmethod
    def _hash(payload_json: str) -> str:
        return hashlib.sha256(payload_json.encode("utf-8")).hexdigest()

    def _advance_recorder_checkpoints(self, maxima: dict[tuple[str, str], tuple[int, int]]) -> None:
        """Commit all accepted writer paths with their allocator floors.

        SQLite's independent witness advances via INSERT triggers; this helper
        advances the checkpoint in the same caller-owned transaction. Legacy
        populated shards remain unprovisioned until offline migration.
        """
        if not maxima or not self._db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='recorder_committed_checkpoints'"
        ).fetchone():
            return
        from app.market_data.recorder_committed_checkpoint import (
            advance_committed_checkpoint, checkpoint_receive_floor_for_write,
        )
        receive_floor = max(checkpoint_receive_floor_for_write(self._db),
                            max(receive for _, receive in maxima.values()))
        for (source, timeframe), (sequence, _) in maxima.items():
            advance_committed_checkpoint(
                self._db, source=source, timeframe=timeframe,
                committed_sequence=sequence, receive_identity_ns=receive_floor,
                stream_identity=self._checkpoint_stream_identity,
                shard_identity=self._shard_identity,
            )
        # The receive allocator is shard-global, not source/timeframe-local.
        # Keep already-bound checkpoints for other streams consistent too.
        self._db.execute(
            "UPDATE recorder_committed_checkpoints SET receive_identity_ns=? WHERE receive_identity_ns<?",
            (receive_floor, receive_floor),
        )

    @staticmethod
    def _add_checkpoint_maximum(maxima, source, timeframe, sequence, receive=0):
        previous = maxima.get((source, timeframe), (0, 0))
        maxima[(source, timeframe)] = (max(previous[0], int(sequence or 0)),
                                       max(previous[1], receive))

    def ingest(self, records: Iterable[HistoricalRecord] | HistoricalRecord, *, ingested_at_ns: int = 0) -> int:
        """Append records, accepting one record or an iterable batch."""
        if ingested_at_ns < 0:
            raise ValueError("ingested_at_ns cannot be negative")
        inserted = 0
        maxima: dict[tuple[str, str], tuple[int, int]] = {}
        if isinstance(records, HistoricalRecord):
            records = (records,)
        try:
            for record in records:
                if not record.source.strip() or not record.instrument.strip() or not record.timeframe.strip():
                    raise ValueError("source, instrument and timeframe are required")
                if record.timestamp_ns < 0 or (record.sequence is not None and record.sequence < 0):
                    raise ValueError("timestamp_ns and sequence cannot be negative")
                payload_json = self._payload_json(record.payload)
                row = (*record.identity(), payload_json, self._hash(payload_json), ingested_at_ns)
                if row[4] is None:
                    existing = self._db.execute("SELECT payload_hash FROM data_catalog WHERE source=? AND instrument=? AND timeframe=? AND timestamp_ns=? AND sequence IS NULL", row[:4]).fetchone()
                else:
                    existing = self._db.execute("SELECT payload_hash FROM data_catalog WHERE source=? AND instrument=? AND timeframe=? AND timestamp_ns=? AND sequence=?", row[:5]).fetchone()
                if existing is not None:
                    if existing[0] != row[6]:
                        raise ValueError(f"conflicting historical record identity: {row[:5]}")
                    continue
                self._db.execute("INSERT INTO data_catalog(source,instrument,timeframe,timestamp_ns,sequence,payload_json,payload_hash,ingested_at_ns) VALUES(?,?,?,?,?,?,?,?)", row)
                inserted += 1
                self._add_checkpoint_maximum(maxima, row[0], row[2], row[4])
                self._db.execute("INSERT INTO source_watermarks(source,instrument,timeframe,max_timestamp_ns) VALUES(?,?,?,?) ON CONFLICT(source,instrument,timeframe) DO UPDATE SET max_timestamp_ns=MAX(source_watermarks.max_timestamp_ns, excluded.max_timestamp_ns)", (row[0], row[1], row[2], row[3]))
            self._advance_recorder_checkpoints(maxima)
            self._db.commit()
        except Exception:
            self._db.rollback()
            raise
        return inserted

    def ingest_if_absent_batch(self, records: Iterable[HistoricalRecord], *, ingested_at_ns: int = 0) -> int:
        """Durably insert a bounded batch in one SQLite transaction."""
        if ingested_at_ns < 0:
            raise ValueError("ingested_at_ns cannot be negative")
        batch = tuple(records)
        if not batch:
            return 0
        rows = []
        for record in batch:
            if not isinstance(record, HistoricalRecord):
                raise TypeError("records must contain HistoricalRecord values")
            if not record.source.strip() or not record.instrument.strip() or not record.timeframe.strip():
                raise ValueError("source, instrument and timeframe are required")
            if record.timestamp_ns < 0 or (record.sequence is not None and record.sequence < 0):
                raise ValueError("timestamp_ns and sequence cannot be negative")
            payload_json = self._payload_json(record.payload)
            rows.append((*record.identity(), payload_json, self._hash(payload_json), ingested_at_ns))
        inserted = 0
        maxima: dict[tuple[str, str], tuple[int, int]] = {}
        try:
            for row in rows:
                cursor = self._db.execute("INSERT OR IGNORE INTO data_catalog(source,instrument,timeframe,timestamp_ns,sequence,payload_json,payload_hash,ingested_at_ns) VALUES(?,?,?,?,?,?,?,?)", row)
                if cursor.rowcount:
                    inserted += int(cursor.rowcount)
                    self._add_checkpoint_maximum(maxima, row[0], row[2], row[4])
                    self._db.execute("INSERT INTO source_watermarks(source,instrument,timeframe,max_timestamp_ns) VALUES(?,?,?,?) ON CONFLICT(source,instrument,timeframe) DO UPDATE SET max_timestamp_ns=MAX(source_watermarks.max_timestamp_ns, excluded.max_timestamp_ns)", (row[0], row[1], row[2], row[3]))
            self._advance_recorder_checkpoints(maxima)
            self._db.commit()
        except Exception:
            self._db.rollback()
            raise
        return inserted

    def checkpoint(self, *, mode: str = "PASSIVE") -> tuple[int, int, int]:
        """Run a controlled WAL checkpoint."""
        if mode not in {"PASSIVE", "FULL", "RESTART", "TRUNCATE"}:
            raise ValueError("unsupported checkpoint mode")
        row = self._db.execute(f"PRAGMA wal_checkpoint({mode})").fetchone()
        return tuple(int(value) for value in row)

    def ingest_if_absent(self, record: HistoricalRecord, *, ingested_at_ns: int = 0) -> int:
        """Insert one record only if its durable identity is absent.

        This is intentionally first-write-wins for live fixed-bucket feeds: a
        reconnect or concurrent writer can observe the same second again, but
        it must not turn a valid duplicate identity into a data-integrity
        conflict. The strict ingest() API remains unchanged for historical
        reconciliation where conflicting payloads must fail loudly.
        """
        if not isinstance(record, HistoricalRecord):
            raise TypeError("record must be a HistoricalRecord")
        if ingested_at_ns < 0:
            raise ValueError("ingested_at_ns cannot be negative")
        if not record.source.strip() or not record.instrument.strip() or not record.timeframe.strip():
            raise ValueError("source, instrument and timeframe are required")
        if record.timestamp_ns < 0 or (record.sequence is not None and record.sequence < 0):
            raise ValueError("timestamp_ns and sequence cannot be negative")
        payload_json = self._payload_json(record.payload)
        row = (*record.identity(), payload_json, self._hash(payload_json), ingested_at_ns)
        try:
            cursor = self._db.execute(
                "INSERT OR IGNORE INTO data_catalog(source,instrument,timeframe,timestamp_ns,sequence,payload_json,payload_hash,ingested_at_ns) VALUES(?,?,?,?,?,?,?,?)",
                row,
            )
            if cursor.rowcount:
                self._db.execute(
                    "INSERT INTO source_watermarks(source,instrument,timeframe,max_timestamp_ns) VALUES(?,?,?,?) ON CONFLICT(source,instrument,timeframe) DO UPDATE SET max_timestamp_ns=MAX(source_watermarks.max_timestamp_ns, excluded.max_timestamp_ns)",
                    (row[0], row[1], row[2], row[3]),
                )
                self._advance_recorder_checkpoints({
                    (record.source, record.timeframe): (int(record.sequence or 0), 0),
                })
            self._db.commit()
            return int(cursor.rowcount)
        except Exception:
            self._db.rollback()
            raise

    def ingest_observation_if_identity_absent(
        self,
        record: HistoricalRecord,
        *,
        receive_identity_ns: int,
        provider_session_id: str | None = None,
        provider_sequence_number: int | None = None,
        ingested_at_ns: int = 0,
    ) -> bool:
        """Atomically persist one callback identity and its observation."""
        if not isinstance(record, HistoricalRecord):
            raise TypeError("record must be a HistoricalRecord")
        if isinstance(receive_identity_ns, bool) or not isinstance(receive_identity_ns, int) or receive_identity_ns <= 0:
            raise ValueError("receive_identity_ns must be a positive integer")
        if provider_session_id is not None and not provider_session_id.strip():
            raise ValueError("provider_session_id cannot be blank")
        if provider_sequence_number is not None and (
            isinstance(provider_sequence_number, bool)
            or not isinstance(provider_sequence_number, int)
            or provider_sequence_number <= 0
        ):
            raise ValueError("provider_sequence_number must be a positive integer")
        if (provider_session_id is None) != (provider_sequence_number is None):
            raise ValueError("provider session and sequence must be provided together")
        if ingested_at_ns < 0:
            raise ValueError("ingested_at_ns cannot be negative")
        if not record.source.strip() or not record.instrument.strip() or not record.timeframe.strip():
            raise ValueError("source, instrument and timeframe are required")
        if record.timestamp_ns <= 0 or (record.sequence is not None and record.sequence < 0):
            raise ValueError("timestamp_ns must be positive and sequence cannot be negative")

        payload_json = self._payload_json(record.payload)
        payload_hash = self._hash(payload_json)
        identity = (record.source, record.instrument, record.timeframe, record.timestamp_ns, receive_identity_ns)
        try:
            self._db.execute("BEGIN IMMEDIATE")
            cursor = self._db.execute(
                """INSERT OR IGNORE INTO callback_observation_identity
                   (source,instrument,timeframe,timestamp_ns,receive_identity_ns,
                    provider_session_id,provider_sequence_number,payload_hash,committed_at_ns)
                   VALUES(?,?,?,?,?,?,?,?,?)""",
                (*identity, provider_session_id, provider_sequence_number, payload_hash, ingested_at_ns),
            )
            if not cursor.rowcount:
                self._db.rollback()
                return False
            self._db.execute(
                """INSERT INTO data_catalog
                   (source,instrument,timeframe,timestamp_ns,sequence,payload_json,payload_hash,ingested_at_ns)
                   VALUES(?,?,?,?,?,?,?,?)""",
                (*record.identity(), payload_json, payload_hash, ingested_at_ns),
            )
            self._db.execute(
                """INSERT INTO source_watermarks(source,instrument,timeframe,max_timestamp_ns)
                   VALUES(?,?,?,?) ON CONFLICT(source,instrument,timeframe)
                   DO UPDATE SET max_timestamp_ns=excluded.max_timestamp_ns
                   WHERE excluded.max_timestamp_ns > source_watermarks.max_timestamp_ns""",
                (record.source, record.instrument, record.timeframe, record.timestamp_ns),
            )
            self._advance_recorder_checkpoints({
                (record.source, record.timeframe): (int(record.sequence or 0), receive_identity_ns),
            })
            self._db.commit()
            return True
        except Exception:
            self._db.rollback()
            raise

    def _insert_callback_identity_rows(self, rows: list[tuple]) -> tuple[bool, ...]:
        """Insert FIFO identity rows inside the caller's existing transaction.

        RETURNING identifies the exact inserted rows, not just a total count.
        Return both uniqueness keys: an earlier receive-key collision can be
        ignored while a later candidate with a different provider key wins.
        For distinct combined keys, only those keys need to return through
        SQLite. If two candidates share both keys, retain the full receipt
        for the whole chunk: even a custom BEFORE INSERT IGNORE trigger can
        make a later candidate differ from the earlier one. Keep payload
        hashes and timestamps in all inserted rows. Consume each receipt
        in input order regardless of SQLite RETURNING order. Older SQLite
        keeps the original rowcount path.
        """
        prefix = """INSERT OR IGNORE INTO callback_observation_identity
                   (source,instrument,timeframe,timestamp_ns,receive_identity_ns,
                    provider_session_id,provider_sequence_number,payload_hash,committed_at_ns)
                   VALUES """
        if sqlite3.sqlite_version_info < (3, 35, 0):
            return tuple(bool(self._db.execute(prefix + "(?,?,?,?,?,?,?,?,?)", row).rowcount)
                         for row in rows)
        accepted = []
        chunk_size = min(256, self._db.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) // 9)
        if chunk_size < 1:
            raise RuntimeError("SQLite variable limit cannot admit one identity row")
        for start in range(0, len(rows), chunk_size):
            chunk = rows[start:start + chunk_size]
            keys = [row[:7] for row in chunk]
            full_receipt = len(set(keys)) != len(keys)
            receipt_rows = chunk if full_receipt else keys
            returning = (" RETURNING source,instrument,timeframe,timestamp_ns,receive_identity_ns,"
                         "provider_session_id,provider_sequence_number")
            if full_receipt:
                returning += ",payload_hash,committed_at_ns"
            returned = set(self._db.execute(
                prefix + ",".join(["(?,?,?,?,?,?,?,?,?)"] * len(chunk)) + returning,
                tuple(value for row in chunk for value in row),
            ).fetchall())
            for identity in receipt_rows:
                present = identity in returned
                accepted.append(present)
                if present:
                    returned.remove(identity)
            if returned:
                raise RuntimeError("unmatched callback identity insert receipt")
        return tuple(accepted)

    def ingest_observations_if_identity_absent_batch(
        self,
        observations: Iterable[tuple[HistoricalRecord, int, str | None, int | None, int]],
    ) -> tuple[bool, ...]:
        """Atomically persist a same-shard batch of callback identities and events.

        Each tuple is (record, receive_identity_ns, provider_session_id,
        provider_sequence_number, ingested_at_ns). Identity and event rows are
        committed in one SQLite transaction for the whole batch.
        """
        items = tuple(observations)
        if not items:
            return ()
        prepared = []
        for record, receive_identity_ns, provider_session_id, provider_sequence_number, ingested_at_ns in items:
            if not isinstance(record, HistoricalRecord):
                raise TypeError("record must be a HistoricalRecord")
            if isinstance(receive_identity_ns, bool) or not isinstance(receive_identity_ns, int) or receive_identity_ns <= 0:
                raise ValueError("receive_identity_ns must be a positive integer")
            if provider_session_id is not None and not provider_session_id.strip():
                raise ValueError("provider_session_id cannot be blank")
            if provider_sequence_number is not None and (
                isinstance(provider_sequence_number, bool)
                or not isinstance(provider_sequence_number, int)
                or provider_sequence_number <= 0
            ):
                raise ValueError("provider_sequence_number must be a positive integer")
            if (provider_session_id is None) != (provider_sequence_number is None):
                raise ValueError("provider session and sequence must be provided together")
            if isinstance(ingested_at_ns, bool) or not isinstance(ingested_at_ns, int) or ingested_at_ns < 0:
                raise ValueError("ingested_at_ns cannot be negative")
            if not record.source.strip() or not record.instrument.strip() or not record.timeframe.strip():
                raise ValueError("source, instrument and timeframe are required")
            if record.timestamp_ns <= 0 or (record.sequence is not None and record.sequence < 0):
                raise ValueError("timestamp_ns must be positive and sequence cannot be negative")
            payload_json = self._payload_json(record.payload)
            prepared.append((
                record, receive_identity_ns, provider_session_id,
                provider_sequence_number, ingested_at_ns, payload_json,
                self._hash(payload_json),
            ))

        # Prepare immutable bind tuples before taking SQLite's write lock.
        # Actual identity conflict resolution still happens inside the same
        # transaction, with no pre-read or optimistic acceptance.
        identity_rows = [
            (record.source, record.instrument, record.timeframe,
             record.timestamp_ns, receive_identity_ns,
             provider_session_id, provider_sequence_number,
             payload_hash, ingested_at_ns)
            for record, receive_identity_ns, provider_session_id, provider_sequence_number,
                ingested_at_ns, _payload_json, payload_hash in prepared
        ]
        inserted: list[bool] = []
        event_rows = []
        watermark_maxima: dict[tuple[str, str, str], int] = {}
        try:
            self._db.execute("BEGIN IMMEDIATE")
            accepted_identity = self._insert_callback_identity_rows(identity_rows)
            for (record, receive_identity_ns, provider_session_id, provider_sequence_number,
                 ingested_at_ns, payload_json, payload_hash), accepted in zip(prepared, accepted_identity):
                inserted.append(accepted)
                if not accepted:
                    continue
                event_rows.append((
                    *record.identity(), payload_json, payload_hash, ingested_at_ns,
                ))
                watermark_key = (record.source, record.instrument, record.timeframe)
                watermark_maxima[watermark_key] = max(
                    watermark_maxima.get(watermark_key, 0), record.timestamp_ns,
                )

            # Keep identity + event + watermark in this one FULL-sync transaction,
            # but avoid one watermark UPSERT per tick. Callback lanes commonly
            # deliver many observations for the same instrument in one batch.
            if event_rows:
                # Bounded multi-row INSERT reduces SQLite VM invocations while
                # retaining arrival order, row-level receipt triggers and the
                # existing all-or-nothing transaction. Honor the actual
                # per-connection SQLite variable limit, not the library version.
                chunk_size = min(256, self._db.getlimit(sqlite3.SQLITE_LIMIT_VARIABLE_NUMBER) // 8)
                if chunk_size < 1:
                    raise RuntimeError("SQLite variable limit cannot admit one event row")
                for offset in range(0, len(event_rows), chunk_size):
                    chunk = event_rows[offset:offset + chunk_size]
                    self._db.execute(
                        """INSERT INTO data_catalog
                           (source,instrument,timeframe,timestamp_ns,sequence,payload_json,payload_hash,ingested_at_ns)
                           VALUES """ + ",".join(["(?,?,?,?,?,?,?,?)"] * len(chunk)),
                        tuple(value for row in chunk for value in row),
                    )
                # At most 256 binds per SQL statement. The keys are already
                # distinct and max-reduced, so this preserves the monotone
                # watermark and row-level conflict semantics of executemany.
                watermark_rows = [(*key, stamp) for key, stamp in watermark_maxima.items()]
                for offset in range(0, len(watermark_rows), 64):
                    chunk = watermark_rows[offset:offset + 64]
                    self._db.execute(
                        """INSERT INTO source_watermarks(source,instrument,timeframe,max_timestamp_ns)
                           VALUES """ + ",".join(["(?,?,?,?)"] * len(chunk)) +
                        """ ON CONFLICT(source,instrument,timeframe)
                           DO UPDATE SET max_timestamp_ns=excluded.max_timestamp_ns
                           WHERE excluded.max_timestamp_ns > source_watermarks.max_timestamp_ns""",
                        tuple(value for row in chunk for value in row),
                    )
            # A maximum is not a gap-free prefix: pending spool recovery
            # remains independent of these transaction-scoped allocator floors.
            maxima: dict[tuple[str, str], tuple[int, int]] = {}
            for (record, receive_identity_ns, *_rest), accepted in zip(prepared, inserted):
                if accepted:
                    self._add_checkpoint_maximum(maxima, record.source, record.timeframe,
                                                 record.sequence, receive_identity_ns)
            self._advance_recorder_checkpoints(maxima)
            self._db.commit()
            return tuple(inserted)
        except Exception:
            self._db.rollback()
            raise

    def set_checkpoint_stream_identity(self, stream_identity: str) -> None:
        self._checkpoint_stream_identity = str(stream_identity or "")

    def ingest_events(self, records: Iterable[HistoricalRecord], *, ingested_at_ns: int = 0) -> int:
        """Ingest non-cadenced tick/event/order-book records without cadence assumptions."""
        def event_records():
            for record in records:
                if not is_event_timeframe(record.timeframe):
                    raise ValueError("ingest_events requires an event timeframe")
                yield record

        return self.ingest(event_records(), ingested_at_ns=ingested_at_ns)

    def append(self, records: Iterable[HistoricalRecord], *, ingested_at_ns: int = 0) -> int:
        return self.ingest(records, ingested_at_ns=ingested_at_ns)

    def records(self, *, source: str, instrument: str, timeframe: str) -> tuple[HistoricalRecord, ...]:
        rows = self._db.execute("SELECT source,instrument,timeframe,timestamp_ns,payload_json,sequence FROM data_catalog WHERE source=? AND instrument=? AND timeframe=? ORDER BY timestamp_ns, sequence", (source, instrument, timeframe)).fetchall()
        return tuple(HistoricalRecord(r[0], r[1], r[2], r[3], json.loads(r[4]), r[5]) for r in rows)

    def iter_records(self, *, source: str, instrument: str | None = None, timeframe: str, start_ns: int | None = None, end_ns: int | None = None):
        """Stream ordered records from SQLite without materializing the selected range."""
        if start_ns is not None and start_ns < 0:
            raise ValueError("start_ns cannot be negative")
        if end_ns is not None and (end_ns < 0 or (start_ns is not None and end_ns < start_ns)):
            raise ValueError("invalid timestamp range")
        clauses = ["source=?", "timeframe=?"]
        params: list[Any] = [source, timeframe]
        if instrument is not None:
            if not instrument.strip():
                raise ValueError("instrument cannot be blank when provided")
            clauses.append("instrument=?")
            params.append(instrument)
        if start_ns is not None:
            clauses.append("timestamp_ns>=?")
            params.append(self._sqlite_timestamp_bound(start_ns))
        if end_ns is not None:
            clauses.append("timestamp_ns<=?")
            params.append(self._sqlite_timestamp_bound(end_ns))
        cursor = self._db.execute("SELECT source,instrument,timeframe,timestamp_ns,payload_json,sequence FROM data_catalog WHERE " + " AND ".join(clauses) + " ORDER BY timestamp_ns, instrument, sequence", params)
        for row in cursor:
            yield HistoricalRecord(row[0], row[1], row[2], row[3], json.loads(row[4]), row[5])

    def max_sequence(self, *, source: str, instrument: str, timeframe: str) -> int:
        """Return the greatest non-null event sequence for an instrument stream."""
        row = self._db.execute(
            "SELECT COALESCE(MAX(sequence), 0) FROM data_catalog WHERE source=? AND instrument=? AND timeframe=?",
            (source, instrument, timeframe),
        ).fetchone()
        return int(row[0] or 0)

    def max_sequence_for_stream(self, *, source: str, timeframe: str) -> int:
        """Return the greatest non-null sequence across a journal stream."""
        # The shared-index stream has a small instrument universe but millions
        # of rows. MAX over source/timeframe alone walks every matching tick.
        # Seek the next distinct instrument in the existing sequence index and
        # its exact per-stream maximum instead. A single statement preserves
        # SQLite snapshot consistency and does not depend on source_watermarks
        # (which may be incomplete for imported legacy rows).
        index = "idx_data_catalog_source_instrument_timeframe_sequence"
        if source == "shared-index-runner" and timeframe == "tick":
            index_meta = next((row for row in self._db.execute("PRAGMA index_list(data_catalog)")
                               if row[1] == index), None)
            if index_meta is not None and not index_meta[4]:
                keys = tuple((row[2], row[3], row[4]) for row in self._db.execute(
                    f"PRAGMA index_xinfo({index})") if row[5])
                if keys == tuple((key, 0, "BINARY") for key in (
                        "source", "instrument", "timeframe", "sequence")):
                    row = self._db.execute(f"""
                        WITH RECURSIVE instruments(instrument) AS (
                            SELECT (SELECT instrument FROM data_catalog INDEXED BY {index}
                                    WHERE source=? ORDER BY instrument LIMIT 1)
                            UNION ALL
                            SELECT (SELECT instrument FROM data_catalog INDEXED BY {index}
                                    WHERE source=? AND instrument>instruments.instrument
                                    ORDER BY instrument LIMIT 1)
                            FROM instruments WHERE instrument IS NOT NULL
                        )
                        SELECT COALESCE(MAX((
                            SELECT MAX(sequence) FROM data_catalog INDEXED BY {index}
                            WHERE source=? AND instrument=instruments.instrument AND timeframe=?
                        )), 0) FROM instruments WHERE instrument IS NOT NULL
                    """, (source, source, source, timeframe)).fetchone()
                    return int(row[0] or 0)
        # Older read-only shards may not have the sequence index. Preserve the
        # complete exact scan rather than creating an index or guessing a floor.
        row = self._db.execute(
            "SELECT COALESCE(MAX(sequence), 0) FROM data_catalog WHERE source=? AND timeframe=?",
            (source, timeframe),
        ).fetchone()
        return int(row[0] or 0)

    def iter_records_by_sequence(
        self, *, source: str, instrument: str, timeframe: str,
        after_sequence: int = 0, limit: int = 1000,
    ):
        """Stream sequenced events in durable arrival order, independent of source time."""
        if isinstance(after_sequence, bool) or not isinstance(after_sequence, int) or after_sequence < 0:
            raise ValueError("after_sequence must be a non-negative integer")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > 10000:
            raise ValueError("limit must be between 1 and 10000")
        cursor = self._db.execute(
            "SELECT source,instrument,timeframe,timestamp_ns,payload_json,sequence "
            "FROM data_catalog WHERE source=? AND instrument=? AND timeframe=? "
            "AND sequence IS NOT NULL AND sequence>? ORDER BY sequence LIMIT ?",
            (source, instrument, timeframe, after_sequence, limit),
        )
        for row in cursor:
            yield HistoricalRecord(row[0], row[1], row[2], row[3], json.loads(row[4]), row[5])

    def events(self, *, source: str, instrument: str, timeframe: str, start_ns: int | None = None, end_ns: int | None = None) -> tuple[HistoricalRecord, ...]:
        """Return the selected event range as a deterministic tuple."""
        return tuple(self.iter_records(
            source=source,
            instrument=instrument,
            timeframe=timeframe,
            start_ns=start_ns,
            end_ns=end_ns,
        ))

    def event_count(self, *, source: str, instrument: str, timeframe: str, start_ns: int | None = None, end_ns: int | None = None) -> int:
        """Count events in the selected range without materializing payloads."""
        if start_ns is not None and start_ns < 0:
            raise ValueError("start_ns cannot be negative")
        if end_ns is not None and (end_ns < 0 or (start_ns is not None and end_ns < start_ns)):
            raise ValueError("invalid timestamp range")
        clauses = ["source=?", "instrument=?", "timeframe=?"]
        params: list[Any] = [source, instrument, timeframe]
        if start_ns is not None:
            clauses.append("timestamp_ns>=?")
            params.append(self._sqlite_timestamp_bound(start_ns))
        if end_ns is not None:
            clauses.append("timestamp_ns<=?")
            params.append(self._sqlite_timestamp_bound(end_ns))
        return int(self._db.execute(
            "SELECT COUNT(*) FROM data_catalog WHERE " + " AND ".join(clauses), params
        ).fetchone()[0])

    def instruments(self, *, source: str, timeframe: str, start_ns: int | None = None, end_ns: int | None = None, prefix: str | None = None) -> tuple[str, ...]:
        """Return distinct durable instruments observed in an optional timestamp range."""
        clauses = ["source=?", "timeframe=?"]
        params: list[Any] = [source, timeframe]
        if start_ns is not None:
            clauses.append("timestamp_ns>=?")
            params.append(start_ns)
        if end_ns is not None:
            clauses.append("timestamp_ns<=?")
            params.append(end_ns)
        if prefix is not None:
            clauses.append("instrument LIKE ?")
            params.append(prefix + "%")
        rows = self._db.execute("SELECT DISTINCT instrument FROM data_catalog WHERE " + " AND ".join(clauses) + " ORDER BY instrument", params).fetchall()
        return tuple(str(row[0]) for row in rows)

    def records_by_instruments(self, *, source: str, instruments: Iterable[str], timeframe: str) -> dict[str, tuple[HistoricalRecord, ...]]:
        instruments = tuple(dict.fromkeys(instruments))
        if any(not instrument.strip() for instrument in instruments):
            raise ValueError("instruments cannot contain blank values")
        grouped = {instrument: [] for instrument in instruments}
        if not grouped:
            return {}
        placeholders = ",".join("?" for _ in instruments)
        rows = self._db.execute(f"SELECT source,instrument,timeframe,timestamp_ns,payload_json,sequence FROM data_catalog WHERE source=? AND timeframe=? AND instrument IN ({placeholders}) ORDER BY timestamp_ns, sequence", (source, timeframe, *instruments)).fetchall()
        for row in rows:
            grouped[row[1]].append(HistoricalRecord(row[0], row[1], row[2], row[3], json.loads(row[4]), row[5]))
        return {instrument: tuple(records) for instrument, records in grouped.items()}

    def records_by_contract_tokens(self, *, source: str, contract_tokens: Iterable[str], timeframe: str, instrument_prefix: str = "NFO:") -> dict[str, tuple[HistoricalRecord, ...]]:
        tokens = tuple(dict.fromkeys(contract_tokens))
        if any(not token.strip() for token in tokens):
            raise ValueError("contract_tokens cannot contain blank values")
        if not instrument_prefix.strip():
            raise ValueError("instrument_prefix is required")
        instruments = tuple(f"{instrument_prefix}{token}" for token in tokens)
        by_instrument = self.records_by_instruments(source=source, instruments=instruments, timeframe=timeframe)
        return {token: by_instrument[instrument] for token, instrument in zip(tokens, instruments)}

    def timestamps(self, *, source: str, instrument: str, timeframe: str, start_ns: int, end_ns: int) -> tuple[int, ...]:
        if start_ns < 0 or end_ns < start_ns:
            raise ValueError("invalid timestamp range")
        rows = self._db.execute("SELECT DISTINCT timestamp_ns FROM data_catalog WHERE source=? AND instrument=? AND timeframe=? AND timestamp_ns BETWEEN ? AND ? ORDER BY timestamp_ns", (source, instrument, timeframe, start_ns, end_ns)).fetchall()
        return tuple(int(row[0]) for row in rows)

    def source_summary(self, *, source: str, timeframe: str) -> dict[str, Any]:
        """Return one source/timeframe aggregate using the maintained watermark index."""
        rows = self._db.execute(
            """
            WITH record_totals AS (
                SELECT COUNT(*) AS record_count
                FROM data_catalog
                WHERE source=? AND timeframe=?
            )
            SELECT record_totals.record_count, watermarks.instrument,
                   watermarks.max_timestamp_ns
            FROM record_totals
            LEFT JOIN source_watermarks AS watermarks
              ON watermarks.source=? AND watermarks.timeframe=?
            ORDER BY watermarks.instrument
            """,
            (source, timeframe, source, timeframe),
        ).fetchall()
        instrument_names = tuple(
            str(row[1]) for row in rows if row[1] is not None
        )
        latest_values = [
            int(row[2]) for row in rows if row[2] is not None
        ]
        return {
            "record_count": int(rows[0][0] or 0) if rows else 0,
            "instrument_names": instrument_names,
            "latest_timestamp_ns": max(latest_values) if latest_values else None,
        }

    def watermark(self, *, source: str, instrument: str, timeframe: str) -> int | None:
        row = self._db.execute("SELECT max_timestamp_ns FROM source_watermarks WHERE source=? AND instrument=? AND timeframe=?", (source, instrument, timeframe)).fetchone()
        return None if row is None else int(row[0])

    def gaps(self, *, source: str, instrument: str, timeframe: str, interval_ns: int) -> tuple[Gap, ...]:
        if is_event_timeframe(timeframe):
            raise ValueError("cadence gap detection is not valid for event timeframes")
        if interval_ns <= 0:
            raise ValueError("interval_ns must be positive")
        return self._gaps_between_timestamps(source=source, instrument=instrument, timeframe=timeframe, interval_ns=interval_ns)

    def session_gaps(self, *, source: str, instrument: str, timeframe: str, interval_ns: int, calendar: TradingCalendar, start_date, end_date) -> tuple[Gap, ...]:
        if is_event_timeframe(timeframe):
            raise ValueError("cadence session-gap detection is not valid for event timeframes")
        if interval_ns <= 0:
            raise ValueError("interval_ns must be positive")
        gaps: list[Gap] = []
        for session in calendar.sessions_between(start_date, end_date):
            timestamps = self.timestamps(source=source, instrument=instrument, timeframe=timeframe, start_ns=session.start_ns, end_ns=session.end_ns)
            gaps.extend(_gaps_from_timestamps(instrument=instrument, timeframe=timeframe, timestamps=timestamps, interval_ns=interval_ns))
        return tuple(gaps)

    def _gaps_between_timestamps(self, *, source: str, instrument: str, timeframe: str, interval_ns: int) -> tuple[Gap, ...]:
        cursor = self._db.execute(
            "SELECT DISTINCT timestamp_ns FROM data_catalog WHERE source=? AND instrument=? AND timeframe=? ORDER BY timestamp_ns",
            (source, instrument, timeframe),
        )
        return tuple(
            _iter_gaps_from_timestamp_rows(
                instrument=instrument,
                timeframe=timeframe,
                rows=cursor,
                interval_ns=interval_ns,
            )
        )

    def count(self, *, source: str | None = None, instrument: str | None = None, timeframe: str | None = None) -> int:
        clauses, params = [], []
        if source is not None:
            clauses.append("source=?")
            params.append(source)
        if instrument is not None:
            clauses.append("instrument=?")
            params.append(instrument)
        if timeframe is not None:
            clauses.append("timeframe=?")
            params.append(timeframe)
        where = " WHERE " + " AND ".join(clauses) if clauses else ""
        return int(self._db.execute("SELECT COUNT(*) FROM data_catalog" + where, params).fetchone()[0])


def _iter_gaps_from_timestamp_rows(*, instrument: str, timeframe: str, rows, interval_ns: int):
    previous: int | None = None
    for row in rows:
        current = int(row[0])
        if previous is not None and current - previous > interval_ns:
            yield Gap(instrument, timeframe, previous + interval_ns, current - interval_ns)
        previous = current


def _gaps_from_timestamps(*, instrument: str, timeframe: str, timestamps: tuple[int, ...], interval_ns: int) -> tuple[Gap, ...]:
    return tuple(
        _iter_gaps_from_timestamp_rows(
            instrument=instrument,
            timeframe=timeframe,
            rows=((timestamp,) for timestamp in timestamps),
            interval_ns=interval_ns,
        )
    )


