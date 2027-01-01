"""Daily SQLite shard manager for durable live market data.

The legacy base catalog remains readable. New live records are written to
YYYY_MM_DD shard databases so one trading day cannot grow one SQLite file
without bound. Shards are strategy-neutral and preserve exact record identity.
"""

from __future__ import annotations

from contextlib import contextmanager
from datetime import date, datetime, timedelta
import heapq
import re
import sqlite3
import stat
from threading import RLock
from pathlib import Path
from typing import Iterable
from zoneinfo import ZoneInfo

from app.backtesting.historical_catalog import HistoricalCatalog, HistoricalRecord, Gap
from app.backtesting.trading_calendar import TradingCalendar

IST = ZoneInfo("Asia/Kolkata")
SHARD_SUFFIX = ".sqlite3"
_SHARD_DATE_RE = re.compile(r"_(\d{4})_(\d{2})_(\d{2})$")


def shard_path(base_path: str | Path, trading_date: date) -> Path:
    base = Path(base_path)
    return base.with_name(f"{base.stem}_{trading_date:%Y_%m_%d}{base.suffix or SHARD_SUFFIX}")


_LAST_DAY_BOUNDS: tuple[int, int, date] | None = None


def _record_date(timestamp_ns: int) -> date:
    global _LAST_DAY_BOUNDS
    cached = _LAST_DAY_BOUNDS
    if cached is not None and cached[0] <= timestamp_ns < cached[1]:
        return cached[2]
    day = datetime.fromtimestamp(timestamp_ns // 1_000_000_000, tz=IST).date()
    start_ns = int(datetime(day.year, day.month, day.day, tzinfo=IST).timestamp()) * 1_000_000_000
    next_day = day + timedelta(days=1)
    end_ns = int(datetime(next_day.year, next_day.month, next_day.day, tzinfo=IST).timestamp()) * 1_000_000_000
    _LAST_DAY_BOUNDS = (start_ns, end_ns, day)
    return day


class DailyMarketDataShardCatalog:
    """Route new records to daily SQLite shards while reading legacy + shards."""

    def __init__(self, base_path: str | Path, *, synchronous: str = "NORMAL",
                 shared_replay_receipts: bool = False, wal_autocheckpoint: int = 1000,
                 new_callback_receive_floor_index: bool = False) -> None:
        synchronous = str(synchronous).upper()
        if synchronous not in {"NORMAL", "FULL"}:
            raise ValueError("synchronous must be NORMAL or FULL")
        if isinstance(wal_autocheckpoint, bool) or not isinstance(wal_autocheckpoint, int) or wal_autocheckpoint < 0:
            raise ValueError("wal_autocheckpoint must be a non-negative integer")
        self._synchronous = synchronous
        self._shared_replay_receipts = shared_replay_receipts
        self._wal_autocheckpoint = wal_autocheckpoint
        self._new_callback_receive_floor_index = new_callback_receive_floor_index
        self.base_path = Path(base_path)
        self.base_path.parent.mkdir(parents=True, exist_ok=True)
        self._catalogs: dict[Path, HistoricalCatalog] = {}
        self._receipt_floors: dict[str, int | None] = {}
        # Only live callback-written shards qualify for independent WAL
        # maintenance. Never discover or reopen historical inventory for this.
        self._callback_wal_paths: dict[Path, int] = {}
        self._callback_wal_generation = 0
        self._catalog_lock = RLock()
        # Replay repeatedly asks for the same unfiltered stream instrument set.
        # Cache only that stable discovery result; filtered historical queries
        # retain their existing live-read semantics.
        self._instrument_cache: dict[tuple[str, str], tuple[str, ...]] = {}
        # Exact instrument-to-shard presence map for global arrival replay.
        self._instrument_shard_cache: dict[
            tuple[str, str], dict[str, tuple[HistoricalCatalog, ...]]
        ] = {}
        self._checkpoint_stream_identity = ""
        self._last_startup_watermark_report: dict[str, object] | None = None
        self._legacy = HistoricalCatalog(str(self.base_path), shared_replay_receipts=shared_replay_receipts) if self.base_path.exists() else None
        if self._legacy is not None and shared_replay_receipts:
            self._receipt_floors[self.base_path.name] = self._legacy.shared_replay_proof_floor

    @classmethod
    def read_source_summary(
        cls, base_path: str | Path, *, source: str, timeframe: str
    ) -> dict[str, int | None]:
        """Aggregate legacy and daily shards using SQLite read-only connections.

        Unlike constructing HistoricalCatalog objects, this path performs no
        schema/index creation, journal-mode changes, or commits. It is intended
        for health/coverage reads only; normal catalog APIs retain their existing
        writable behavior.
        """
        base = Path(base_path)
        paths: list[Path] = []
        if base.is_file():
            paths.append(base)
        pattern = f"{base.stem}_????_??_??{base.suffix or SHARD_SUFFIX}"
        for path in sorted(base.parent.glob(pattern)):
            if base.is_file() and path.resolve() == base.resolve():
                continue
            paths.append(path)

        record_count = 0
        instruments: set[str] = set()
        latest_timestamp_ns: int | None = None
        for path in paths:
            # URI mode=ro prevents health checks from silently creating or
            # modifying a shard while a market-data writer is active.
            uri = f"{path.resolve().as_uri()}?mode=ro"
            connection = sqlite3.connect(uri, uri=True, timeout=1.0)
            try:
                connection.execute("PRAGMA query_only=ON")
                tables = {
                    str(row[0]) for row in connection.execute(
                        "SELECT name FROM sqlite_master WHERE type='table'"
                    ).fetchall()
                }
                if "data_catalog" not in tables:
                    continue
                if "source_watermarks" in tables:
                    summary_rows = connection.execute(
                        """
                        WITH record_totals AS (
                            SELECT COUNT(*) AS record_count
                            FROM data_catalog WHERE source=? AND timeframe=?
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
                    shard_record_count = (
                        int(summary_rows[0][0] or 0) if summary_rows else 0
                    )
                    record_count += shard_record_count
                    rows = [
                        (row[1], row[2]) for row in summary_rows
                        if row[1] is not None and shard_record_count > 0
                    ]
                    # A watermark table can predate its backfill in legacy
                    # catalogs. Fall back only when rows exist but no
                    # maintained watermark is present for this source.
                    if not rows and shard_record_count > 0:
                        rows = connection.execute(
                            "SELECT instrument, MAX(timestamp_ns) FROM data_catalog "
                            "WHERE source=? AND timeframe=? GROUP BY instrument",
                            (source, timeframe),
                        ).fetchall()
                else:
                    count_row = connection.execute(
                        "SELECT COUNT(*) FROM data_catalog WHERE source=? AND timeframe=?",
                        (source, timeframe),
                    ).fetchone()
                    record_count += int(count_row[0] or 0)
                    rows = connection.execute(
                        "SELECT instrument, MAX(timestamp_ns) FROM data_catalog "
                        "WHERE source=? AND timeframe=? GROUP BY instrument",
                        (source, timeframe),
                    ).fetchall()
                for instrument, timestamp_ns in rows:
                    if instrument is not None:
                        instruments.add(str(instrument))
                    if timestamp_ns is not None:
                        value = int(timestamp_ns)
                        latest_timestamp_ns = (
                            value if latest_timestamp_ns is None
                            else max(latest_timestamp_ns, value)
                        )
            finally:
                connection.close()

        return {
            "record_count": record_count,
            "instruments": len(instruments),
            "latest_timestamp_ns": latest_timestamp_ns,
        }

    def _open(self, path: Path) -> HistoricalCatalog:
        # Several callbacks/readers can discover the same newly rotated shard
        # concurrently. Keep one connection per path per process; otherwise
        # competing constructors can leak or replace an in-use connection.
        with self._catalog_lock:
            catalog = self._catalogs.get(path)
            if catalog is None:
                catalog = HistoricalCatalog(str(path), synchronous=self._synchronous,
                                            shared_replay_receipts=self._shared_replay_receipts,
                                            wal_autocheckpoint=self._wal_autocheckpoint,
                                            new_callback_receive_floor_index=self._new_callback_receive_floor_index,
                                            # The managed shared-index WAL touches
                                            # sparse instrument-index leaves in each
                                            # FULL-sync batch. Smaller new-shard pages
                                            # reduce WAL write amplification without
                                            # changing indexes, receipt semantics or
                                            # durability. 1 KiB pages also limit sparse
                                            # index leaf rewrites with depth payloads.
                                            # Unmanaged/legacy DBs retain
                                            # their existing layout.
                                            new_database_page_size=(
                                                1024 if self._wal_autocheckpoint == 0 else None
                                            ))
                if self._checkpoint_stream_identity:
                    catalog.set_checkpoint_stream_identity(self._checkpoint_stream_identity)
                self._catalogs[path] = catalog
                if self._shared_replay_receipts:
                    self._receipt_floors[path.name] = catalog.shared_replay_proof_floor
            return catalog

    def set_checkpoint_stream_identity(self, stream_identity: str) -> None:
        with self._catalog_lock:
            self._checkpoint_stream_identity = str(stream_identity or "")
            if self._legacy is not None:
                self._legacy.set_checkpoint_stream_identity(self._checkpoint_stream_identity)
            for catalog in self._catalogs.values():
                catalog.set_checkpoint_stream_identity(self._checkpoint_stream_identity)

    def prepare_shared_replay_shard(self, trading_date):
        """Open the canonical writer shard before committing its roster intent."""
        path = shard_path(self.base_path, trading_date)
        catalog = self._open(path)
        maximum = catalog.max_sequence_for_stream(source="shared-index-runner", timeframe="tick")
        return path.resolve(), catalog.shared_replay_proof_floor, maximum

    def shared_replay_proof_floor(self, path: Path) -> int | None:
        # Called only for already-open writer shards. No SQL in the hot
        # manifest publisher or on the callback thread.
        with self._catalog_lock:
            return self._receipt_floors.get(path.name)

    @contextmanager
    def read_only_view(self):
        """Yield a transient read-only shard reader that never blocks journal writes."""
        # A replay page must not silently omit a shard: advancing a global
        # consumer cursor past an unreadable older shard loses observations.
        # Snapshot discovery, including already-owned handles, before opening
        # transient readers. New shards may appear concurrently; they belong
        # to subsequent pages. No writer lock is held during SQLite reads.
        with self._catalog_lock:
            owned_paths = set(self._catalogs)
            if self._legacy is not None:
                owned_paths.add(self.base_path)
        paths = set(self.shard_paths()) | owned_paths
        if self.base_path.exists() or self.base_path.is_symlink():
            paths.add(self.base_path)
        catalogs: list[HistoricalCatalog] = []
        identities: dict[Path, tuple[int, int]] = {}

        def file_identity(path: Path) -> tuple[int, int]:
            info = path.lstat()
            if not stat.S_ISREG(info.st_mode):
                raise RuntimeError(f"REPLAY_SHARD_NOT_REGULAR: {path.name}")
            return info.st_dev, info.st_ino

        try:
            for path in sorted(paths):
                expected = file_identity(path)
                catalog = HistoricalCatalog(str(path), read_only=True)
                # Register immediately so a schema/identity failure also
                # closes this connection and all earlier successful opens.
                catalogs.append(catalog)
                has_table = catalog._db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='data_catalog'"
                ).fetchone()
                if has_table is None:
                    raise RuntimeError(f"REPLAY_SHARD_SCHEMA_MISSING: {path.name}")
                if file_identity(path) != expected:
                    raise RuntimeError(f"REPLAY_SHARD_REPLACED: {path.name}")
                identities[path] = expected

            reader = DailyMarketDataShardCatalog.__new__(DailyMarketDataShardCatalog)
            reader._synchronous = self._synchronous
            reader._shared_replay_receipts = self._shared_replay_receipts
            reader.base_path = self.base_path
            reader._catalogs = {Path(c.path): c for c in catalogs}
            reader._receipt_floors = {}
            reader._catalog_lock = RLock()
            reader._instrument_cache = {}
            reader._instrument_shard_cache = {}
            reader._legacy = None
            reader._catalogs_for_read = lambda cats=tuple(catalogs): cats  # type: ignore[method-assign]
            yield reader

            # The caller materializes a complete page inside this context.
            # An unlink/replacement during the read invalidates that page
            # before it can be returned to a durable consumer.
            for path, expected in identities.items():
                if file_identity(path) != expected:
                    raise RuntimeError(f"REPLAY_SHARD_REPLACED: {path.name}")
        finally:
            for catalog in catalogs:
                try:
                    catalog.close()
                except Exception:
                    pass

    def _catalogs_for_read(self) -> tuple[HistoricalCatalog, ...]:
        catalogs: list[HistoricalCatalog] = []
        if self._legacy is not None:
            catalogs.append(self._legacy)
        for path in sorted(self.base_path.parent.glob(f"{self.base_path.stem}_????_??_??{self.base_path.suffix or SHARD_SUFFIX}")):
            if self._legacy is not None and path.resolve() == self.base_path.resolve():
                continue
            catalogs.append(self._open(path))
        return tuple(catalogs)

    def _invalidate_instrument_cache_for_records(
        self, records: Iterable[HistoricalRecord]
    ) -> None:
        """Invalidate discovery only when a write introduces a new instrument.

        Existing-instrument ticks do not change DISTINCT instrument results, so
        the hot ingestion path keeps the cache. The lock also closes the race
        where a reader fills the cache while a new-instrument commit completes.
        """
        with self._catalog_lock:
            for record in records:
                key = (record.source, record.timeframe)
                cached = self._instrument_cache.get(key)
                if cached is not None and record.instrument not in cached:
                    self._instrument_cache.pop(key, None)

    def _invalidate_instrument_shard_cache_for_records(
        self, records: Iterable[HistoricalRecord]
    ) -> None:
        """Invalidate shard presence only when an instrument gains a new shard."""
        with self._catalog_lock:
            for record in records:
                key = (record.source, record.timeframe)
                cached = self._instrument_shard_cache.get(key)
                if cached is None:
                    continue
                expected_path = shard_path(
                    self.base_path, _record_date(record.timestamp_ns)
                )
                known_catalogs = cached.get(record.instrument, ())
                if not any(Path(catalog.path) == expected_path for catalog in known_catalogs):
                    self._instrument_shard_cache.pop(key, None)
                    # Continue: another source/timeframe in this batch may
                    # independently need its presence map invalidated.

    @staticmethod
    def _group_by_day(records: Iterable[HistoricalRecord]) -> dict[date, list[HistoricalRecord]]:
        grouped: dict[date, list[HistoricalRecord]] = {}
        for record in records:
            if not isinstance(record, HistoricalRecord):
                raise TypeError("records must contain HistoricalRecord values")
            grouped.setdefault(_record_date(record.timestamp_ns), []).append(record)
        return grouped

    def ingest_if_absent_batch(self, records: Iterable[HistoricalRecord], *, ingested_at_ns: int = 0) -> int:
        grouped = self._group_by_day(records)
        inserted = 0
        for trading_date, batch in grouped.items():
            inserted += self._open(shard_path(self.base_path, trading_date)).ingest_if_absent_batch(
                batch, ingested_at_ns=ingested_at_ns
            )
        if inserted:
            self._invalidate_instrument_cache_for_records(
                record for batch in grouped.values() for record in batch
            )
            self._invalidate_instrument_shard_cache_for_records(
                record for batch in grouped.values() for record in batch
            )
        return inserted

    def _note_callback_commit(self, path: Path, records: Iterable[HistoricalRecord]) -> None:
        """Register one successful shard transaction, then invalidate its topology.

        WAL debt belongs to the shard that actually committed, not the outer
        batch. A later day may fail, or a different day may contain duplicates
        only. Keep the generation update and both cache changes under one lock.
        The caller already resolved the exact day path; do not reconstruct it
        once per observation when the instrument/shard presence is cached.
        """
        with self._catalog_lock:
            if self._wal_autocheckpoint == 0:
                self._callback_wal_generation += 1
                self._callback_wal_paths[path] = self._callback_wal_generation
            if not self._instrument_cache and not self._instrument_shard_cache:
                return
            checked: set[tuple[str, str, str]] = set()
            for record in records:
                identity = (record.source, record.timeframe, record.instrument)
                if identity in checked:
                    continue
                checked.add(identity)
                key = identity[:2]
                cached = self._instrument_cache.get(key)
                if cached is not None and record.instrument not in cached:
                    self._instrument_cache.pop(key, None)
                presence = self._instrument_shard_cache.get(key)
                if presence is not None and not any(
                    Path(catalog.path) == path
                    for catalog in presence.get(record.instrument, ())
                ):
                    self._instrument_shard_cache.pop(key, None)

    def ingest_observation_if_identity_absent(
        self,
        record: HistoricalRecord,
        *,
        receive_identity_ns: int,
        provider_session_id: str | None = None,
        provider_sequence_number: int | None = None,
        ingested_at_ns: int = 0,
    ) -> bool:
        """Route an atomic callback identity + observation commit to its day shard."""
        if not isinstance(record, HistoricalRecord):
            raise TypeError("record must be a HistoricalRecord")
        path = shard_path(self.base_path, _record_date(record.timestamp_ns))
        inserted = self._open(path).ingest_observation_if_identity_absent(
            record,
            receive_identity_ns=receive_identity_ns,
            provider_session_id=provider_session_id,
            provider_sequence_number=provider_sequence_number,
            ingested_at_ns=ingested_at_ns,
        )
        if inserted:
            self._note_callback_commit(path, (record,))
        return inserted

    def ingest_observations_if_identity_absent_batch(
        self,
        observations: Iterable[tuple[HistoricalRecord, int, str | None, int | None, int]],
    ) -> tuple[bool, ...]:
        """Persist ordered callback observations in contiguous same-day transactions.

        Contiguous day runs are retained in arrival order. This matters because
        the process-shared sequence lock is held by the caller until every run
        commits, so replay can never observe a later sequence before an earlier
        one merely because events span daily shards.
        """
        items = tuple(observations)
        if not items:
            return ()
        results: list[bool] = []
        run: list[tuple[HistoricalRecord, int, str | None, int | None, int]] = []
        run_date = None
        # Exact source timestamps can repeat across many instruments. Keep
        # only per-call memoization; no cross-batch filesystem identity or
        # rounding of source timestamps, and do not regroup noncontiguous runs.
        dates = {}
        paths = {}
        def path_for(day):
            if day not in paths:
                paths[day] = shard_path(self.base_path, day)
            return paths[day]
        def commit_run(day, batch):
            path = path_for(day)
            accepted = self._open(path).ingest_observations_if_identity_absent_batch(batch)
            if any(accepted):
                self._note_callback_commit(
                    path, (item[0] for item, inserted in zip(batch, accepted) if inserted)
                )
            results.extend(accepted)

        for item in items:
            record = item[0]
            if not isinstance(record, HistoricalRecord):
                raise TypeError("record must be a HistoricalRecord")
            stamp = record.timestamp_ns
            if stamp not in dates:
                dates[stamp] = _record_date(stamp)
            item_date = dates[stamp]
            if run and item_date != run_date:
                commit_run(run_date, run)
                run = []
            if not run:
                run_date = item_date
            run.append(item)
        if run:
            commit_run(run_date, run)
        return tuple(results)

    def ingest_if_absent(self, record: HistoricalRecord, *, ingested_at_ns: int = 0) -> int:
        return self.ingest_if_absent_batch((record,), ingested_at_ns=ingested_at_ns)

    def ingest(self, records: Iterable[HistoricalRecord] | HistoricalRecord, *, ingested_at_ns: int = 0) -> int:
        if isinstance(records, HistoricalRecord):
            records = (records,)
        grouped = self._group_by_day(records)
        inserted = sum(
            self._open(shard_path(self.base_path, trading_date)).ingest(batch, ingested_at_ns=ingested_at_ns)
            for trading_date, batch in grouped.items()
        )
        if inserted:
            self._invalidate_instrument_cache_for_records(
                record for batch in grouped.values() for record in batch
            )
            self._invalidate_instrument_shard_cache_for_records(
                record for batch in grouped.values() for record in batch
            )
        return inserted

    def append(self, records: Iterable[HistoricalRecord], *, ingested_at_ns: int = 0) -> int:
        return self.ingest(records, ingested_at_ns=ingested_at_ns)

    def ingest_events(self, records: Iterable[HistoricalRecord], *, ingested_at_ns: int = 0) -> int:
        return self.ingest(records, ingested_at_ns=ingested_at_ns)

    def _all(self, method: str, **kwargs):
        return [getattr(catalog, method)(**kwargs) for catalog in self._catalogs_for_read()]

    def count(self, *, source: str | None = None, instrument: str | None = None, timeframe: str | None = None) -> int:
        return sum(self._all("count", source=source, instrument=instrument, timeframe=timeframe))

    def instruments(self, *, source: str, timeframe: str, start_ns: int | None = None, end_ns: int | None = None, prefix: str | None = None) -> tuple[str, ...]:
        # Durable replay always uses the unfiltered stream-wide discovery. Cache
        # this result until an admission introduces a previously unseen
        # instrument; range/prefix queries remain uncached.
        cache_key = (source, timeframe)
        cacheable = start_ns is None and end_ns is None and prefix is None
        if cacheable:
            with self._catalog_lock:
                cached = self._instrument_cache.get(cache_key)
                if cached is not None:
                    return cached
                values: set[str] = set()
                for catalog in self._catalogs_for_read():
                    values.update(catalog.instruments(
                        source=source, timeframe=timeframe,
                        start_ns=start_ns, end_ns=end_ns, prefix=prefix,
                    ))
                result = tuple(sorted(values))
                self._instrument_cache[cache_key] = result
                return result
        values: set[str] = set()
        for catalog in self._catalogs_for_read():
            values.update(catalog.instruments(source=source, timeframe=timeframe, start_ns=start_ns, end_ns=end_ns, prefix=prefix))
        return tuple(sorted(values))

    def source_summary(self, *, source: str, timeframe: str) -> dict[str, int | None]:
        """Aggregate all readable shards without per-instrument watermark queries."""
        record_count = 0
        instruments: set[str] = set()
        latest_timestamp_ns: int | None = None
        # Resolve the shard list once. Each shard executes one aggregate query,
        # independent of the number of instruments.
        for catalog in self._catalogs_for_read():
            summary = catalog.source_summary(source=source, timeframe=timeframe)
            record_count += int(summary["record_count"])
            latest = summary["latest_timestamp_ns"]
            if latest is not None:
                latest_timestamp_ns = (
                    int(latest) if latest_timestamp_ns is None
                    else max(latest_timestamp_ns, int(latest))
                )
            # Instrument names are deduplicated across daily shards. This is a
            # bounded identity set, not a per-instrument SQL round-trip.
            instruments.update(summary["instrument_names"])
        return {
            "record_count": record_count,
            "instruments": len(instruments),
            "latest_timestamp_ns": latest_timestamp_ns,
        }

    def shard_sequence_watermarks(self, *, source: str, timeframe: str, coordinator=None) -> dict[Path, int]:
        """Owner startup baseline; one bounded metadata value per relevant shard."""
        if coordinator is not None and not self._shared_replay_receipts:
            baseline, _ = self.read_live_startup_watermarks(
                source=source, timeframe=timeframe, coordinator=coordinator,
            )
            return baseline
        return {
            Path(catalog.path): catalog.max_sequence_for_stream(source=source, timeframe=timeframe)
            for catalog in self._catalogs_for_read()
        }

    def read_live_startup_watermarks(
        self, *, source: str, timeframe: str, coordinator=None,
    ) -> tuple[dict[Path, int], int]:
        """Exact restart floors without opening historical shards for writes."""
        from .recorder_startup_watermarks import (
            read_incremental_shard_watermarks,
            read_shard_watermarks,
        )

        paths = ([self.base_path] if self.base_path.is_file() else []) + list(self.shard_paths())
        unique_paths = list(dict.fromkeys(path.resolve() for path in paths))
        if coordinator is not None:
            report = read_incremental_shard_watermarks(
                unique_paths, source=source, timeframe=timeframe, coordinator=coordinator,
            )
            self._last_startup_watermark_report = {
                k: v for k, v in report.items() if k != "baseline"
            }
            return report["baseline"], int(report["receive_maximum"])
        baseline: dict[Path, int] = {}
        receive_maximum = 0
        for path in unique_paths:
            sequence, receive = read_shard_watermarks(path, source=source, timeframe=timeframe)
            baseline[path] = sequence
            receive_maximum = max(receive_maximum, receive)
        self._last_startup_watermark_report = None
        return baseline, receive_maximum

    def max_sequence_for_stream(self, *, source: str, timeframe: str) -> int:
        """Return the durable arrival-sequence watermark across legacy + daily shards."""
        values = [
            catalog.max_sequence_for_stream(source=source, timeframe=timeframe)
            for catalog in self._catalogs_for_read()
        ]
        return max(values, default=0)

    def _instrument_shards(
        self, *, source: str, timeframe: str,
    ) -> dict[str, tuple[HistoricalCatalog, ...]]:
        """Return exact instrument-to-shard presence, cached until topology changes."""
        cache_key = (source, timeframe)
        with self._catalog_lock:
            cached = self._instrument_shard_cache.get(cache_key)
            if cached is not None:
                return cached
            catalogs = self._catalogs_for_read()
            mutable: dict[str, list[HistoricalCatalog]] = {}
            for catalog in catalogs:
                # Keep data_catalog DISTINCT as the source of truth. Some
                # legacy shards may have a partially backfilled watermark table.
                for instrument in catalog.instruments(
                    source=source, timeframe=timeframe,
                ):
                    mutable.setdefault(instrument, []).append(catalog)
            result = {
                instrument: tuple(instrument_catalogs)
                for instrument, instrument_catalogs in mutable.items()
            }
            self._instrument_shard_cache[cache_key] = result
            return result

    def iter_all_records_by_sequence(
        self, *, source: str, timeframe: str,
        after_sequence: int = 0, limit: int = 1000,
    ):
        """Merge global arrival pages while querying only shards holding each instrument."""
        if isinstance(after_sequence, bool) or not isinstance(after_sequence, int) or after_sequence < 0:
            raise ValueError("after_sequence must be a non-negative integer")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > 10000:
            raise ValueError("limit must be between 1 and 10000")
        presence = self._instrument_shards(source=source, timeframe=timeframe)
        pages = (
            catalog.iter_records_by_sequence(
                source=source, instrument=instrument, timeframe=timeframe,
                after_sequence=after_sequence, limit=limit,
            )
            for instrument, instrument_catalogs in presence.items()
            for catalog in instrument_catalogs
        )
        merged = heapq.merge(*pages, key=lambda record: record.sequence or 0)
        for index, record in enumerate(merged):
            if index >= limit:
                break
            yield record

    def iter_records_by_sequence(
        self, *, source: str, instrument: str, timeframe: str,
        after_sequence: int = 0, limit: int = 1000,
    ):
        """Merge one instrument's arrival pages across only its owning shards."""
        if isinstance(after_sequence, bool) or not isinstance(after_sequence, int) or after_sequence < 0:
            raise ValueError("after_sequence must be a non-negative integer")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1 or limit > 10000:
            raise ValueError("limit must be between 1 and 10000")
        catalogs = self._instrument_shards(
            source=source, timeframe=timeframe,
        ).get(instrument, ())
        iterators = (
            catalog.iter_records_by_sequence(
                source=source, instrument=instrument, timeframe=timeframe,
                after_sequence=after_sequence, limit=limit,
            )
            for catalog in catalogs
        )
        merged = heapq.merge(*iterators, key=lambda record: record.sequence or 0)
        for index, record in enumerate(merged):
            if index >= limit:
                break
            yield record

    def watermark(self, *, source: str, instrument: str, timeframe: str) -> int | None:
        values = [
            value for value in self._all("watermark", source=source, instrument=instrument, timeframe=timeframe)
            if value is not None
        ]
        return max(values) if values else None

    def timestamps(self, *, source: str, instrument: str, timeframe: str, start_ns: int, end_ns: int) -> tuple[int, ...]:
        values: set[int] = set()
        for catalog in self._catalogs_for_read():
            values.update(catalog.timestamps(source=source, instrument=instrument, timeframe=timeframe, start_ns=start_ns, end_ns=end_ns))
        return tuple(sorted(values))

    def records(self, *, source: str, instrument: str, timeframe: str) -> tuple[HistoricalRecord, ...]:
        return tuple(self.iter_records(source=source, instrument=instrument, timeframe=timeframe))

    def iter_records(self, *, source: str, instrument: str | None = None, timeframe: str, start_ns: int | None = None, end_ns: int | None = None):
        iterators = [
            iter(catalog.iter_records(
                source=source, instrument=instrument, timeframe=timeframe,
                start_ns=start_ns, end_ns=end_ns
            ))
            for catalog in self._catalogs_for_read()
        ]
        heap: list[tuple[int, str, int, HistoricalRecord, object]] = []
        for index, iterator in enumerate(iterators):
            try:
                record = next(iterator)
            except StopIteration:
                continue
            heapq.heappush(heap, (record.timestamp_ns, record.instrument, index, record, iterator))
        while heap:
            _, _, index, record, iterator = heapq.heappop(heap)
            yield record
            try:
                next_record = next(iterator)
            except StopIteration:
                continue
            heapq.heappush(heap, (next_record.timestamp_ns, next_record.instrument, index, next_record, iterator))

    def events(self, *, source: str, instrument: str, timeframe: str, start_ns: int | None = None, end_ns: int | None = None) -> tuple[HistoricalRecord, ...]:
        return tuple(self.iter_records(source=source, instrument=instrument, timeframe=timeframe, start_ns=start_ns, end_ns=end_ns))

    def event_count(self, *, source: str, instrument: str, timeframe: str, start_ns: int | None = None, end_ns: int | None = None) -> int:
        return sum(catalog.event_count(source=source, instrument=instrument, timeframe=timeframe, start_ns=start_ns, end_ns=end_ns) for catalog in self._catalogs_for_read())

    def records_by_instruments(self, *, source: str, instruments: Iterable[str], timeframe: str) -> dict[str, tuple[HistoricalRecord, ...]]:
        names = tuple(dict.fromkeys(instruments))
        return {
            instrument: tuple(self.iter_records(source=source, instrument=instrument, timeframe=timeframe))
            for instrument in names
        }

    def records_by_contract_tokens(self, *, source: str, contract_tokens: Iterable[str], timeframe: str, instrument_prefix: str = "NFO:") -> dict[str, tuple[HistoricalRecord, ...]]:
        tokens = tuple(dict.fromkeys(contract_tokens))
        return {
            token: self.records(source=source, instrument=f"{instrument_prefix}{token}", timeframe=timeframe)
            for token in tokens
        }

    def gaps(self, *, source: str, instrument: str, timeframe: str, interval_ns: int) -> tuple[Gap, ...]:
        timestamps = self.timestamps(
            source=source, instrument=instrument, timeframe=timeframe,
            start_ns=-(1 << 63), end_ns=(1 << 63) - 1
        )
        gaps: list[Gap] = []
        for previous, current in zip(timestamps, timestamps[1:]):
            if current - previous > interval_ns:
                gaps.append(Gap(instrument, timeframe, previous + interval_ns, current - interval_ns))
        return tuple(gaps)

    def session_gaps(self, *, source: str, instrument: str, timeframe: str, interval_ns: int, calendar: TradingCalendar, start_date, end_date) -> tuple[Gap, ...]:
        gaps: list[Gap] = []
        for session in calendar.sessions_between(start_date, end_date):
            timestamps = self.timestamps(source=source, instrument=instrument, timeframe=timeframe, start_ns=session.start_ns, end_ns=session.end_ns)
            for previous, current in zip(timestamps, timestamps[1:]):
                if current - previous > interval_ns:
                    gaps.append(Gap(instrument, timeframe, previous + interval_ns, current - interval_ns))
        return tuple(gaps)

    def _opened_catalogs(self) -> tuple[HistoricalCatalog, ...]:
        """Snapshot owned handles without discovering or opening disk shards."""
        with self._catalog_lock:
            catalogs = (() if self._legacy is None else (self._legacy,)) + tuple(self._catalogs.values())
            return tuple({id(catalog): catalog for catalog in catalogs}.values())

    def checkpoint(self, *, mode: str = "PASSIVE", opened_only: bool = False) -> tuple[int, int, int]:
        # Explicit maintenance retains all-shard discovery. Shutdown of a
        # drained owner has no reason to open untouched historical files.
        catalogs = self._opened_catalogs() if opened_only else self._catalogs_for_read()
        rows = [catalog.checkpoint(mode=mode) for catalog in catalogs]
        return rows[-1] if rows else (0, 0, 0)

    def checkpoint_live_wal_passive(self) -> tuple[int, int, int]:
        """Checkpoint only live-written shards using independent connections.

        No journal writer mutex or catalog connection is held during I/O.
        PASSIVE never waits for a reader to release its snapshot. The caller
        owns a single maintenance worker and joins it before repository close.
        Partial checkpoints are reported, not treated as completed work.
        """
        with self._catalog_lock:
            paths = tuple(sorted(self._callback_wal_paths.items()))
        busy = log_frames = checkpointed_frames = 0
        for path, generation in paths:
            # mode=rw rejects missing files instead of silently creating a
            # replacement shard. No schema or journal-mode changes here.
            conn = sqlite3.connect(path.resolve().as_uri() + "?mode=rw",
                                   uri=True, timeout=0)
            try:
                conn.execute("PRAGMA busy_timeout=0")
                conn.execute("PRAGMA synchronous=FULL")
                row = conn.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
                if row is None or len(row) != 3:
                    raise RuntimeError("SQLite WAL checkpoint returned no progress")
                blocked, frames, completed = map(int, row)
                busy += blocked
                if frames >= 0:
                    if not 0 <= completed <= frames:
                        raise RuntimeError("SQLite WAL checkpoint returned invalid progress")
                    log_frames += frames
                    checkpointed_frames += completed
                    if not blocked and completed == frames:
                        with self._catalog_lock:
                            if self._callback_wal_paths.get(path) == generation:
                                self._callback_wal_paths.pop(path, None)
                elif blocked:
                    # SQLite can report (-1,-1) when another checkpoint owns
                    # the WAL; the busy flag still retains retry accounting.
                    continue
                else:
                    raise RuntimeError("live shard no longer has a WAL")
            finally:
                conn.close()
        return busy, log_frames, checkpointed_frames

    def release_previous_shard(self, path: Path) -> None:
        """Caller holds the serialized journal lock through reader/writer drain."""
        with self._catalog_lock:
            paths = self.shard_paths()
            if path not in paths[:-1] or self._shared_replay_receipts:
                raise RuntimeError("protected or latest shard")
            catalog = self._catalogs.get(path)
            if catalog is None:
                return
            if catalog._db.in_transaction:
                raise RuntimeError("shard transaction active")
            catalog.close()
            del self._catalogs[path]
            self._receipt_floors.pop(path.name, None)
            self._instrument_cache.clear()
            self._instrument_shard_cache.clear()

    def _guard_shared_replay_retention(self, candidate: Path | None = None) -> None:
        """A sealed archive is not permission to remove registered history.

        Guard even when this catalog was constructed by an older/default
        caller without the opt-in writer flag. No unlink of roster-enrolled
        history until an explicit archive-reader handoff protocol exists.
        """
        if self._shared_replay_receipts:
            raise RuntimeError("shared replay retention is protected")
        ledger = self.base_path.with_name(f"{self.base_path.stem}_arrival_sequence.sqlite3")
        if ledger.exists() or ledger.is_symlink():
            from .shared_replay_roster import META, ROSTER, ARCHIVES
            db = sqlite3.connect(ledger.absolute().as_uri() + "?mode=ro", uri=True, timeout=.2)
            try:
                if db.execute("SELECT 1 FROM sqlite_master WHERE name IN (?,?,?) LIMIT 1",
                              (META, ROSTER, ARCHIVES)).fetchone():
                    raise RuntimeError("shared replay retention is protected by durable roster")
            finally:
                db.close()
        # A persisted receipt trigger independently prevents accidental
        # deletion even if the arrival ledger was lost or moved.
        if candidate is not None:
            from app.backtesting.shared_replay_receipts import META, RECEIPTS, TRIGGER
            db = sqlite3.connect(candidate.absolute().as_uri() + "?mode=ro", uri=True, timeout=.2)
            try:
                if db.execute("SELECT 1 FROM sqlite_master WHERE name IN (?,?,?) LIMIT 1",
                              (META, RECEIPTS, TRIGGER)).fetchone():
                    raise RuntimeError("shared replay receipt history is protected")
            finally:
                db.close()

    def prune_shards_older_than(self, *, retention_days: int, today: date | None = None) -> tuple[Path, ...]:
        """Delete unprotected daily shards outside the rolling retention window."""
        if retention_days < 1:
            raise ValueError("retention_days must be at least 1")
        self._guard_shared_replay_retention()
        current_date = today or datetime.now(IST).date()
        cutoff = current_date - timedelta(days=retention_days - 1)
        removed: list[Path] = []
        for path in self.shard_paths():
            match = _SHARD_DATE_RE.search(path.stem)
            if match is None:
                continue
            try:
                shard_date = date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
            except ValueError:
                continue
            if shard_date >= cutoff:
                continue
            # Serialize pruning with instrument-cache fills. Otherwise a
            # concurrent discovery can cache names from a shard while it is
            # being removed, leaving stale identities until the next write.
            with self._catalog_lock:
                self._guard_shared_replay_retention(path)
                catalog = self._catalogs.pop(path, None)
                self._receipt_floors.pop(path.name, None)
                if catalog is not None:
                    catalog.close()
                for candidate in (path, Path(f"{path}-wal"), Path(f"{path}-shm")):
                    try:
                        candidate.unlink()
                    except FileNotFoundError:
                        pass
                removed.append(path)
        if removed:
            with self._catalog_lock:
                self._instrument_cache.clear()
                self._instrument_shard_cache.clear()
        return tuple(removed)

    def max_callback_receive_identity(self) -> int:
        """Return the largest persisted callback receive identity across all shards.

        This read-only startup scan seeds the durable receive-ID allocator when
        upgrading from spool frames whose IDs were assigned in process memory.
        Missing identity tables are expected in older shards and are skipped.
        """
        paths: list[Path] = []
        if self.base_path.is_file():
            paths.append(self.base_path)
        for path in self.shard_paths():
            if self.base_path.is_file() and path.resolve() == self.base_path.resolve():
                continue
            paths.append(path)

        maximum = 0
        for path in paths:
            uri = f"{path.resolve().as_uri()}?mode=ro"
            connection = sqlite3.connect(uri, uri=True, timeout=2.0)
            try:
                connection.execute("PRAGMA query_only=ON")
                table = connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' "
                    "AND name='callback_observation_identity'"
                ).fetchone()
                if table is None:
                    continue
                row = connection.execute(
                    "SELECT COALESCE(MAX(receive_identity_ns), 0) "
                    "FROM callback_observation_identity"
                ).fetchone()
                maximum = max(maximum, int(row[0] or 0))
            finally:
                connection.close()
        return maximum

    def shard_paths(self) -> tuple[Path, ...]:
        return tuple(sorted(self.base_path.parent.glob(f"{self.base_path.stem}_????_??_??{self.base_path.suffix or SHARD_SUFFIX}")))

    def close(self) -> None:
        # The caller drains/serializes writers before close. Do not discover
        # unopened shards, create schemas, or trigger their WAL maintenance.
        with self._catalog_lock:
            for catalog in self._opened_catalogs():
                catalog.close()
                # Retire each successfully closed handle, so a later failure
                # does not leave a closed connection in the retry inventory.
                if self._legacy is catalog:
                    self._legacy = None
                for path in tuple(self._catalogs):
                    if self._catalogs[path] is catalog:
                        del self._catalogs[path]
            self._instrument_cache.clear()
            self._instrument_shard_cache.clear()
            self._receipt_floors.clear()


