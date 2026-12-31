"""One-second OI sampling over the IV scanner's shared-feed quotes.

The sampler never fabricates exchange ticks: every sample records the source
quote timestamp. Repeated UI samples may reuse the latest valid broker quote
regardless of age, while OI history advances only on a newer broker observation.
"""
from __future__ import annotations

from collections import defaultdict, deque
from itertools import islice
from dataclasses import dataclass, replace
from datetime import datetime
from math import isfinite
from threading import Event, RLock, Thread
from time import monotonic, time_ns
from typing import Any, Callable

from sqlalchemy import delete, func, select
from zoneinfo import ZoneInfo

from app.models.iv_option_observation import IVOptionObservation, exchange_observation_filter, is_exchange_observation
from app.models.iv_spot_observation import IVSpotObservation

from .engine import DEFAULT_CONFIGS, OptionQuote, ScannerConfig, _expiry_years
from .iv_provenance import valid_native_iv, valid_persisted_native_iv


IST = ZoneInfo("Asia/Kolkata")


@dataclass(frozen=True)
class SpotSnapshot:
    price: float
    timestamp_ns: int
    received_at_ns: int | None = None


@dataclass(frozen=True)
class OptionMetricSample:
    token: str
    underlying: str
    expiry: str
    strike: float
    option_type: str
    sampled_at_ns: int
    source_timestamp_ns: int
    spot_timestamp_ns: int
    spot_price: float | None
    oi: int | None
    mark: float | None
    ltp: float | None
    iv: float | None
    iv_input: str | None
    bid: float | None = None
    ask: float | None = None
    volume: int | None = None
    oi_timestamp_ns: int | None = None
    iv_source: str | None = None
    iv_timestamp_ns: int | None = None
    iv_change_since_prev: float | None = None
    iv_interval_seconds: float | None = None
    # Exact accepted REST response reference. Store and restore it without
    # inventing a receipt for older rows or authorizing signals from history.
    native_iv_capture_digest: str | None = None

    @property
    def source_age_ms(self) -> float:
        return max(0.0, (self.sampled_at_ns - self.source_timestamp_ns) / 1_000_000.0)


class IVOneSecondSampler:
    """Retain source-timestamped OI history; local IV calculation is disabled."""

    HISTORY_WRITE_BATCH_SIZE = 2048
    HISTORY_PENDING_MEMORY_TARGET = 50000
    HISTORY_PRUNE_BATCH_SIZE = 4096
    HISTORY_PRUNE_BACKLOG_INTERVAL_NS = 5_000_000_000

    def __init__(
        self,
        *,
        quote_source: Any,
        spot_provider: Callable[[], SpotSnapshot | tuple[float, int] | None],
        config: ScannerConfig | None = None,
        interval_seconds: float = 1.0,
        max_quote_age_seconds: float = 5.0,
        max_spot_age_seconds: float = 5.0,
        history_seconds: int = 600,
        clock_ns: Callable[[], int] = time_ns,
        clock_datetime: Callable[[], datetime] | None = None,
        history_session_factory: Callable[[], Any] | None = None,
        quote_enricher: Callable[[tuple[OptionQuote, ...], int], tuple[OptionQuote, ...]] | None = None,
        on_signal_change: Callable[[Any], None] | None = None,
    ) -> None:
        if interval_seconds != 1.0:
            raise ValueError("IV/OI sampling cadence is fixed at one second")
        self.quote_source = quote_source
        self.spot_provider = spot_provider
        self.config = config or DEFAULT_CONFIGS[0]
        self.interval_seconds = interval_seconds
        self.max_quote_age_ns = int(max_quote_age_seconds * 1_000_000_000)
        self.max_spot_age_ns = int(max_spot_age_seconds * 1_000_000_000)
        self.history_limit = max(2, int(history_seconds))
        self.clock_ns = clock_ns
        self.clock_datetime = clock_datetime or (lambda: datetime.now(IST))
        self.history_session_factory = history_session_factory
        self.quote_enricher = quote_enricher
        self._on_signal_change = on_signal_change
        self._last_notified_signal = None
        self._history_loaded = False
        self._sampler_generation = 1
        self._history_restore_rows = 0
        self._history_persisted_count = 0
        self._history_persistence_error: str | None = None
        self._lock = RLock()
        # Serialize complete sampling cycles independently of the state lock.
        # Database persistence must never hold the lock used by snapshot readers.
        self._sample_lock = RLock()
        self._stop = Event()
        self._thread: Thread | None = None
        self._latest: dict[str, OptionMetricSample] = {}
        self._last_display: dict[str, OptionMetricSample] = {}
        self._last_valid_iv: dict[str, OptionMetricSample] = {}
        self._retained_iv_expiry: str | None = None
        self._previous_cycle: dict[str, OptionMetricSample] = {}
        self._one_second_changes: dict[str, dict[str, float | int | None]] = {}
        self._history: dict[str, deque[OptionMetricSample]] = defaultdict(deque)
        self._history_source_ids: dict[str, set[int]] = defaultdict(set)
        # Keep failed durable writes until a later transaction confirms them.
        # Keys are source-time identities, so retries remain idempotent.
        self._pending_history: dict[tuple[str, int], OptionMetricSample] = {}
        self._history_persistence_dropped_count = 0
        self._last_history_persistence_batch_size = 0
        self._last_durable_batch_at_ns: int | None = None
        self._last_durable_batch_rows = 0
        self._last_durable_batch_destination: str | None = None
        self._projection_ack_rejections = 0
        self._last_history_prune_ns: int | None = None
        self._history_prune_interval_ns = 60_000_000_000
        self._history_pruned_option_rows = 0
        self._history_pruned_spot_rows = 0
        self._history_prune_error: str | None = None
        self._history_prune_backlog = False
        self._history_stage_max_ms = {"write": 0.0, "prune": 0.0}
        self._last_source_timestamp: dict[str, int] = {}
        self._last_sampled_at_ns: int | None = None
        self._last_sample_duration_ms = 0.0
        self._max_sample_duration_ms = 0.0
        self._sample_deadline_misses = 0
        self._sample_over_500ms_count = 0
        self._last_error: str | None = None
        self._persistence_lock = RLock()
        self._persistence_wakeup = Event()
        self._persistence_stop = Event()
        self._persistence_thread: Thread | None = None
        self._pending_projections: deque[tuple[Any, set[tuple[str, int]], dict[tuple[str, int], OptionMetricSample], str | None, int]] = deque()
        self._pending_projection_ids: set[int] = set()

    @staticmethod
    def _spot(value: SpotSnapshot | tuple[float, int] | None) -> SpotSnapshot | None:
        if isinstance(value, SpotSnapshot):
            result = value
        elif isinstance(value, tuple) and len(value) == 2:
            if (
                isinstance(value[0], bool)
                or not isinstance(value[0], (int, float))
                or isinstance(value[1], bool)
                or not isinstance(value[1], int)
            ):
                return None
            try:
                result = SpotSnapshot(float(value[0]), value[1])
            except (TypeError, ValueError, OverflowError):
                return None
        else:
            return None
        if (
            isinstance(result.price, bool)
            or not isinstance(result.price, (int, float))
            or not isfinite(result.price)
            or result.price <= 0
            or isinstance(result.timestamp_ns, bool)
            or not isinstance(result.timestamp_ns, int)
            or result.timestamp_ns <= 0
            or (result.received_at_ns is not None and (
                isinstance(result.received_at_ns, bool)
                or not isinstance(result.received_at_ns, int)
                or result.received_at_ns <= 0
            ))
        ):
            return None
        return result

    def _restore_history(self, now_ns: int) -> int:
        if self.history_session_factory is None or self._history_loaded:
            return 0
        session = self.history_session_factory()
        try:
            cutoff = now_ns - self.history_limit * 1_000_000_000
            # A production adapter has an exact selected roster. Seek by the
            # existing contract-time index, rather than materializing every
            # historical token that traded this expiry. Inherited retained
            # history already excludes older rows during merge; seek past its
            # tail. New contracts retain the existing rolling history window.
            universe = getattr(self.quote_source, "_universe", None)
            contracts = getattr(universe, "contracts", None)
            if contracts is not None:
                latest_rows, recent_rows, cursor_rows = [], [], []
                with self._lock:
                    inherited_tails = {
                        token: rows[-1].source_timestamp_ns
                        for token, rows in self._history.items() if rows
                    }
                for contract in contracts:
                    token = str(contract.token)
                    base = session.query(IVOptionObservation).filter(
                        IVOptionObservation.underlying == self.config.symbol,
                        IVOptionObservation.expiry == universe.expiry,
                        IVOptionObservation.token == token,
                        IVOptionObservation.strike == contract.strike,
                        IVOptionObservation.option_type == contract.option_type,
                        IVOptionObservation.source_timestamp_ns <= now_ns,
                    )
                    source_base = base.filter(exchange_observation_filter())
                    recent = source_base.filter(IVOptionObservation.source_timestamp_ns >= cutoff)
                    if token in inherited_tails:
                        recent = recent.filter(
                            IVOptionObservation.source_timestamp_ns > inherited_tails[token]
                        )
                    # Bound the in-memory restore by the same count as normal
                    # history ingestion. Descending index seek avoids sorting
                    # or decoding an expiry-wide historical result set.
                    rows = recent.order_by(
                        IVOptionObservation.source_timestamp_ns.desc()
                    ).limit(self.history_limit).all()
                    latest_source = rows[0] if rows else source_base.order_by(
                        IVOptionObservation.source_timestamp_ns.desc()
                    ).first()
                    if latest_source is not None:
                        cursor_rows.append(latest_source)
                    # Display may show a more recent REST snapshot; that row
                    # is never read into the source history/cursor.
                    display_query = base
                    if latest_source is not None:
                        display_query = display_query.filter(
                            IVOptionObservation.source_timestamp_ns > latest_source.source_timestamp_ns
                        )
                    latest_display = display_query.order_by(
                        IVOptionObservation.source_timestamp_ns.desc()
                    ).first() or latest_source
                    if latest_display is not None:
                        latest_rows.append(latest_display)
                    recent_rows.extend(reversed(rows))
            else:
                # Compatibility for isolated adapters that expose only expiry.
                # Restore only the newest durable row per contract for display and
                # the bounded rolling window for OI references. Loading every
                # historical tick here made startup cost and connection hold time
                # grow without limit as the IV observation table accumulated.
                latest_source = (
                    session.query(
                        IVOptionObservation.token.label("token"),
                        func.max(IVOptionObservation.source_timestamp_ns).label("latest_source_timestamp_ns"),
                    )
                    .filter(
                        IVOptionObservation.underlying == self.config.symbol,
                        IVOptionObservation.expiry == self.configured_expiry,
                        IVOptionObservation.source_timestamp_ns <= now_ns,
                    )
                    .group_by(IVOptionObservation.token)
                    .subquery()
                )
                latest_rows = (
                    session.query(IVOptionObservation)
                    .join(
                        latest_source,
                        (IVOptionObservation.token == latest_source.c.token)
                        & (
                            IVOptionObservation.source_timestamp_ns
                            == latest_source.c.latest_source_timestamp_ns
                        ),
                    )
                    .filter(
                        IVOptionObservation.underlying == self.config.symbol,
                        IVOptionObservation.expiry == self.configured_expiry,
                        IVOptionObservation.source_timestamp_ns <= now_ns,
                    )
                    .all()
                )
                cursor_rows = [row for row in latest_rows if is_exchange_observation(row)]
                display_only_tokens = [row.token for row in latest_rows if not is_exchange_observation(row)]
                if display_only_tokens:
                    latest_source_cursor = (
                        session.query(
                            IVOptionObservation.token.label("token"),
                            func.max(IVOptionObservation.source_timestamp_ns).label("source_ns"),
                        )
                        .filter(
                            IVOptionObservation.underlying == self.config.symbol,
                            IVOptionObservation.expiry == self.configured_expiry,
                            IVOptionObservation.token.in_(display_only_tokens),
                            IVOptionObservation.source_timestamp_ns <= now_ns,
                            exchange_observation_filter(),
                        )
                        .group_by(IVOptionObservation.token).subquery()
                    )
                    cursor_rows.extend(
                        session.query(IVOptionObservation)
                        .join(latest_source_cursor,
                              (IVOptionObservation.token == latest_source_cursor.c.token)
                              & (IVOptionObservation.source_timestamp_ns == latest_source_cursor.c.source_ns))
                        .all()
                    )
                recent_rows = (
                    session.query(IVOptionObservation)
                    .filter(
                        IVOptionObservation.underlying == self.config.symbol,
                        IVOptionObservation.expiry == self.configured_expiry,
                        IVOptionObservation.source_timestamp_ns >= cutoff,
                        IVOptionObservation.source_timestamp_ns <= now_ns,
                        exchange_observation_filter(),
                    )
                    .order_by(IVOptionObservation.source_timestamp_ns.asc())
                    .all()
                )

            def to_sample(row: IVOptionObservation) -> OptionMetricSample:
                valid_iv = valid_persisted_native_iv(row, now_ns)
                digest = getattr(row, "native_iv_capture_digest", None)
                change = getattr(row, "iv_change_since_prev", None)
                interval = getattr(row, "iv_interval_seconds", None)
                return OptionMetricSample(
                    token=row.token, underlying=row.underlying, expiry=row.expiry,
                    strike=row.strike, option_type=row.option_type, sampled_at_ns=row.sampled_at_ns,
                    source_timestamp_ns=row.source_timestamp_ns, spot_timestamp_ns=row.spot_timestamp_ns,
                    spot_price=row.spot_price, oi=row.oi, mark=row.mark, ltp=row.ltp,
                    iv=row.iv if valid_iv else None,
                    oi_timestamp_ns=getattr(row, "oi_timestamp_ns", None),
                    iv_input="BROKER_NATIVE" if valid_iv else None,
                    bid=row.bid, ask=row.ask, volume=row.volume,
                    iv_source="ANGEL_ONE" if valid_iv else None,
                    iv_timestamp_ns=row.iv_timestamp_ns if valid_iv else None,
                    native_iv_capture_digest=(digest if valid_iv and isinstance(digest, str)
                        and len(digest) == 64 and all(c in "0123456789abcdef" for c in digest) else None),
                    iv_change_since_prev=(float(change) if valid_iv and type(change) in (int, float)
                        and isfinite(change) else None),
                    iv_interval_seconds=(float(interval) if valid_iv and type(interval) in (int, float)
                        and isfinite(interval) and interval > 0 else None),
                )

            latest_by_token = {row.token: to_sample(row) for row in latest_rows}
            # ORM decoding and dataclass allocation must not hold the live
            # snapshot lock. Only merge completed, ordered samples under it.
            restored = [to_sample(row) for row in recent_rows]
            with self._lock:
                for sample in restored:
                    history = self._history[sample.token]
                    if not history or history[-1].source_timestamp_ns < sample.source_timestamp_ns:
                        history.append(sample)
                for token, history in self._history.items():
                    while len(history) > self.history_limit:
                        history.popleft()
                    self._history_source_ids[token] = {item.source_timestamp_ns for item in history}
                # Durable LAST values are display-only. They never enter the
                # live quote feed or authorize sampling/signals.
                self._last_display = latest_by_token.copy()
                self._last_valid_iv = {
                    token: sample for token, sample in latest_by_token.items()
                    if sample.iv is not None
                }
                for row in cursor_rows:
                    self._last_source_timestamp[row.token] = max(
                        self._last_source_timestamp.get(row.token, 0), row.source_timestamp_ns
                    )
                self._history_restore_rows = len(restored)
                # Mark the restored expiry so the first stale-spot cycle does
                # not mistake these valid rows for a rollover and clear them.
                self._retained_iv_expiry = self.configured_expiry
                self._history_loaded = True
            return len(recent_rows)
        finally:
            session.close()

    def _prune_durable_history(self, now_ns: int) -> None:
        """Keep durable option and spot journals within the configured rolling window."""
        if self.history_session_factory is None:
            return
        last = self._last_history_prune_ns
        interval = (self.HISTORY_PRUNE_BACKLOG_INTERVAL_NS if self._history_prune_backlog
                    else self._history_prune_interval_ns)
        if last is not None and now_ns >= last and now_ns - last < interval:
            return
        cutoff_ns = now_ns - self.history_limit * 1_000_000_000
        session = self.history_session_factory()
        try:
            # Delete bounded primary-key pages rather than an entire outage
            # backlog while holding the shared writer lock. The retention
            # predicate is unchanged. Continue a full page on a paced cycle.
            limit = self.HISTORY_PRUNE_BATCH_SIZE
            option_ids = select(IVOptionObservation.id).where(
                IVOptionObservation.underlying == self.config.symbol,
                IVOptionObservation.source_timestamp_ns < cutoff_ns,
            ).order_by(IVOptionObservation.source_timestamp_ns, IVOptionObservation.id).limit(limit)
            spot_times = select(IVSpotObservation.source_timestamp_ns).where(
                IVSpotObservation.underlying == self.config.symbol,
                IVSpotObservation.source_timestamp_ns < cutoff_ns,
            ).order_by(IVSpotObservation.source_timestamp_ns).limit(limit)
            # An empty DELETE still acquires SQLite's single-writer lock.
            # Probe only for the presence of eligible rows, close the read
            # transaction before any write, then re-evaluate the original
            # bounded predicate inside the delete transaction. A concurrent
            # delayed insert after an empty probe is eligible next cycle.
            # Never promote a read snapshot to a writer (SQLITE_BUSY_SNAPSHOT).
            has_options = session.execute(option_ids.limit(1)).first() is not None
            has_spots = session.execute(spot_times.limit(1)).first() is not None
            session.rollback()
            options = spots = 0
            if has_options:
                option_result = session.execute(delete(IVOptionObservation).where(
                    IVOptionObservation.id.in_(option_ids),
                ).execution_options(synchronize_session=False))
                options = max(0, int(option_result.rowcount or 0))
            if has_spots:
                spot_result = session.execute(delete(IVSpotObservation).where(
                    IVSpotObservation.underlying == self.config.symbol,
                    IVSpotObservation.source_timestamp_ns.in_(spot_times),
                ).execution_options(synchronize_session=False))
                spots = max(0, int(spot_result.rowcount or 0))
            if has_options or has_spots:
                session.commit()
            self._history_pruned_option_rows += options
            self._history_pruned_spot_rows += spots
            self._history_prune_backlog = options >= limit or spots >= limit
            self._history_prune_error = None
            self._last_history_prune_ns = now_ns
        except Exception as exc:
            session.rollback()
            self._history_prune_error = type(exc).__name__
            raise
        finally:
            session.close()

    def configure_durable_history(self, pipeline):
        """Opt-in durable persistence; never switch an active sampler."""
        if pipeline is None:
            raise ValueError("IV_DURABLE_PIPELINE_REQUIRED")
        # Guard the setter itself: callers other than IVSpoolAttachment must
        # not switch persistence while a sampling cycle is running.
        with self._sample_lock:
            thread = getattr(self, "_thread", None)
            if thread is not None and thread.is_alive():
                raise RuntimeError("IV_DURABLE_HISTORY_REQUIRES_STOPPED_SAMPLER")
            p_thread = getattr(self, "_persistence_thread", None)
            if p_thread is not None and p_thread.is_alive():
                raise RuntimeError("IV_DURABLE_HISTORY_REQUIRES_STOPPED_SAMPLER")
            if getattr(self, "_durable_history_pipeline", None) is not None:
                if self._durable_history_pipeline is pipeline:
                    return
                raise RuntimeError("IV_DURABLE_HISTORY_ALREADY_CONFIGURED")
            self._durable_history_pipeline = pipeline

    def detach_durable_history(self, pipeline):
        """Only detach the owned pipeline while the sampler is quiescent."""
        with self._sample_lock:
            thread = getattr(self, "_thread", None)
            if thread is not None and thread.is_alive():
                raise RuntimeError("IV_DURABLE_HISTORY_REQUIRES_STOPPED_SAMPLER")
            p_thread = getattr(self, "_persistence_thread", None)
            if p_thread is not None and p_thread.is_alive():
                raise RuntimeError("IV_DURABLE_HISTORY_REQUIRES_STOPPED_SAMPLER")
            if getattr(self, "_durable_history_pipeline", None) is not pipeline:
                raise RuntimeError("IV_DURABLE_HISTORY_OWNER_MISMATCH")
            self._durable_history_pipeline = None

    def _stage_durable_history(self, samples, acknowledge_source):
        """Stage observations before acknowledging their source."""
        pipeline = getattr(self, "_durable_history_pipeline", None)
        if pipeline is None:
            raise RuntimeError("IV_DURABLE_PIPELINE_NOT_CONFIGURED")
        return pipeline.stage(
            samples,
            acknowledge_source=acknowledge_source,
        )

    def _persist_history(self, samples: list[OptionMetricSample]) -> int:
        if self.history_session_factory is None or not samples:
            return 0
        session = self.history_session_factory()
        inserted = 0
        try:
            # Deduplicate the incoming cycle before touching the database. A
            # broker adapter may expose the same contract more than once.
            rows_by_key: dict[tuple[str, int], dict[str, Any]] = {}
            for item in samples:
                key = (item.token, item.source_timestamp_ns)
                rows_by_key.setdefault(key, {
                    "token": item.token,
                    "underlying": item.underlying,
                    "expiry": item.expiry,
                    "strike": item.strike,
                    "option_type": item.option_type,
                    "source_timestamp_ns": item.source_timestamp_ns,
                    "spot_timestamp_ns": item.spot_timestamp_ns,
                    "spot_price": getattr(item, "spot_price", None),
                    "sampled_at_ns": item.sampled_at_ns,
                    "observation_kind": "WS_QUOTE",
                    "iv": item.iv,
                    "iv_source": item.iv_source or "DISABLED",
                    "iv_timestamp_ns": item.iv_timestamp_ns,
                    "oi": item.oi,
                    "oi_timestamp_ns": item.oi_timestamp_ns,
                    "bid": item.bid,
                    "ask": item.ask,
                    "ltp": item.ltp,
                    "mark": item.mark,
                    "volume": item.volume,
                    "native_iv_capture_digest": item.native_iv_capture_digest,
                    "iv_change_since_prev": item.iv_change_since_prev,
                    "iv_interval_seconds": item.iv_interval_seconds,
                })
            rows = list(rows_by_key.values())
            if rows:
                dialect_name = session.get_bind().dialect.name
                if dialect_name == "sqlite":
                    from sqlalchemy.dialects.sqlite import insert as dialect_insert
                elif dialect_name == "postgresql":
                    from sqlalchemy.dialects.postgresql import insert as dialect_insert
                else:
                    dialect_insert = None

                if dialect_insert is not None:
                    # The unique source key is the final concurrency guard:
                    # two processes can both observe a missing row, so a
                    # SELECT-then-INSERT sequence alone is not race-safe.
                    statement = dialect_insert(IVOptionObservation).on_conflict_do_nothing(
                        index_elements=["token", "source_timestamp_ns"],
                    )
                    # ORM Session.execute() may wrap executemany results in
                    # IteratorResult, which does not expose DBAPI rowcount.
                    # Execute on the session's transactional Connection so
                    # SQLite/PostgreSQL report the actual conflict-aware count.
                    result = session.connection().execute(
                        statement,
                        rows,
                        execution_options={"preserve_rowcount": True},
                    )
                    inserted = max(0, int(result.rowcount or 0))
                else:
                    # Keep a portable fallback for other SQLAlchemy dialects.
                    from sqlalchemy import tuple_
                    source_keys = [(row["token"], row["source_timestamp_ns"]) for row in rows]
                    existing_keys = set()
                    for offset in range(0, len(source_keys), 400):
                        existing_keys.update(
                            session.query(
                                IVOptionObservation.token,
                                IVOptionObservation.source_timestamp_ns,
                            )
                            .filter(tuple_(
                                IVOptionObservation.token,
                                IVOptionObservation.source_timestamp_ns,
                            ).in_(tuple(source_keys[offset:offset + 400])))
                            .all()
                        )
                    new_rows = [
                        IVOptionObservation(**row) for row in rows
                        if (row["token"], row["source_timestamp_ns"]) not in existing_keys
                    ]
                    if new_rows:
                        session.add_all(new_rows)
                        inserted = len(new_rows)
            session.commit()
            self._history_persisted_count += inserted
            return inserted
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def sample_once(
        self,
        *,
        now_ns: int | None = None,
        now: datetime | None = None,
        spot: SpotSnapshot | tuple[float, int] | None = None,
    ) -> dict[str, Any]:
        # Keep source cursor checks and persistence ordering deterministic while
        # allowing readers to acquire _lock during a slow database transaction.
        with self._sample_lock:
            return self._sample_once_serialized(now_ns=now_ns, now=now, spot=spot)

    def _sample_once_serialized(
        self,
        *,
        now_ns: int | None = None,
        now: datetime | None = None,
        spot: SpotSnapshot | tuple[float, int] | None = None,
        build_snapshot: bool = True,
        persist_async: bool = False,
        notify_live: bool = False,
    ) -> dict[str, Any] | None:
        sampled_at = self.clock_ns() if now_ns is None else now_ns
        sampled_datetime = self.clock_datetime() if now is None else now
        if isinstance(sampled_at, bool) or not isinstance(sampled_at, int) or sampled_at <= 0:
            raise ValueError("sample timestamp must be a positive integer nanosecond value")
        if sampled_datetime.tzinfo is None:
            raise ValueError("sampler datetime must be timezone-aware")
        if self.history_session_factory is not None and not self._history_loaded and self.configured_expiry:
            self._restore_history(sampled_at)
        spot_value = self._spot(self.spot_provider() if spot is None else spot)
        spot_received_at = None if spot_value is None else (spot_value.received_at_ns or spot_value.timestamp_ns)
        spot_source_age = None if spot_value is None else sampled_at - spot_value.timestamp_ns
        configured_expiry = self.configured_expiry
        with self._lock:
            if self._retained_iv_expiry != configured_expiry:
                # Never carry an IV across expiry/universe rollover. Clear the
                # live cycle too, so old contracts cannot be labelled LIVE.
                self._last_valid_iv.clear()
                self._latest.clear()
                self._last_display.clear()
                self._previous_cycle.clear()
                self._one_second_changes = {}
                self._retained_iv_expiry = configured_expiry
        if (spot_value is None
                or sampled_at - spot_received_at < 0
                or spot_source_age < 0):
            with self._lock:
                # Keep expiry-scoped durable/last-known rows visible while the
                # market is closed or spot is stale. They remain LAST only:
                # no new sampling, IV recalculation, or signal evaluation.
                self._latest.clear()
                self._previous_cycle.clear()
                self._one_second_changes = {}
                self._last_error = "fresh spot snapshot unavailable"
                self._last_sampled_at_ns = sampled_at
            return self.snapshot() if build_snapshot else None

        years = _expiry_years(configured_expiry, sampled_datetime) if configured_expiry else None
        if years is None:
            with self._lock:
                self._latest.clear()
                self._previous_cycle.clear()
                self._one_second_changes = {}
                self._last_valid_iv.clear()
                self._last_error = "configured option expiry invalid or expired"
                self._last_sampled_at_ns = sampled_at
            return self.snapshot() if build_snapshot else None

        projection_reader = getattr(self.quote_source, "projection_batch", None)
        projection = projection_reader() if callable(projection_reader) else None
        projection_keys = set() if projection is None else {(q.token, q.timestamp_ns) for q in projection[1]}
        inc_reader = getattr(self.quote_source, "incremental_sampling_observations", None)
        if callable(inc_reader):
            new_obs, latest_obs, is_incremental = inc_reader()
        else:
            history_reader = getattr(self.quote_source, "sampling_observations", None)
            if not callable(history_reader):
                history_reader = getattr(self.quote_source, "observation_history", None)
            source_has_history = callable(history_reader)
            new_obs = tuple(history_reader() if source_has_history else self.quote_source.latest_quotes())
            latest_obs = ()
            is_incremental = False

        if is_incremental:
            merged_inc: dict[tuple[str, int], OptionQuote] = {}
            if projection is not None:
                for q in projection[1]:
                    merged_inc[(q.token, q.timestamp_ns)] = q
            for q in new_obs:
                merged_inc[(q.token, q.timestamp_ns)] = q
            for q in latest_obs:
                merged_inc[(q.token, q.timestamp_ns)] = q
            if self.quote_enricher is not None and merged_inc:
                # Enrich only each token's newest source event; never backfill
                # today's IV onto an older delayed observation.
                latest_by_token_inc: dict[str, OptionQuote] = {}
                source_for_latest = latest_obs if (projection is None and latest_obs) else merged_inc.values()
                for quote in source_for_latest:
                    if (not quote.token or isinstance(quote.timestamp_ns, bool)
                            or not isinstance(quote.timestamp_ns, int) or quote.timestamp_ns <= 0):
                        continue
                    prev_q = latest_by_token_inc.get(quote.token)
                    if prev_q is None or quote.timestamp_ns > prev_q.timestamp_ns:
                        latest_by_token_inc[quote.token] = quote
                if latest_by_token_inc:
                    enriched_latest = self.quote_enricher(tuple(latest_by_token_inc.values()), sampled_at)
                    for eq in enriched_latest:
                        merged_inc[(eq.token, eq.timestamp_ns)] = eq
            quotes_seq = tuple(merged_inc.values())
        else:
            quotes_seq = new_obs
            if projection is not None:
                # Keep all page identities even if bounded state/history rotated.
                merged = {(q.token, q.timestamp_ns): q for q in projection[1]}
                merged.update({(q.token, q.timestamp_ns): q for q in quotes_seq})
                quotes_seq = tuple(merged.values())
            if self.quote_enricher is not None and quotes_seq:
                # Broker Greeks are a current captured snapshot, not historical
                # option-tick payload. Enrich only each token's newest source event;
                # never backfill today's IV onto an older delayed observation.
                latest_by_token: dict[str, OptionQuote] = {}
                for quote in quotes_seq:
                    if (not quote.token or isinstance(quote.timestamp_ns, bool)
                            or not isinstance(quote.timestamp_ns, int) or quote.timestamp_ns <= 0):
                        continue
                    previous = latest_by_token.get(quote.token or "")
                    if previous is None or quote.timestamp_ns > previous.timestamp_ns:
                        latest_by_token[quote.token or ""] = quote
                enriched_latest = self.quote_enricher(tuple(latest_by_token.values()), sampled_at)
                enriched_by_source = {(quote.token, quote.timestamp_ns): quote for quote in enriched_latest}
                quotes_seq = tuple(enriched_by_source.get((quote.token, quote.timestamp_ns), quote) for quote in quotes_seq)

        updates: dict[str, OptionMetricSample] = {}
        new_history: list[tuple[str, OptionMetricSample]] = []
        projection_samples: dict[tuple[str, int], OptionMetricSample] = {}
        # Avoid reconstructing metrics for already-seen historical ticks;
        # still process each latest observation and pending durable page.
        with self._lock:
            # The sample lock excludes other history writers. Repair the index
            # after restoration/inheritance without rebuilding it every cycle.
            for token, rows in self._history.items():
                if len(self._history_source_ids[token]) != len(rows):
                    self._history_source_ids[token] = {item.source_timestamp_ns for item in rows}
            history_ids_ref = self._history_source_ids
            pending_ref = self._pending_history
        latest_timestamps = {}
        for quote in quotes_seq:
            if isinstance(quote.timestamp_ns, int) and not isinstance(quote.timestamp_ns, bool):
                latest_timestamps[quote.token] = max(latest_timestamps.get(quote.token, 0), quote.timestamp_ns)
        for quote in quotes_seq:
            if not isinstance(quote.timestamp_ns, int) or isinstance(quote.timestamp_ns, bool):
                continue
            source_key = (quote.token, quote.timestamp_ns)
            if (source_key not in projection_keys
                    and (quote.timestamp_ns in history_ids_ref.get(quote.token, ())
                         or source_key in pending_ref)
                    and quote.timestamp_ns != latest_timestamps.get(quote.token)):
                continue
            if quote.underlying.upper() != self.config.symbol or quote.expiry != configured_expiry:
                continue
            if (
                not quote.token
                or isinstance(quote.timestamp_ns, bool)
                or not isinstance(quote.timestamp_ns, int)
                or quote.timestamp_ns <= 0
                or sampled_at < quote.timestamp_ns
            ):
                continue
            mark = quote.mark
            # Broker Greeks IV retains its own response-capture timestamp.
            # A valid latest capture remains eligible regardless of capture age.
            iv_timestamp_ns = quote.iv_timestamp_ns
            if quote.broker_iv is None:
                broker_iv_valid = False
                iv = None
            else:
                broker_iv_valid = valid_native_iv(
                    quote.broker_iv, quote.iv_source, iv_timestamp_ns, sampled_at, maximum=5.0,
                )
                iv = round(float(quote.broker_iv) * 100.0, 4) if broker_iv_valid else None
            sample = OptionMetricSample(
                token=quote.token, underlying=quote.underlying, expiry=quote.expiry,
                strike=quote.strike, option_type=quote.option_type,
                sampled_at_ns=sampled_at, source_timestamp_ns=quote.timestamp_ns,
                spot_timestamp_ns=spot_value.timestamp_ns,
                spot_price=spot_value.price,
                oi=quote.oi if isinstance(quote.oi, int) and not isinstance(quote.oi, bool) and quote.oi >= 0 else None,
                mark=mark,
                ltp=quote.ltp if quote.ltp is not None and isfinite(quote.ltp) and quote.ltp > 0 else None,
                iv=iv,
                iv_input="BROKER_NATIVE" if iv is not None else None,
                bid=quote.bid if quote.bid is not None and isfinite(quote.bid) and quote.bid > 0 else None,
                ask=quote.ask if quote.ask is not None and isfinite(quote.ask) and quote.ask > 0 else None,
                volume=quote.volume if isinstance(quote.volume, int) and not isinstance(quote.volume, bool) and quote.volume >= 0 else None,
                oi_timestamp_ns=quote.oi_timestamp_ns if quote.oi is not None else None,
                iv_source="ANGEL_ONE" if iv is not None else None,
                iv_timestamp_ns=iv_timestamp_ns if iv is not None else None,
                native_iv_capture_digest=quote.native_iv_capture_digest if iv is not None else None,
                iv_change_since_prev=(float(quote.broker_iv_change_points) if iv is not None and isinstance(quote.broker_iv_change_points, (int, float)) and isfinite(float(quote.broker_iv_change_points)) else None),
                iv_interval_seconds=(float(quote.broker_iv_interval_seconds) if iv is not None and isinstance(quote.broker_iv_interval_seconds, (int, float)) and isfinite(float(quote.broker_iv_interval_seconds)) and float(quote.broker_iv_interval_seconds) > 0 else None),
            )
            current_update = updates.get(quote.token)
            # Latest valid broker observation is eligible regardless of age;
            # monotonic source-time checks below prevent rollback.
            if current_update is None or sample.source_timestamp_ns > current_update.source_timestamp_ns:
                updates[quote.token] = sample
            # Historical ingestion is independent of live quote freshness.
            new_history.append((quote.token, sample))
            if source_key in projection_keys:
                projection_samples[source_key] = sample

        sorted_new_history = (
            sorted(new_history, key=lambda pair: (pair[1].source_timestamp_ns, pair[0]))
            if len(new_history) > 1 else new_history
        )
        # Publish live evaluation state immediately under _lock, before any
        # SQL/spool persistence I/O, so live scanner evaluation is never blocked.
        with self._lock:
            for token, sample in tuple(updates.items()):
                watermark = self._last_source_timestamp.get(token, 0)
                current = self._latest.get(token)
                if current is not None:
                    watermark = max(watermark, current.source_timestamp_ns)
                if sample.source_timestamp_ns < watermark:
                    updates.pop(token, None)
            unique_history = []
            seen_keys = set()
            for token, sample in sorted_new_history:
                key = (token, sample.source_timestamp_ns)
                if (key not in seen_keys and key not in self._pending_history
                        and sample.source_timestamp_ns not in self._history_source_ids.get(token, ())):
                    unique_history.append((token, sample))
                    seen_keys.add(key)
            new_history = unique_history
            pending_history = list(new_history)
            if self.history_session_factory is not None:
                for token, sample in pending_history:
                    self._pending_history.setdefault((token, sample.source_timestamp_ns), sample)
                for key, sample in projection_samples.items():
                    existing = self._pending_history.get(key)
                    if existing is not None and (
                        existing.underlying, existing.expiry, existing.strike, existing.option_type
                    ) != (sample.underlying, sample.expiry, sample.strike, sample.option_type):
                        raise RuntimeError("IV_PENDING_SOURCE_IDENTITY_CONFLICT")
                    self._pending_history.setdefault(key, sample)
                if len(self._pending_history) > self.HISTORY_PENDING_MEMORY_TARGET:
                    self._history_persistence_error = (
                        "IV_HISTORY_BACKLOG_ABOVE_MEMORY_TARGET"
                    )

            changes: dict[str, dict[str, float | int | None]] = {}
            for token, sample in updates.items():
                previous = self._previous_cycle.get(token)
                source_elapsed_ns = 0 if previous is None else sample.source_timestamp_ns - previous.source_timestamp_ns
                if previous is not None and (source_elapsed_ns > 0 or (sample.oi_timestamp_ns or 0) > (previous.oi_timestamp_ns or 0) or sample.spot_timestamp_ns > previous.spot_timestamp_ns):
                    new_option_tick = source_elapsed_ns > 0
                    elapsed_ns = source_elapsed_ns if source_elapsed_ns > 0 else max(0, sample.sampled_at_ns - previous.sampled_at_ns)
                    new_oi_observation = (
                        sample.oi_timestamp_ns is not None
                        and sample.oi_timestamp_ns > (previous.oi_timestamp_ns or 0)
                    )
                    oi_change = sample.oi - previous.oi if new_oi_observation and sample.oi is not None and previous.oi is not None else None
                    ltp_change = sample.ltp - previous.ltp if new_option_tick and sample.ltp is not None and previous.ltp is not None else None
                    iv_change = sample.iv - previous.iv if sample.iv is not None and previous.iv is not None and sample.iv != previous.iv else None
                    changes[token] = {
                        "interval_seconds": round(elapsed_ns / 1_000_000_000, 2),
                        "oi_change": oi_change,
                        "oi_change_pct": round(oi_change * 100.0 / previous.oi, 4) if oi_change is not None and previous.oi not in (None, 0) else None,
                        "volume_change": (
                            sample.volume - previous.volume
                            if new_option_tick and sample.volume is not None
                            and previous.volume is not None and sample.volume >= previous.volume
                            else None
                        ),
                        "volume_change_pct": (
                            round((sample.volume - previous.volume) * 100.0 / previous.volume, 4)
                            if new_option_tick and sample.volume is not None
                            and previous.volume not in (None, 0) and sample.volume >= previous.volume
                            else None
                        ),
                        "iv_change": round(iv_change, 4) if iv_change is not None else None,
                        "ltp_change": round(ltp_change, 4) if ltp_change is not None else None,
                        "ltp_change_pct": round(ltp_change * 100.0 / previous.ltp, 4) if ltp_change is not None and previous.ltp not in (None, 0) else None,
                    }
            self._one_second_changes = changes
            self._previous_cycle = updates.copy()
            self._latest = updates
            self._last_display.update(updates)
            for token, sample in updates.items():
                if sample.iv is not None:
                    self._last_valid_iv[token] = sample
            self._merge_pending_history_locked(pending_history, sampled_at)
            self._last_sampled_at_ns = sampled_at
            self._last_error = None if updates else "no valid option observations available"

        if notify_live:
            self._notify_signal_change()

        if persist_async and self._persistence_thread is not None and self._persistence_thread.is_alive():
            if projection is not None and self.history_session_factory is not None:
                proj_id = id(projection[0])
                with self._lock:
                    if not projection[0].is_set() and proj_id not in self._pending_projection_ids:
                        self._pending_projection_ids.add(proj_id)
                        self._pending_projections.append(
                            (projection, projection_keys, projection_samples, configured_expiry, sampled_at)
                        )
            self._persistence_wakeup.set()
            return self.snapshot() if build_snapshot else None

        self._flush_persistence_once(
            sampled_at=sampled_at,
            configured_expiry=configured_expiry,
            projection=projection,
            projection_keys=projection_keys,
            projection_samples=projection_samples,
        )
        return self.snapshot() if build_snapshot else None

    def _flush_persistence_once(
        self,
        *,
        sampled_at: int,
        configured_expiry: str | None,
        projection: Any = None,
        projection_keys: set[tuple[str, int]] | None = None,
        projection_samples: dict[tuple[str, int], OptionMetricSample] | None = None,
    ) -> bool:
        """Persist one bounded batch of pending history outside _lock."""
        projection_keys = projection_keys or set()
        projection_samples = projection_samples or {}
        with self._persistence_lock:
            pipeline = getattr(self, "_durable_history_pipeline", None)
            with self._lock:
                if self.history_session_factory is None:
                    return False
                if not self._pending_history and projection is None:
                    self._last_history_persistence_batch_size = 0
                    return False
                if pipeline is not None or getattr(self.quote_source, "projection_batch", None) is not None:
                    selected = {key: self._pending_history[key] for key in projection_samples if key in self._pending_history}
                    batch_limit = max(self.HISTORY_WRITE_BATCH_SIZE, len(selected))
                    for key, sample in self._pending_history.items():
                        if len(selected) >= batch_limit:
                            break
                        selected.setdefault(key, sample)
                    persistence_batch = tuple(selected.values())
                else:
                    persistence_batch = tuple(islice(self._pending_history.values(), self.HISTORY_WRITE_BATCH_SIZE))
                self._last_history_persistence_batch_size = len(persistence_batch)
                already_persisted_projection_keys = {
                    key for key in projection_keys
                    if key in projection_samples and key not in self._pending_history
                }

            write_started = monotonic()
            projection_settled = False
            try:
                if persistence_batch:
                    if pipeline is not None:
                        result = self._stage_durable_history(
                            list(persistence_batch),
                            acknowledge_source=lambda: None,
                        )
                        _ = result.staged + result.already_staged
                    else:
                        self._persist_history(list(persistence_batch))
                persistence_error = None
                active_contracts = getattr(getattr(self.quote_source, "_universe", None), "contracts", None)
                active_identities = None if active_contracts is None else {
                    str(contract.token): (contract.strike, contract.option_type)
                    for contract in active_contracts
                }
                with self._lock:
                    if self.history_session_factory is not None and persistence_batch:
                        self._last_durable_batch_at_ns = self.clock_ns()
                        self._last_durable_batch_rows = len(persistence_batch)
                        self._last_durable_batch_destination = (
                            "SPOOL_STAGED" if pipeline is not None else "SQL_COMMITTED"
                        )
                    for sample in persistence_batch:
                        key = (sample.token, sample.source_timestamp_ns)
                        if self.history_session_factory is not None:
                            self._pending_history.pop(key, None)
                        if sample.expiry == configured_expiry and (
                            active_identities is None or
                            active_identities.get(sample.token) == (sample.strike, sample.option_type)
                        ):
                            self._last_source_timestamp[sample.token] = max(
                                self._last_source_timestamp.get(sample.token, 0),
                                sample.source_timestamp_ns,
                            )
                if projection is not None and self.history_session_factory is not None:
                    persisted_keys = (
                        {(sample.token, sample.source_timestamp_ns) for sample in persistence_batch}
                        | already_persisted_projection_keys
                    )
                    if projection_keys <= persisted_keys and projection_keys <= set(projection_samples):
                        if self.quote_source.acknowledge_projection(projection[0]) is False:
                            with self._lock:
                                self._projection_ack_rejections += 1
                            persistence_error = "IV_PROJECTION_ACK_SUPERSEDED"
                        projection_settled = True
                    else:
                        persistence_error = "IV_PROJECTION_INCOMPLETE"
            except Exception as exc:
                persistence_error = f"{type(exc).__name__}"
            finally:
                with self._lock:
                    self._history_stage_max_ms["write"] = max(
                        self._history_stage_max_ms["write"], (monotonic() - write_started) * 1000)

            if persistence_error is None and not getattr(pipeline, "isolated_maintenance", False):
                prune_started = monotonic()
                try:
                    self._prune_durable_history(sampled_at)
                except Exception:
                    pass
                finally:
                    with self._lock:
                        self._history_stage_max_ms["prune"] = max(
                            self._history_stage_max_ms["prune"], (monotonic() - prune_started) * 1000)

            with self._lock:
                self._history_persistence_error = persistence_error
                if projection is not None and (projection_settled or projection[0].is_set()):
                    if self._pending_projections and self._pending_projections[0][0] is projection:
                        self._pending_projections.popleft()
                    self._pending_projection_ids.discard(id(projection[0]))
                more_pending = bool(self._pending_history or self._pending_projections)
            return persistence_error is None and more_pending

    def _merge_pending_history_locked(
        self, pending_history: list[tuple[str, OptionMetricSample]], sampled_at: int,
    ) -> None:
        """Merge one chronological batch per token, not one full copy per delayed tick.

        Caller owns the state lock and passes source-time-sorted unique rows.
        Durable persistence and projection acknowledgements are independent of
        this bounded in-memory history; never discard SQL retry work here.
        """
        cutoff_ns = sampled_at - self.history_limit * 1_000_000_000
        by_token: dict[str, list[OptionMetricSample]] = defaultdict(list)
        for token, sample in pending_history:
            by_token[token].append(sample)
        for token, incoming in by_token.items():
            history = self._history[token]
            identities = self._history_source_ids[token]
            fresh = []
            for sample in incoming:
                stamp = sample.source_timestamp_ns
                if stamp not in identities:
                    identities.add(stamp)
                    fresh.append(sample)
            if fresh:
                if not history or fresh[0].source_timestamp_ns > history[-1].source_timestamp_ns:
                    history.extend(fresh)
                else:
                    # Both input runs are already ordered. Python's stable
                    # adaptive sort merges them in one pass rather than
                    # rebuilding a timestamp list for every late observation.
                    merged = list(history)
                    merged.extend(fresh)
                    merged.sort(key=lambda item: item.source_timestamp_ns)
                    history.clear()
                    history.extend(merged)
            while history and (len(history) > self.history_limit or history[0].source_timestamp_ns < cutoff_ns):
                identities.discard(history.popleft().source_timestamp_ns)

    def positioning_sample_refs(self, universe):
        """Copy immutable current sample references only; never scan history or DB.

        The optional reader skips a busy writer rather than delaying IV. The
        consumer independently interprets quote/OI/native-IV source identities.
        """
        if not self._lock.acquire(blocking=False):
            return None
        try:
            if (self._retained_iv_expiry != universe.expiry or
                    getattr(self.quote_source, "_universe", None) is not universe):
                return ()
            return tuple(self._latest.values())
        finally:
            self._lock.release()

    @property
    def configured_expiry(self) -> str | None:
        universe = getattr(self.quote_source, "_universe", None)
        return None if universe is None else universe.expiry

    def inherit_history(self, previous: "IVOneSecondSampler | None", universe: Any) -> int:
        """Copy a completed source cycle while excluding both samplers' writers."""
        if previous is None or previous is self:
            return 0
        # sample_once takes its sampler lock before the state lock. Acquire both
        # sampler locks in a stable identity order to prevent cross-inheritance
        # deadlocks and to make the source snapshot cycle-consistent.
        ordered_locks = sorted((previous._sample_lock, self._sample_lock), key=id)
        with ordered_locks[0]:
            with ordered_locks[1]:
                return self._inherit_history_locked(previous, universe)

    def _inherit_history_locked(self, previous: "IVOneSecondSampler", universe: Any) -> int:
        """Carry recent OI ticks only for identical contracts in the same expiry."""
        if previous is None or previous is self:
            return 0
        if previous.config.symbol != self.config.symbol or self.config.symbol != universe.underlying:
            return 0
        # The runtime quiesces the previous worker before replacement. Carry
        # cumulative stream diagnostics (not live observations) across ATM and
        # expiry changes, while exposing a new sampler generation explicitly.
        with previous._lock:
            cumulative = (
                previous._sampler_generation, previous._history_persisted_count,
                previous._history_persistence_dropped_count, previous._sample_deadline_misses,
                previous._max_sample_duration_ms, previous._last_history_prune_ns,
                previous._history_pruned_option_rows, previous._history_pruned_spot_rows,
                previous._history_prune_backlog, dict(previous._history_stage_max_ms),
                previous._sample_over_500ms_count,
            )
        with self._lock:
            self._sampler_generation = max(self._sampler_generation, cumulative[0] + 1)
            self._history_persisted_count = max(self._history_persisted_count, cumulative[1])
            self._history_persistence_dropped_count = max(self._history_persistence_dropped_count, cumulative[2])
            self._sample_deadline_misses = max(self._sample_deadline_misses, cumulative[3])
            self._max_sample_duration_ms = max(self._max_sample_duration_ms, cumulative[4])
            if cumulative[5] is not None:
                self._last_history_prune_ns = max(self._last_history_prune_ns or 0, cumulative[5])
            self._history_pruned_option_rows = max(self._history_pruned_option_rows, cumulative[6])
            self._history_pruned_spot_rows = max(self._history_pruned_spot_rows, cumulative[7])
            self._history_prune_backlog = self._history_prune_backlog or cumulative[8]
            self._sample_over_500ms_count = max(self._sample_over_500ms_count, cumulative[10])
            for stage, value in cumulative[9].items():
                self._history_stage_max_ms[stage] = max(self._history_stage_max_ms[stage], value)
        # Pending writes already accepted by the sampler belong to the
        # durable journal even if their contract leaves the active roster.
        # Carry them for SQL retry only, never as new-roster live/history rows.
        with previous._lock:
            prior_pending = tuple(previous._pending_history.values())
        with self._lock:
            for item in prior_pending:
                if item.underlying == self.config.symbol:
                    self._pending_history.setdefault((item.token, item.source_timestamp_ns), item)
        if previous.configured_expiry != universe.expiry:
            return 0
        valid = {
            contract.token: (contract.strike, contract.option_type)
            for contract in universe.contracts
        }
        with previous._lock:
            prior = {
                token: tuple(rows)
                for token, rows in previous._history.items()
                if token in valid
            }
        now_ns = self.clock_ns()
        cutoff_ns = now_ns - self.history_limit * 1_000_000_000
        copied = 0
        with self._lock:
            for token, rows in prior.items():
                strike, option_type = valid[token]
                eligible = [
                    item for item in rows
                    if item.underlying == self.config.symbol
                    and item.expiry == universe.expiry
                    and item.strike == strike
                    and item.option_type == option_type
                    and item.source_timestamp_ns >= cutoff_ns
                    and item.source_timestamp_ns <= now_ns
                    and item.oi is not None
                ]
                if not eligible:
                    continue
                history = self._history[token]
                if not history:
                    # Prior history is already source-time ordered.
                    history.extend(eligible[-self.history_limit:])
                    self._history_source_ids[token] = {item.source_timestamp_ns for item in history}
                    self._last_source_timestamp[token] = history[-1].source_timestamp_ns
                    copied += len(history)
                    continue
                known = {item.source_timestamp_ns for item in history}
                for item in eligible:
                    if item.source_timestamp_ns not in known:
                        history.append(item)
                        known.add(item.source_timestamp_ns)
                        copied += 1
                if history:
                    ordered = sorted(history, key=lambda item: item.source_timestamp_ns)
                    history.clear()
                    history.extend(ordered)
                    while history and history[0].source_timestamp_ns < cutoff_ns:
                        history.popleft()
                    self._history_source_ids[token] = {item.source_timestamp_ns for item in history}
                    if history:
                        self._last_source_timestamp[token] = history[-1].source_timestamp_ns
        return copied

    def spot_history_snapshot(self, *, now_ns: int) -> tuple[tuple[int, float], ...]:
        """Return durable source-time spot ticks for this sampler's underlying."""
        if self.history_session_factory is None:
            return ()
        cutoff_ns = now_ns - self.history_limit * 1_000_000_000
        session = self.history_session_factory()
        try:
            rows = (
                session.query(IVSpotObservation.source_timestamp_ns, IVSpotObservation.price)
                .filter(
                    IVSpotObservation.underlying == self.config.symbol,
                    IVSpotObservation.source_timestamp_ns >= cutoff_ns,
                    IVSpotObservation.source_timestamp_ns <= now_ns,
                )
                .order_by(IVSpotObservation.source_timestamp_ns.asc())
                .all()
            )
            return tuple((int(stamp), float(price)) for stamp, price in rows)
        finally:
            session.close()

    def history_snapshot(self, token: str) -> tuple[OptionMetricSample, ...]:
        """Return an immutable, source-time-ordered copy of recent real observations."""
        with self._lock:
            return tuple(self._history.get(str(token), ()))

    def oi_reference(self, token: str, *, lookback_seconds: int = 300) -> OptionMetricSample | None:
        """Return the closest source-timestamped OI sample at/before 5m ago."""
        now = self.clock_ns()
        target = now - lookback_seconds * 1_000_000_000
        # History is source-time ordered (restore, delayed insertion, inheritance).
        # Walk backward only as far as the existing 5m reference window. Do not
        # allocate a complete 390-minute tuple or an intermediate candidate list.
        # This preserves the same reference-selection rule, not a quote age gate.
        lower = target - 60_000_000_000
        with self._lock:
            for item in reversed(self._history.get(token, ())):
                if item.source_timestamp_ns > target:
                    continue
                if item.source_timestamp_ns < lower:
                    break
                if item.oi is not None:
                    return item
        return None

    @staticmethod
    def _raw_signal_metrics(samples: tuple[OptionMetricSample, ...]) -> tuple[dict[str, Any], ...]:
        return tuple({
            "token": item.token, "iv": item.iv, "iv_input": item.iv_input,
            "iv_source": item.iv_source, "iv_timestamp_ns": item.iv_timestamp_ns,
            "iv_change_since_prev": item.iv_change_since_prev,
            "iv_interval_seconds": item.iv_interval_seconds,
            "source_timestamp_ns": item.source_timestamp_ns,
            "spot_timestamp_ns": item.spot_timestamp_ns,
        } for item in samples)

    def signal_snapshot(self) -> dict[str, Any]:
        """Copy only immutable raw observations for the alert path, not UI/history telemetry."""
        with self._lock:
            samples = tuple(self._latest.values())
            error = self._last_error
        return {"status": "LIVE" if samples and error is None else "WAITING",
                "live_samples": samples, "raw_live_metrics": self._raw_signal_metrics(samples)}

    def snapshot(self) -> dict[str, Any]:
        snapshot_now_ns = self.clock_ns()
        with self._lock:
            live_samples = tuple(self._latest.values())
            live_iv_tokens = {
                item.token for item in live_samples
                if item.iv is not None and item.iv_source == "ANGEL_ONE"
                and item.iv_timestamp_ns is not None
                and 0 <= snapshot_now_ns - item.iv_timestamp_ns <= int(self.config.max_broker_iv_age_seconds * 1_000_000_000)
            }
            live_oi_tokens = {
                item.token for item in live_samples
                if item.oi is not None and item.oi_timestamp_ns is not None
                and 0 <= snapshot_now_ns - item.oi_timestamp_ns <= 300_000_000_000
            }
            stale_oi_tokens = {
                item.token for item in live_samples
                if item.oi is not None and item.oi_timestamp_ns is not None
                and snapshot_now_ns >= item.oi_timestamp_ns
                and snapshot_now_ns - item.oi_timestamp_ns > 300_000_000_000
            }
            display_by_token = dict(self._last_display)
            for item in live_samples:
                if item.iv is None and item.token in self._last_valid_iv:
                    last_iv = self._last_valid_iv[item.token]
                    item = replace(item, iv=last_iv.iv, iv_source=last_iv.iv_source,
                                   iv_timestamp_ns=last_iv.iv_timestamp_ns, iv_input=last_iv.iv_input,
                                   native_iv_capture_digest=last_iv.native_iv_capture_digest)
                display_by_token[item.token] = item
            samples = tuple(display_by_token.values())
            history_sizes = {token: len(rows) for token, rows in self._history.items()}
            sampled_at = self._last_sampled_at_ns
            error = self._last_error
            changes = dict(self._one_second_changes)
            persistence_error = self._history_persistence_error
            persistence_pending_count = len(self._pending_history)
            persistence_dropped_count = self._history_persistence_dropped_count
            persistence_batch_size = self._last_history_persistence_batch_size
            persistence_progress = {
                "last_nonempty_durable_batch_at_ns": self._last_durable_batch_at_ns,
                "last_nonempty_durable_batch_rows": self._last_durable_batch_rows,
                "last_nonempty_durable_batch_destination": self._last_durable_batch_destination,
                "pending_memory_target": self.HISTORY_PENDING_MEMORY_TARGET,
                "pending_above_memory_target": persistence_pending_count > self.HISTORY_PENDING_MEMORY_TARGET,
                "projection_ack_rejections": self._projection_ack_rejections,
            }
            sampler_generation = self._sampler_generation
            history_restore_rows = self._history_restore_rows
            persisted_count = self._history_persisted_count
            sample_timing = {"last_duration_ms": self._last_sample_duration_ms,
                             "max_duration_ms": self._max_sample_duration_ms,
                             "deadline_misses": self._sample_deadline_misses,
                             "over_500ms_count": self._sample_over_500ms_count,
                             "history_stage_max_ms": {key: round(value, 3)
                                 for key, value in self._history_stage_max_ms.items()}}
            history_retention = {
                "window_seconds": self.history_limit,
                "pruned_option_rows": self._history_pruned_option_rows,
                "pruned_spot_rows": self._history_pruned_spot_rows,
                "last_error": self._history_prune_error,
                "last_prune_at_ns": self._last_history_prune_ns,
                "backlog_possible": self._history_prune_backlog,
                "batch_limit_per_table": self.HISTORY_PRUNE_BATCH_SIZE,
            }
        live_metrics = [
            {
                "token": item.token,
                "underlying": item.underlying,
                "expiry": item.expiry,
                "strike": item.strike,
                "option_type": item.option_type,
                "oi": item.oi,
                "volume": item.volume,
                "volume_change_1s": changes.get(item.token, {}).get("volume_change"),
                "volume_change_pct_1s": changes.get(item.token, {}).get("volume_change_pct"),
                "oi_live": (
                    item.oi is not None and item.oi_timestamp_ns is not None
                    and 0 <= snapshot_now_ns - item.oi_timestamp_ns <= 300_000_000_000
                ),
                "oi_status": (
                    "LIVE" if item.token in live_oi_tokens
                    else "LAST" if item.oi is not None
                    else "MISSING"
                ),
                "oi_timestamp_ns": item.oi_timestamp_ns,
                "oi_age_ms": (
                    round((snapshot_now_ns - item.oi_timestamp_ns) / 1_000_000, 2)
                    if item.oi_timestamp_ns is not None and snapshot_now_ns >= item.oi_timestamp_ns
                    else None
                ),
                "oi_stale": (
                    item.oi is not None and item.oi_timestamp_ns is not None
                    and snapshot_now_ns >= item.oi_timestamp_ns
                    and snapshot_now_ns - item.oi_timestamp_ns > 300_000_000_000
                ),
                "iv": item.iv,
                "iv_unit": "PERCENT",
                "iv_live": item.token in live_iv_tokens,
                "iv_status": "LIVE" if item.token in live_iv_tokens else "LAST" if item.iv is not None and item.iv_source == "ANGEL_ONE" else "BROKER_IV_WAITING",
                "iv_input": item.iv_input,
                "iv_source": item.iv_source,
                "iv_timestamp_ns": item.iv_timestamp_ns,
                "native_iv_capture_digest": item.native_iv_capture_digest,
                "iv_age_ms": round(max(0, snapshot_now_ns - item.iv_timestamp_ns) / 1_000_000, 2) if item.iv_timestamp_ns is not None else None,
                "iv_change_since_prev": item.iv_change_since_prev,
                "iv_interval_seconds": item.iv_interval_seconds,
                "mark": item.mark,
                "ltp": item.ltp,
                "source_timestamp_ns": item.source_timestamp_ns,
                "spot_timestamp_ns": item.spot_timestamp_ns,
                "spot_price": item.spot_price,
                "source_age_ms": round(item.source_age_ms, 2),
                "sampled_at_ns": item.sampled_at_ns,
                "change_interval_seconds": changes.get(item.token, {}).get("interval_seconds"),
                "oi_change": changes.get(item.token, {}).get("oi_change"),
                "oi_change_pct": changes.get(item.token, {}).get("oi_change_pct"),
                "volume_change": changes.get(item.token, {}).get("volume_change"),
                "ltp_change": changes.get(item.token, {}).get("ltp_change"),
                "ltp_change_pct": changes.get(item.token, {}).get("ltp_change_pct"),
                # Preserve legacy 1s fields only when the measured source interval
                # is actually one second; never label a 7s move as a 1s change.
                "oi_change_1s": changes.get(item.token, {}).get("oi_change") if changes.get(item.token, {}).get("interval_seconds") == 1.0 else None,
                "oi_change_pct_1s": changes.get(item.token, {}).get("oi_change_pct") if changes.get(item.token, {}).get("interval_seconds") == 1.0 else None,
                "iv_change_1s": None,
                "ltp_change_1s": changes.get(item.token, {}).get("ltp_change") if changes.get(item.token, {}).get("interval_seconds") == 1.0 else None,
                "ltp_change_pct_1s": changes.get(item.token, {}).get("ltp_change_pct") if changes.get(item.token, {}).get("interval_seconds") == 1.0 else None,
            }
            for item in sorted(samples, key=lambda row: (row.strike, row.option_type))
        ]
        return {
            "cadence_seconds": 1,
            "sampled_at_ns": sampled_at,
            "sample_count": len(live_samples),
            "display_metric_count": len(samples),
            "oi_live_count": len(live_oi_tokens),
            "oi_stale_count": len(stale_oi_tokens),
            "oi_missing_count": sum(item.oi is None or item.oi_timestamp_ns is None for item in live_samples),
            "iv_live_count": len(live_iv_tokens),
            "iv_calculation": "ANGEL_ONE_BROKER_GREEKS" if any(item.iv_source == "ANGEL_ONE" and item.iv is not None for item in samples) else "WAITING_FOR_ANGEL_ONE_BROKER_GREEKS",
            "oi_values": {item.token: item.oi for item in samples},
            "iv_values": {item.token: item.iv for item in samples},
            "live_metrics": live_metrics,
            # The legacy early-move detector consumes metric dictionaries.
            # Keep its IV fields bound to raw current-cycle observations too;
            # never let display-carried IV inherit a fresh quote timestamp.
            "raw_live_metrics": self._raw_signal_metrics(live_samples),
            # Signal engines must consume raw current observations only. The
            # display `samples` collection may carry forward last-good IV values.
            "live_samples": live_samples,
            "samples": samples,
            "history_samples_by_token": history_sizes,
            "history_persistence": "ENABLED" if self.history_session_factory is not None else "DISABLED",
            "history_persisted_count": persisted_count,
            "sampler_generation": sampler_generation,
            "history_restore_rows": history_restore_rows,
            "sample_timing": sample_timing,
            "history_persistence_error": persistence_error,
            "history_persistence_pending_count": persistence_pending_count,
            "history_persistence_batch_size": persistence_batch_size,
            "history_persistence_progress": persistence_progress,
            "history_worker": self._history_worker_health(),
            "history_persistence_dropped_count": persistence_dropped_count,
            "history_retention": history_retention,
            "five_minute_oi_reference_available": sum(
                1 for item in samples if self.oi_reference(item.token) is not None
            ),
            "status": "LIVE" if live_samples and error is None else "WAITING",
            "reason": error,
        }

    def _history_worker_health(self):
        pipeline = getattr(self, "_durable_history_pipeline", None)
        health = getattr(pipeline, "worker_health", None)
        if callable(health):
            return health()
        return {"worker_mode": "SPOOL_THREAD" if pipeline is not None else "INLINE_SQL"}

    def _notify_signal_change(self) -> None:
        """Coalesce source changes; sampling clock alone is not new evidence."""
        callback = self._on_signal_change
        if callback is None or self._stop.is_set():
            return
        with self._lock:
            if self._last_error or not self._latest:
                self._last_notified_signal = None
                return
            signature = frozenset(
                (x.token, x.underlying, x.expiry, x.strike, x.option_type,
                 x.source_timestamp_ns, x.spot_timestamp_ns, x.spot_price,
                 x.iv_timestamp_ns, x.iv_source, x.iv_input, x.iv,
                 x.native_iv_capture_digest, x.iv_change_since_prev, x.iv_interval_seconds,
                 x.oi_timestamp_ns, x.oi, x.volume, x.ltp, x.bid, x.ask)
                for x in self._latest.values()
            )
            if signature == self._last_notified_signal:
                return
            self._last_notified_signal = signature
        try:
            callback(self)
        except Exception:
            # Sampling and periodic evaluation continue; retry this same
            # evidence next cycle rather than losing a transient wakeup failure.
            with self._lock:
                if self._last_notified_signal == signature:
                    self._last_notified_signal = None

    def start(self) -> None:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop.clear()
            if self.history_session_factory is not None:
                if self._persistence_thread is None or not self._persistence_thread.is_alive():
                    self._persistence_stop.clear()
                    self._persistence_thread = Thread(
                        target=self._run_persistence,
                        name="iv-skew-history-writer",
                        daemon=True,
                    )
                    self._persistence_thread.start()
            self._thread = Thread(target=self._run, name="iv-skew-one-second-sampler", daemon=True)
            self._thread.start()

    def _drain_pending_persistence(self) -> None:
        while True:
            proj_args = None
            with self._lock:
                if self._pending_projections:
                    proj_args = self._pending_projections[0]
                has_pending = bool(self._pending_history)
            if proj_args is None and not has_pending:
                break
            if proj_args is not None:
                projection, p_keys, p_samples, expiry, sampled_at = proj_args
            else:
                projection, p_keys, p_samples, expiry, sampled_at = None, None, None, self.configured_expiry, self.clock_ns()
            more = self._flush_persistence_once(
                sampled_at=sampled_at,
                configured_expiry=expiry,
                projection=projection,
                projection_keys=p_keys,
                projection_samples=p_samples,
            )
            if not more:
                break

    def _run_persistence(self) -> None:
        while True:
            if not self._persistence_stop.is_set():
                self._persistence_wakeup.wait(0.25)
                self._persistence_wakeup.clear()
            self._drain_pending_persistence()
            if self._persistence_stop.is_set():
                return

    def _run(self) -> None:
        next_run = monotonic()
        while not self._stop.is_set():
            cycle_started = monotonic()
            try:
                with self._sample_lock:
                    self._sample_once_serialized(
                        build_snapshot=False,
                        persist_async=True,
                        notify_live=True,
                    )
            except Exception as exc:  # keep sampler alive; surface error in health
                with self._lock:
                    self._latest.clear()
                    self._last_error = f"{type(exc).__name__}: {exc}"
            finally:
                duration = monotonic() - cycle_started
                with self._lock:
                    self._last_sample_duration_ms = round(duration * 1000, 3)
                    self._max_sample_duration_ms = max(self._max_sample_duration_ms, self._last_sample_duration_ms)
                    if duration > self.interval_seconds:
                        self._sample_deadline_misses += 1
                    if duration > .5:
                        self._sample_over_500ms_count += 1
            next_run += self.interval_seconds
            delay = max(0.0, next_run - monotonic())
            if self._stop.wait(delay):
                break
            if delay == 0.0 and monotonic() - next_run > self.interval_seconds:
                next_run = monotonic()

    def persistence_pending_ownership(self) -> bool:
        """Return True while the async persistence worker or uncommitted work is still owned."""
        with self._lock:
            p_alive = self._persistence_thread is not None and self._persistence_thread.is_alive()
            return bool(p_alive or self._pending_history or self._pending_projections)

    def stop(self, timeout_seconds: float = 2.0) -> None:
        self._stop.set()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=max(0.0, timeout_seconds))
        self._persistence_stop.set()
        self._persistence_wakeup.set()
        p_thread = self._persistence_thread
        if p_thread is not None and p_thread.is_alive():
            p_thread.join(timeout=max(0.0, timeout_seconds))
        p_still_alive = p_thread is not None and p_thread.is_alive()
        if not p_still_alive:
            # Final synchronous drain if thread exited cleanly with remaining items
            self._drain_pending_persistence()
        with self._lock:
            if thread is None or not thread.is_alive():
                self._thread = None
            if not p_still_alive:
                self._persistence_thread = None
            has_uncommitted = bool(self._pending_history or self._pending_projections)
            drain_error = self._history_persistence_error
        if p_still_alive:
            raise RuntimeError("IV_PERSISTENCE_WORKER_STOP_TIMEOUT")
        if has_uncommitted:
            raise RuntimeError(
                f"IV_PERSISTENCE_STOP_DRAIN_FAILED: {drain_error or 'UNCOMMITTED_OBSERVATIONS'}"
            )


__all__ = ["SpotSnapshot", "OptionMetricSample", "IVOneSecondSampler"]

