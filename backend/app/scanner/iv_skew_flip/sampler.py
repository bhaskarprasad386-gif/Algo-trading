"""One-second OI sampling over the IV scanner's shared-feed quotes.

The sampler never fabricates exchange ticks: every sample records the source
quote timestamp. Repeated UI samples may reuse a still-fresh quote, while the
five-minute OI history only advances when a newer broker tick arrives.
"""
from __future__ import annotations

from collections import defaultdict, deque
from dataclasses import dataclass, replace
from datetime import datetime
from math import isfinite
from threading import Event, RLock, Thread
from time import monotonic, time_ns
from typing import Any, Callable

from sqlalchemy import delete, func
from zoneinfo import ZoneInfo

from app.models.iv_option_observation import IVOptionObservation
from app.models.iv_spot_observation import IVSpotObservation

from .engine import DEFAULT_CONFIGS, OptionQuote, ScannerConfig, _expiry_years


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
    received_at_wall_ns: int | None = None
    iv_source: str | None = None
    iv_timestamp_ns: int | None = None
    iv_change_since_prev: float | None = None
    iv_interval_seconds: float | None = None

    @property
    def source_age_ms(self) -> float:
        return max(0.0, (self.sampled_at_ns - self.source_timestamp_ns) / 1_000_000.0)


class IVOneSecondSampler:
    """Retain source-timestamped OI history; local IV calculation is disabled."""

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
        self._history_loaded = False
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
        # Keep failed durable writes until a later transaction confirms them.
        # Keys are source-time identities, so retries remain idempotent.
        self._pending_history: dict[tuple[str, int, int], OptionMetricSample] = {}
        self._history_persistence_dropped_count = 0
        self._last_history_prune_ns: int | None = None
        self._history_prune_interval_ns = 60_000_000_000
        self._history_pruned_option_rows = 0
        self._history_pruned_spot_rows = 0
        self._history_prune_error: str | None = None
        self._last_source_timestamp: dict[str, int] = {}
        self._last_sampled_at_ns: int | None = None
        self._last_error: str | None = None
        # Bounded per-underlying OI ingestion trace. This is diagnostic only:
        # it never changes signal eligibility or source-time ordering.
        self._oi_ingestion_trace: deque[dict[str, Any]] = deque(maxlen=50)
        self._oi_ingestion_diagnostics: dict[str, int | None] = {
            "observed_oi_events": 0, "accepted_oi_events": 0,
            "duplicate_oi_events": 0, "rejected_events": 0,
            "last_event_timestamp_ns": None, "last_source_timestamp_ns": None,
            "last_receive_identity_ns": None,
        }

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
                .order_by(IVOptionObservation.source_timestamp_ns.asc(), IVOptionObservation.received_at_wall_ns.asc())
                .all()
            )
            recent_rows = (
                session.query(IVOptionObservation)
                .filter(
                    IVOptionObservation.underlying == self.config.symbol,
                    IVOptionObservation.expiry == self.configured_expiry,
                    IVOptionObservation.source_timestamp_ns >= cutoff,
                    IVOptionObservation.source_timestamp_ns <= now_ns,
                )
                .order_by(IVOptionObservation.source_timestamp_ns.asc(), IVOptionObservation.received_at_wall_ns.asc())
                .all()
            )

            def to_sample(row: IVOptionObservation) -> OptionMetricSample:
                return OptionMetricSample(
                    token=row.token, underlying=row.underlying, expiry=row.expiry,
                    strike=row.strike, option_type=row.option_type, sampled_at_ns=row.sampled_at_ns,
                    source_timestamp_ns=row.source_timestamp_ns, spot_timestamp_ns=row.spot_timestamp_ns,
                    spot_price=row.spot_price, oi=row.oi, mark=row.mark, ltp=row.ltp,
                    iv=(row.iv if getattr(row, "iv_source", None) == "ANGEL_ONE" else None),
                    oi_timestamp_ns=getattr(row, "oi_timestamp_ns", None),
                    received_at_wall_ns=getattr(row, "received_at_wall_ns", None),
                    iv_input="BROKER_NATIVE" if getattr(row, "iv_source", None) == "ANGEL_ONE" and row.iv is not None else None,
                    bid=row.bid, ask=row.ask, volume=row.volume,
                    iv_source=getattr(row, "iv_source", None),
                    iv_timestamp_ns=(getattr(row, "iv_timestamp_ns", None) or (row.sampled_at_ns if getattr(row, "iv_source", None) == "ANGEL_ONE" and row.iv is not None else None)),
                )

            latest_by_token = {row.token: to_sample(row) for row in latest_rows}
            with self._lock:
                for row in recent_rows:
                    sample = to_sample(row)
                    history = self._history[row.token]
                    sample_key = (sample.source_timestamp_ns, int(sample.received_at_wall_ns or sample.sampled_at_ns))
                    last_key = None if not history else (
                        history[-1].source_timestamp_ns,
                        int(history[-1].received_at_wall_ns or history[-1].sampled_at_ns),
                    )
                    if last_key is None or last_key < sample_key:
                        history.append(sample)
                    # A single source timestamp may legitimately have many
                    # receive-identified callbacks. Keep restore bounded by the
                    # same per-contract event-count budget as live history.
                    while len(history) > self.history_limit:
                        history.popleft()
                # Durable LAST values are display-only. They never enter the
                # live quote feed or authorize sampling/signals.
                self._last_display = latest_by_token.copy()
                self._last_valid_iv = {
                    token: sample for token, sample in latest_by_token.items()
                    if sample.iv is not None
                }
                for token, sample in latest_by_token.items():
                    self._last_source_timestamp[token] = sample.source_timestamp_ns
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
        if last is not None and now_ns >= last and now_ns - last < self._history_prune_interval_ns:
            return
        cutoff_ns = now_ns - self.history_limit * 1_000_000_000
        session = self.history_session_factory()
        try:
            option_result = session.execute(delete(IVOptionObservation).where(
                IVOptionObservation.underlying == self.config.symbol,
                IVOptionObservation.source_timestamp_ns < cutoff_ns,
            ))
            spot_result = session.execute(delete(IVSpotObservation).where(
                IVSpotObservation.underlying == self.config.symbol,
                IVSpotObservation.source_timestamp_ns < cutoff_ns,
            ))
            session.commit()
            self._history_pruned_option_rows += max(0, int(option_result.rowcount or 0))
            self._history_pruned_spot_rows += max(0, int(spot_result.rowcount or 0))
            self._history_prune_error = None
            self._last_history_prune_ns = now_ns
        except Exception as exc:
            session.rollback()
            self._history_prune_error = type(exc).__name__
            raise
        finally:
            session.close()

    def _persist_history(self, samples: list[OptionMetricSample]) -> int:
        if self.history_session_factory is None or not samples:
            return 0
        session = self.history_session_factory()
        inserted = 0
        try:
            # Deduplicate the incoming cycle before touching the database. A
            # broker adapter may expose the same contract more than once.
            rows_by_key: dict[tuple[str, int, int], dict[str, Any]] = {}
            for item in samples:
                event_timestamp_ns = int(item.oi_timestamp_ns or item.source_timestamp_ns)
                received_at_wall_ns = int(item.received_at_wall_ns or item.sampled_at_ns)
                key = (item.token, item.source_timestamp_ns, received_at_wall_ns)
                rows_by_key.setdefault(key, {"event_timestamp_ns": event_timestamp_ns,
                    "received_at_wall_ns": received_at_wall_ns,
                    "token": item.token,
                    "underlying": item.underlying,
                    "expiry": item.expiry,
                    "strike": item.strike,
                    "option_type": item.option_type,
                    "source_timestamp_ns": item.source_timestamp_ns,
                    "spot_timestamp_ns": item.spot_timestamp_ns,
                    "spot_price": getattr(item, "spot_price", None),
                    "sampled_at_ns": item.sampled_at_ns,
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
                        index_elements=["token", "source_timestamp_ns", "received_at_wall_ns"],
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
                    source_keys = [(row["token"], row["source_timestamp_ns"], row["received_at_wall_ns"]) for row in rows]
                    existing_keys = set()
                    for offset in range(0, len(source_keys), 400):
                        existing_keys.update(
                            session.query(
                                IVOptionObservation.token,
                                IVOptionObservation.source_timestamp_ns,
                                IVOptionObservation.received_at_wall_ns,
                            )
                            .filter(tuple_(
                                IVOptionObservation.token,
                                IVOptionObservation.source_timestamp_ns,
                                IVOptionObservation.received_at_wall_ns,
                            ).in_(tuple(source_keys[offset:offset + 400])))
                            .all()
                        )
                    new_rows = [
                        IVOptionObservation(**row) for row in rows
                        if (row["token"], row["source_timestamp_ns"], row["received_at_wall_ns"]) not in existing_keys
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
    ) -> dict[str, Any]:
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
        if (spot_value is None or sampled_at - spot_received_at < 0
                or spot_source_age < 0 or spot_value.price <= 0):
            with self._lock:
                self._latest.clear()
                self._previous_cycle.clear()
                self._one_second_changes = {}
                self._last_error = "valid spot snapshot unavailable"
                self._last_sampled_at_ns = sampled_at
            return self.snapshot()

        years = _expiry_years(configured_expiry, sampled_datetime) if configured_expiry else None
        if years is None:
            with self._lock:
                self._latest.clear()
                self._previous_cycle.clear()
                self._one_second_changes = {}
                self._last_valid_iv.clear()
                self._last_error = "configured option expiry invalid or expired"
                self._last_sampled_at_ns = sampled_at
            return self.snapshot()

        history_reader = getattr(self.quote_source, "observation_history", None)
        source_has_history = callable(history_reader)
        quotes: tuple[OptionQuote, ...] = tuple(history_reader() if source_has_history else self.quote_source.latest_quotes())
        if self.quote_enricher is not None and quotes:
            # Broker Greeks are a current captured snapshot, not historical
            # option-tick payload. Enrich only each token's newest source event;
            # never backfill today's IV onto an older delayed observation.
            latest_by_token: dict[str, OptionQuote] = {}
            for quote in quotes:
                previous = latest_by_token.get(quote.token or "")
                if previous is None or quote.timestamp_ns > previous.timestamp_ns:
                    latest_by_token[quote.token or ""] = quote
            enriched_latest = self.quote_enricher(tuple(latest_by_token.values()), sampled_at)
            enriched_by_token = {quote.token: quote for quote in enriched_latest}
            quotes = tuple(enriched_by_token.get(quote.token, quote) for quote in quotes)
        updates: dict[str, OptionMetricSample] = {}
        new_history: list[tuple[str, OptionMetricSample]] = []
        oi_candidates: list[OptionMetricSample] = []
        rejected_events: list[dict[str, Any]] = []
        for quote in quotes:
            if quote.underlying.upper() != self.config.symbol or quote.expiry != self.configured_expiry:
                continue
            if (
                not quote.token
                or isinstance(quote.timestamp_ns, bool)
                or not isinstance(quote.timestamp_ns, int)
                or quote.timestamp_ns <= 0
                or sampled_at < quote.timestamp_ns
                or (quote.oi_timestamp_ns is not None and (
                    isinstance(quote.oi_timestamp_ns, bool)
                    or not isinstance(quote.oi_timestamp_ns, int)
                    or quote.oi_timestamp_ns <= 0
                    or quote.oi_timestamp_ns > sampled_at
                ))
            ):
                rejected_events.append({
                    "token": str(quote.token or ""), "status": "REJECTED",
                    "reason": "INVALID_SOURCE_OR_OI_TIMESTAMP",
                    "source_timestamp_ns": quote.timestamp_ns,
                    "oi_timestamp_ns": quote.oi_timestamp_ns,
                })
                continue
            mark = quote.mark
            # Broker Greeks IV is display/persistence data only when its own
            # response-capture timestamp is within the configured freshness gate.
            iv_timestamp_ns = quote.iv_timestamp_ns
            broker_iv_valid = (
                quote.iv_source == "ANGEL_ONE"
                and isinstance(quote.broker_iv, (int, float))
                and not isinstance(quote.broker_iv, bool)
                and isfinite(float(quote.broker_iv))
                and 0.0 < float(quote.broker_iv) <= 5.0
                and isinstance(iv_timestamp_ns, int)
                and not isinstance(iv_timestamp_ns, bool)
                and 0 < iv_timestamp_ns <= sampled_at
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
                received_at_wall_ns=quote.received_at_wall_ns,
                iv_source="ANGEL_ONE" if iv is not None else None,
                iv_timestamp_ns=iv_timestamp_ns if iv is not None else None,
                iv_change_since_prev=(float(quote.broker_iv_change_points) if iv is not None and isinstance(quote.broker_iv_change_points, (int, float)) and isfinite(float(quote.broker_iv_change_points)) else None),
                iv_interval_seconds=(float(quote.broker_iv_interval_seconds) if iv is not None and isinstance(quote.broker_iv_interval_seconds, (int, float)) and isfinite(float(quote.broker_iv_interval_seconds)) and float(quote.broker_iv_interval_seconds) > 0 else None),
            )
            current_update = updates.get(quote.token)
            # OI can update while the option quote timestamp is unchanged.
            # Select by newest source event, not a fixed quote-age threshold.
            sample_event_key = (
                max(sample.source_timestamp_ns, int(sample.oi_timestamp_ns or 0)),
                sample.source_timestamp_ns, int(sample.oi_timestamp_ns or 0),
                int(sample.received_at_wall_ns or sample.sampled_at_ns),
            )
            current_event_key = None if current_update is None else (
                max(current_update.source_timestamp_ns, int(current_update.oi_timestamp_ns or 0)),
                current_update.source_timestamp_ns, int(current_update.oi_timestamp_ns or 0),
                int(current_update.received_at_wall_ns or current_update.sampled_at_ns),
            )
            if current_update is None or sample_event_key > current_event_key:
                updates[quote.token] = sample
            # Historical ingestion is independent of live quote freshness.
            new_history.append((quote.token, sample))
            if sample.oi is not None and sample.oi_timestamp_ns is not None:
                oi_candidates.append(sample)

        # Serialize source-cursor checks, durable inserts and in-memory history
        # updates. Concurrent refreshes must not race past the same source tick.
        with self._lock:
            # Live snapshots remain monotonic, while delayed source events still
            # enter historical persistence. Deduplicate by token + source timestamp.
            for token, sample in tuple(updates.items()):
                watermark = self._last_source_timestamp.get(token, 0)
                current = self._latest.get(token)
                if current is not None:
                    watermark = max(watermark, current.source_timestamp_ns)
                current = self._latest.get(token)
                current_key = None if current is None else (
                    max(current.source_timestamp_ns, int(current.oi_timestamp_ns or 0)),
                    current.source_timestamp_ns, int(current.oi_timestamp_ns or 0),
                    int(current.received_at_wall_ns or current.sampled_at_ns),
                )
                sample_key = (
                    max(sample.source_timestamp_ns, int(sample.oi_timestamp_ns or 0)),
                    sample.source_timestamp_ns, int(sample.oi_timestamp_ns or 0),
                    int(sample.received_at_wall_ns or sample.sampled_at_ns),
                )
                if current_key is not None and sample_key < current_key:
                    updates.pop(token, None)
            known_keys = {(token, item.source_timestamp_ns, int(item.received_at_wall_ns or item.sampled_at_ns)) for token, rows in self._history.items() for item in rows}
            known_keys.update(self._pending_history)
            unique_history = []
            seen_keys = set(known_keys)
            for token, sample in sorted(new_history, key=lambda pair: (pair[1].source_timestamp_ns, int(pair[1].received_at_wall_ns or pair[1].sampled_at_ns), pair[0])):
                key = (token, sample.source_timestamp_ns, int(sample.received_at_wall_ns or sample.sampled_at_ns))
                if key not in seen_keys:
                    unique_history.append((token, sample))
                    seen_keys.add(key)
            new_history = unique_history
            accepted_oi = [
                sample for token, sample in new_history
                if sample.oi is not None and sample.oi_timestamp_ns is not None
            ]
            duplicate_oi = max(0, len(oi_candidates) - len(accepted_oi))
            self._oi_ingestion_diagnostics["observed_oi_events"] = int(
                self._oi_ingestion_diagnostics["observed_oi_events"] or 0
            ) + len(oi_candidates)
            self._oi_ingestion_diagnostics["accepted_oi_events"] = int(
                self._oi_ingestion_diagnostics["accepted_oi_events"] or 0
            ) + len(accepted_oi)
            self._oi_ingestion_diagnostics["duplicate_oi_events"] = int(
                self._oi_ingestion_diagnostics["duplicate_oi_events"] or 0
            ) + duplicate_oi
            self._oi_ingestion_diagnostics["rejected_events"] = int(
                self._oi_ingestion_diagnostics["rejected_events"] or 0
            ) + len(rejected_events)
            for item in accepted_oi:
                self._oi_ingestion_diagnostics["last_event_timestamp_ns"] = item.oi_timestamp_ns
                self._oi_ingestion_diagnostics["last_source_timestamp_ns"] = item.source_timestamp_ns
                self._oi_ingestion_diagnostics["last_receive_identity_ns"] = item.received_at_wall_ns
                self._oi_ingestion_trace.append({
                    "token": item.token, "status": "ACCEPTED",
                    "reason": "NEW_OI_SOURCE_EVENT", "oi": item.oi,
                    "oi_timestamp_ns": item.oi_timestamp_ns,
                    "source_timestamp_ns": item.source_timestamp_ns,
                    "received_at_wall_ns": item.received_at_wall_ns,
                    "source_age_ms": round(max(0, sampled_at - item.source_timestamp_ns) / 1_000_000, 2),
                })
            for item in rejected_events:
                self._oi_ingestion_trace.append(item)
            pending_history = list(new_history)
            cutoff_ns = sampled_at - self.history_limit * 1_000_000_000
            if self.history_session_factory is not None:
                for token, sample in pending_history:
                    self._pending_history.setdefault((token, sample.source_timestamp_ns, int(sample.received_at_wall_ns or sample.sampled_at_ns)), sample)
                # Delayed observations are not discarded merely because their
                # source timestamp is older than the in-memory rolling window.
                # Bound outage memory by count, not by an arbitrary age gate.
                max_pending = 50000
                if len(self._pending_history) > max_pending:
                    overflow = len(self._pending_history) - max_pending
                    # Delayed frames can arrive after newer source-time rows.
                    # Evict by source ordering, not dict insertion order, so a
                    # late old callback cannot displace a newer durable event.
                    oldest_keys = sorted(
                        self._pending_history,
                        key=lambda key: (key[1], key[2], key[0]),
                    )[:overflow]
                    for key in oldest_keys:
                        self._pending_history.pop(key, None)
                    self._history_persistence_dropped_count += overflow
                persistence_batch = tuple(self._pending_history.values())
            else:
                persistence_batch = tuple(sample for _, sample in pending_history)
        # Keep the state lock out of the SQL transaction. The dedicated
        # sample lock above preserves one-cycle-at-a-time cursor ordering.
        try:
            self._persist_history(list(persistence_batch))
            persistence_error = None
            with self._lock:
                for sample in persistence_batch:
                    key = (sample.token, sample.source_timestamp_ns, int(sample.received_at_wall_ns or sample.sampled_at_ns))
                    if self.history_session_factory is not None:
                        self._pending_history.pop(key, None)
                    self._last_source_timestamp[sample.token] = max(
                        self._last_source_timestamp.get(sample.token, 0),
                        sample.source_timestamp_ns,
                    )
        except Exception as exc:
            # Keep failed source-time rows queued for the next cycle. Without
            # this queue, a later tick would replace an earlier failed write
            # and silently lose durable observations during a DB outage.
            # Keep raw driver text out of the API snapshot; it can contain connection details.
            persistence_error = f"{type(exc).__name__}"
        try:
            self._prune_durable_history(sampled_at)
        except Exception:
            # Retention maintenance must never interrupt the live feed/sampler.
            pass
        with self._lock:
            self._history_persistence_error = persistence_error
            changes: dict[str, dict[str, float | int | None]] = {}
            for token, sample in updates.items():
                previous = self._previous_cycle.get(token)
                source_elapsed_ns = 0 if previous is None else sample.source_timestamp_ns - previous.source_timestamp_ns
                # Use measured source-event spacing, not the assumed one-second
                # sampler cadence. Repeated source timestamps produce no delta.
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
            cutoff_ns = sampled_at - self.history_limit * 1_000_000_000
            for token, sample in pending_history:
                history = self._history[token]
                if not any((item.source_timestamp_ns, int(item.received_at_wall_ns or item.sampled_at_ns)) == (sample.source_timestamp_ns, int(sample.received_at_wall_ns or sample.sampled_at_ns)) for item in history):
                    ordered = list(history)
                    from bisect import bisect_left
                    index = bisect_left([(item.source_timestamp_ns, int(item.received_at_wall_ns or item.sampled_at_ns)) for item in ordered], (sample.source_timestamp_ns, int(sample.received_at_wall_ns or sample.sampled_at_ns)))
                    ordered.insert(index, sample)
                    history.clear()
                    history.extend(ordered[-self.history_limit:])
                while history and history[0].source_timestamp_ns < cutoff_ns:
                    history.popleft()

            self._last_sampled_at_ns = sampled_at
            self._last_error = None if updates else "no fresh option quotes available"
        return self.snapshot()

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
        if (
            previous.config.symbol != self.config.symbol
            or previous.configured_expiry != universe.expiry
            or self.config.symbol != universe.underlying
        ):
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
            # A source sampler can be replaced while its database is down.
            # Carry its uncommitted rows too, otherwise inherited in-memory
            # history would advance the new sampler's cursor past lost writes.
            prior_pending = tuple(previous._pending_history.values())
        now_ns = self.clock_ns()
        cutoff_ns = now_ns - self.history_limit * 1_000_000_000
        copied = 0
        with self._lock:
            for item in prior_pending:
                contract = valid.get(item.token)
                if (
                    contract is not None
                    and item.underlying == self.config.symbol
                    and item.expiry == universe.expiry
                    and (item.strike, item.option_type) == contract
                    and cutoff_ns <= item.source_timestamp_ns <= now_ns
                ):
                    self._pending_history.setdefault(
                        (item.token, item.source_timestamp_ns, int(item.received_at_wall_ns or item.sampled_at_ns)), item,
                    )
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
                known = {(item.source_timestamp_ns, int(item.received_at_wall_ns or item.sampled_at_ns)) for item in history}
                for item in eligible:
                    item_key = (item.source_timestamp_ns, int(item.received_at_wall_ns or item.sampled_at_ns))
                    if item_key not in known:
                        history.append(item)
                        known.add(item_key)
                        copied += 1
                if history:
                    ordered = sorted(history, key=lambda item: (item.source_timestamp_ns, int(item.received_at_wall_ns or item.sampled_at_ns)))
                    history.clear()
                    history.extend(ordered)
                    while history and history[0].source_timestamp_ns < cutoff_ns:
                        history.popleft()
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
        target = self.clock_ns() - lookback_seconds * 1_000_000_000
        with self._lock:
            history = tuple(self._history.get(token, ()))
        max_age_ns = (lookback_seconds + 60) * 1_000_000_000
        candidates = [
            item for item in history
            if item.source_timestamp_ns <= target
            and self.clock_ns() - item.source_timestamp_ns <= max_age_ns
            and item.oi is not None
        ]
        return max(candidates, key=lambda item: item.source_timestamp_ns) if candidates else None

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
                                   iv_timestamp_ns=last_iv.iv_timestamp_ns, iv_input=last_iv.iv_input)
                display_by_token[item.token] = item
            samples = tuple(display_by_token.values())
            history_sizes = {token: len(rows) for token, rows in self._history.items()}
            sampled_at = self._last_sampled_at_ns
            error = self._last_error
            changes = dict(self._one_second_changes)
            persistence_error = self._history_persistence_error
            persistence_pending_count = len(self._pending_history)
            persistence_dropped_count = self._history_persistence_dropped_count
            oi_ingestion = {
                **self._oi_ingestion_diagnostics,
                "trace": tuple(dict(item) for item in self._oi_ingestion_trace),
                "trace_capacity": self._oi_ingestion_trace.maxlen,
            }
            history_retention = {
                "window_seconds": self.history_limit,
                "pruned_option_rows": self._history_pruned_option_rows,
                "pruned_spot_rows": self._history_pruned_spot_rows,
                "last_error": self._history_prune_error,
                "last_prune_at_ns": self._last_history_prune_ns,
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
                    round((self.clock_ns() - item.oi_timestamp_ns) / 1_000_000, 2)
                    if item.oi_timestamp_ns is not None and self.clock_ns() >= item.oi_timestamp_ns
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
                "iv_age_ms": round(max(0, snapshot_now_ns - item.iv_timestamp_ns) / 1_000_000, 2) if item.iv_timestamp_ns is not None else None,
                "iv_change_since_prev": item.iv_change_since_prev,
                "iv_interval_seconds": item.iv_interval_seconds,
                "mark": item.mark,
                "ltp": item.ltp,
                "source_timestamp_ns": item.source_timestamp_ns,
                "spot_timestamp_ns": item.spot_timestamp_ns,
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
            "raw_live_metrics": tuple({
                "token": item.token,
                "iv": item.iv,
                "iv_input": item.iv_input,
                "iv_source": item.iv_source,
                "iv_timestamp_ns": item.iv_timestamp_ns,
                "iv_change_since_prev": item.iv_change_since_prev,
                "iv_interval_seconds": item.iv_interval_seconds,
                "source_timestamp_ns": item.source_timestamp_ns,
                "spot_timestamp_ns": item.spot_timestamp_ns,
            } for item in live_samples),
            # Signal engines must consume raw current observations only. The
            # display `samples` collection may carry forward last-good IV values.
            "live_samples": live_samples,
            "samples": samples,
            "history_samples_by_token": history_sizes,
            "history_persistence": "ENABLED" if self.history_session_factory is not None else "DISABLED",
            "history_persisted_count": self._history_persisted_count,
            "history_persistence_error": persistence_error,
            "history_persistence_pending_count": persistence_pending_count,
            "history_persistence_dropped_count": persistence_dropped_count,
            "history_retention": history_retention,
            "oi_ingestion": oi_ingestion,
            "five_minute_oi_reference_available": sum(
                1 for item in samples if self.oi_reference(item.token) is not None
            ),
            "status": "LIVE" if live_samples and error is None else "WAITING",
            "reason": error,
        }

    def start(self) -> None:
        with self._lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._stop.clear()
            self._thread = Thread(target=self._run, name="iv-skew-one-second-sampler", daemon=True)
            self._thread.start()

    def _run(self) -> None:
        next_run = monotonic()
        while not self._stop.is_set():
            try:
                self.sample_once()
            except Exception as exc:  # keep sampler alive; surface error in health
                with self._lock:
                    self._latest.clear()
                    self._last_error = f"{type(exc).__name__}: {exc}"
            next_run += self.interval_seconds
            delay = max(0.0, next_run - monotonic())
            if self._stop.wait(delay):
                break
            if delay == 0.0 and monotonic() - next_run > self.interval_seconds:
                next_run = monotonic()

    def stop(self, timeout_seconds: float = 2.0) -> None:
        self._stop.set()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=max(0.0, timeout_seconds))
        with self._lock:
            if thread is None or not thread.is_alive():
                self._thread = None


__all__ = ["SpotSnapshot", "OptionMetricSample", "IVOneSecondSampler"]
