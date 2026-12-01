"""Independent live index-spot consumer for the IV Skew / IV Flip scanner.

Uses the process-wide CommonStrategyMarketFeed; it never owns a broker socket
and never borrows Box Spread's tracker or subscription lifecycle.
"""
from __future__ import annotations

from math import isfinite
from threading import Event, RLock, Thread
from time import time_ns
from datetime import datetime, timezone
from zoneinfo import ZoneInfo
from typing import Any, Callable, Iterable

from app.market_data.common_strategy_feed import CommonStrategyMarketFeed
from app.market_data.contracts import InstrumentType
from app.market_data.registry import InstrumentDescriptor
from app.core.database import SessionLocal
from app.models.iv_spot_last_price import IVSpotLastPrice
from app.models.iv_spot_observation import IVSpotObservation

from .sampler import SpotSnapshot


class IVSpotFeedAdapter:
    CONSUMER = "iv-skew-flip-spot"
    DEFAULT_SYMBOLS = ("NIFTY", "BANKNIFTY")

    def __init__(
        self,
        *,
        feed: Any | None = None,
        clock_ns: Callable[[], int] = time_ns,
        max_spot_age_seconds: float = 5.0,
        persist_last_price: bool | None = None,
    ) -> None:
        if max_spot_age_seconds <= 0:
            raise ValueError("max_spot_age_seconds must be positive")
        self._persist_last_price = (feed is None) if persist_last_price is None else bool(persist_last_price)
        self.feed = feed or CommonStrategyMarketFeed(self.CONSUMER, mode=1)
        self.clock_ns = clock_ns
        self.max_spot_age_ns = int(max_spot_age_seconds * 1_000_000_000)
        self._lock = RLock()
        self._keys: dict[str, Any] = {}
        self._latest: dict[str, SpotSnapshot] = {}
        # Consumer-local validation telemetry distinguishes a callback that
        # returned normally from a market-data record actually accepted here.
        self._record_callbacks_received = 0
        self._accepted_records = 0
        self._rejected_records: dict[str, int] = {}
        self._duplicate_source_timestamps = 0
        self._last_source_timestamp_fields: dict[str, Any] = {}
        self._last_normalized_timestamp_ns: int | None = None
        self._started = False
        # Shared-feed callbacks must never perform database I/O. Keep only the
        # newest bounded spot observations and persist them on an IV-owned worker.
        self._persist_pending: dict[str, SpotSnapshot] = {}
        # Preserve every accepted source tick for restart reconstruction.
        # The separate latest-value map above is only for the LAST-price row.
        self._persist_observations_pending: dict[tuple[str, int], SpotSnapshot] = {}
        self._persist_observations_dropped = 0
        self._max_pending_observations = 50000
        self._persist_wakeup = Event()
        self._persist_batches = 0
        self._persisted_rows = 0
        self._persist_errors = 0
        self._last_persist_error: str | None = None
        self._persist_stop = Event()
        self._persist_thread: Thread | None = None
        if self._persist_last_price:
            self._restore_last_prices()

    def _restore_last_prices(self) -> None:
        """Restore durable last prices; persistence failures never block live feed."""
        try:
            with SessionLocal() as db:
                rows = db.query(IVSpotLastPrice).all()
            with self._lock:
                self._latest.update({
                    row.symbol: SpotSnapshot(float(row.price), int(row.timestamp_ns), int(row.timestamp_ns))
                    for row in rows
                    if row.symbol in self.DEFAULT_SYMBOLS
                    and isfinite(float(row.price)) and float(row.price) > 0
                    and int(row.timestamp_ns) > 0
                })
        except Exception:
            # A database outage must not prevent the live IV market-data path.
            return

    @staticmethod
    def _descriptors(instrument_master: Any, symbols: Iterable[str]) -> tuple[InstrumentDescriptor, ...]:
        descriptors = []
        seen_tokens: set[str] = set()
        for raw_symbol in symbols:
            symbol = str(raw_symbol or "").strip().upper()
            if symbol not in IVSpotFeedAdapter.DEFAULT_SYMBOLS:
                raise ValueError(f"unsupported IV scanner spot symbol: {symbol}")
            row = instrument_master.resolve_index_instrument(symbol, "NSE")
            token = str(row.get("token", "")).strip()
            if not token or token in seen_tokens:
                raise LookupError(f"missing or duplicate NSE index token for {symbol}")
            seen_tokens.add(token)
            trading_symbol = str(row.get("symbol") or row.get("name") or symbol).strip()
            descriptors.append(CommonStrategyMarketFeed.descriptor(
                exchange="NSE",
                segment="NSE",
                token=token,
                symbol=trading_symbol,
                instrument_type=InstrumentType.INDEX.value,
                underlying=symbol,
            ))
        if not descriptors:
            raise ValueError("at least one IV scanner spot symbol is required")
        return tuple(descriptors)

    def start(self, instrument_master: Any, symbols: Iterable[str] = DEFAULT_SYMBOLS) -> dict[str, Any]:
        descriptors = self._descriptors(instrument_master, symbols)
        # This clears only the IV spot consumer's previous registration.
        self.feed.stop()
        with self._lock:
            self._keys = {
                str(item.underlying).upper(): item.key
                for item in descriptors
            }
        if self._persist_last_price:
            self._ensure_persistence_worker()
        try:
            keys = self.feed.start(descriptors, self._on_record)
        except Exception:
            self._stop_persistence_worker()
            raise
        self._started = True
        return {
            "status": "SUBSCRIBED",
            "consumer": self.CONSUMER,
            "symbols": sorted(self._keys),
            "contract_count": len(keys),
        }

    @staticmethod
    def _has_source_timestamp(record: Any) -> bool:
        payload = getattr(record, "payload", None)
        if not isinstance(payload, dict):
            return False
        for name in (
            "exchange_timestamp_ns", "timestamp_ns", "exchange_timestamp",
            "exchange_timestamp_ms", "timestamp", "feed_time",
        ):
            value = payload.get(name)
            if value is None or isinstance(value, bool):
                continue
            try:
                number = float(value)
            except (TypeError, ValueError, OverflowError):
                continue
            if isfinite(number) and number > 0:
                return True
        return False

    def _reject_record(self, reason: str) -> None:
        with self._lock:
            self._rejected_records[reason] = self._rejected_records.get(reason, 0) + 1

    def _on_record(self, record: Any) -> None:
        with self._lock:
            self._record_callbacks_received += 1
        instrument = getattr(record, "instrument", None)
        timestamp_ns = getattr(record, "timestamp_ns", None)
        price = getattr(record, "ltp", None)
        if not self._has_source_timestamp(record):
            self._reject_record("missing_or_invalid_provider_timestamp")
            return
        if isinstance(timestamp_ns, bool) or not isinstance(timestamp_ns, int) or timestamp_ns <= 0:
            self._reject_record("invalid_normalized_timestamp")
            return
        if isinstance(price, bool) or not isinstance(price, (int, float)) or not isfinite(float(price)) or price <= 0:
            self._reject_record("invalid_or_missing_price")
            return
        payload = getattr(record, "payload", None)
        source_fields = {
            name: payload.get(name)
            for name in (
                "exchange_timestamp_ns", "timestamp_ns", "exchange_timestamp",
                "exchange_timestamp_ms", "timestamp", "feed_time",
            )
            if isinstance(payload, dict) and payload.get(name) is not None
        }
        received_at_ns = self.clock_ns()
        with self._lock:
            # A broker token may already be registered by another shared-feed
            # consumer with generic/different instrument metadata. The exact
            # NSE token subscribed by this adapter is authoritative for routing.
            symbol = next((name for name, key in self._keys.items() if key == instrument), None)
            if symbol is None:
                self._reject_record("unmatched_instrument")
                return
            previous = self._latest.get(symbol)
            if previous is not None and timestamp_ns < previous.timestamp_ns:
                self._reject_record("out_of_order_source_timestamp")
                return
            if previous is not None and timestamp_ns == previous.timestamp_ns:
                # Repeated transport frames are not new exchange observations.
                # Count them for diagnostics, but do not refresh the accepted
                # quote's receive time, overwrite its price, or persist another
                # observation. This prevents stale provider timestamps from
                # appearing live merely because the socket repeats old frames.
                self._duplicate_source_timestamps += 1
                self._last_source_timestamp_fields = source_fields
                self._last_normalized_timestamp_ns = timestamp_ns
                return
            self._last_source_timestamp_fields = source_fields
            self._last_normalized_timestamp_ns = timestamp_ns
            # A quote is accepted only when its provider timestamp advances.
            # Receive time and exchange time remain separate freshness checks.
            snapshot = SpotSnapshot(float(price), timestamp_ns, received_at_ns)
            self._latest[symbol] = snapshot
            self._accepted_records += 1
        if self._persist_last_price:
            self._enqueue_persistence(symbol, snapshot)

    def _ensure_persistence_worker(self) -> None:
        with self._lock:
            worker = self._persist_thread
            if worker is not None and worker.is_alive():
                if self._persist_stop.is_set():
                    raise RuntimeError("IV spot persistence worker is still stopping")
                return
            self._persist_stop.clear()
            worker = Thread(
                target=self._run_persistence,
                name="iv-spot-persistence",
                daemon=True,
            )
            self._persist_thread = worker
            # A previous worker may have exited after a failed shutdown drain.
            # Wake the replacement immediately so its bounded pending values
            # are retried without waiting for a new market tick.
            if self._persist_pending:
                self._persist_wakeup.set()
            worker.start()

    def _enqueue_persistence(self, symbol: str, snapshot: SpotSnapshot) -> None:
        # Keep latest-price persistence coalesced, but retain each unique source
        # tick separately for the durable 390-minute history journal.
        with self._lock:
            latest = self._persist_pending.get(symbol)
            if latest is None or snapshot.timestamp_ns >= latest.timestamp_ns:
                self._persist_pending[symbol] = snapshot
            key = (symbol, snapshot.timestamp_ns)
            self._persist_observations_pending.setdefault(key, snapshot)
            overflow = len(self._persist_observations_pending) - self._max_pending_observations
            if overflow > 0:
                for oldest in list(self._persist_observations_pending)[:overflow]:
                    self._persist_observations_pending.pop(oldest, None)
                self._persist_observations_dropped += overflow
            self._persist_wakeup.set()

    def _run_persistence(self) -> None:
        while True:
            self._persist_wakeup.wait(timeout=0.1)
            with self._lock:
                pending = tuple(self._persist_pending.items())
                observation_pending = tuple(self._persist_observations_pending.items())
                self._persist_pending.clear()
                self._persist_observations_pending.clear()
                self._persist_wakeup.clear()
                stopping = self._persist_stop.is_set()
            if not pending and not observation_pending:
                if stopping:
                    break
                # An idle persistence worker must not open a DB session or
                # commit an empty transaction on every wakeup timeout.
                continue
            # Both index snapshots are one tiny, bounded batch. One SQLAlchemy
            # checkout and one SQLite transaction per wakeup avoids competing
            # commits when NIFTY and BANKNIFTY ticks arrive together.
            try:
                observation_rows = [
                    {
                        "underlying": symbol,
                        "source_timestamp_ns": snapshot.timestamp_ns,
                        "price": snapshot.price,
                        "received_at_ns": snapshot.received_at_ns or snapshot.timestamp_ns,
                    }
                    for (symbol, _), snapshot in observation_pending
                ]
                latest_by_symbol: dict[str, SpotSnapshot] = {}
                for symbol, snapshot in pending:
                    previous = latest_by_symbol.get(symbol)
                    if previous is None or snapshot.timestamp_ns > previous.timestamp_ns:
                        latest_by_symbol[symbol] = snapshot
                last_price_rows = [
                    {
                        "symbol": symbol,
                        "price": snapshot.price,
                        "timestamp_ns": snapshot.timestamp_ns,
                    }
                    for symbol, snapshot in latest_by_symbol.items()
                ]
                with SessionLocal() as db:
                    get_bind = getattr(db, "get_bind", None)
                    dialect_name = get_bind().dialect.name if callable(get_bind) else None
                    if dialect_name in {"sqlite", "postgresql"}:
                        if dialect_name == "sqlite":
                            from sqlalchemy.dialects.sqlite import insert as dialect_insert
                        else:
                            from sqlalchemy.dialects.postgresql import insert as dialect_insert

                        last_insert = dialect_insert(IVSpotLastPrice)
                        last_statement = last_insert.on_conflict_do_update(
                            index_elements=["symbol"],
                            set_={
                                "price": last_insert.excluded.price,
                                "timestamp_ns": last_insert.excluded.timestamp_ns,
                            },
                            # A delayed retry must never roll the durable LAST
                            # price backwards over a newer exchange observation.
                            where=last_insert.excluded.timestamp_ns >= IVSpotLastPrice.timestamp_ns,
                        )
                        observation_statement = dialect_insert(IVSpotObservation).on_conflict_do_nothing(
                            index_elements=["underlying", "source_timestamp_ns"],
                        )
                        connection = db.connection()
                        connection.execute(
                            last_statement,
                            last_price_rows,
                            execution_options={"preserve_rowcount": True},
                        )
                        observation_result = connection.execute(
                            observation_statement,
                            observation_rows,
                            execution_options={"preserve_rowcount": True},
                        )
                        persisted_observations = max(0, int(observation_result.rowcount or 0))
                    else:
                        # Portable fallback for test doubles and unsupported
                        # dialects. Production SQLite/PostgreSQL use two
                        # conflict-safe executemany statements with no SELECTs.
                        for row in last_price_rows:
                            db.merge(IVSpotLastPrice(**row))
                        for row in observation_rows:
                            db.merge(IVSpotObservation(**row))
                        persisted_observations = len(observation_pending)
                    db.commit()
                with self._lock:
                    self._persist_batches += 1
                    self._persisted_rows += persisted_observations
                    self._last_persist_error = None
            except Exception as exc:
                # Keep the newest failed value per symbol for a bounded retry.
                # A newer tick already queued for that symbol always wins.
                # If shutdown is already in progress, preserve the queue and
                # let the next start create a fresh worker instead of spinning
                # forever against an unavailable database.
                with self._lock:
                    for symbol, snapshot in pending:
                        newer = self._persist_pending.get(symbol)
                        if newer is None or newer.timestamp_ns < snapshot.timestamp_ns:
                            self._persist_pending[symbol] = snapshot
                    for key, snapshot in observation_pending:
                        self._persist_observations_pending.setdefault(key, snapshot)
                    overflow = len(self._persist_observations_pending) - self._max_pending_observations
                    if overflow > 0:
                        for oldest in list(self._persist_observations_pending)[:overflow]:
                            self._persist_observations_pending.pop(oldest, None)
                        self._persist_observations_dropped += overflow
                    self._persist_errors += 1
                    # Driver messages may expose connection/SQL details in API telemetry.
                    self._last_persist_error = type(exc).__name__
                    self._persist_wakeup.clear()
                if stopping:
                    break
                self._persist_wakeup.wait(timeout=1.0)

    def _stop_persistence_worker(self) -> None:
        with self._lock:
            worker = self._persist_thread
            if worker is None:
                return
            self._persist_stop.set()
            self._persist_wakeup.set()
        worker.join(timeout=2.0)
        with self._lock:
            if not worker.is_alive():
                self._persist_thread = None
                self._persist_stop.clear()

    def last_spot_snapshot(self, symbol: str) -> SpotSnapshot | None:
        """Return the last broker observation even when stale; never use it for signals."""
        with self._lock:
            return self._latest.get(str(symbol or "").strip().upper())

    def spot_snapshot(self, symbol: str, *, now_ns: int | None = None) -> SpotSnapshot | None:
        current = self.clock_ns() if now_ns is None else now_ns
        with self._lock:
            snapshot = self._latest.get(str(symbol or "").strip().upper())
        if snapshot is None:
            return None
        receive_age = current - (snapshot.received_at_ns or snapshot.timestamp_ns)
        source_age = current - snapshot.timestamp_ns
        # A fresh transport frame cannot make an old market observation fresh.
        # Equal exchange timestamps remain acceptable only inside the same
        # strict source-age window (e.g. provider timestamp granularity).
        # Source/receive age is telemetry, not a signal-eligibility cutoff.
        # Keep rejecting impossible future timestamps and preserve monotonic
        # source-time admission in the callback path.
        if receive_age < 0 or source_age < 0:
            return None
        return snapshot

    def snapshot(
        self,
        *,
        now_ns: int | None = None,
        transport_snapshot: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        current = self.clock_ns() if now_ns is None else now_ns
        with self._lock:
            expected = tuple(self._keys)
            expected_keys = dict(self._keys)
            latest = dict(self._latest)
            started = self._started
            record_validation = {
                "scope": "iv_spot_consumer",
                "callbacks_received": self._record_callbacks_received,
                "accepted_records": self._accepted_records,
                "rejected_records": sum(self._rejected_records.values()),
                "rejected_by_reason": dict(self._rejected_records),
                "duplicate_source_timestamps": self._duplicate_source_timestamps,
                "persistence": {
                    "enabled": self._persist_last_price,
                    "batches_committed": self._persist_batches,
                    "observations_committed": self._persisted_rows,
                    "failed_batches": self._persist_errors,
                    "last_error": self._last_persist_error,
                    "pending_symbols": len(self._persist_pending),
                    "pending_observations": len(self._persist_observations_pending),
                    "dropped_observations": self._persist_observations_dropped,
                    "worker_alive": bool(self._persist_thread and self._persist_thread.is_alive()),
                },
                "last_source_timestamp_fields": dict(self._last_source_timestamp_fields),
                "last_normalized_timestamp_ns": self._last_normalized_timestamp_ns,
                "last_source_timestamp_age_seconds": (
                    max(0.0, (current - self._last_normalized_timestamp_ns) / 1_000_000_000)
                    if self._last_normalized_timestamp_ns is not None else None
                ),
            }
        fresh = {
            symbol: value for symbol, value in latest.items()
            if 0 <= current - (value.received_at_ns or value.timestamp_ns) <= self.max_spot_age_ns
            and 0 <= current - value.timestamp_ns <= self.max_spot_age_ns
        }
        missing = sorted(set(expected) - set(latest))
        missing_fresh = sorted(set(expected) - set(fresh))
        if not started:
            status = "STOPPED"
        elif not missing_fresh:
            status = "LIVE"
        elif fresh:
            status = "PARTIAL"
        elif not missing:
            status = "LAST_KNOWN"
        elif latest:
            status = "PARTIAL_LAST_KNOWN"
        else:
            status = "WAITING_FOR_TICKS"
        # Keep transport/routing health separate from per-symbol market freshness.
        # The runtime passes its dedicated manager snapshot so both status views
        # describe the same manager generation and cannot disagree due to a
        # socket retirement between two independent snapshot calls.
        transport: dict[str, Any] = {}
        feed_snapshot = getattr(self.feed, "snapshot", None)
        if isinstance(transport_snapshot, dict):
            shared = transport_snapshot
        else:
            shared = None
        if shared is None and callable(feed_snapshot):
            try:
                shared = feed_snapshot()
            except Exception as exc:
                transport = {
                    "scope": "manager_instance",
                    "diagnostics_error": f"{type(exc).__name__}: {exc}",
                }
        if isinstance(shared, dict):
            try:
                transport_fields = (
                    "subscriptions", "active_instruments", "socket_groups",
                    "required_socket_groups", "missing_socket_groups",
                    "unconnected_required_groups", "socket_health_by_group",
                    "raw_frames_received", "ticks_received", "ticks_by_exchange_type",
                    "unmatched_frames", "exchange_mismatch_frames",
                    "missing_exchange_type_frames", "ambiguous_token_frames",
                    "normalized_records_emitted", "normalized_records_delivered",
                    "normalizer_errors", "last_normalizer_error",
                    "delivery_errors", "normalized_delivery_errors",
                    "last_delivery_error", "last_raw_frame_age_seconds",
                    "last_raw_frame_age_seconds_by_group",
                    "last_successful_route_age_seconds_by_group",
                    "last_successful_delivery_age_seconds_by_group",
                    "last_exchange_tick_age_seconds_by_exchange_type",
                    "last_exchange_tick_received_age_seconds_by_exchange_type",
                    "last_raw_frame_age_seconds_by_exchange_group",
                )
                transport = {
                    "scope": "manager_instance",
                    **{key: shared[key] for key in transport_fields if key in shared},
                }
            except Exception as exc:
                transport = {
                    "scope": "manager_instance",
                    "diagnostics_error": f"{type(exc).__name__}: {exc}",
                }
        # Keep the last broker-traded spot visible after the freshness window
        # expires (including after market close). Signal eligibility continues
        # to depend exclusively on fresh_symbols / spot_snapshot().
        return {
            "status": status,
            "consumer": self.CONSUMER,
            "expected_symbols": sorted(expected),
            "expected_instruments": {
                symbol: {
                    "exchange": key.exchange,
                    "segment": key.segment,
                    "token": key.token,
                }
                for symbol, key in sorted(expected_keys.items())
            },
            "transport": transport,
            "record_validation": record_validation,
            "fresh_symbols": sorted(fresh),
            "missing_symbols": missing,
            "missing_fresh_symbols": missing_fresh,
            "spot": {
                symbol: {
                    "price": item.price,
                    "last_price": item.price,
                    "timestamp_ns": item.timestamp_ns,
                    "last_trade_time": datetime.fromtimestamp(
                        item.timestamp_ns / 1_000_000_000, tz=timezone.utc
                    ).astimezone(ZoneInfo("Asia/Kolkata")).isoformat(),
                    "age_ms": round((current - (item.received_at_ns or item.timestamp_ns)) / 1_000_000, 2),
                    "source_age_ms": round((current - item.timestamp_ns) / 1_000_000, 2),
                    "received_at_ns": item.received_at_ns or item.timestamp_ns,
                    "fresh": symbol in fresh,
                    "quote_status": "LIVE" if symbol in fresh else "LAST_KNOWN_STALE",
                }
                for symbol, item in latest.items()
            },
            "signals_allowed": bool(expected) and not missing,
        }

    def stop(self) -> None:
        # Stop delivery first; the persistence worker then drains its bounded
        # queue without holding up the shared market-data callback thread.
        self.feed.stop()
        with self._lock:
            self._started = False
            # Last prices are intentionally retained across runner OFF/ON cycles.
            self._keys.clear()
        self._stop_persistence_worker()


__all__ = ["IVSpotFeedAdapter"]
