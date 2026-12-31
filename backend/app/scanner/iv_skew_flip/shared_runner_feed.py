"""Read-only IV adapters over the application's live shared index runner.

Adapters may register isolated bounded/durable read consumers, but never own
broker sockets or subscriptions. IV sampling, persistence and signal
calculations remain on IV-owned workers.
"""
from __future__ import annotations

from collections import deque
from datetime import date, datetime, timezone
from math import isfinite
from threading import Event, RLock
from time import time_ns
from typing import Any, Callable

from .engine import OptionQuote
from .quote_provenance import quote_provenance
from .basis import IndexFutureContract
from .sampler import SpotSnapshot
from app.market_data.shared_index_option_selection import LOCKED_OPTION_CONTRACT_COUNTS


def _shared_runner_health(shared_runner: Any) -> dict[str, Any]:
    """Read current shared-runner health; cached quotes do not prove liveness."""
    # IV readiness only needs two lifecycle flags. Prefer the lock-only API
    # so one-second sampling never traverses all shared-feed records/registry.
    readiness = getattr(shared_runner, "readiness_snapshot", None)
    health = getattr(shared_runner, "health_snapshot", None)
    try:
        snapshot = readiness() if callable(readiness) else (health() if callable(health) else shared_runner.snapshot())
    except Exception:
        return {}
    return snapshot if isinstance(snapshot, dict) else {}


def _strategy_state(runner):
    reader = getattr(runner,"strategy_live_state",None)
    return reader() if callable(reader) else getattr(runner,"state",None)


def _shared_runner_ready(shared_runner: Any, *, require_options: bool = False) -> bool:
    status = _shared_runner_health(shared_runner)
    return bool(getattr(shared_runner,"primary_live_ready",lambda:True)() and status.get("enabled") and (
        not require_options or status.get("initial_option_bootstrap_done")
    ))


class IVSharedRunnerSpotFeedAdapter:
    """Read NIFTY/BANKNIFTY spot ticks from SharedIndexMarketDataRunner state."""

    DEFAULT_SYMBOLS = ("NIFTY", "BANKNIFTY")

    def __init__(
        self,
        *,
        shared_runner: Any,
        clock_ns: Callable[[], int] = time_ns,
        max_spot_age_seconds: float = 5.0,
    ) -> None:
        if shared_runner is None:
            raise ValueError("shared_runner is required")
        if max_spot_age_seconds <= 0:
            raise ValueError("max_spot_age_seconds must be positive")
        self.shared_runner = shared_runner
        self.clock_ns = clock_ns
        self.max_age_ns = int(max_spot_age_seconds * 1_000_000_000)
        self._lock = RLock()
        self._last: dict[str, SpotSnapshot] = {}
        self._started = False

    def start(self, _instrument_master: Any = None, symbols=("NIFTY", "BANKNIFTY")) -> dict[str, Any]:
        selected = {str(item).strip().upper() for item in symbols}
        if selected != set(self.DEFAULT_SYMBOLS):
            raise ValueError("IV shared spot adapter is locked to NIFTY and BANKNIFTY")
        if not _shared_runner_ready(self.shared_runner):
            raise RuntimeError("SHARED_RUNNER_NOT_READY: shared index market data is not running")
        with self._lock:
            self._started = True
        self._refresh_last()
        return {
            "status": "ATTACHED",
            "source": "shared-index-market-data",
            "symbols": list(self.DEFAULT_SYMBOLS),
            "owns_subscriptions": False,
        }

    def _records(self) -> list[dict[str, Any]]:
        state = _strategy_state(self.shared_runner)
        records = getattr(state, "records_snapshot", None)
        indexed = getattr(state, "latest_records_for_instruments", None)
        if callable(indexed):
            return list(indexed("index", self.DEFAULT_SYMBOLS))
        return records() if callable(records) else []

    def _refresh_last(self) -> None:
        # Retained records are display-only while the shared transport is down.
        if not _shared_runner_ready(self.shared_runner):
            return
        updates: dict[str, SpotSnapshot] = {}
        for row in self._records():
            if str(row.get("instrument_type") or "").lower() != "index":
                continue
            symbol = str(row.get("underlying") or "").strip().upper()
            timestamp = row.get("timestamp_ns")
            source_timestamp = row.get("exchange_timestamp_ns")
            price = row.get("ltp")
            if symbol not in self.DEFAULT_SYMBOLS:
                continue
            # A local normalizer fallback is not exchange evidence. IV only
            # accepts a source timestamp explicitly supplied by the broker.
            if (
                isinstance(timestamp, bool) or not isinstance(timestamp, int) or timestamp <= 0
                or isinstance(source_timestamp, bool) or not isinstance(source_timestamp, int)
                or source_timestamp <= 0 or source_timestamp != timestamp
            ):
                continue
            if isinstance(price, bool) or not isinstance(price, (int, float)) or price <= 0:
                continue
            candidate = SpotSnapshot(float(price), timestamp, timestamp)
            previous = updates.get(symbol)
            if previous is None or timestamp > previous.timestamp_ns:
                updates[symbol] = candidate
        if updates:
            with self._lock:
                for symbol, candidate in updates.items():
                    previous = self._last.get(symbol)
                    if previous is None or candidate.timestamp_ns > previous.timestamp_ns:
                        self._last[symbol] = candidate

    def last_spot_snapshot(self, symbol: str) -> SpotSnapshot | None:
        self._refresh_last()
        with self._lock:
            return self._last.get(str(symbol).strip().upper())

    def spot_snapshot(self, symbol: str, *, now_ns: int | None = None) -> SpotSnapshot | None:
        with self._lock:
            started = self._started
        if not started or not _shared_runner_ready(self.shared_runner):
            return None
        quote = self.last_spot_snapshot(symbol)
        if quote is None:
            return None
        now = self.clock_ns() if now_ns is None else now_ns
        age = now - quote.timestamp_ns
        # Age is diagnostic only. A valid latest broker observation remains usable;
        # materially future-dated timestamps are still rejected.
        if age < -1_000_000_000:
            return None
        return quote

    def snapshot(self, *, transport_snapshot: dict[str, Any] | None = None) -> dict[str, Any]:
        runner_ready = _shared_runner_ready(self.shared_runner)
        if runner_ready:
            self._refresh_last()
        now = self.clock_ns()
        with self._lock:
            latest = dict(self._last)
            started = self._started
        spot: dict[str, Any] = {}
        fresh_count = 0
        for symbol in self.DEFAULT_SYMBOLS:
            quote = latest.get(symbol)
            age_ns = None if quote is None else now - quote.timestamp_ns
            fresh = (started and runner_ready and quote is not None and age_ns is not None
                     and -1_000_000_000 <= age_ns <= self.max_age_ns)
            if fresh:
                fresh_count += 1
            spot[symbol] = {
                "price": None if quote is None else quote.price,
                "last_price": None if quote is None else quote.price,
                "timestamp_ns": None if quote is None else quote.timestamp_ns,
                "last_trade_time": (
                    datetime.fromtimestamp(quote.timestamp_ns / 1_000_000_000, tz=timezone.utc).isoformat()
                    if quote is not None else None
                ),
                "age_ms": None if age_ns is None else round(max(0, age_ns) / 1_000_000, 2),
                "source_age_ms": None if age_ns is None else round(max(0, age_ns) / 1_000_000, 2),
                "fresh": fresh,
                "quote_status": ("LIVE" if fresh else "SHARED_RUNNER_UNAVAILABLE" if not runner_ready
                                 else "LAST_KNOWN" if quote is not None else "WAITING_FOR_TICK"),
            }
        available_count = sum(1 for symbol in self.DEFAULT_SYMBOLS if latest.get(symbol) is not None)
        status = ("STOPPED" if not started else "WAITING_FOR_SHARED_RUNNER" if not runner_ready
                  else "LIVE" if fresh_count == 2 else "PARTIAL" if fresh_count
                  else "LAST_KNOWN" if available_count == 2 else "PARTIAL_LAST_KNOWN" if available_count
                  else "WAITING_FOR_TICKS")
        return {
            "status": status,
            "source": "shared-index-market-data",
            "consumer": "iv-skew-flip-spot",
            # A valid last-known spot remains calculation-eligible. Freshness is
            # reported separately and never acts as a data-availability gate.
            "signals_allowed": started and runner_ready and available_count == 2,
            "spot": spot,
            "transport": transport_snapshot,
            "subscription_owner": "shared-index-market-data",
            "owns_subscriptions": False,
        }

    def stop(self) -> None:
        # IV OFF only detaches this reader; it never stops the shared runner.
        with self._lock:
            self._started = False


class IVSharedRunnerOptionFeedAdapter:
    """Consume the active Shared Runner window; journal replay is explicit only."""

    def __init__(
        self,
        *,
        shared_runner: Any,
        stream_id: str,
        clock_ns: Callable[[], int] = time_ns,
        max_quote_age_seconds: float = 5.0,
        journal: Any | None = None,
        observation_capacity: int = 10000,
    ) -> None:
        if shared_runner is None:
            raise ValueError("shared_runner is required")
        if journal is not None and observation_capacity < 1:
            raise ValueError("observation_capacity must be positive")
        self.shared_runner = shared_runner
        self.stream_id = str(stream_id).strip().upper()
        self.clock_ns = clock_ns
        self.max_age_ns = int(max_quote_age_seconds * 1_000_000_000)
        self.journal = journal
        self._lock = RLock()
        self._universe = None
        self._started = False
        self._oi_by_token: dict[str, int] = {}
        self._oi_timestamp_by_token: dict[str, int] = {}
        self._event_history = deque(maxlen=observation_capacity)
        self._event_keys: set[tuple[str, int]] = set()
        # One bounded cache of immutable accepted references (no DB cursors).
        # References retained here prevent Python id reuse between samples.
        self._live_reference_cache: dict[int, tuple[Any, OptionQuote | None]] = {}
        self._live_window_counts: dict[str, int] = {}
        self._live_window_unseen = 0
        self._live_window_counter_resets = 0
        self._arrival_generation: int | None = None
        self._arrival_seq: int = 0
        self._latest_record_cache: dict[str, tuple[Any, OptionQuote, int | None, int | None]] = {}
        self._cursor_overruns = 0
        self._cursor_resets = 0
        self._durable_registered = False
        self._consumer_name = f"iv-skew-flip-{self.stream_id.lower()}"
        # Fence overlapping attach/rotation/stop calls. A slow older attach
        # must never resurrect a universe after a newer attach or OFF.
        self._attachment_generation = 0
        self._runner_generation: int | None = None
        self._projection_pending: tuple[Event, tuple[OptionQuote, ...]] | None = None

    @staticmethod
    def _roster_matches(universe: Any, descriptors: tuple[Any, ...]) -> bool:
        active = {
            (str(item.key.token), str(getattr(item, "expiry", ""))[:10],
             getattr(item, "strike", None), str(getattr(item, "option_type", "")).upper(),
             getattr(item, "lot_size", None))
            for item in descriptors
            if str(getattr(item, "underlying", "")).upper() == universe.underlying
        }
        expected = {
            (str(item.token), str(item.expiry)[:10], item.strike,
             str(item.option_type).upper(), item.lot_size)
            for item in universe.contracts
        }
        return active == expected

    def attachment_matches(self, universe: Any) -> bool:
        with self._lock:
            attached = self._universe
            generation = self._attachment_generation
            if not self._started or attached is None or attached != universe:
                return False
        return self._attachment_is_current(attached, generation)

    def positioning_attachment_snapshot(self):
        """Non-blocking identity-only reader for the optional positioning export."""
        if not self._lock.acquire(blocking=False):
            return None
        try:
            return (self._started, self._runner_generation, self._attachment_generation, self._universe)
        finally:
            self._lock.release()

    def _active_descriptors(self) -> tuple[Any, ...]:
        lifecycle = getattr(self.shared_runner, "lifecycle", None)
        getter = getattr(lifecycle, "option_descriptors", None)
        return tuple(getter()) if callable(getter) else ()

    def start(self, universe: Any) -> dict[str, Any]:
        # A failed expiry/ATM rotation must never leave the previous universe
        # readable. Detach first, then validate the replacement atomically.
        with self._lock:
            self._attachment_generation += 1
            self._projection_pending = None
            generation = self._attachment_generation
            self._started = False
            self._universe = None
            self._oi_by_token.clear()
            self._oi_timestamp_by_token.clear()
            self._event_history.clear()
            self._event_keys.clear()
            self._live_reference_cache.clear()
            self._live_window_counts.clear()
            self._arrival_generation = None
            self._arrival_seq = 0
            self._latest_record_cache.clear()
            previous_registration = self._durable_registered
        if previous_registration:
            unregister = getattr(self.shared_runner, "unregister_consumer", None)
            if callable(unregister) and not unregister(self._consumer_name, timeout=5.0):
                raise RuntimeError("SHARED_RUNNER_DURABLE_CONSUMER_STOP_TIMEOUT")
            with self._lock:
                self._durable_registered = False
        if universe is None or not getattr(universe, "contracts", None):
            raise ValueError("a resolved IV option universe is required")
        if not _shared_runner_ready(self.shared_runner, require_options=True):
            raise RuntimeError("SHARED_RUNNER_NOT_READY: shared index options are not live")
        snapshotter = getattr(self.shared_runner, "strategy_option_roster_snapshot", None)
        if not callable(snapshotter):
            snapshotter = getattr(self.shared_runner, "strategy_universe_snapshot", None)
        owner_snapshot = snapshotter() if callable(snapshotter) else None
        if owner_snapshot is not None:
            if not owner_snapshot.get("enabled") or not owner_snapshot.get("initial_option_bootstrap_done"):
                raise RuntimeError("SHARED_RUNNER_NOT_READY: authoritative roster unavailable")
            descriptors = tuple(owner_snapshot["option_descriptors"])
            runner_generation = owner_snapshot["run_generation"]
        else:
            descriptors = self._active_descriptors()
            runner_generation = None
        with self._lock:
            if generation != self._attachment_generation:
                raise RuntimeError("SHARED_RUNNER_ATTACH_SUPERSEDED: a newer attach or stop operation won")
        active = {
            str(item.key.token): item
            for item in descriptors
            if str(getattr(item, "underlying", "")).upper() == universe.underlying
        }
        requested = {str(item.token) for item in universe.contracts}
        if len(requested) != len(universe.contracts):
            raise RuntimeError("SHARED_RUNNER_UNIVERSE_DUPLICATE_TOKEN: IV universe contains duplicate tokens")
        active_tokens = set(active)
        missing = requested - active_tokens
        unexpected = active_tokens - requested
        expected_count = LOCKED_OPTION_CONTRACT_COUNTS.get(str(universe.underlying).upper())
        if expected_count is None or len(requested) != expected_count:
            raise RuntimeError(
                f"SHARED_RUNNER_UNIVERSE_SIZE_MISMATCH: {universe.underlying} IV requires "
                f"{expected_count} contracts; received {len(requested)}"
            )
        if missing or unexpected:
            raise RuntimeError(
                f"SHARED_RUNNER_UNIVERSE_MISMATCH: {universe.underlying} {universe.expiry}; "
                f"{len(missing)} requested contracts are missing and {len(unexpected)} shared contracts "
                "are outside the IV universe"
            )
        mismatched = [
            token for token in requested
            if str(getattr(active[token], "expiry", ""))[:10] != str(universe.expiry)[:10]
        ]
        if mismatched:
            raise RuntimeError(
                f"SHARED_RUNNER_EXPIRY_MISMATCH: expected {universe.expiry}, "
                "shared runner has a different active expiry"
            )
        identity_mismatches = []
        for contract in universe.contracts:
            descriptor = active[str(contract.token)]
            descriptor_strike = getattr(descriptor, "strike", None)
            descriptor_side = str(getattr(descriptor, "option_type", "")).upper()
            descriptor_lot = getattr(descriptor, "lot_size", None)
            if (
                descriptor_strike is None
                or float(descriptor_strike) != float(contract.strike)
                or descriptor_side != str(contract.option_type).upper()
                or descriptor_lot is None
                or int(descriptor_lot) != int(contract.lot_size)
            ):
                identity_mismatches.append(str(contract.token))
        if identity_mismatches:
            raise RuntimeError(
                "SHARED_RUNNER_CONTRACT_IDENTITY_MISMATCH: token metadata differs "
                f"for {len(identity_mismatches)} requested contracts"
            )
        with self._lock:
            if generation != self._attachment_generation:
                raise RuntimeError("SHARED_RUNNER_ATTACH_SUPERSEDED: a newer attach or stop operation won")
            self._universe = universe
            self._runner_generation = runner_generation
            self._started = True
            self._event_history.clear()
            self._event_keys.clear()
            self._live_reference_cache.clear()
            self._live_window_counts.clear()
            self._arrival_generation = None
            self._arrival_seq = 0
            self._latest_record_cache.clear()
        durable_status = "LIVE_SHARED_RUNNER_MEMORY" if self.journal is None else "STATE_HISTORY_FALLBACK"
        if self.journal is not None:
            register = getattr(self.shared_runner, "register_durable_consumer", None)
            if not callable(register):
                with self._lock:
                    if generation == self._attachment_generation:
                        self._started = False
                        self._universe = None
                raise RuntimeError("SHARED_RUNNER_DURABLE_CONSUMER_UNAVAILABLE")
            try:
                projection_register = getattr(self.shared_runner, "register_durable_projection_consumer", None)
                contracts = {str(item.token): item for item in universe.contracts}
                predicate = lambda record: self._record_matches_universe(record, universe, generation, contracts)
                if callable(projection_register):
                    projection_register(
                        self._consumer_name,
                        lambda records, cancelled: self._on_projection_batch(records, universe, generation, cancelled),
                        self.journal, record_filter=lambda record: self._projection_matches(record, universe, generation, contracts),
                        projection_guard=lambda: self._assert_projection_current(universe, generation),
                    )
                else:
                    register(
                        self._consumer_name,
                        lambda record: self._on_durable_record(record, universe, generation),
                        self.journal, record_filter=predicate,
                    )
            except Exception:
                with self._lock:
                    if generation == self._attachment_generation:
                        self._started = False
                        self._universe = None
                raise
            with self._lock:
                self._durable_registered = True
                superseded = generation != self._attachment_generation
            if superseded:
                unregister = getattr(self.shared_runner, "unregister_consumer", None)
                if callable(unregister) and not unregister(self._consumer_name, timeout=5.0):
                    raise RuntimeError("SHARED_RUNNER_DURABLE_CONSUMER_STOP_TIMEOUT")
                with self._lock:
                    self._durable_registered = False
                raise RuntimeError("SHARED_RUNNER_ATTACH_SUPERSEDED: a newer attach or stop operation won")
            durable_status = "DURABLE_REPLAY_ATTACHED"
        if not self._attachment_is_current(universe, generation):
            with self._lock:
                if generation == self._attachment_generation:
                    self._started = False
                    self._universe = None
            raise RuntimeError("SHARED_RUNNER_ATTACH_SUPERSEDED: authoritative roster changed")
        return {
            "status": "ATTACHED",
            "consumer": self._consumer_name,
            "source": "shared-index-market-data",
            "underlying": universe.underlying,
            "expiry": universe.expiry,
            "contract_count": len(requested),
            "shared_underlying_contract_count": len(active),
            "delivery": durable_status,
            "owns_subscriptions": False,
        }

    @staticmethod
    def _record_row(record: Any) -> dict[str, Any]:
        instrument = getattr(record, "instrument", None)
        instrument_type = getattr(record, "instrument_type", None)
        option_type = getattr(record, "option_type", None)
        payload = getattr(record, "payload", None)
        row = {
            "token": str(getattr(instrument, "token", "") or ""),
            "instrument_type": getattr(instrument_type, "value", instrument_type),
            "underlying": getattr(record, "underlying", None),
            "expiry": getattr(record, "expiry", None),
            "strike": getattr(record, "strike", None),
            "option_type": getattr(option_type, "value", option_type),
            "timestamp_ns": getattr(record, "timestamp_ns", None),
            "exchange_timestamp_ns": getattr(record, "exchange_timestamp_ns", None),
            "ltp": getattr(record, "ltp", None),
            "bid": getattr(record, "bid", None),
            "ask": getattr(record, "ask", None),
            "bid_qty": getattr(record, "bid_qty", None),
            "ask_qty": getattr(record, "ask_qty", None),
            "oi": getattr(record, "oi", None),
            "volume": getattr(record, "volume", None),
        }
        if isinstance(payload, dict):
            for key in ("token", "instrument_type", "underlying", "expiry", "strike", "option_type",
                        "timestamp_ns", "exchange_timestamp_ns", "ltp", "bid", "ask", "bid_qty",
                        "ask_qty", "oi", "volume"):
                if row.get(key) is None and payload.get(key) is not None:
                    row[key] = payload[key]
        return row

    @staticmethod
    def _row_matches_contract(row, universe, contract) -> bool:
        strike = row.get("strike")
        return (
            contract is not None
            and str(row.get("instrument_type") or "").lower() == "option"
            and str(row.get("underlying") or "").upper() == universe.underlying
            and str(row.get("expiry") or "")[:10] == str(universe.expiry)[:10]
            and not isinstance(strike, bool)
            and isinstance(strike, (int, float))
            and float(strike) == float(contract.strike)
            and str(row.get("option_type") or "").upper() == str(contract.option_type).upper()
        )

    def _record_matches_universe(self, record: Any, universe: Any, generation: int, contracts=None) -> bool:
        with self._lock:
            if generation != self._attachment_generation or not self._started or self._universe is not universe:
                return False
        # Journal pages include other underlyings and instruments. Reject an
        # absent token before allocating the full row or scanning the roster.
        token = str(getattr(getattr(record, "instrument", None), "token", "") or "")
        if contracts is None:
            contracts = {str(item.token): item for item in universe.contracts}
        contract = contracts.get(token)
        if contract is None:
            return False
        return self._row_matches_contract(self._record_row(record), universe, contract)

    @staticmethod
    def _quote_from_row(row, universe, contract) -> OptionQuote:
        timestamp = row["timestamp_ns"]
        oi = row.get("oi")
        oi_valid = isinstance(oi, int) and not isinstance(oi, bool) and oi >= 0
        volume = row.get("volume")
        return OptionQuote(
            underlying=universe.underlying, expiry=universe.expiry,
            strike=float(contract.strike), option_type=str(contract.option_type).upper(),
            timestamp_ns=timestamp, token=row["token"], ltp=row.get("ltp"),
            bid=row.get("bid"), ask=row.get("ask"), bid_qty=row.get("bid_qty"), ask_qty=row.get("ask_qty"),
            oi=oi if oi_valid else None, oi_timestamp_ns=timestamp if oi_valid else None,
            volume=volume if isinstance(volume, int) and not isinstance(volume, bool) else None,
        )

    def _append_event_history_locked(self, quote: OptionQuote) -> None:
        timestamp, token = quote.timestamp_ns, quote.token
        key = (token, timestamp)
        if key in self._event_keys:
            return
        # Bounded, idempotent event history. Evict the matching key too.
        if len(self._event_history) == self._event_history.maxlen:
            evicted = self._event_history[0]
            self._event_keys.discard((str(evicted.token), int(evicted.timestamp_ns)))
        self._event_history.append(quote)
        self._event_keys.add(key)
        if quote.oi is not None and timestamp > self._oi_timestamp_by_token.get(token, 0):
            self._oi_by_token[token] = quote.oi
            self._oi_timestamp_by_token[token] = timestamp

    def _on_durable_record(self, record: Any, universe: Any, generation: int) -> None:
        with self._lock:
            if generation != self._attachment_generation or not self._started or self._universe is not universe:
                return
        row = self._record_row(record)
        contract = next((item for item in universe.contracts if str(item.token) == row["token"]), None)
        if not self._row_matches_contract(row, universe, contract):
            return
        timestamp = row.get("timestamp_ns")
        if isinstance(timestamp, bool) or not isinstance(timestamp, int) or timestamp <= 0:
            return
        quote = self._quote_from_row(row, universe, contract)
        with self._lock:
            if generation != self._attachment_generation or not self._started or self._universe is not universe:
                return
            self._append_event_history_locked(quote)

    def _assert_projection_current(self, universe, generation) -> None:
        # Check the authoritative runner roster at a page boundary, not only
        # the local adapter generation. Do not acquire the runner lock while
        # holding the adapter lock, or checkpoint a page for a retired roster.
        if not self._attachment_is_current(universe, generation):
            raise RuntimeError("IV_PROJECTION_SUPERSEDED")

    def _projection_matches(self, record, universe, generation, contracts=None) -> bool:
        # A superseded attachment is not an ordinary filtered contract. Fence
        # the page so a detach cannot advance an unmaterialized checkpoint.
        with self._lock:
            if generation != self._attachment_generation or not self._started or self._universe is not universe:
                raise RuntimeError("IV_PROJECTION_SUPERSEDED")
        matched = self._record_matches_universe(record, universe, generation, contracts)
        with self._lock:
            if generation != self._attachment_generation or not self._started or self._universe is not universe:
                raise RuntimeError("IV_PROJECTION_SUPERSEDED")
        return matched

    def _on_projection_batch(self, records, universe, generation, cancelled) -> None:
        # Validate and construct each quote once, using a page-local token map.
        # A partially invalid or superseded page must not publish a pending
        # batch; the journal remains authoritative until sampler commit + ack.
        contracts = {str(item.token): item for item in universe.contracts}
        ordered_quotes = []
        quotes = {}
        for record in records:
            if cancelled():
                raise RuntimeError("IV_PROJECTION_CANCELLED")
            with self._lock:
                if generation != self._attachment_generation or not self._started or self._universe is not universe:
                    raise RuntimeError("IV_PROJECTION_SUPERSEDED")
            row = self._record_row(record)
            contract = contracts.get(row["token"])
            if not self._row_matches_contract(row, universe, contract):
                raise RuntimeError("IV_PROJECTION_SUPERSEDED")
            timestamp = row.get("timestamp_ns")
            if isinstance(timestamp, bool) or not isinstance(timestamp, int) or timestamp <= 0:
                raise RuntimeError("IV_PROJECTION_INVALID_TIMESTAMP")
            quote = self._quote_from_row(row, universe, contract)
            ordered_quotes.append(quote)
            quotes[(quote.token, timestamp)] = quote
        ack = Event()
        with self._lock:
            if generation != self._attachment_generation or not self._started or self._universe is not universe or cancelled():
                raise RuntimeError("IV_PROJECTION_SUPERSEDED")
            for quote in ordered_quotes:
                self._append_event_history_locked(quote)
            self._projection_pending = (ack, tuple(quotes.values()))
        try:
            while not ack.wait(0.1):
                with self._lock:
                    if generation != self._attachment_generation or not self._started or cancelled():
                        raise RuntimeError("IV_PROJECTION_CANCELLED")
        finally:
            with self._lock:
                if self._projection_pending is not None and self._projection_pending[0] is ack:
                    self._projection_pending = None

    def projection_batch(self):
        with self._lock:
            pending = self._projection_pending
            universe = self._universe
            generation = self._attachment_generation
        if pending is None or pending[0].is_set() or universe is None or not self._attachment_is_current(universe, generation):
            return None
        return pending

    def acknowledge_projection(self, identity: Event) -> bool:
        with self._lock:
            if self._projection_pending is None or self._projection_pending[0] is not identity:
                return False
            identity.set()
            return True

    def resolved_universe(self):
        with self._lock:
            return self._universe

    def _attachment_is_current(self, universe: Any, generation: int) -> bool:
        with self._lock:
            if generation != self._attachment_generation or not self._started or self._universe is not universe:
                return False
            runner_generation = self._runner_generation
        # Never hold the adapter lock while acquiring the runner lifecycle lock.
        snapshotter = getattr(self.shared_runner, "strategy_option_roster_snapshot", None)
        if not callable(snapshotter):
            snapshotter = getattr(self.shared_runner, "strategy_universe_snapshot", None)
        if callable(snapshotter):
            snapshot = snapshotter()
            if (
                not snapshot.get("enabled") or not snapshot.get("initial_option_bootstrap_done")
                or snapshot.get("run_generation") != runner_generation
                or not self._roster_matches(universe, tuple(snapshot.get("option_descriptors", ())))
            ):
                return False
        with self._lock:
            return generation == self._attachment_generation and self._started and self._universe is universe

    def _latest_rows_by_token(self, universe: Any) -> dict[str, dict[str, Any]]:
        """Return one newest, identity-matched shared quote per requested token."""
        expected = {str(item.token): item for item in universe.contracts}
        latest: dict[str, dict[str, Any]] = {}
        state = _strategy_state(self.shared_runner)
        indexed = getattr(state, "latest_records_for_tokens", None)
        rows = indexed(expected, exchange="NFO", segment="NFO") if callable(indexed) else state.records_snapshot()
        for row in rows:
            token = str(row.get("token") or "")
            contract = expected.get(token)
            if contract is None or str(row.get("instrument_type") or "").lower() != "option":
                continue
            if str(row.get("underlying") or "").upper() != universe.underlying:
                continue
            if str(row.get("expiry") or "")[:10] != universe.expiry[:10]:
                continue
            timestamp = row.get("timestamp_ns")
            source_timestamp = row.get("exchange_timestamp_ns")
            strike = row.get("strike")
            side = str(row.get("option_type") or "").upper()
            if (
                isinstance(timestamp, bool) or not isinstance(timestamp, int) or timestamp <= 0
                or isinstance(source_timestamp, bool) or not isinstance(source_timestamp, int)
                or source_timestamp <= 0 or source_timestamp != timestamp
                or isinstance(strike, bool) or not isinstance(strike, (int, float))
                or float(strike) != float(contract.strike)
                or side != str(contract.option_type).upper()
            ):
                continue
            previous = latest.get(token)
            if previous is None or timestamp > previous["timestamp_ns"]:
                latest[token] = dict(row)
        return latest

    def sampling_observations(self) -> tuple[OptionQuote, ...]:
        """Use accepted live quotes, or an explicitly attached journal page.

        The sampler reads a projection page separately when explicitly attached.
        Live mode reads the bounded accepted state history, preserving delayed
        input observations plus the latest quote for every active contract.
        """
        with self._lock:
            durable = self._durable_registered
            universe, generation = self._universe, self._attachment_generation
        if durable and callable(getattr(self.shared_runner, "register_durable_projection_consumer", None)):
            return self.latest_quotes()
        history = self.observation_history()
        if self.journal is not None:
            return history
        # Native Greeks can change while an option's quote timestamp is
        # unchanged. Always include the newest state quote and carried OI.
        latest = self.latest_quotes()
        if universe is None or not self._attachment_is_current(universe, generation):
            return ()
        by_key = {(q.token, q.timestamp_ns): q for q in history}
        by_key.update({(q.token, q.timestamp_ns): q for q in latest})
        return tuple(by_key.values())

    def incremental_sampling_observations(self) -> tuple[tuple[OptionQuote, ...], tuple[OptionQuote, ...], bool]:
        """Return (new_observations, latest_quotes, is_incremental).

        Uses sequence-based incremental cursors on SharedIndexMarketDataState
        so steady-state 1s cycles process only new arrivals and changed latest
        records, while preserving delayed/out-of-order observations and native IV.
        """
        with self._lock:
            durable = self._durable_registered
            universe = self._universe
            started = self._started
            generation = self._attachment_generation
            arrival_gen = self._arrival_generation
            arrival_seq = self._arrival_seq
        if not started or universe is None or not _shared_runner_ready(self.shared_runner, require_options=True):
            return (), (), True
        if durable and callable(getattr(self.shared_runner, "register_durable_projection_consumer", None)):
            return (), self.latest_quotes(), True
        state = _strategy_state(self.shared_runner)
        inc_reader = getattr(state, "incremental_option_arrivals", None)
        if self.journal is not None or not callable(inc_reader):
            return self.sampling_observations(), (), False
        expected = {str(item.token): item for item in universe.contracts}
        delta = inc_reader(
            universe.underlying,
            expected,
            since_seq=arrival_seq,
            generation=arrival_gen,
            exchange="NFO",
            segment="NFO",
        )
        if delta.get("generation_reset"):
            with self._lock:
                if generation == self._attachment_generation and self._started and self._universe is universe:
                    self._arrival_generation = None
                    self._arrival_seq = 0
                    self._latest_record_cache.clear()
                    self._cursor_resets += 1
            delta = inc_reader(
                universe.underlying,
                expected,
                since_seq=0,
                generation=None,
                exchange="NFO",
                segment="NFO",
            )
        new_quotes: list[OptionQuote] = []
        oi_updates: dict[str, tuple[int, int]] = {}
        underlying_name = universe.underlying
        expiry_prefix = str(universe.expiry)[:10]
        for record in delta["records"]:
            if hasattr(record, "instrument") and hasattr(record, "exchange_timestamp_ns"):
                token = str(getattr(record.instrument, "token", "") or "")
                contract = expected.get(token)
                if contract is None:
                    continue
                inst_type = getattr(record.instrument_type, "value", record.instrument_type)
                opt_type = getattr(record.option_type, "value", record.option_type)
                strike = record.strike
                timestamp = record.timestamp_ns
                exch_ts = record.exchange_timestamp_ns
                if not (
                    str(inst_type or "").lower() == "option"
                    and str(record.underlying or "").upper() == underlying_name
                    and str(record.expiry or "")[:10] == expiry_prefix
                    and not isinstance(strike, bool)
                    and isinstance(strike, (int, float))
                    and float(strike) == float(contract.strike)
                    and str(opt_type or "").upper() == str(contract.option_type).upper()
                    and type(timestamp) is int
                    and timestamp > 0
                    and type(exch_ts) is int
                    and exch_ts == timestamp
                ):
                    continue
                oi = record.oi
                oi_valid = isinstance(oi, int) and not isinstance(oi, bool) and oi >= 0
                vol = record.volume
                quote = OptionQuote(
                    underlying=underlying_name,
                    expiry=universe.expiry,
                    strike=float(contract.strike),
                    option_type=str(contract.option_type).upper(),
                    timestamp_ns=timestamp,
                    token=token,
                    ltp=record.ltp,
                    bid=record.bid,
                    ask=record.ask,
                    bid_qty=record.bid_qty,
                    ask_qty=record.ask_qty,
                    oi=oi if oi_valid else None,
                    oi_timestamp_ns=timestamp if oi_valid else None,
                    volume=vol if isinstance(vol, int) and not isinstance(vol, bool) else None,
                )
            else:
                row = record.as_dict(include_payload=False)
                token = str(row.get("token") or "")
                contract = expected.get(token)
                timestamp = row.get("timestamp_ns")
                if not (
                    self._row_matches_contract(row, universe, contract)
                    and type(timestamp) is int
                    and timestamp > 0
                    and type(row.get("exchange_timestamp_ns")) is int
                    and row["exchange_timestamp_ns"] == timestamp
                ):
                    continue
                quote = self._quote_from_row(row, universe, contract)
            new_quotes.append(quote)
            if quote.oi is not None:
                prev_oi = oi_updates.get(token)
                if prev_oi is None or timestamp > prev_oi[1]:
                    oi_updates[token] = (quote.oi, timestamp)

        now = self.clock_ns()
        with self._lock:
            if generation != self._attachment_generation or not self._started or self._universe is not universe:
                return (), (), True
            latest_cache = dict(self._latest_record_cache)
            oi_by_token = dict(self._oi_by_token)
            oi_ts_by_token = dict(self._oi_timestamp_by_token)

        for token, (oi_val, oi_ts) in oi_updates.items():
            if oi_ts > oi_ts_by_token.get(token, 0):
                oi_by_token[token] = oi_val
                oi_ts_by_token[token] = oi_ts

        latest_quotes: list[OptionQuote] = []
        new_latest_cache: dict[str, tuple[Any, OptionQuote, int | None, int | None]] = {}
        for record in delta["latest_records"]:
            token = str(getattr(getattr(record, "instrument", None), "token", "") or "")
            contract = expected.get(token)
            if contract is None:
                continue
            cached = latest_cache.get(token)
            if cached is not None and cached[0] is record:
                quote = cached[1]
                timestamp = quote.timestamp_ns
                if now - timestamp < -1_000_000_000:
                    continue
                cur_oi = oi_by_token.get(token)
                cur_oi_ts = oi_ts_by_token.get(token)
                if cur_oi != cached[2] or cur_oi_ts != cached[3]:
                    quote = OptionQuote(
                        underlying=quote.underlying,
                        expiry=quote.expiry,
                        strike=quote.strike,
                        option_type=quote.option_type,
                        timestamp_ns=quote.timestamp_ns,
                        ltp=quote.ltp,
                        bid=quote.bid,
                        ask=quote.ask,
                        oi=cur_oi,
                        oi_timestamp_ns=cur_oi_ts,
                        volume=quote.volume,
                        token=quote.token,
                        bid_qty=quote.bid_qty,
                        ask_qty=quote.ask_qty,
                    )
                new_latest_cache[token] = (record, quote, cur_oi, cur_oi_ts)
                latest_quotes.append(quote)
                continue

            row = record.as_dict(include_payload=False)
            timestamp = row.get("timestamp_ns")
            if not (
                self._row_matches_contract(row, universe, contract)
                and type(timestamp) is int
                and timestamp > 0
                and type(row.get("exchange_timestamp_ns")) is int
                and row["exchange_timestamp_ns"] == timestamp
            ):
                continue
            if now - timestamp < -1_000_000_000:
                continue
            incoming_oi = row.get("oi")
            if isinstance(incoming_oi, int) and not isinstance(incoming_oi, bool) and incoming_oi >= 0:
                if timestamp > oi_ts_by_token.get(token, 0):
                    oi_by_token[token] = incoming_oi
                    oi_ts_by_token[token] = timestamp
                    oi_updates[token] = (incoming_oi, timestamp)
            cur_oi = oi_by_token.get(token)
            cur_oi_ts = oi_ts_by_token.get(token)
            quote = OptionQuote(
                underlying=universe.underlying,
                expiry=universe.expiry,
                strike=float(contract.strike),
                option_type=str(contract.option_type).upper(),
                timestamp_ns=timestamp,
                ltp=row.get("ltp"),
                bid=row.get("bid"),
                ask=row.get("ask"),
                oi=cur_oi,
                oi_timestamp_ns=cur_oi_ts,
                volume=row.get("volume") if isinstance(row.get("volume"), int) and not isinstance(row.get("volume"), bool) else None,
                token=token,
                bid_qty=row.get("bid_qty"),
                ask_qty=row.get("ask_qty"),
            )
            new_latest_cache[token] = (record, quote, cur_oi, cur_oi_ts)
            latest_quotes.append(quote)

        if not self._attachment_is_current(universe, generation):
            return (), (), True
        with self._lock:
            if generation != self._attachment_generation or not self._started or self._universe is not universe:
                return (), (), True
            same_cursor_base = (
                self._arrival_generation == arrival_gen and self._arrival_seq == arrival_seq
            )
            if self._arrival_generation != delta["generation"] or delta["seq"] >= self._arrival_seq:
                self._arrival_generation = delta["generation"]
                self._arrival_seq = delta["seq"]
                if delta.get("overrun") and same_cursor_base:
                    self._cursor_overruns += 1
                    self._live_window_unseen += int(delta.get("gap", 0) or 0)
            for token, (oi_val, oi_ts) in oi_updates.items():
                if oi_ts > self._oi_timestamp_by_token.get(token, 0):
                    self._oi_by_token[token] = oi_val
                    self._oi_timestamp_by_token[token] = oi_ts
            self._latest_record_cache = new_latest_cache
        return tuple(new_quotes), tuple(latest_quotes), True

    def _live_reference_history(self, reader, expected, universe, generation, *, counted=False):
        # Snapshot immutable references once, then convert only new identities
        # outside the shared state lock. The cache is bounded by the state's
        # existing per-token observation retention, not by session duration.
        window = reader(expected, exchange="NFO", segment="NFO")
        records, counts = window if counted else (window, {})
        with self._lock:
            previous_cache = self._live_reference_cache
            previous = dict(previous_cache)
            previous_counts = dict(self._live_window_counts)
        current = {}
        introduced = {}
        result = []
        for record in records:
            key = id(record)
            cached = previous.get(key)
            if cached is not None and cached[0] is record:
                quote = cached[1]
            else:
                if counted:
                    instrument = record.instrument.value
                    introduced[instrument] = introduced.get(instrument, 0) + 1
                row = record.as_dict(include_payload=False)
                contract = expected.get(str(row.get("token") or ""))
                timestamp = row.get("timestamp_ns")
                quote = None
                if (self._row_matches_contract(row, universe, contract)
                        and type(timestamp) is int and timestamp > 0
                        and type(row.get("exchange_timestamp_ns")) is int
                        and row["exchange_timestamp_ns"] == timestamp):
                    quote = self._quote_from_row(row, universe, contract)
            current[key] = (record, quote)
            if quote is not None:
                result.append(quote)
        if not self._attachment_is_current(universe, generation):
            return ()
        with self._lock:
            if (generation != self._attachment_generation or not self._started
                    or self._universe is not universe):
                return ()
            if self._live_reference_cache is not previous_cache:
                # A concurrent reader already installed a newer baseline.
                # Do not move the observation count backwards or double count gaps.
                return tuple(result)
            self._live_reference_cache = current
            # The first read/reattach establishes a baseline, not an inferred
            # historical gap. Counts are generation-scoped, not exchange time.
            if counted:
                for instrument, total in counts.items():
                    before = previous_counts.get(instrument)
                    if before is None:
                        continue
                    if total < before:
                        self._live_window_counter_resets += 1
                    else:
                        self._live_window_unseen += max(0, total - before - introduced.get(instrument, 0))
                self._live_window_counts = counts
        return tuple(result)

    def observation_history(self) -> tuple[OptionQuote, ...]:
        """Expose bounded accepted source events, including delayed ticks, to the sampler."""
        with self._lock:
            universe, started = self._universe, self._started
            generation = self._attachment_generation
        if not started or universe is None or not _shared_runner_ready(self.shared_runner, require_options=True):
            return ()
        expected = {str(item.token): item for item in universe.contracts}
        with self._lock:
            durable_rows = tuple(self._event_history)
        state = _strategy_state(self.shared_runner)
        live_window = getattr(state, "observation_live_window_for_tokens", None)
        if self.journal is None and callable(live_window):
            return self._live_reference_history(live_window, expected, universe, generation, counted=True)
        references = getattr(state, "observation_references_for_tokens", None)
        if self.journal is None and callable(references):
            return self._live_reference_history(references, expected, universe, generation)
        reader = getattr(state, "observation_history_for_tokens", None)
        if not callable(reader):
            return durable_rows or self.latest_quotes()
        rows = reader(expected, exchange="NFO", segment="NFO")
        result = list(durable_rows)
        durable_keys = {(str(item.token), int(item.timestamp_ns)) for item in durable_rows}
        for row in rows:
            token = str(row.get("token") or "")
            contract = expected.get(token)
            if contract is None:
                continue
            strike = row.get("strike")
            if (
                str(row.get("underlying") or "").upper() != universe.underlying
                or str(row.get("expiry") or "")[:10] != universe.expiry[:10]
                or isinstance(strike, bool)
                or not isinstance(strike, (int, float))
                or not isfinite(float(strike))
                or float(strike) != float(contract.strike)
                or str(row.get("option_type") or "").upper() != str(contract.option_type).upper()
            ):
                continue
            timestamp = row.get("timestamp_ns")
            if isinstance(timestamp, bool) or not isinstance(timestamp, int) or timestamp <= 0:
                continue
            oi = row.get("oi")
            oi_valid = isinstance(oi, int) and not isinstance(oi, bool) and oi >= 0
            if (token, timestamp) in durable_keys:
                continue
            result.append(OptionQuote(
                underlying=universe.underlying, expiry=universe.expiry,
                strike=float(contract.strike), option_type=str(contract.option_type).upper(),
                timestamp_ns=timestamp, ltp=row.get("ltp"), bid=row.get("bid"), ask=row.get("ask"),
                oi=oi if oi_valid else None, oi_timestamp_ns=timestamp if oi_valid else None,
                volume=row.get("volume") if isinstance(row.get("volume"), int) and not isinstance(row.get("volume"), bool) else None,
                token=token, bid_qty=row.get("bid_qty"), ask_qty=row.get("ask_qty"),
            ))
        if not self._attachment_is_current(universe, generation):
            return ()
        return tuple(result)

    def _capture_latest_quotes(self, *, quant_provenance=False):
        with self._lock:
            universe = self._universe
            started = self._started
            generation = self._attachment_generation
        if not started or universe is None:
            return None, ()
        if not _shared_runner_ready(self.shared_runner, require_options=True):
            return None, ()
        now = self.clock_ns()
        latest = self._latest_rows_by_token(universe)
        result = []
        for contract in universe.contracts:
            row = latest.get(str(contract.token))
            if row is None:
                continue
            timestamp = row["timestamp_ns"]
            # Do not discard a valid latest quote because it is old. The age is
            # exposed by snapshot() as telemetry, never as calculation eligibility.
            if now - timestamp < -1_000_000_000:
                continue
            token = str(contract.token)
            incoming_oi = row.get("oi")
            valid_oi = (
                isinstance(incoming_oi, int) and not isinstance(incoming_oi, bool)
                and incoming_oi >= 0
            )
            with self._lock:
                if (
                    generation != self._attachment_generation
                    or not self._started
                    or self._universe is not universe
                ):
                    return None, ()
                if valid_oi and timestamp > self._oi_timestamp_by_token.get(token, 0):
                    self._oi_by_token[token] = incoming_oi
                    self._oi_timestamp_by_token[token] = timestamp
                oi_value = self._oi_by_token.get(token)
                oi_timestamp_ns = self._oi_timestamp_by_token.get(token)
            # Only signal-input captures need advisory proof; the history/UI
            # sampling hot path and shared normalizer remain unchanged.
            depth_verified, volume_verified = (quote_provenance(row) if quant_provenance else (False, False))
            result.append(OptionQuote(
                underlying=universe.underlying,
                expiry=universe.expiry,
                strike=float(contract.strike),
                option_type=str(contract.option_type).upper(),
                timestamp_ns=timestamp,
                ltp=row.get("ltp"),
                bid=row.get("bid"),
                ask=row.get("ask"),
                oi=oi_value,
                oi_timestamp_ns=oi_timestamp_ns,
                volume=row.get("volume"),
                token=token,
                bid_qty=row.get("bid_qty"),
                ask_qty=row.get("ask_qty"),
                depth_same_level_verified=depth_verified,
                day_volume_counter_verified=volume_verified,
            ))
        if not self._attachment_is_current(universe, generation):
            return None, ()
        return universe, tuple(result)

    def latest_quotes(self) -> tuple[OptionQuote, ...]:
        _, quotes = self._capture_latest_quotes()
        return quotes

    def signal_inputs(self, *, now_ns: int | None = None):
        """Read quote coverage and calculation inputs from one roster capture.

        No UI rows, consumer diagnostics or second state lookup. Reuse the
        same generation/identity/runner checks as latest_quotes(). Age only
        describes the observation; it never removes a valid old quote.
        """
        universe, quotes = self._capture_latest_quotes(quant_provenance=True)
        if universe is None:
            return {"status": "WAITING_FOR_SHARED_RUNNER",
                    "expected_contracts": 0, "available_contracts": 0}, ()
        now = self.clock_ns() if now_ns is None else now_ns
        expected = len(universe.contracts)
        fresh = sum(-1_000_000_000 <= now-q.timestamp_ns <= self.max_age_ns
                    for q in quotes)
        status = ("LIVE" if fresh == expected else "PARTIAL" if fresh
                  else "LAST_KNOWN" if quotes else "WAITING_FOR_TICKS")
        return {"status": status, "expected_contracts": expected,
                "available_contracts": len(quotes)}, quotes

    def recover_durable_consumer(self) -> dict[str, Any]:
        """Explicitly restart a failed durable replay worker from its saved checkpoint."""
        with self._lock:
            registered = self._durable_registered
            started = self._started
            generation = self._attachment_generation
        if not registered or not started:
            return {"status": "NOT_ATTACHED", "recovered": False, "consumer": self._consumer_name}
        recover = getattr(self.shared_runner, "recover_consumer", None)
        if not callable(recover):
            return {"status": "RECOVERY_UNAVAILABLE", "recovered": False, "consumer": self._consumer_name}
        recovered = bool(recover(self._consumer_name))
        diagnostics = self._durable_consumer_diagnostics()
        with self._lock:
            still_current = generation == self._attachment_generation and self._started
        return {
            "status": "RECOVERY_STARTED" if recovered else (
                "RECOVERY_NOT_NEEDED" if diagnostics.get("status") == "RUNNING" else "RECOVERY_NOT_STARTED"
            ),
            "recovered": recovered,
            "attachment_current": still_current,
            "consumer": self._consumer_name,
            "diagnostics": diagnostics,
        }

    def _durable_consumer_diagnostics(self) -> dict[str, Any]:
        with self._lock:
            registered = self._durable_registered
            started = self._started
        if not registered:
            return {
                "status": ("LIVE_SHARED_RUNNER_MEMORY" if self.journal is None
                           else "STATE_HISTORY_FALLBACK") if started else "DETACHED",
                "registered": False,
                "historical_replay_started": False,
                "bounded_live_history": self.journal is None,
                "live_window_unseen_observations": self._live_window_unseen,
                "live_window_counter_resets": self._live_window_counter_resets,
                "cursor_overruns": self._cursor_overruns,
                "cursor_resets": self._cursor_resets,
                "arrival_sequence": self._arrival_seq,
                "durable_replay": False,
                "checkpoint_sequence": None,
                "recoveries": 0,
                "last_error": None,
            }
        reader = getattr(self.shared_runner, "consumer_snapshot", None)
        if not callable(reader):
            return {
                "status": "DIAGNOSTICS_UNAVAILABLE",
                "registered": True,
                "durable_replay": True,
                "checkpoint_sequence": None,
                "recoveries": None,
                "last_error": None,
            }
        try:
            snapshot = reader(self._consumer_name)
            consumer = snapshot.get("consumers", {}).get(self._consumer_name, {})
        except Exception as exc:
            return {
                "status": "DIAGNOSTICS_ERROR",
                "registered": True,
                "durable_replay": True,
                "checkpoint_sequence": None,
                "recoveries": None,
                "last_error": type(exc).__name__,
            }
        return {
            "status": consumer.get("status", "UNKNOWN"),
            "registered": True,
            "durable_replay": bool(consumer.get("durable_replay")),
            "worker_alive": bool(consumer.get("worker_alive")),
            "stopping": bool(consumer.get("stopping")),
            "queue_depth": consumer.get("queue_depth"),
            "in_flight": consumer.get("in_flight"),
            "processed": consumer.get("processed"),
            "errors": consumer.get("errors"),
            "recoveries": consumer.get("recoveries"),
            "checkpoint_sequence": consumer.get("checkpoint_sequence"),
            "checkpoint_mode": consumer.get("checkpoint_mode", "DELIVERY"),
            "reserved_sequence_lag": consumer.get("reserved_sequence_lag"),
            "phase": consumer.get("phase"),
            "phase_age_ns": consumer.get("phase_age_ns"),
            "projection_pending_records": consumer.get("projection_pending_records"),
            "projection_scan_pages": consumer.get("projection_scan_pages"),
            "projection_record_limit": consumer.get("projection_record_limit"),
            "last_projection_global_rows": consumer.get("last_projection_global_rows"),
            "last_projection_record_count": consumer.get("last_projection_record_count"),
            "last_projection_replay_pages": consumer.get("last_projection_replay_pages"),
            "projection_checkpoint_batches": consumer.get("projection_checkpoint_batches"),
            "last_projection_duration_ns": consumer.get("last_projection_duration_ns"),
            "max_projection_duration_ns": consumer.get("max_projection_duration_ns"),
            "commit_wakeup_registered": consumer.get("commit_wakeup_registered"),
            "commit_throttle_bypasses": consumer.get("commit_throttle_bypasses"),
            "latest_local_committed_sequence": consumer.get("latest_local_committed_sequence"),
            "filtered": consumer.get("filtered"),
            "last_error": consumer.get("last_error"),
        }

    def snapshot(self, now_ns: int | None = None) -> dict[str, Any]:
        now = self.clock_ns() if now_ns is None else now_ns
        durable_consumer = self._durable_consumer_diagnostics()
        with self._lock:
            universe = self._universe
            started = self._started
            generation = self._attachment_generation
        if universe is None:
            return {
                "status": "STOPPED" if not started else "WAITING_FOR_SHARED_RUNNER",
                "source": "shared-index-market-data", "quotes": [],
                "durable_consumer": durable_consumer,
            }
        tokens = sorted(str(item.token) for item in universe.contracts)
        if not started:
            return {
                "status": "STOPPED", "source": "shared-index-market-data",
                "underlying": universe.underlying, "expiry": universe.expiry,
                "expected_contracts": len(tokens), "fresh_contracts": 0,
                "missing_contracts": len(tokens), "missing_tokens": tokens,
                "atm_strike": universe.atm_strike, "strikes": list(universe.strikes),
                "tokens": tokens, "quotes": [], "owns_subscriptions": False,
                "durable_consumer": durable_consumer,
            }

        # This snapshot reports freshness as diagnostics only. latest_quotes()
        # supplies every valid latest identity-matched observation to consumers,
        # regardless of age; unavailable runner state remains separately gated.
        runner_ready = _shared_runner_ready(self.shared_runner, require_options=True)
        latest = self._latest_rows_by_token(universe)
        fresh_tokens = {
            token for token, row in latest.items()
            if runner_ready and -1_000_000_000 <= now - row["timestamp_ns"] <= self.max_age_ns
        }
        expected = len(tokens)
        fresh = len(fresh_tokens)
        available_tokens = set(latest)
        missing_tokens = sorted(set(tokens) - fresh_tokens)
        missing_observation_tokens = sorted(set(tokens) - available_tokens)
        display_quotes = []
        for contract in universe.contracts:
            token = str(contract.token)
            row = latest.get(token)
            if row is None:
                continue
            age_ns = now - row["timestamp_ns"]
            is_fresh = token in fresh_tokens
            display_quotes.append({
                "token": token,
                "underlying": universe.underlying,
                "expiry": universe.expiry,
                "strike": float(contract.strike),
                "option_type": str(contract.option_type).upper(),
                "timestamp_ns": row["timestamp_ns"],
                "age_ms": round(max(0, age_ns) / 1_000_000, 2),
                "fresh": is_fresh,
                "quote_status": "LIVE" if is_fresh else "LAST_KNOWN",
                "ltp": row.get("ltp"),
                "bid": row.get("bid"),
                "ask": row.get("ask"),
                "bid_qty": row.get("bid_qty"),
                "ask_qty": row.get("ask_qty"),
                "volume": row.get("volume"),
                "oi": row.get("oi"),
            })
        two_sided_quote_tokens = set()
        for token in fresh_tokens:
            row = latest[token]
            bid, ask = row.get("bid"), row.get("ask")
            if (
                isinstance(bid, (int, float)) and not isinstance(bid, bool)
                and isinstance(ask, (int, float)) and not isinstance(ask, bool)
                and isfinite(float(bid)) and isfinite(float(ask))
                and float(bid) > 0 and float(ask) >= float(bid)
            ):
                two_sided_quote_tokens.add(token)
        status = (
            "WAITING_FOR_SHARED_RUNNER" if not runner_ready
            else "LIVE" if fresh == expected
            else "PARTIAL" if fresh
            else "WAITING_FOR_TICKS" if not latest
            else "LAST_KNOWN"
        )
        if not self._attachment_is_current(universe, generation):
            return {
                "status": "STOPPED",
                "source": "shared-index-market-data",
                "quotes": [],
                "owns_subscriptions": False,
            }
        return {
            "status": status,
            "source": "shared-index-market-data",
            "underlying": universe.underlying,
            "expiry": universe.expiry,
            "expected_contracts": expected,
            "fresh_contracts": fresh,
            "available_contracts": len(available_tokens),
            "missing_contracts": len(missing_tokens),
            "missing_observation_contracts": len(missing_observation_tokens),
            "missing_observation_tokens": missing_observation_tokens,
            "two_sided_quote_contracts": len(two_sided_quote_tokens),
            "fresh_without_two_sided_quote": len(fresh_tokens - two_sided_quote_tokens),
            "quote_quality_status": "TWO_SIDED_QUOTES_AVAILABLE" if two_sided_quote_tokens else "NO_TWO_SIDED_QUOTES",
            "missing_tokens": missing_tokens,
            "atm_strike": universe.atm_strike,
            "strikes": list(universe.strikes),
            "tokens": tokens,
            "quotes": display_quotes,
            "owns_subscriptions": False,
            "durable_consumer": durable_consumer,
            "sampling_source": ("SHARED_RUNNER_MEMORY" if self.journal is None
                                else "EXPLICIT_JOURNAL_PROJECTION"),
        }

    def stop(self) -> None:
        # Fence callbacks before unregistering; IV OFF never stops shared subscriptions.
        with self._lock:
            self._attachment_generation += 1
            self._projection_pending = None
            self._started = False
            self._universe = None
            self._oi_by_token.clear()
            self._oi_timestamp_by_token.clear()
            self._event_history.clear()
            self._event_keys.clear()
            self._live_reference_cache.clear()
            self._live_window_counts.clear()
            self._arrival_generation = None
            self._arrival_seq = 0
            self._latest_record_cache.clear()
            registered = self._durable_registered
        if registered:
            unregister = getattr(self.shared_runner, "unregister_consumer", None)
            if callable(unregister) and not unregister(self._consumer_name, timeout=5.0):
                raise RuntimeError("SHARED_RUNNER_DURABLE_CONSUMER_STOP_TIMEOUT")
            with self._lock:
                self._durable_registered = False


class IVSharedRunnerFutureFeedAdapter:
    """Read the two futures already owned by SharedIndexMarketDataRunner.

    This adapter never subscribes, rotates, or stops a broker feed. It is a
    read-only consumer of the runner's existing nearest NIFTY/BANKNIFTY futures.
    """

    DEFAULT_SYMBOLS = ("NIFTY", "BANKNIFTY")

    def __init__(
        self, *, shared_runner: Any, clock_ns: Callable[[], int] = time_ns,
        max_quote_age_seconds: float = 5.0,
    ) -> None:
        if shared_runner is None:
            raise ValueError("shared_runner is required")
        if max_quote_age_seconds <= 0:
            raise ValueError("max_quote_age_seconds must be positive")
        self.shared_runner = shared_runner
        self.clock_ns = clock_ns
        self.max_age_ns = int(max_quote_age_seconds * 1_000_000_000)
        self._lock = RLock()
        self._contracts: tuple[IndexFutureContract, ...] = ()
        self._started = False

    @staticmethod
    def _expiry(value: Any) -> date | None:
        raw = str(value or "").strip().upper()
        for fmt in ("%Y-%m-%d", "%d%b%Y", "%d-%b-%Y", "%d-%b-%y"):
            try:
                return datetime.strptime(raw, fmt).date()
            except ValueError:
                continue
        return None

    def _resolve_contracts(self) -> tuple[IndexFutureContract, ...]:
        lifecycle = getattr(self.shared_runner, "lifecycle", None)
        lifecycle_state = lifecycle.snapshot() if lifecycle is not None and callable(getattr(lifecycle, "snapshot", None)) else {}
        getter = getattr(lifecycle, "future_descriptors", None)
        descriptors = tuple(getter()) if callable(getter) else ()
        if lifecycle_state.get("futures_active") is not True:
            return ()
        contracts: dict[str, IndexFutureContract] = {}
        for descriptor in descriptors:
            underlying = str(getattr(descriptor, "underlying", "")).strip().upper()
            key = getattr(descriptor, "key", None)
            token = str(getattr(key, "token", "") or "").strip()
            expiry = self._expiry(getattr(descriptor, "expiry", None))
            symbol = str(getattr(descriptor, "symbol", "") or "").strip()
            if (
                underlying not in self.DEFAULT_SYMBOLS
                or getattr(descriptor, "instrument_type", None) != "future"
                or str(getattr(descriptor, "exchange", "")).upper() != "NFO"
                or str(getattr(descriptor, "segment", "")).upper() != "NFO"
                or not token.isdigit() or int(token) <= 0
                or expiry is None or not symbol or underlying in contracts
            ):
                continue
            contracts[underlying] = IndexFutureContract(
                underlying=underlying, symbol=symbol, token=token,
                exchange="NFO", expiry=expiry,
            )
        return tuple(contracts[symbol] for symbol in self.DEFAULT_SYMBOLS if symbol in contracts)

    def start(self, _contracts: Any = ()) -> dict[str, Any]:
        selected = self._resolve_contracts()
        with self._lock:
            self._started = True
            # An empty/inactive shared roster is authoritative too: retaining
            # the previous expiry would expose a retired future during rollover.
            self._contracts = selected
            current = self._contracts
        return {
            "status": "ATTACHED" if len(current) == 2 else "PARTIAL" if current else "WAITING_FOR_SHARED_FUTURES",
            "source": "shared-index-market-data",
            "contract_count": len(current),
            "contracts": [
                {"underlying": item.underlying, "symbol": item.symbol, "token": item.token, "expiry": item.expiry.isoformat()}
                for item in current
            ],
            "owns_subscriptions": False,
        }

    def contracts(self) -> tuple[IndexFutureContract, ...]:
        selected = self._resolve_contracts()
        with self._lock:
            # Clear on an empty roster as well as replacing on a new expiry.
            self._contracts = selected
            return self._contracts

    def _latest_rows(self, contracts: tuple[IndexFutureContract, ...]) -> dict[str, dict[str, Any]]:
        expected = {item.token: item for item in contracts}
        if not expected:
            return {}
        state = _strategy_state(self.shared_runner)
        if state is None:
            return {}
        indexed = getattr(state, "latest_records_for_tokens", None)
        rows = indexed(expected, exchange="NFO", segment="NFO") if callable(indexed) else state.records_snapshot()
        latest: dict[str, dict[str, Any]] = {}
        for row in rows:
            token = str(row.get("token") or "")
            contract = expected.get(token)
            if contract is None or str(row.get("instrument_type") or "").lower() != "future":
                continue
            if str(row.get("underlying") or "").upper() != contract.underlying:
                continue
            if self._expiry(row.get("expiry")) != contract.expiry:
                continue
            timestamp = row.get("timestamp_ns")
            source_timestamp = row.get("exchange_timestamp_ns")
            price = row.get("ltp")
            if (
                isinstance(timestamp, bool) or not isinstance(timestamp, int) or timestamp <= 0
                or isinstance(source_timestamp, bool) or not isinstance(source_timestamp, int)
                or source_timestamp <= 0 or source_timestamp != timestamp
                or isinstance(price, bool) or not isinstance(price, (int, float))
                or not isfinite(float(price)) or float(price) <= 0
            ):
                continue
            previous = latest.get(token)
            if previous is None or timestamp > previous["timestamp_ns"]:
                latest[token] = dict(row)
        return latest

    def pressure_history(self, *, contracts, quotes, now_ns):
        """Read bounded accepted tape without waiting on the live-state lock.

        At most three prior distinct exchange timestamps per active future.
        Historical spot is paired causally, never with a later spot tick.
        The latest quote remains the normal snapshot authority. No broker I/O.
        """
        getter = getattr(_strategy_state(self.shared_runner), "strategy_tape_snapshot", None)
        if not callable(getter) or not quotes:
            return {}
        try:
            tape = getter(limit=16)
        except Exception:
            return {}
        if not isinstance(tape, dict):
            return {}
        result = {}
        for contract in contracts:
            latest = quotes.get(contract.token, {})
            end = latest.get("timestamp_ns")
            if type(end) is not int or not 0 < end <= now_ns:
                continue
            spots = {}
            for row in tape.get((contract.underlying, "index"), ()):
                stamp = row.timestamp_ns
                if (type(stamp) is int and 0 < stamp <= end
                        and row.exchange_timestamp_ns == stamp
                        and row.underlying == contract.underlying
                        and row.instrument_type.value == "index"
                        and row.instrument.exchange.upper() == "NSE"
                        and row.instrument.segment.upper() == "NSE"
                        and type(row.ltp) in (int, float) and isfinite(row.ltp) and row.ltp > 0):
                    spots[stamp] = row.ltp
            if not spots:
                continue
            ordered_spots = sorted(spots)
            history = {}
            for row in tape.get((contract.underlying, "future"), ()):
                stamp = row.timestamp_ns
                if (type(stamp) is not int or not 0 < stamp < end
                        or row.exchange_timestamp_ns != stamp
                        or row.underlying != contract.underlying
                        or row.instrument_type.value != "future"
                        or str(row.instrument.token) != contract.token
                        or row.instrument.exchange.upper() != "NFO"
                        or row.instrument.segment.upper() != "NFO"
                        or self._expiry(row.expiry) != contract.expiry
                        or type(row.ltp) not in (int, float) or not isfinite(row.ltp) or row.ltp <= 0):
                    continue
                # An exchange timestamp bucket uses its last accepted state.
                # Equal timestamps never manufacture elapsed time or volume rate.
                paired = next((ts for ts in reversed(ordered_spots) if ts <= stamp), None)
                if paired is None:
                    continue
                quote = {"underlying": contract.underlying, "expiry": contract.expiry.isoformat(),
                         "timestamp_ns": stamp, "price": row.ltp,
                         "volume": row.volume, "oi": row.oi, "bid": row.bid, "ask": row.ask,
                         "bid_qty": row.bid_qty, "ask_qty": row.ask_qty}
                history[stamp] = (quote, SpotSnapshot(spots[paired], paired))
            result[contract.token] = tuple(history[ts] for ts in sorted(history)[-3:])
        return result

    def snapshot(self, now_ns: int | None = None) -> dict[str, Any]:
        now = self.clock_ns() if now_ns is None else now_ns
        with self._lock:
            started = self._started
        contracts = self.contracts() if started else ()
        runner_ready = _shared_runner_ready(self.shared_runner)
        latest = self._latest_rows(contracts)
        quotes: dict[str, dict[str, Any]] = {}
        fresh_count = 0
        for contract in contracts:
            row = latest.get(contract.token)
            if row is None:
                continue
            age_ns = now - row["timestamp_ns"]
            fresh = (
                started and runner_ready and -1_000_000 <= age_ns <= self.max_age_ns
            )
            if fresh:
                fresh_count += 1
            quotes[contract.token] = {
                "underlying": contract.underlying,
                "expiry": contract.expiry.isoformat(),
                "symbol": contract.symbol,
                "price": float(row["ltp"]),
                "oi": row.get("oi") if type(row.get("oi")) is int and row["oi"] > 0 else None,
                "oi_timestamp_provenance": "QUOTE_SOURCE_ONLY",
                "volume": row.get("volume") if type(row.get("volume")) is int and row["volume"] >= 0 else None,
                "bid": row.get("bid"), "ask": row.get("ask"),
                "bid_qty": row.get("bid_qty"), "ask_qty": row.get("ask_qty"),
                "timestamp_ns": row["timestamp_ns"],
                "age_ms": round(max(0, age_ns) / 1_000_000, 2),
                "fresh": fresh,
                "status": "LIVE" if fresh else "LAST_KNOWN",
            }
        expected = len(contracts)
        status = (
            "STOPPED" if not started
            else "WAITING_FOR_SHARED_RUNNER" if not runner_ready
            else "LIVE" if expected == 2 and fresh_count == 2
            else "PARTIAL" if fresh_count
            else "LAST_KNOWN" if quotes
            else "WAITING_FOR_TICKS"
        )
        return {
            "status": status,
            "source": "shared-index-market-data",
            "consumer": "iv-skew-flip-index-futures",
            "expected_contracts": expected,
            "fresh_contracts": fresh_count,
            "quotes": quotes,
            "owns_subscriptions": False,
        }

    def stop(self) -> None:
        with self._lock:
            self._started = False
            self._contracts = ()


__all__ = ["IVSharedRunnerSpotFeedAdapter", "IVSharedRunnerOptionFeedAdapter", "IVSharedRunnerFutureFeedAdapter"]

