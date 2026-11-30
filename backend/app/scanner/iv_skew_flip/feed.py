"""Isolated option-quote consumer for the IV Skew / IV Flip scanner.

This adapter subscribes through the existing CommonStrategyMarketFeed. It owns
only the iv-skew-flip consumer and never opens a broker socket or places orders.
"""
from __future__ import annotations

from collections import deque
from math import isfinite
from threading import RLock
from typing import Any, Callable

from app.market_data.common_strategy_feed import CommonStrategyMarketFeed
from app.market_data.registry import InstrumentDescriptor

from .engine import OptionQuote
from .universe import ResolvedOptionUniverse


class IVSkewFlipFeedAdapter:
    """Subscribe the resolved option chain and retain the latest normalized quotes."""

    CONSUMER = "iv-skew-flip"
    MAX_QUOTE_AGE_NS = 5_000_000_000
    MAX_OI_AGE_NS = 300_000_000_000

    def __init__(
        self,
        *,
        feed: Any | None = None,
        clock_ns: Callable[[], int] | None = None,
        consumer: str | None = None,
    ) -> None:
        self.consumer = str(consumer or self.CONSUMER).strip()
        if not self.consumer:
            raise ValueError("consumer is required")
        self.feed = feed or CommonStrategyMarketFeed(self.consumer, mode=3)
        self._clock_ns = clock_ns
        self._lock = RLock()
        self._universe: ResolvedOptionUniverse | None = None
        self._quotes: dict[tuple[float, str], OptionQuote] = {}
        # Keep source events, not only the latest quote snapshot: OI can advance
        # while the exchange quote timestamp remains unchanged.
        self._observation_history: deque[OptionQuote] = deque(maxlen=50_000)
        self._observation_keys: set[tuple[str, int, int]] = set()
        self._tokens: dict[str, tuple[float, str]] = {}
        self._last_tick_ns: int | None = None
        self._started = False
        self._rejected_records = {"missing_token": 0, "invalid_timestamp": 0, "missing_provider_timestamp": 0, "unsubscribed_token": 0, "out_of_order_timestamp": 0}
        self._last_rejection_reason: str | None = None

    @staticmethod
    def _descriptor(universe: ResolvedOptionUniverse, contract: Any) -> InstrumentDescriptor:
        return CommonStrategyMarketFeed.descriptor(
            exchange=contract.exchange,
            segment=contract.exchange,
            token=contract.token,
            symbol=contract.symbol,
            instrument_type="option",
            expiry=universe.expiry,
            strike=contract.strike,
            option_type=contract.option_type,
            lot_size=contract.lot_size,
            underlying=universe.underlying,
        )

    @staticmethod
    def _number(value: Any) -> float | None:
        if value is None or isinstance(value, bool):
            return None
        try:
            result = float(value)
        except (TypeError, ValueError, OverflowError):
            return None
        from math import isfinite
        return result if isfinite(result) else None

    @staticmethod
    def _has_provider_timestamp(record: Any) -> bool:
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

    @staticmethod
    def _oi_source_timestamp_ns(record: Any, fallback_ns: int) -> int:
        payload = getattr(record, "payload", None)
        if isinstance(payload, dict):
            for name in ("oi_timestamp_ns", "open_interest_timestamp_ns"):
                value = payload.get(name)
                try:
                    parsed = int(str(value).strip()) if not isinstance(value, bool) else 0
                except (TypeError, ValueError, OverflowError):
                    parsed = 0
                if parsed > 0:
                    return parsed
        return fallback_ns

    def observation_history(self) -> tuple[OptionQuote, ...]:
        """Return bounded accepted source events in stable source/event order."""
        with self._lock:
            return tuple(sorted(
                self._observation_history,
                key=lambda item: (
                    item.timestamp_ns,
                    int(item.oi_timestamp_ns or item.timestamp_ns),
                    int(item.received_at_wall_ns or item.timestamp_ns),
                    str(item.token or ""),
                ),
            ))

    def _on_record(self, record: Any) -> None:
        timestamp_ns = getattr(record, "timestamp_ns", None)
        token = str(getattr(getattr(record, "instrument", None), "token", "") or "").strip()
        rejection = None
        if not token:
            rejection = "missing_token"
        elif not isinstance(timestamp_ns, int) or isinstance(timestamp_ns, bool) or timestamp_ns <= 0:
            rejection = "invalid_timestamp"
        elif not self._has_provider_timestamp(record):
            rejection = "missing_provider_timestamp"
        if rejection is not None:
            with self._lock:
                self._rejected_records[rejection] += 1
                self._last_rejection_reason = rejection
            return
        with self._lock:
            universe = self._universe
            # The shared registry is keyed by broker instrument identity and may
            # already hold a descriptor registered by another consumer. Its
            # strategy metadata can therefore be generic or belong to that
            # consumer. Resolve strike/side from this adapter's own subscription
            # map, never from the shared normalized descriptor.
            contract = self._tokens.get(token)
            if universe is None or contract is None:
                self._rejected_records["unsubscribed_token"] += 1
                self._last_rejection_reason = "unsubscribed_token"
                return
            strike, option_type = contract
            previous = self._quotes.get((strike, option_type))
            incoming_oi = getattr(record, "oi", None)
            valid_incoming_oi = (
                isinstance(incoming_oi, int) and not isinstance(incoming_oi, bool)
                and incoming_oi >= 0
            )
            oi_timestamp_ns = (
                self._oi_source_timestamp_ns(record, timestamp_ns)
                if valid_incoming_oi else
                (previous.oi_timestamp_ns if previous is not None else None)
            )
            if previous is not None:
                previous_event_key = (
                    previous.timestamp_ns, int(previous.oi_timestamp_ns or previous.timestamp_ns),
                    int(previous.received_at_wall_ns or previous.timestamp_ns),
                )
                incoming_event_key = (
                    timestamp_ns, int(oi_timestamp_ns or timestamp_ns),
                    int(getattr(record, "received_at_wall_ns", None) or timestamp_ns),
                )
                if incoming_event_key <= previous_event_key:
                    self._rejected_records["out_of_order_timestamp"] += 1
                    self._last_rejection_reason = "out_of_order_timestamp"
                    return
            # Fast price/depth frames may omit OI for either supported index.
            # Preserve the last actual broker OI observation and its own source
            # timestamp; a newer price tick must not make old OI look fresh.
            oi_value = (
                incoming_oi if valid_incoming_oi
                else (previous.oi if previous is not None else None)
            )
            quote = OptionQuote(
                underlying=universe.underlying,
                expiry=universe.expiry,
                strike=strike,
                option_type=option_type,
                timestamp_ns=timestamp_ns,
                ltp=self._number(getattr(record, "ltp", None)),
                bid=self._number(getattr(record, "bid", None)),
                ask=self._number(getattr(record, "ask", None)),
                oi=oi_value,
                oi_timestamp_ns=oi_timestamp_ns,
                received_at_wall_ns=getattr(record, "received_at_wall_ns", None),
                volume=getattr(record, "volume", None),
                token=token,
                bid_qty=self._number(getattr(record, "bid_qty", None)),
                ask_qty=self._number(getattr(record, "ask_qty", None)),
            )
            self._quotes[(strike, option_type)] = quote
            if valid_incoming_oi and oi_timestamp_ns is not None:
                event_key = (token, timestamp_ns, int(getattr(record, "received_at_wall_ns", None) or timestamp_ns))
                if event_key not in self._observation_keys:
                    if len(self._observation_history) == self._observation_history.maxlen:
                        evicted = self._observation_history[0]
                        self._observation_keys.discard((
                            str(evicted.token or ""), evicted.timestamp_ns,
                            int(evicted.received_at_wall_ns or evicted.timestamp_ns),
                        ))
                    self._observation_history.append(quote)
                    self._observation_keys.add(event_key)
            self._last_tick_ns = max(timestamp_ns, self._last_tick_ns or 0)

    def start(self, universe: ResolvedOptionUniverse) -> dict[str, Any]:
        """Atomically hand this consumer to a new exact-expiry option universe."""
        if not isinstance(universe, ResolvedOptionUniverse):
            raise TypeError("universe must be a ResolvedOptionUniverse")
        descriptors = tuple(self._descriptor(universe, item) for item in universe.contracts)
        expected_contracts = len(universe.strikes) * 2
        if (
            len(universe.strikes) < 3
            or len(universe.strikes) % 2 != 1
            or len(descriptors) != expected_contracts
        ):
            raise ValueError(
                "IV scanner requires a complete odd strike window with CE/PE "
                f"pairs; expected {expected_contracts} contracts for "
                f"{len(universe.strikes)} strikes, received {len(descriptors)}"
            )
        # Clear only this consumer's old tokens; other scanner consumers retain
        # shared subscriptions and the common socket remains owned by the manager.
        self.feed.stop()
        with self._lock:
            self._universe = universe
            self._quotes.clear()
            self._observation_history.clear()
            self._observation_keys.clear()
            self._tokens = {
                contract.token: (contract.strike, contract.option_type)
                for contract in universe.contracts
            }
            self._last_tick_ns = None
            self._rejected_records = {"missing_token": 0, "invalid_timestamp": 0, "missing_provider_timestamp": 0, "unsubscribed_token": 0, "out_of_order_timestamp": 0}
            self._last_rejection_reason = None
        keys = self.feed.start(descriptors, self._on_record)
        self._started = True
        return {
            "status": "SUBSCRIBED",
            "underlying": universe.underlying,
            "expiry_type": universe.expiry_type,
            "expiry": universe.expiry,
            "strike_count": len(universe.strikes),
            "contract_count": len(keys),
            "consumer": self.consumer,
        }

    def stop(self) -> None:
        """Release only the IV scanner's shared-feed consumer registration."""
        self.feed.stop()
        with self._lock:
            self._started = False
            self._quotes.clear()
            self._observation_history.clear()
            self._observation_keys.clear()
            self._tokens.clear()
            self._last_tick_ns = None

    def resolved_universe(self) -> ResolvedOptionUniverse | None:
        """Return this consumer's exact currently subscribed option universe."""
        with self._lock:
            return self._universe

    def latest_quotes(self) -> tuple[OptionQuote, ...]:
        with self._lock:
            return tuple(sorted(self._quotes.values(), key=lambda q: (q.strike, q.option_type)))

    def snapshot(self, now_ns: int | None = None) -> dict[str, Any]:
        if now_ns is None:
            if self._clock_ns is None:
                import time
                now_ns = time.time_ns()
            else:
                now_ns = self._clock_ns()
        with self._lock:
            quotes = tuple(self._quotes.values())
            universe = self._universe
            started = self._started
            last_tick = self._last_tick_ns
            rejected_records = dict(self._rejected_records)
            last_rejection_reason = self._last_rejection_reason
            subscribed_token_count = len(self._tokens)
        feed_diagnostics = None
        feed_snapshot = getattr(self.feed, "snapshot", None)
        if callable(feed_snapshot):
            try:
                raw = feed_snapshot()
                if isinstance(raw, dict):
                    diagnostic_keys = (
                        "subscriptions", "active_instruments", "socket_groups",
                        "required_socket_groups", "required_socket_group_count",
                        "missing_socket_groups", "unconnected_required_groups",
                        "max_socket_sessions", "consumers",
                        "raw_frames_received", "raw_callback_attempts",
                        "raw_callback_successes", "last_raw_frame_age_seconds",
                        "last_raw_frame_age_seconds_by_group", "ticks_received",
                        "normalized_records_emitted", "normalized_records_delivered",
                        "unmatched_frames", "exchange_mismatch_frames",
                        "missing_exchange_type_frames", "ambiguous_token_frames",
                        "missing_token_frames", "invalid_frame_types",
                        "invalid_exchange_type_frames", "missing_callback_routes",
                        "missing_descriptor_records", "normalizer_errors",
                        "last_normalizer_error", "delivery_errors",
                        "normalized_delivery_errors", "last_delivery_error",
                        "last_connect_failure", "socket_health_by_group",
                    )
                    feed_diagnostics = {key: raw[key] for key in diagnostic_keys if key in raw}
            except Exception as exc:
                feed_diagnostics = {"snapshot_error": f"{type(exc).__name__}: {exc}"}
        fresh = sum(
            1 for quote in quotes
            if 0 <= now_ns - quote.timestamp_ns <= self.MAX_QUOTE_AGE_NS
        )
        stale = len(quotes) - fresh
        expected = 0 if universe is None else len(universe.contracts)
        if not started:
            status = "STOPPED"
        elif fresh == expected and expected:
            status = "LIVE"
        elif fresh:
            status = "PARTIAL"
        elif quotes:
            status = "STALE"
        else:
            status = "WAITING_FOR_TICKS"
        contract_by_token = {} if universe is None else {
            contract.token: contract for contract in universe.contracts
        }
        live_quotes = []
        for quote in sorted(quotes, key=lambda item: (item.strike, item.option_type)):
            contract = contract_by_token.get(quote.token or "")
            age_ns = now_ns - quote.timestamp_ns
            live_quotes.append({
                "symbol": None if contract is None else contract.symbol,
                "token": quote.token,
                "strike": quote.strike,
                "option_type": quote.option_type,
                "ltp": quote.ltp,
                "bid": quote.bid,
                "bid_qty": quote.bid_qty,
                "ask": quote.ask,
                "ask_qty": quote.ask_qty,
                "mark": quote.mark,
                "oi": quote.oi,
                "oi_timestamp_ns": quote.oi_timestamp_ns,
                "oi_age_ms": (
                    round((now_ns - quote.oi_timestamp_ns) / 1_000_000, 2)
                    if quote.oi_timestamp_ns is not None and now_ns >= quote.oi_timestamp_ns
                    else None
                ),
                "oi_fresh": (
                    quote.oi is not None and quote.oi_timestamp_ns is not None
                    and 0 <= now_ns - quote.oi_timestamp_ns <= self.MAX_OI_AGE_NS
                ),
                "oi_stale": (
                    quote.oi is not None and quote.oi_timestamp_ns is not None
                    and now_ns >= quote.oi_timestamp_ns
                    and now_ns - quote.oi_timestamp_ns > self.MAX_OI_AGE_NS
                ),
                "volume": quote.volume,
                "timestamp_ns": quote.timestamp_ns,
                "age_ms": round(age_ns / 1_000_000, 2) if age_ns >= 0 else None,
                "fresh": 0 <= age_ns <= self.MAX_QUOTE_AGE_NS,
            })
        return {
            "status": status,
            "consumer": self.consumer,
            "underlying": None if universe is None else universe.underlying,
            "expiry_type": None if universe is None else universe.expiry_type,
            "expiry": None if universe is None else universe.expiry,
            "strikes": [] if universe is None else list(universe.strikes),
            "atm_strike": None if universe is None else universe.atm_strike,
            "strike_step": None if universe is None else universe.strike_step,
            "expected_contracts": expected,
            "received_contracts": len(quotes),
            "fresh_contracts": fresh,
            "stale_contracts": stale,
            "last_tick_timestamp_ns": last_tick,
            "rejected_records": rejected_records,
            "rejected_record_count": sum(rejected_records.values()),
            "last_rejection_reason": last_rejection_reason,
            "subscribed_token_count": subscribed_token_count,
            "shared_feed_diagnostics": feed_diagnostics,
            "signals_allowed": bool(expected and fresh == expected),
            "quotes": live_quotes,
        }


__all__ = ["IVSkewFlipFeedAdapter"]
