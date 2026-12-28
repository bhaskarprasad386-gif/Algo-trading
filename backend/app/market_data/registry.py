"""Shared instrument and subscription registry for the common market-data layer."""
from __future__ import annotations

from dataclasses import dataclass
from threading import RLock
from typing import Iterable

from .contracts import InstrumentKey


@dataclass(frozen=True)
class InstrumentDescriptor:
    key: InstrumentKey
    symbol: str
    instrument_type: str
    exchange: str
    segment: str
    expiry: str | None = None
    strike: float | None = None
    option_type: str | None = None
    lot_size: int | None = None
    tick_size: float | None = None
    underlying: str | None = None
    expiry_type: str | None = None

    @property
    def preferred_socket_lane(self) -> int | None:
        """Stable lane affinity for the explicitly locked NIFTY/BANKNIFTY universe.

        0 = NIFTY spot/front-expiry options; 1 = BANKNIFTY spot/monthly options;
        2 = NIFTY and BANKNIFTY index futures. Other instruments are not
        assigned to these dedicated lanes.
        """
        underlying = str(self.underlying or "").strip().upper()
        kind = str(self.instrument_type or "").strip().lower()
        exchange = str(self.exchange or "").strip().upper()
        expiry_type = str(self.expiry_type or "").strip().upper()
        expected_exchange = "NSE" if kind == "index" else "NFO" if kind in {"option", "future"} else None
        # Affinity is based on the full canonical instrument identity, not only
        # descriptive metadata. A mislabeled NSE/NFO descriptor must never pin a
        # BSE/BFO key (or a mismatched segment) to a reserved production lane.
        key_exchange = str(self.key.exchange or "").strip().upper()
        key_segment = str(self.key.segment or "").strip().upper()
        segment = str(self.segment or "").strip().upper()
        if (
            expected_exchange is None
            or exchange != expected_exchange
            or segment != expected_exchange
            or key_exchange != expected_exchange
            or key_segment != expected_exchange
        ):
            return None
        if kind == "index":
            return {"NIFTY": 0, "BANKNIFTY": 1}.get(underlying)
        if kind == "option":
            if underlying == "NIFTY" and expiry_type in {"WEEKLY", "MONTHLY"}:
                return 0
            if underlying == "BANKNIFTY" and expiry_type == "MONTHLY":
                return 1
            return None
        if kind == "future" and underlying in {"NIFTY", "BANKNIFTY"}:
            return 2
        return None


@dataclass(frozen=True)
class Subscription:
    key: InstrumentKey
    consumers: frozenset[str]
    mode: int = 1

    @property
    def ref_count(self) -> int:
        return len(self.consumers)


class InstrumentRegistry:
    """Thread-safe registry that deduplicates instruments and broker subscriptions."""

    VALID_MODES = frozenset({1, 2, 3, 4})

    def __init__(self) -> None:
        self._lock = RLock()
        self._instruments: dict[InstrumentKey, InstrumentDescriptor] = {}
        self._consumers: dict[InstrumentKey, set[str]] = {}
        self._consumer_modes: dict[InstrumentKey, dict[str, int]] = {}
        # Subscription and InstrumentKey are frozen, and consumer membership
        # is a frozenset. Reuse one immutable view until a subscription mutation.
        self._subscriptions_cache: tuple[Subscription, ...] | None = None

    @staticmethod
    def _normalize_consumer(consumer: str) -> str:
        value = str(consumer).strip()
        if not value:
            raise ValueError("consumer is required")
        return value

    @classmethod
    def _validate_mode(cls, mode: int) -> int:
        if isinstance(mode, bool) or not isinstance(mode, int) or mode not in cls.VALID_MODES:
            raise ValueError("mode must be one of 1, 2, 3 or 4")
        return mode

    def register(self, descriptor: InstrumentDescriptor) -> InstrumentKey:
        if not isinstance(descriptor, InstrumentDescriptor):
            raise TypeError("descriptor must be an InstrumentDescriptor")
        if not isinstance(descriptor.key, InstrumentKey):
            raise TypeError("descriptor.key must be an InstrumentKey")
        with self._lock:
            old = self._instruments.get(descriptor.key)
            if old is not None and old != descriptor:
                raise ValueError(f"conflicting descriptor for {descriptor.key.value}")
            self._instruments[descriptor.key] = descriptor
        return descriptor.key

    def register_many(self, descriptors: Iterable[InstrumentDescriptor]) -> int:
        """Register a batch atomically: a conflict leaves the registry unchanged."""
        batch = tuple(descriptors)
        with self._lock:
            staged = dict(self._instruments)
            for descriptor in batch:
                if not isinstance(descriptor, InstrumentDescriptor):
                    raise TypeError("descriptor must be an InstrumentDescriptor")
                if not isinstance(descriptor.key, InstrumentKey):
                    raise TypeError("descriptor.key must be an InstrumentKey")
                old = staged.get(descriptor.key)
                if old is not None and old != descriptor:
                    raise ValueError(f"conflicting descriptor for {descriptor.key.value}")
                staged[descriptor.key] = descriptor
            self._instruments = staged
        return len(batch)

    def unregister_many(self, keys: Iterable[InstrumentKey]) -> int:
        """Remove unconsumed descriptors; active consumer registrations are retained."""
        removed = 0
        with self._lock:
            for key in tuple(keys):
                if key in self._consumers:
                    continue
                if self._instruments.pop(key, None) is not None:
                    removed += 1
        return removed

    def subscribe(self, consumer: str, key: InstrumentKey, mode: int = 1) -> Subscription:
        consumer = self._normalize_consumer(consumer)
        mode = self._validate_mode(mode)
        if not isinstance(key, InstrumentKey):
            raise TypeError("key must be an InstrumentKey")
        with self._lock:
            if key not in self._instruments:
                raise KeyError(f"instrument is not registered: {key.value}")
            modes = self._consumer_modes.setdefault(key, {})
            if modes.get(consumer) != mode:
                self._subscriptions_cache = None
            self._consumers.setdefault(key, set()).add(consumer)
            modes[consumer] = mode
            return self._subscription_locked(key)

    def unsubscribe(self, consumer: str, key: InstrumentKey) -> Subscription | None:
        consumer = str(consumer).strip()
        with self._lock:
            consumers = self._consumers.get(key)
            if consumers is None:
                return None
            if consumer in consumers:
                self._subscriptions_cache = None
            consumers.discard(consumer)
            modes = self._consumer_modes.get(key)
            if modes is not None:
                modes.pop(consumer, None)
            if not consumers:
                self._consumers.pop(key, None)
                self._consumer_modes.pop(key, None)
                return None
            return self._subscription_locked(key)

    def _subscription_locked(self, key: InstrumentKey) -> Subscription:
        consumers = frozenset(self._consumers.get(key, set()))
        modes = self._consumer_modes.get(key, {})
        mode = max((modes.get(c, 1) for c in consumers), default=1)
        return Subscription(key, consumers, mode)

    def snapshot_consumer(self, consumer: str) -> dict[InstrumentKey, int]:
        """Return the exact per-instrument modes owned by one consumer."""
        consumer = self._normalize_consumer(consumer)
        with self._lock:
            return {
                key: modes[consumer]
                for key, modes in self._consumer_modes.items()
                if consumer in modes
            }

    def restore_consumer(
        self,
        consumer: str,
        subscriptions: dict[InstrumentKey, int],
    ) -> None:
        """Atomically restore one consumer without changing other owners."""
        consumer = self._normalize_consumer(consumer)
        if not isinstance(subscriptions, dict):
            raise TypeError("subscriptions must be a mapping of instrument keys to modes")
        validated: dict[InstrumentKey, int] = {}
        for key, mode in subscriptions.items():
            if not isinstance(key, InstrumentKey):
                raise TypeError("subscription snapshot keys must be InstrumentKey values")
            validated[key] = self._validate_mode(mode)
        with self._lock:
            missing = set(validated) - self._instruments.keys()
            if missing:
                raise KeyError("cannot restore subscriptions for unregistered instruments")
            # Rollback is an atomic consumer mutation, including mode changes.
            self._subscriptions_cache = None
            for key in tuple(self._consumer_modes):
                modes = self._consumer_modes[key]
                modes.pop(consumer, None)
                consumers = self._consumers.get(key)
                if consumers is not None:
                    consumers.discard(consumer)
                    if not consumers:
                        self._consumers.pop(key, None)
                        self._consumer_modes.pop(key, None)
            for key, mode in validated.items():
                self._consumers.setdefault(key, set()).add(consumer)
                self._consumer_modes.setdefault(key, {})[consumer] = mode

    def get(self, key: InstrumentKey) -> InstrumentDescriptor | None:
        with self._lock:
            return self._instruments.get(key)

    def try_get_many(self, keys: tuple[InstrumentKey, ...]) -> tuple[InstrumentDescriptor, ...] | None:
        """Skip a snapshot rather than compete with registry mutations."""
        if not self._lock.acquire(blocking=False):
            return None
        try:
            descriptors = tuple(self._instruments.get(key) for key in keys)
            if any(descriptor is None for descriptor in descriptors):
                return None
            return descriptors
        finally:
            self._lock.release()

    def subscriptions(self) -> tuple[Subscription, ...]:
        """Return the sorted immutable snapshot; rebuild only after mutation."""
        with self._lock:
            if self._subscriptions_cache is None:
                self._subscriptions_cache = tuple(
                    self._subscription_locked(k)
                    for k in sorted(self._consumers, key=lambda x: x.value)
                )
            return self._subscriptions_cache

    def active_keys(self) -> tuple[InstrumentKey, ...]:
        with self._lock:
            return tuple(sorted(self._consumers, key=lambda x: x.value))

    def broker_tokens(self, exchange: str | None = None) -> dict[str, tuple[str, ...]]:
        with self._lock:
            groups: dict[str, list[str]] = {}
            for key in self._consumers:
                if exchange and key.exchange.strip().upper() != exchange.strip().upper():
                    continue
                group = f"{key.exchange.strip()}:{key.segment.strip()}"
                groups.setdefault(group, []).append(key.token.strip())
            return {
                group: tuple(sorted(set(tokens), key=lambda x: (len(x), x)))
                for group, tokens in sorted(groups.items())
            }

    def clear_consumer(self, consumer: str) -> int:
        consumer = str(consumer).strip()
        removed = 0
        with self._lock:
            for key in list(self._consumers):
                consumers = self._consumers[key]
                if consumer in consumers:
                    self._subscriptions_cache = None
                    consumers.remove(consumer)
                    removed += 1
                    modes = self._consumer_modes.get(key)
                    if modes is not None:
                        modes.pop(consumer, None)
                    if not consumers:
                        self._consumers.pop(key, None)
                        self._consumer_modes.pop(key, None)
        return removed

