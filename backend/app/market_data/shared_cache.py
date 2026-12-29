"""Bounded shared market-data cache with a Redis-ready interface.

The in-process implementation stores only the latest snapshot per key. It is
deliberately bounded so live strategies cannot grow process memory by retaining
historical ticks. A future Redis backend can implement the same protocol
without changing strategy consumers.
"""
from __future__ import annotations

from collections import OrderedDict
from copy import deepcopy
from dataclasses import dataclass
import threading
import time
from typing import Any, Protocol

from app.core.config import settings
from .contracts import MarketDataRecord


_IMMUTABLE_SCALAR_TYPES = frozenset((str, int, float, bool, type(None)))


def _copy_cache_value(value: dict[str, Any]) -> dict[str, Any]:
    # Canonical normalized snapshots are flat scalar dictionaries. Retain
    # defensive deep copies for nested/mutable values or custom subclasses.
    if type(value) is dict:
        for key, item in value.items():
            if type(key) is not str or type(item) not in _IMMUTABLE_SCALAR_TYPES:
                return deepcopy(value)
        return value.copy()
    return deepcopy(value)


class MarketDataCache(Protocol):
    def put(self, key: str, value: dict[str, Any], *, timestamp_ns: int | None = None) -> None: ...
    def get(self, key: str) -> dict[str, Any] | None: ...
    def delete(self, key: str) -> bool: ...
    def clear(self) -> None: ...
    def stats(self) -> dict[str, int]: ...


@dataclass(frozen=True)
class CacheEntry:
    value: dict[str, Any]
    timestamp_ns: int
    expires_at_monotonic: float


class BoundedMarketDataCache:
    """Thread-safe latest-snapshot cache with hard entry and TTL bounds."""

    def __init__(self, *, max_entries: int = 2000, ttl_seconds: float = 15.0) -> None:
        if max_entries <= 0:
            raise ValueError("max_entries must be positive")
        if ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        self.max_entries = int(max_entries)
        self.ttl_seconds = float(ttl_seconds)
        self._lock = threading.RLock()
        self._entries: OrderedDict[str, CacheEntry] = OrderedDict()
        self._evictions = 0
        self._expired = 0
        # Conservative lower bound, not an LRU ordering assumption.
        self._next_expiry = float("inf")

    def _purge_expired_locked(self, now: float) -> None:
        if now < self._next_expiry:
            return
        expired = []
        next_expiry = float("inf")
        for key, entry in self._entries.items():
            if entry.expires_at_monotonic <= now:
                expired.append(key)
            elif entry.expires_at_monotonic < next_expiry:
                next_expiry = entry.expires_at_monotonic
        self._next_expiry = next_expiry
        for key in expired:
            self._entries.pop(key, None)
        self._expired += len(expired)

    def put(self, key: str, value: dict[str, Any], *, timestamp_ns: int | None = None, _copy: bool = True) -> None:
        key = key.strip() if type(key) is str else str(key).strip()
        if not key:
            raise ValueError("cache key is required")
        if not isinstance(value, dict):
            raise TypeError("cache value must be a dict")
        now = time.monotonic()
        timestamp = time.time_ns() if timestamp_ns is None else int(timestamp_ns)
        if timestamp < 0:
            raise ValueError("timestamp_ns cannot be negative")
        stored = _copy_cache_value(value) if _copy else value
        entry = CacheEntry(stored, timestamp, now + self.ttl_seconds)
        with self._lock:
            self._purge_expired_locked(now)
            current = self._entries.get(key)
            # Never let a delayed/out-of-order broker frame replace a newer
            # normalized snapshot for the same instrument.
            if current is not None and timestamp < current.timestamp_ns:
                return
            self._entries.pop(key, None)
            self._entries[key] = entry
            self._next_expiry = min(self._next_expiry, entry.expires_at_monotonic)
            while len(self._entries) > self.max_entries:
                self._entries.popitem(last=False)
                self._evictions += 1

    def get(self, key: str) -> dict[str, Any] | None:
        key = str(key).strip()
        if not key:
            return None
        now = time.monotonic()
        with self._lock:
            entry = self._entries.get(key)
            if entry is None:
                return None
            if entry.expires_at_monotonic <= now:
                self._entries.pop(key, None)
                self._expired += 1
                return None
            self._entries.move_to_end(key)
        # Entries are replaced, never mutated; copying this captured entry
        # outside the lock keeps a slow reader from blocking publishers.
        return _copy_cache_value(entry.value)

    def delete(self, key: str) -> bool:
        with self._lock:
            return self._entries.pop(str(key).strip(), None) is not None

    def clear(self) -> None:
        with self._lock:
            self._entries.clear()
            self._next_expiry = float("inf")

    def stats(self) -> dict[str, int]:
        with self._lock:
            self._purge_expired_locked(time.monotonic())
            return {
                "entries": len(self._entries),
                "max_entries": self.max_entries,
                "evictions": self._evictions,
                "expired": self._expired,
            }


_SHARED_CACHE = BoundedMarketDataCache(
    max_entries=settings.MARKET_DATA_CACHE_MAX_ENTRIES,
    ttl_seconds=settings.MARKET_DATA_CACHE_TTL_SECONDS,
)


def cache_key_for_instrument(instrument: Any) -> str:
    """Use the canonical exchange/segment/token identity for cache keys."""
    key = str(getattr(instrument, "value", "")).strip()
    if not key:
        raise ValueError("instrument must expose a non-empty canonical value")
    return key


def put_market_data_record(record: Any, cache: MarketDataCache | None = None) -> str:
    """Publish a normalized market-data record as a bounded latest snapshot."""
    instrument = getattr(record, "instrument", None)
    if instrument is None:
        raise TypeError("record must expose an instrument")
    key = cache_key_for_instrument(instrument)
    payload = record.as_dict(include_payload=False) if type(record) is MarketDataRecord else record.as_dict()
    if not isinstance(payload, dict):
        raise TypeError("record.as_dict() must return a dict")
    # Raw provider payload is diagnostic-only; keep the normalized fields.
    payload.pop("payload", None)
    target_cache = cache or get_shared_market_data_cache()
    if type(record) is MarketDataRecord and type(target_cache) is BoundedMarketDataCache:
        target_cache.put(key, payload, timestamp_ns=int(record.timestamp_ns), _copy=False)
    else:
        target_cache.put(key, payload, timestamp_ns=int(record.timestamp_ns))
    return key


def get_shared_market_data_cache() -> BoundedMarketDataCache:
    return _SHARED_CACHE
