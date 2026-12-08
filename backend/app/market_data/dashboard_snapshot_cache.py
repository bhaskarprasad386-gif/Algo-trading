"""Bounded stale-while-refresh cache for read-only dashboard snapshots.

The cache is process-local by design: each ASGI worker refreshes its own snapshot,
without introducing broker sessions, shared-runner ownership, or cross-process locks.
"""
from __future__ import annotations

from copy import deepcopy
import json
from functools import wraps
from threading import Event, Lock, Thread
from time import monotonic
from typing import Any, Callable


class BoundedSnapshotCache:
    """Single-flight snapshot cache with bounded stale serving and background refresh."""

    def __init__(self, *, ttl_seconds: float, max_stale_seconds: float, wait_seconds: float = 3.0,
                 encode_http: bool = False):
        if ttl_seconds <= 0 or max_stale_seconds < ttl_seconds or wait_seconds <= 0:
            raise ValueError("invalid snapshot cache bounds")
        self.ttl_seconds = float(ttl_seconds)
        self.max_stale_seconds = float(max_stale_seconds)
        self.wait_seconds = float(wait_seconds)
        self._lock = Lock()
        self._refresh_done = Event()
        self._refresh_done.set()
        self._value: Any = None
        self._encode_http = encode_http
        self._http_prefix: bytes | None = None
        self._refreshed_at: float | None = None
        self._refreshing = False
        self._refresh_count = 0
        self._refresh_errors = 0
        self._last_refresh_error: Exception | None = None

    def _metadata(self, *, now: float, stale: bool) -> dict[str, Any]:
        refreshed_at = self._refreshed_at
        age = max(0.0, now - refreshed_at) if refreshed_at is not None else 0.0
        return {
            "age_seconds": round(age, 3),
            "stale": stale,
            "refreshing": self._refreshing,
            "refresh_count": self._refresh_count,
            "refresh_errors": self._refresh_errors,
        }

    @staticmethod
    def _copy_with_metadata(value: Any, metadata: dict[str, Any]) -> Any:
        """Copy a captured immutable-by-convention value after releasing _lock."""
        snapshot = deepcopy(value)
        if isinstance(snapshot, dict):
            snapshot["_snapshot_cache"] = metadata
        return snapshot

    @staticmethod
    def _encode_http_prefix(value: Any) -> bytes:
        # The same conversion as a FastAPI dict response, once per generation
        # instead of recursively traversing the same snapshot on the ASGI loop.
        from fastapi.encoders import jsonable_encoder
        from starlette.responses import JSONResponse

        if not isinstance(value, dict):
            raise TypeError("HTTP snapshot must be an object")
        # Cache metadata describes the particular read, not the generation.
        content = {key: item for key, item in value.items() if key != "_snapshot_cache"}
        body = JSONResponse(content=jsonable_encoder(content)).body
        # JSONResponse emits a compact object. Keep the prefix for appending
        # fresh metadata without copying/traversing its nested Python objects.
        return body[:-1] + (b"," if content else b"")

    def _refresh(self, factory: Callable[[], Any]) -> Any:
        try:
            value = factory()
            # Build the isolated published value before taking the state lock;
            # readers only ever observe a fully copied snapshot.
            snapshot = deepcopy(value)
            prefix = self._encode_http_prefix(snapshot) if self._encode_http else None
            with self._lock:
                self._value = snapshot
                self._http_prefix = prefix
                self._refreshed_at = monotonic()
                self._refresh_count += 1
                self._last_refresh_error = None
            return value
        except Exception as exc:
            with self._lock:
                self._refresh_errors += 1
                self._last_refresh_error = exc
            raise
        finally:
            with self._lock:
                self._refreshing = False
                self._refresh_done.set()

    def _start_refresh_locked(self, factory: Callable[[], Any]) -> None:
        """Start exactly one bounded worker; caller holds _lock."""
        self._refreshing = True
        self._refresh_done.clear()
        try:
            worker = Thread(
                target=self._background_refresh,
                args=(factory,),
                name="dashboard-snapshot-refresh",
                daemon=True,
            )
            worker.start()
        except Exception as exc:
            # Thread exhaustion must not leave the cache permanently marked
            # refreshing. Existing stale data remains serviceable.
            self._refreshing = False
            self._refresh_errors += 1
            self._last_refresh_error = exc
            self._refresh_done.set()
            raise

    def _background_refresh(self, factory: Callable[[], Any]) -> None:
        try:
            self._refresh(factory)
        except Exception:
            # Preserve the last known snapshot; the next request retries after
            # the stale window expires. Never let a daemon exception kill a worker.
            pass

    def clear(self) -> None:
        """Clear a quiescent cache (primarily for deterministic test isolation)."""
        with self._lock:
            if self._refreshing:
                raise RuntimeError("cannot clear a snapshot cache during refresh")
            self._value = None
            self._http_prefix = None
            self._refreshed_at = None
            self._refresh_count = 0
            self._refresh_errors = 0
            self._last_refresh_error = None
            self._refresh_done.set()

    def _get_published(self, factory: Callable[[], Any]):
        now = monotonic()
        with self._lock:
            age = None if self._refreshed_at is None else max(0.0, now - self._refreshed_at)
            if age is not None and age <= self.ttl_seconds:
                value = self._value
                prefix = self._http_prefix
                metadata = self._metadata(now=now, stale=False)
                cold_refresh = False
            else:
                has_usable_stale = (
                    self._value is not None
                    and age is not None
                    and age <= self.max_stale_seconds
                )
                if has_usable_stale:
                    if not self._refreshing:
                        try:
                            self._start_refresh_locked(factory)
                        except Exception:
                            # Stale-while-refresh is explicitly best effort.
                            pass
                    value = self._value
                    prefix = self._http_prefix
                    metadata = self._metadata(now=now, stale=True)
                    cold_refresh = False
                else:
                    value = None
                    prefix = None
                    metadata = None
                    cold_refresh = True
                    if not self._refreshing:
                        self._start_refresh_locked(factory)

        # The published cache value is never mutated after assignment. Keeping
        # a local reference makes it safe to deepcopy outside _lock while a
        # refresh atomically replaces the cache with its next complete value.
        if not cold_refresh:
            return value, prefix, metadata

        # Cold and hard-expired refreshes run off-request in one worker. A
        # slow shard scan/provider call can no longer pin a request thread
        # indefinitely; callers wait only for the configured response budget.
        finished = self._refresh_done.wait(self.wait_seconds)
        with self._lock:
            age = None if self._refreshed_at is None else max(0.0, monotonic() - self._refreshed_at)
            if self._value is not None and age is not None and age <= self.max_stale_seconds:
                value = self._value
                prefix = self._http_prefix
                metadata = self._metadata(
                    now=monotonic(), stale=age > self.ttl_seconds
                )
            else:
                value = None
                prefix = None
                metadata = None
            if value is None and finished and self._last_refresh_error is not None:
                raise self._last_refresh_error
            if value is None:
                raise TimeoutError("dashboard snapshot refresh did not finish within its bound")
        return value, prefix, metadata

    def get(self, factory: Callable[[], Any]) -> Any:
        value, _, metadata = self._get_published(factory)
        return self._copy_with_metadata(value, metadata)

    def get_http_body(self, factory: Callable[[], Any]) -> bytes:
        if not self._encode_http:
            raise RuntimeError("HTTP snapshot encoding is not enabled")
        _, prefix, metadata = self._get_published(factory)
        if prefix is None:
            raise RuntimeError("HTTP snapshot body unavailable")
        suffix = json.dumps(metadata, allow_nan=False, separators=(",", ":")).encode("utf-8")
        return prefix + b'"_snapshot_cache":' + suffix + b"}"


def cached_snapshot(*, ttl_seconds: float, max_stale_seconds: float, encode_http: bool = False):
    """Cache a no-argument read-only endpoint with one refresh at a time."""
    cache = BoundedSnapshotCache(
        ttl_seconds=ttl_seconds,
        max_stale_seconds=max_stale_seconds,
        encode_http=encode_http,
    )

    def decorate(function):
        @wraps(function)
        def wrapped(*args, **kwargs):
            return cache.get(lambda: function(*args, **kwargs))
        wrapped.snapshot_cache = cache
        if encode_http:
            wrapped.snapshot_http_body = lambda: cache.get_http_body(function)
        return wrapped

    return decorate
