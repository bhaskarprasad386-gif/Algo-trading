"""Bounded, thread-safe Early Impulse Pro signal history and cooldown dedupe."""
from __future__ import annotations
from collections import deque
from copy import deepcopy
from math import isfinite
from threading import RLock
from time import monotonic
from typing import Any, Mapping


class EarlyImpulseSignalStore:
    """Stores scanner signals only; no broker or paper execution side effects."""
    def __init__(self, *, max_signals: int = 300, cooldown_seconds: float = 30.0, signal_ttl_seconds: float = 300.0, confirmation_only: bool = False) -> None:
        if isinstance(max_signals, bool) or not isinstance(max_signals, int) or max_signals < 1:
            raise ValueError("max_signals must be a positive integer")
        if isinstance(cooldown_seconds, bool) or not isinstance(cooldown_seconds, (int, float)) or not isfinite(cooldown_seconds) or cooldown_seconds < 0:
            raise ValueError("cooldown_seconds must be nonnegative")
        if isinstance(signal_ttl_seconds, bool) or not isinstance(signal_ttl_seconds, (int, float)) or not isfinite(signal_ttl_seconds) or signal_ttl_seconds <= 0:
            raise ValueError("signal_ttl_seconds must be positive")
        if type(confirmation_only) is not bool:
            raise ValueError("invalid signal store policy")
        self.confirmation_only = confirmation_only
        self.max_signals, self.cooldown_seconds = max_signals, float(cooldown_seconds)
        self.signal_ttl_seconds = float(signal_ttl_seconds)
        self._lock = RLock()
        self._items: deque[dict[str, Any]] = deque(maxlen=max_signals)
        self._last_by_key: dict[tuple[Any, ...], float] = {}
        self._suppressed = 0
        self._feed_epoch: int | None = None

    @staticmethod
    def _key(signal: Mapping[str, Any]) -> tuple[Any, ...]:
        underlying = str(signal.get("underlying") or "").strip().upper()
        direction = str(signal.get("direction") or "").strip().upper()
        if not underlying or direction not in {"BUY", "SELL"}:
            raise ValueError("signal requires underlying and BUY/SELL direction")
        selection = signal.get("option_pair_selection")
        if selection is None:
            pair_identity = None
        else:
            if not isinstance(selection, Mapping):
                raise ValueError("option_pair_selection must be a mapping")
            pair_underlying = str(selection.get("underlying") or "").strip().upper()
            strike = selection.get("strike")
            expiry = str(selection.get("expiry") or "").strip()
            expiry_type = str(selection.get("expiry_type") or "").strip().upper()
            ce_key = str(selection.get("ce_key") or "").strip()
            pe_key = str(selection.get("pe_key") or "").strip()
            if (
                pair_underlying != underlying
                or isinstance(strike, bool) or not isinstance(strike, (int, float))
                or not isfinite(strike) or strike <= 0
                or not expiry or not expiry_type or not ce_key or not pe_key
                or ce_key == pe_key
            ):
                raise ValueError("option_pair_selection must identify one exact CE/PE pair")
            pair_identity = (
                pair_underlying, float(strike), expiry, expiry_type, ce_key, pe_key
            )
        # Cooldown is scoped to the selected contracts, not merely index and
        # direction. A newly rolled pair must not inherit the old pair's mute.
        return underlying, direction, pair_identity

    def begin_epoch(self, epoch: int) -> bool:
        """Advance feed generation and reset cooldowns; keep bounded signal history."""
        if isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0:
            raise ValueError("feed epoch must be a nonnegative integer")
        with self._lock:
            if self._feed_epoch is not None and epoch < self._feed_epoch:
                return False
            if epoch != self._feed_epoch:
                self._feed_epoch = epoch
                self._last_by_key.clear()
            return True


    @property
    def _cooldown_capacity(self) -> int:
        # A small multiple of history capacity bounds pair-rotation churn.
        return self.max_signals * 4

    def _prune_expired(self, now: float) -> None:
        # History TTL and cooldown are independent: removing an audit record
        # must not accidentally make its still-active cooldown reusable.
        self._items = deque(
            (item for item in self._items
             if now - float(item.get("published_at_monotonic") or 0) <= self.signal_ttl_seconds),
            maxlen=self.max_signals,
        )
        # Retire only cooldowns whose full interval has elapsed. A clock
        # regression must never prune a future-dated cooldown entry.
        if self.cooldown_seconds >= 0:
            self._last_by_key = {
                key: published_at
                for key, published_at in self._last_by_key.items()
                if now < published_at or now - published_at < self.cooldown_seconds
            }

    def publish(self, signal: Mapping[str, Any], *, now: float | None = None) -> bool:
        key = self._key(signal)
        score = signal.get("score")
        from .early_impulse_confirmation import validate_delivery_policy
        validate_delivery_policy(dict(signal), self.confirmation_only)
        if not self.confirmation_only and (isinstance(score, bool) or not isinstance(score, (int, float)) or not isfinite(score) or not 75 <= score <= 100):
            raise ValueError("signal score must be numeric 75..100")
        timestamp = monotonic() if now is None else now
        if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float)) or not isfinite(timestamp):
            raise ValueError("timestamp must be numeric")
        feed_epoch = signal.get("feed_epoch")
        if feed_epoch is not None and (isinstance(feed_epoch, bool) or not isinstance(feed_epoch, int) or feed_epoch < 0):
            raise ValueError("feed_epoch must be a nonnegative integer")
        consumer_generation = signal.get("consumer_generation")
        if consumer_generation is not None and (
            isinstance(consumer_generation, bool)
            or not isinstance(consumer_generation, int)
            or consumer_generation <= 0
            or feed_epoch is None
        ):
            raise ValueError("consumer_generation requires a positive integer and feed_epoch")
        if signal.get("option_pair_evaluation_usable") is True:
            frame_ns = signal.get("option_pair_frame_received_ns")
            if key[2] is None or isinstance(frame_ns, bool) or not isinstance(frame_ns, int) or frame_ns <= 0:
                raise ValueError("usable option-pair evaluation requires exact pair identity and frame timestamp")
        payload = deepcopy(dict(signal))
        if isinstance(payload.get("option_pair_selection"), Mapping):
            payload["option_pair_selection"] = dict(payload["option_pair_selection"])
        payload.update({"underlying": key[0], "direction": key[1], "scanner_only": True, "order_routing_enabled": False,
                        "published_at_monotonic": float(timestamp)})
        with self._lock:
            self._prune_expired(float(timestamp))
            # Epoch validation and publication are atomic with begin_epoch().
            if feed_epoch is None:
                if self._feed_epoch is not None:
                    self._suppressed += 1
                    return False
            elif self._feed_epoch is None:
                self._feed_epoch = feed_epoch
            elif feed_epoch < self._feed_epoch:
                self._suppressed += 1
                return False
            elif feed_epoch > self._feed_epoch:
                self._feed_epoch = feed_epoch
                self._last_by_key.clear()
            previous = self._last_by_key.get(key)
            if previous is not None and (timestamp < previous or timestamp - previous < self.cooldown_seconds):
                self._suppressed += 1
                return False
            # Never evict a still-active cooldown merely because history was
            # capped. Reject a new distinct key when the bounded ledger is full.
            if previous is None and len(self._last_by_key) >= self._cooldown_capacity:
                self._suppressed += 1
                return False
            self._last_by_key[key] = timestamp
            self._items.appendleft(payload)
            return True

    def snapshot(self, *, now: float | None = None) -> dict[str, Any]:
        timestamp = monotonic() if now is None else now
        if isinstance(timestamp, bool) or not isinstance(timestamp, (int, float)) or not isfinite(timestamp):
            raise ValueError("timestamp must be numeric")
        with self._lock:
            self._prune_expired(float(timestamp))
            return {"signals": deepcopy(list(self._items)), "signal_count": len(self._items),
                    "suppressed_duplicate_count": self._suppressed, "capacity": self.max_signals,
                    "feed_epoch": self._feed_epoch,
                    "cooldown_seconds": self.cooldown_seconds, "signal_ttl_seconds": self.signal_ttl_seconds,
                    "cooldown_key_count": len(self._last_by_key),
                    "cooldown_key_capacity": self._cooldown_capacity, "scanner_only": True,
                    "order_routing_enabled": False}

    def clear(self) -> None:
        with self._lock:
            self._items.clear()
            self._last_by_key.clear()
            self._suppressed = 0
            self._feed_epoch = None

