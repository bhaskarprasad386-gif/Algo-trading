"""Immutable shared option-pair context for Early Impulse engine evaluation.

The context is a read-only view of one validated CE/PE pair. It carries no
broker, subscription, or order-routing behavior.
"""
from __future__ import annotations

from dataclasses import dataclass
from math import isfinite
from types import MappingProxyType
from typing import Any, Mapping


@dataclass(frozen=True)
class OptionPairContext:
    status: str
    underlying: str | None = None
    strike: float | None = None
    expiry: str | None = None
    expiry_type: str | None = None
    frame_received_ns: int | None = None
    ce_received_ns: int | None = None
    pe_received_ns: int | None = None
    ce_exchange_ns: int | None = None
    pe_exchange_ns: int | None = None
    quotes: Mapping[str, Mapping[str, Any]] | None = None

    @property
    def available(self) -> bool:
        return self.status == "VALID"


def build_option_pair_context(
    pair: Mapping[str, Mapping[str, Any]] | None,
    *,
    frame_received_ns: int | None,
    unavailable_reason: str = "OPTION_PAIR_UNAVAILABLE",
    timestamps_required: bool = True,
) -> OptionPairContext:
    """Freeze one already-validated CE/PE pair for all five signal engines."""
    def unavailable(status: str) -> OptionPairContext:
        safe_frame = (
            frame_received_ns
            if isinstance(frame_received_ns, int)
            and not isinstance(frame_received_ns, bool)
            and frame_received_ns > 0
            else None
        )
        return OptionPairContext(status=status, frame_received_ns=safe_frame)

    if not isinstance(pair, Mapping) or set(pair) != {"CE", "PE"}:
        return unavailable(unavailable_reason)
    ce, pe = pair["CE"], pair["PE"]
    if not isinstance(ce, Mapping) or not isinstance(pe, Mapping):
        return unavailable("OPTION_PAIR_INVALID_CONTEXT")

    underlying = str(ce.get("underlying") or "").strip().upper()
    strike = ce.get("strike")
    expiry = str(ce.get("expiry") or "").strip()
    expiry_type = str(ce.get("expiry_type") or "").strip().upper()
    pe_identity = (
        str(pe.get("underlying") or "").strip().upper(),
        pe.get("strike"),
        str(pe.get("expiry") or "").strip(),
        str(pe.get("expiry_type") or "").strip().upper(),
    )
    if (
        underlying not in {"NIFTY", "BANKNIFTY"}
        or isinstance(strike, bool) or not isinstance(strike, (int, float))
        or not isfinite(strike) or strike <= 0
        or not expiry or not expiry_type
        or (underlying, strike, expiry, expiry_type) != pe_identity
    ):
        return unavailable("OPTION_PAIR_IDENTITY_MISMATCH")

    timestamps = (
        ce.get("received_at_monotonic_ns"),
        pe.get("received_at_monotonic_ns"),
        ce.get("exchange_timestamp_ns"),
        pe.get("exchange_timestamp_ns"),
    )
    if timestamps_required and any(
        isinstance(value, bool) or not isinstance(value, int) or value <= 0
        for value in timestamps
    ):
        return unavailable("OPTION_PAIR_INVALID_TIMESTAMP")
    if timestamps_required and frame_received_ns is not None and (
        isinstance(frame_received_ns, bool)
        or not isinstance(frame_received_ns, int)
        or frame_received_ns <= 0
    ):
        return unavailable("OPTION_PAIR_INVALID_FRAME_TIMESTAMP")

    timestamps = tuple(v if type(v) is int and v > 0 else None for v in timestamps)
    if type(frame_received_ns) is not int or frame_received_ns <= 0:
        frame_received_ns = None

    def freeze(value: Any) -> Any:
        """Recursively detach and freeze mutable quote payload containers."""
        if isinstance(value, Mapping):
            return MappingProxyType({key: freeze(item) for key, item in value.items()})
        if isinstance(value, (list, tuple)):
            return tuple(freeze(item) for item in value)
        if isinstance(value, (set, frozenset)):
            return frozenset(freeze(item) for item in value)
        return value

    frozen_quotes = freeze({"CE": ce, "PE": pe})
    return OptionPairContext(
        status="VALID",
        underlying=underlying,
        strike=float(strike),
        expiry=expiry,
        expiry_type=expiry_type,
        frame_received_ns=frame_received_ns,
        ce_received_ns=timestamps[0],
        pe_received_ns=timestamps[1],
        ce_exchange_ns=timestamps[2],
        pe_exchange_ns=timestamps[3],
        quotes=frozen_quotes,
    )


def option_context_diagnostics(context: OptionPairContext) -> dict[str, Any]:
    """Return serialization-safe provenance shared by each engine."""
    return {
        "status": context.status,
        "available": context.available,
        "underlying": context.underlying,
        "strike": context.strike,
        "expiry": context.expiry,
        "expiry_type": context.expiry_type,
        "frame_received_ns": context.frame_received_ns,
        "ce_received_ns": context.ce_received_ns,
        "pe_received_ns": context.pe_received_ns,
        "ce_exchange_ns": context.ce_exchange_ns,
        "pe_exchange_ns": context.pe_exchange_ns,
    }

