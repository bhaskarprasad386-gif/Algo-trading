"""Immutable shared option-pair context for Early Impulse engine evaluation.

The context is a read-only view of one validated CE/PE pair. It carries no
broker, subscription, or order-routing behavior.
"""
from __future__ import annotations

from dataclasses import dataclass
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
) -> OptionPairContext:
    """Freeze one already-validated CE/PE pair for all five signal engines."""
    if pair is None or set(pair) != {"CE", "PE"}:
        return OptionPairContext(status=unavailable_reason, frame_received_ns=frame_received_ns)
    ce, pe = pair["CE"], pair["PE"]
    identity = (
        str(ce.get("underlying") or "").upper(),
        ce.get("strike"),
        str(ce.get("expiry") or ""),
        str(ce.get("expiry_type") or "").upper(),
    )
    pe_identity = (
        str(pe.get("underlying") or "").upper(),
        pe.get("strike"),
        str(pe.get("expiry") or ""),
        str(pe.get("expiry_type") or "").upper(),
    )
    if identity != pe_identity:
        return OptionPairContext(status="OPTION_PAIR_IDENTITY_MISMATCH", frame_received_ns=frame_received_ns)
    frozen_quotes = MappingProxyType({
        "CE": MappingProxyType(dict(ce)),
        "PE": MappingProxyType(dict(pe)),
    })
    return OptionPairContext(
        status="VALID",
        underlying=identity[0],
        strike=float(identity[1]),
        expiry=identity[2],
        expiry_type=identity[3],
        frame_received_ns=frame_received_ns,
        ce_received_ns=int(ce["received_at_monotonic_ns"]),
        pe_received_ns=int(pe["received_at_monotonic_ns"]),
        ce_exchange_ns=int(ce["exchange_timestamp_ns"]),
        pe_exchange_ns=int(pe["exchange_timestamp_ns"]),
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
