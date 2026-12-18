"""Strict replay adapter capability metadata.

Adapters cannot claim historical parity merely by implementing on_event.
This contract records whether required market fields and causal provenance
are available before a strategy is eligible for a verified backtest.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class ReplayCapability:
    scanner: str
    required_fields: frozenset[str]
    required_provenance: frozenset[str]
    supports_multi_session: bool
    production_parity_verified: bool


@dataclass(frozen=True)
class CapabilityCheck:
    scanner: str
    eligible: bool
    missing_fields: tuple[str, ...]
    missing_provenance: tuple[str, ...]
    reasons: tuple[str, ...]


def check_replay_capability(
    capability: ReplayCapability, *,
    available_fields: frozenset[str],
    available_provenance: frozenset[str],
    multi_session: bool,
    require_production_parity: bool = True,
) -> CapabilityCheck:
    if not isinstance(capability, ReplayCapability):
        raise TypeError("capability declaration required")
    if not capability.scanner or not capability.required_fields:
        raise ValueError("scanner ID and required fields must be declared")
    missing_fields = tuple(sorted(capability.required_fields - available_fields))
    missing_provenance = tuple(sorted(capability.required_provenance - available_provenance))
    reasons = []
    if missing_fields:
        reasons.append("required market data missing")
    if missing_provenance:
        reasons.append("causal provenance missing")
    if multi_session and not capability.supports_multi_session:
        reasons.append("multi-session replay unsupported")
    if require_production_parity and not capability.production_parity_verified:
        reasons.append("production logic parity not verified")
    return CapabilityCheck(capability.scanner, not reasons, missing_fields,
                           missing_provenance, tuple(reasons))
