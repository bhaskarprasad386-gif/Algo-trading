"""Strict replay adapter capability metadata.

Adapters cannot claim historical parity merely by implementing on_event.
This contract records whether required market fields and causal provenance
are available before a strategy is eligible for a verified backtest.
"""
from __future__ import annotations

from dataclasses import dataclass
import re

_NAME = re.compile(r"[a-z][a-z0-9_-]{1,63}\\Z")


def _validate_names(value: object, label: str, *, nonempty: bool) -> frozenset[str]:
    if not isinstance(value, frozenset):
        raise TypeError(f"{label} must be a frozenset")
    if (nonempty and not value) or any(
        not isinstance(item, str) or not item or item.strip() != item
        for item in value
    ):
        raise ValueError(f"invalid {label}")
    return value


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
    if not isinstance(capability.scanner, str) or not _NAME.fullmatch(capability.scanner):
        raise ValueError("invalid scanner ID")
    required_fields = _validate_names(
        capability.required_fields, "required fields", nonempty=True)
    required_provenance = _validate_names(
        capability.required_provenance, "required provenance", nonempty=False)
    available_fields = _validate_names(
        available_fields, "available fields", nonempty=False)
    available_provenance = _validate_names(
        available_provenance, "available provenance", nonempty=False)
    if type(multi_session) is not bool or type(require_production_parity) is not bool:
        raise ValueError("replay eligibility flags must be booleans")
    if type(capability.supports_multi_session) is not bool or type(
        capability.production_parity_verified
    ) is not bool:
        raise ValueError("capability flags must be booleans")
    missing_fields = tuple(sorted(required_fields - available_fields))
    missing_provenance = tuple(sorted(required_provenance - available_provenance))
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
