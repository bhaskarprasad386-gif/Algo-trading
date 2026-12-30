"""Pure, contract-exact previous-session OI references.

No scheduled EOD jobs, disk I/O, broker calls or live signal authority.
A caller may persist the returned immutable reference via an existing
asynchronous state lane. Near-close observations are NOT official exchange EOD.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from math import isfinite
from types import MappingProxyType
from typing import Mapping

from .market_intelligence_observation import Observation

ALLOWED_UNDERLYINGS = frozenset(("NIFTY", "BANKNIFTY"))
CLOSE_REFERENCE_MAX_AGE_NS = 5 * 60 * 1_000_000_000


@dataclass(frozen=True, slots=True)
class ContractIdentity:
    underlying: str
    exchange: str
    token: str
    expiry: str
    instrument_kind: str
    strike: float | None = None
    option_type: str | None = None

    def __post_init__(self) -> None:
        if (self.underlying not in ALLOWED_UNDERLYINGS or
                not self.exchange or not self.token or not self.expiry or
                self.instrument_kind not in {"FUTURE", "OPTION"}):
            raise ValueError("invalid contract identity")
        if self.instrument_kind == "OPTION":
            if (self.option_type not in {"CE", "PE"} or
                    self.strike is None or not isfinite(self.strike) or self.strike <= 0):
                raise ValueError("option requires strike and CE/PE side")
        elif self.strike is not None or self.option_type is not None:
            raise ValueError("future must not have option strike or side")


@dataclass(frozen=True, slots=True)
class PreviousSessionOI:
    contract: ContractIdentity
    session_day: date
    observed_at_ns: int
    session_close_ns: int
    oi: int
    price: float
    provenance: str = "NEAR_CLOSE_OBSERVED_NOT_OFFICIAL_EOD"
    volume: int | None = None


@dataclass(frozen=True, slots=True)
class OIReferenceComparison:
    status: str
    current_oi: int | None
    previous_oi: int | None
    delta: int | None
    delta_pct: float | None
    reference_observed_at_ns: int | None


def capture_near_close_reference(
    contract: ContractIdentity, session_day: date, session_close_ns: int,
    observation: Observation,
) -> PreviousSessionOI | None:
    """Only validated near-close OI becomes a reference; never infer missing OI."""
    if (not isinstance(contract, ContractIdentity)
            or not isinstance(session_day, date)
            or not isinstance(observation, Observation)
            or type(observation.timestamp_ns) is not int
            or observation.timestamp_ns <= 0
            or type(observation.price) not in (int, float)
            or not isfinite(observation.price) or observation.price <= 0
            or type(session_close_ns) is not int or session_close_ns <= 0
            or type(observation.oi) is not int or observation.oi < 0
            or type(observation.oi_timestamp_ns) is not int or observation.oi_timestamp_ns <= 0
            or observation.oi_timestamp_ns > observation.timestamp_ns
            or observation.timestamp_ns > session_close_ns
            or session_close_ns - observation.timestamp_ns > CLOSE_REFERENCE_MAX_AGE_NS
            or session_close_ns - observation.oi_timestamp_ns > CLOSE_REFERENCE_MAX_AGE_NS):
        return None
    return PreviousSessionOI(contract, session_day, observation.oi_timestamp_ns,
                             session_close_ns, observation.oi, observation.price,
                             volume=observation.volume if type(observation.volume) is int
                             and observation.volume >= 0 else None)


class PreviousSessionOIReferences:
    """Immutable snapshot of validated previous-session contract references."""

    def __init__(self, references: Mapping[ContractIdentity, PreviousSessionOI],
                 *, expected_previous_session: date):
        if not isinstance(expected_previous_session, date):
            raise ValueError("expected_previous_session must be a date")
        checked: dict[ContractIdentity, PreviousSessionOI] = {}
        for key, reference in references.items():
            if (key != reference.contract or
                    reference.session_day != expected_previous_session or
                    reference.provenance not in {"NEAR_CLOSE_OBSERVED_NOT_OFFICIAL_EOD",
                        "BROKER_PACKET_OBSERVED_OI_NOT_UPDATE_TIME"} or
                    type(reference.oi) is not int or reference.oi < 0 or
                    type(reference.price) not in (int, float) or not isfinite(reference.price)
                    or reference.price <= 0 or type(reference.session_close_ns) is not int
                    or (reference.volume is not None and
                        (type(reference.volume) is not int or reference.volume < 0)) or
                    type(reference.observed_at_ns) is not int or
                    not 0 <= reference.session_close_ns-reference.observed_at_ns <= CLOSE_REFERENCE_MAX_AGE_NS):
                raise ValueError("invalid or mismatched previous-session reference")
            checked[key] = reference
        self._references = MappingProxyType(checked)
        self.session_day = expected_previous_session

    def compare(self, contract: ContractIdentity, *, current_oi: int | None,
                current_oi_timestamp_ns: int | None, now_ns: int) -> OIReferenceComparison:
        reference = self._references.get(contract)
        if reference is None:
            return OIReferenceComparison("NO_MATCHING_PREVIOUS_CONTRACT", current_oi, None,
                                         None, None, None)
        if (type(now_ns) is not int or now_ns <= reference.session_close_ns or
                (type(current_oi_timestamp_ns) is int and
                 current_oi_timestamp_ns <= reference.session_close_ns)):
            return OIReferenceComparison("CURRENT_SESSION_NOT_AFTER_REFERENCE", None,
                                         reference.oi, None, None, reference.observed_at_ns)
        if (type(current_oi) is not int or current_oi < 0 or
                type(current_oi_timestamp_ns) is not int or
                type(now_ns) is not int or
                not 0 < current_oi_timestamp_ns <= now_ns or
                now_ns-current_oi_timestamp_ns > CLOSE_REFERENCE_MAX_AGE_NS):
            return OIReferenceComparison("CURRENT_OI_UNAVAILABLE_OR_STALE", None,
                                         reference.oi, None, None, reference.observed_at_ns)
        delta = current_oi-reference.oi
        return OIReferenceComparison("OBSERVED_COMPARISON_NOT_OFFICIAL_EOD", current_oi,
                                     reference.oi, delta,
                                     100 * delta/reference.oi if reference.oi else None,
                                     reference.observed_at_ns)

