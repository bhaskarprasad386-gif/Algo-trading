"""Durable session references, called by a state worker, never by a feed callback.

No jobs, timers, backup or replay. The caller must supply the exchange-calendar
session identity and exact trusted active roster. Missing/incomplete session
files are unavailable; no older-file fallback and no cross-contract subtraction.
"""
from __future__ import annotations

import json
import os
from dataclasses import asdict, dataclass
from datetime import date
from pathlib import Path
from tempfile import NamedTemporaryFile
from math import isfinite

from .market_intelligence_previous_session import (
    ContractIdentity, PreviousSessionOI, PreviousSessionOIReferences,
)


@dataclass(frozen=True, slots=True)
class SessionReference:
    session_day: date
    close_ns: int
    expected_contracts: tuple[ContractIdentity, ...]
    observations: tuple[PreviousSessionOI, ...]
    # Optional explicitly observed session-level price context; do not infer
    # official reference values from the rolling 60-minute window.
    price_context: tuple[SessionPriceContext, ...] = ()
    contract_metadata: tuple[SessionContractMetadata, ...] = ()
    packet_oi_zones: tuple[SessionOIPriceZone, ...] = ()

    @property
    def complete(self) -> bool:
        return (bool(self.expected_contracts)
                and {r.contract for r in self.observations} == set(self.expected_contracts)
                and len(self.observations) == len(self.expected_contracts))


@dataclass(frozen=True, slots=True)
class SessionContractMetadata:
    contract: ContractIdentity
    symbol: str
    lot_size: int | None


@dataclass(frozen=True, slots=True)
class SessionOIPriceZone:
    contract: ContractIdentity
    low: float
    high: float
    first_ns: int
    last_ns: int
    delta: int
    provenance: str = "BROKER_PACKET_DELTA_PRICE_ASSOCIATION_NOT_PRICE_LEVEL_OI"


@dataclass(frozen=True, slots=True)
class SessionPriceContext:
    contract: ContractIdentity
    high: float
    low: float
    volume: int | None
    vwap_proxy: float | None


def _validated(reference: SessionReference) -> PreviousSessionOIReferences:
    if (type(reference.session_day) is not date or type(reference.close_ns) is not int
            or reference.close_ns <= 0 or not reference.complete
            or len(set(reference.expected_contracts)) != len(reference.expected_contracts)
            or any(r.session_close_ns != reference.close_ns for r in reference.observations)
            or (reference.contract_metadata and (
                len(reference.contract_metadata) != len(reference.expected_contracts)
                or {r.contract for r in reference.contract_metadata} != set(reference.expected_contracts)
                or any(not isinstance(r.symbol,str) or not r.symbol.strip()
                       or (r.lot_size is not None and (type(r.lot_size) is not int or r.lot_size <= 0))
                       for r in reference.contract_metadata)))
            or len(reference.packet_oi_zones)>24
            or any(z.contract not in reference.expected_contracts or z.contract.instrument_kind!="FUTURE"
                   or type(z.first_ns) is not int or type(z.last_ns) is not int
                   or not 0<z.first_ns<z.last_ns<=reference.close_ns
                   or z.last_ns-z.first_ns>60_000_000_000
                   or type(z.delta) is not int or z.delta==0
                   or not isfinite(z.low) or not isfinite(z.high) or not 0<z.low<=z.high
                   or z.provenance!="BROKER_PACKET_DELTA_PRICE_ASSOCIATION_NOT_PRICE_LEVEL_OI"
                   for z in reference.packet_oi_zones)
            or len({c.contract for c in reference.price_context}) != len(reference.price_context)
            or any(c.contract not in reference.expected_contracts
                   or type(c.high) not in (float, int) or type(c.low) not in (float, int)
                   or not isfinite(c.high) or not isfinite(c.low) or not 0 < c.low <= c.high
                   or (c.volume is not None and (type(c.volume) is not int or c.volume < 0))
                   or (c.vwap_proxy is not None and
                       (type(c.vwap_proxy) not in (float, int) or not isfinite(c.vwap_proxy)
                        or not c.low <= c.vwap_proxy <= c.high))
                   for c in reference.price_context)):
        raise ValueError("incomplete or invalid session reference")
    return PreviousSessionOIReferences({r.contract: r for r in reference.observations},
                                       expected_previous_session=reference.session_day)


class SessionReferenceStore:
    """Single-writer immutable per-session JSON; atomic rename and fsync.

    Session identity comes from the authoritative caller, not date arithmetic.
    No scanning of older days; unknown/corrupt data is explicit UNAVAILABLE.
    """
    def __init__(self, directory: Path) -> None:
        self.directory = Path(directory)

    def _path(self, session_day: date) -> Path:
        if type(session_day) is not date:
            raise ValueError("session_day must be a date")
        return self.directory / f"{session_day.isoformat()}.json"

    def finalize(self, reference: SessionReference, *, now_ns: int) -> None:
        _validated(reference)
        if type(now_ns) is not int or now_ns < reference.close_ns:
            raise ValueError("session is not closed")
        self.directory.mkdir(parents=True, exist_ok=True)
        path = self._path(reference.session_day)
        payload = asdict(reference)
        payload["schema"] = 1
        payload["session_day"] = reference.session_day.isoformat()
        for row in payload["observations"]:
            row["session_day"] = reference.session_day.isoformat()
        data = json.dumps(payload, allow_nan=False, sort_keys=True, separators=(",", ":")).encode()
        if path.exists():
            if path.read_bytes() != data and self.load(reference.session_day)!=reference:
                raise ValueError("finalized session is immutable")
            return
        temp = None
        try:
            with NamedTemporaryFile(dir=self.directory, prefix=".session-", delete=False) as out:
                temp = Path(out.name)
                out.write(data)
                out.flush()
                os.fsync(out.fileno())
            # Hard link provides no-clobber publication under competing writers.
            try:
                os.link(temp, path)
            except FileExistsError:
                if path.read_bytes() != data:
                    raise ValueError("conflicting finalized session")
            directory_fd = os.open(self.directory, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(directory_fd)
            finally:
                os.close(directory_fd)
        finally:
            if temp is not None:
                temp.unlink(missing_ok=True)

    def load(self, expected_previous_session: date) -> SessionReference | None:
        path = self._path(expected_previous_session)
        try:
            raw = json.loads(path.read_bytes())
            if raw["schema"] != 1 or raw["session_day"] != expected_previous_session.isoformat():
                return None
            contracts = tuple(ContractIdentity(**row) for row in raw["expected_contracts"])
            refs = []
            for row in raw["observations"]:
                row["contract"] = ContractIdentity(**row["contract"])
                row["session_day"] = date.fromisoformat(row["session_day"])
                refs.append(PreviousSessionOI(**row))
            contexts = []
            for row in raw["price_context"]:
                row["contract"] = ContractIdentity(**row["contract"])
                contexts.append(SessionPriceContext(**row))
            metadata = []
            for row in raw.get("contract_metadata", []):
                row["contract"] = ContractIdentity(**row["contract"])
                metadata.append(SessionContractMetadata(**row))
            zones = []
            for row in raw.get("packet_oi_zones",[]):
                row["contract"] = ContractIdentity(**row["contract"])
                zones.append(SessionOIPriceZone(**row))
            reference = SessionReference(expected_previous_session, raw["close_ns"], contracts,
                                         tuple(refs), tuple(contexts), tuple(metadata), tuple(zones))
            _validated(reference)
            return reference
        except (OSError, ValueError, TypeError, KeyError, OverflowError):
            return None

    def load_oi(self, expected_previous_session: date) -> PreviousSessionOIReferences | None:
        reference = self.load(expected_previous_session)
        return _validated(reference) if reference is not None else None


def previous_trading_session(session_day: date, *, is_session) -> date | None:
    """Resolve exactly one preceding authoritative session.

    Callback returns True/open, False/closed, or None/calendar unavailable.
    Unknown dates stop the search, rather than silently skipping them.
    """
    from datetime import timedelta
    if type(session_day) is not date or is_session(session_day) is not True:
        return None
    for offset in range(1, 32):
        candidate = session_day - timedelta(days=offset)
        result = is_session(candidate)
        if result is None:
            return None
        if result is True:
            return candidate
        if result is not False:
            return None
    return None


def nfo_session_day(day: date) -> bool | None:
    """Reuse the project's approved NFO scanner calendar (2026/27 only)."""
    from datetime import datetime, time
    from app.core.live_exchange_calendar import IST, nfo_scanner_is_open
    if type(day) is not date or day.year not in {2026, 2027}:
        return None
    return nfo_scanner_is_open(datetime.combine(day, time(12), tzinfo=IST))
