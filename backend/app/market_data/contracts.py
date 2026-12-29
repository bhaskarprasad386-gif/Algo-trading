"""Canonical strategy-neutral market-data contracts.

Batch H establishes the stable data vocabulary used by the future common
market-data manager. It does not own broker connectivity or strategy logic.
"""
from __future__ import annotations
from dataclasses import dataclass, field
from enum import Enum
from math import isfinite
from typing import Any, Mapping

class InstrumentType(str, Enum):
    EQUITY = "equity"
    INDEX = "index"
    FUTURE = "future"
    OPTION = "option"
    COMMODITY = "commodity"

class NormalizedCallbackDisposition(Enum):
    """Explicit non-delivery result from a normalized consumer callback."""

    EXACT_DUPLICATE_REJECTED = "EXACT_DUPLICATE_REJECTED"
    LANE_FENCED_REJECTED = "LANE_FENCED_REJECTED"
    ADMISSION_REJECTED = "ADMISSION_REJECTED"
    OWNER_INACTIVE_REJECTED = "OWNER_INACTIVE_REJECTED"


class OptionType(str, Enum):
    CALL = "CE"
    PUT = "PE"

@dataclass(frozen=True)
class InstrumentKey:
    """Stable identity for a tradable instrument within a broker feed."""
    exchange: str
    segment: str
    token: str

    def __post_init__(self) -> None:
        # Keep raw dataclass fields/equality/wire shape unchanged. Canonical
        # string keys are immutable: derive their normalized identity once
        # without a global cache, intern table or cached_property lock.
        if type(self.exchange) is str and type(self.segment) is str and type(self.token) is str:
            exchange, segment, token = self.exchange.strip(), self.segment.strip(), self.token.strip()
            if exchange and segment and token:
                object.__setattr__(self, "_canonical_value", f"{exchange}:{segment}:{token}")
                return
        # Preserve validation and legacy subclass/non-string behavior.
        for name, value in (("exchange", self.exchange), ("segment", self.segment), ("token", self.token)):
            if not str(value).strip():
                raise ValueError(f"{name} is required")

    @property
    def value(self) -> str:
        try:
            return self._canonical_value
        except AttributeError:
            # Older pickles and non-canonical subclasses have no cached value.
            return f"{self.exchange.strip()}:{self.segment.strip()}:{self.token.strip()}"

@dataclass(frozen=True)
class MarketDataRecord:
    """Canonical normalized snapshot/event consumed by strategy-neutral layers."""
    instrument: InstrumentKey
    symbol: str
    instrument_type: InstrumentType
    timestamp_ns: int
    exchange_timestamp_ns: int | None = None
    received_at_monotonic_ns: int | None = None
    # Positive SmartAPI quote sequence; absent for index/depth packets.
    provider_sequence_number: int | None = None
    provider_session_id: str | None = None
    timeframe: str = "1s"
    ltp: float | None = None
    bid: float | None = None
    ask: float | None = None
    bid_qty: float | None = None
    ask_qty: float | None = None
    volume: int | None = None
    oi: int | None = None
    open: float | None = None
    high: float | None = None
    low: float | None = None
    close: float | None = None
    underlying: str | None = None
    expiry: str | None = None
    strike: float | None = None
    option_type: OptionType | None = None
    lot_size: int | None = None
    tick_size: float | None = None
    payload: Mapping[str, Any] = field(default_factory=dict)
    # Local wall-clock callback identity; distinct from broker exchange time.
    received_at_wall_ns: int | None = None
    expiry_type: str | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.instrument, InstrumentKey):
            raise TypeError("instrument must be an InstrumentKey")
        if not str(self.symbol).strip():
            raise ValueError("symbol is required")
        if not isinstance(self.instrument_type, InstrumentType):
            raise TypeError("instrument_type must be an InstrumentType")
        if isinstance(self.timestamp_ns, bool) or not isinstance(self.timestamp_ns, int) or self.timestamp_ns < 0:
            raise ValueError("timestamp_ns must be a non-negative integer")
        if self.exchange_timestamp_ns is not None and (
            isinstance(self.exchange_timestamp_ns, bool)
            or not isinstance(self.exchange_timestamp_ns, int)
            or self.exchange_timestamp_ns < 0
        ):
            raise ValueError("exchange_timestamp_ns must be a non-negative integer when provided")
        if self.received_at_monotonic_ns is not None and (
            isinstance(self.received_at_monotonic_ns, bool)
            or not isinstance(self.received_at_monotonic_ns, int)
            or self.received_at_monotonic_ns < 0
        ):
            raise ValueError("received_at_monotonic_ns must be a non-negative integer when provided")
        if self.received_at_wall_ns is not None and (
            isinstance(self.received_at_wall_ns, bool)
            or not isinstance(self.received_at_wall_ns, int)
            or self.received_at_wall_ns <= 0
        ):
            raise ValueError("received_at_wall_ns must be a positive integer when provided")
        if self.provider_sequence_number is not None and (
            isinstance(self.provider_sequence_number, bool)
            or not isinstance(self.provider_sequence_number, int)
            or self.provider_sequence_number <= 0
        ):
            raise ValueError("provider_sequence_number must be a positive integer when provided")
        if self.provider_session_id is not None and not str(self.provider_session_id).strip():
            raise ValueError("provider_session_id cannot be blank when provided")
        if not str(self.timeframe).strip():
            raise ValueError("timeframe is required")
        # Direct field loads avoid 14 dynamic lookups on every construction.
        # Keep the same validation order and field-specific error messages.
        for name, value in zip(
            ("ltp", "bid", "ask", "bid_qty", "ask_qty", "high", "low", "open", "close", "strike", "tick_size"),
            (self.ltp, self.bid, self.ask, self.bid_qty, self.ask_qty, self.high,
             self.low, self.open, self.close, self.strike, self.tick_size),
        ):
            if value is not None and (not isinstance(value, (int, float)) or isinstance(value, bool) or not isfinite(float(value))):
                raise ValueError(f"{name} must be finite when provided")
        for name, value in zip(("volume", "oi", "lot_size"), (self.volume, self.oi, self.lot_size)):
            if value is not None and (not isinstance(value, int) or isinstance(value, bool) or value < 0):
                raise ValueError(f"{name} must be a non-negative integer when provided")
        if self.option_type is not None and not isinstance(self.option_type, OptionType):
            raise TypeError("option_type must be an OptionType")
        if self.instrument_type is InstrumentType.OPTION:
            if self.strike is None or self.option_type is None:
                raise ValueError("option instruments require strike and option_type")
        elif self.option_type is not None:
            raise ValueError("option_type is only valid for option instruments")
        if self.bid is not None and self.ask is not None and self.bid > self.ask:
            raise ValueError("bid cannot exceed ask")
        if self.tick_size is not None and self.tick_size <= 0:
            raise ValueError("tick_size must be positive")
        if self.lot_size is not None and self.lot_size <= 0:
            raise ValueError("lot_size must be positive")

    @property
    def identity(self) -> tuple[str, str, str, int]:
        return (self.instrument.exchange.strip(), self.instrument.segment.strip(), self.instrument.token.strip(), self.timestamp_ns)

    @property
    def is_executable_quote(self) -> bool:
        return (
            self.bid is not None and self.ask is not None
            and self.bid > 0 and self.ask > 0 and self.bid <= self.ask
        )

    def as_dict(self, *, include_payload: bool = True) -> dict[str, Any]:
        result = {
            "ask": self.ask,
            "ask_qty": self.ask_qty,
            "bid": self.bid,
            "bid_qty": self.bid_qty,
            "close": self.close,
            "exchange": self.instrument.exchange,
            "exchange_timestamp_ns": self.exchange_timestamp_ns,
            "expiry": self.expiry,
            "expiry_type": self.expiry_type,
            "high": self.high,
            "instrument_type": self.instrument_type.value,
            "lot_size": self.lot_size,
            "low": self.low,
            "ltp": self.ltp,
            "oi": self.oi,
            "open": self.open,
            "option_type": self.option_type.value if self.option_type else None,
        }
        if include_payload:
            inner = self.payload
            result["payload"] = (
                {k: inner[k] for k in sorted(inner)}
                if type(inner) is dict and len(inner) > 1
                else dict(inner)
            )
        result["provider_sequence_number"] = self.provider_sequence_number
        result["provider_session_id"] = self.provider_session_id
        result["received_at_monotonic_ns"] = self.received_at_monotonic_ns
        result["received_at_wall_ns"] = self.received_at_wall_ns
        result["segment"] = self.instrument.segment
        result["strike"] = self.strike
        result["symbol"] = self.symbol
        result["tick_size"] = self.tick_size
        result["timeframe"] = self.timeframe
        result["timestamp_ns"] = self.timestamp_ns
        result["token"] = self.instrument.token
        result["underlying"] = self.underlying
        result["volume"] = self.volume
        return result

