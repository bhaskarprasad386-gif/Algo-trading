"""Parent-side pairing and bounded result handoff for isolated option analytics.

This module is opt-in infrastructure. It is not registered with the live runner
by default and does not participate in IV Skew Flip scanner calculations.
"""
from __future__ import annotations

from collections import OrderedDict
from dataclasses import dataclass
from datetime import datetime, timezone
from math import isfinite
from threading import RLock
from typing import Literal

from app.analytics.market_data_adapter import build_option_pricing_input
from app.analytics.option_pricing import OptionAnalytics, OptionPricingInput, calculate_option_analytics
from app.market_data.contracts import InstrumentType, MarketDataRecord


@dataclass(frozen=True)
class AnalyticsJob:
    underlying: str
    expiry: str
    strike: float
    option_type: str
    option_timestamp_ns: int
    spot_timestamp_ns: int
    pricing_input: OptionPricingInput
    price_source: str


@dataclass(frozen=True)
class AnalyticsResult:
    underlying: str
    expiry: str
    strike: float
    option_type: str
    option_timestamp_ns: int
    spot_timestamp_ns: int
    analytics: OptionAnalytics
    price_source: str


def calculate_analytics_job(job: AnalyticsJob) -> AnalyticsResult:
    """Pickleable process entry point; receives values, never runner/broker objects."""
    if not isinstance(job, AnalyticsJob):
        raise TypeError("job must be AnalyticsJob")
    return AnalyticsResult(
        underlying=job.underlying,
        expiry=job.expiry,
        strike=job.strike,
        option_type=job.option_type,
        option_timestamp_ns=job.option_timestamp_ns,
        spot_timestamp_ns=job.spot_timestamp_ns,
        analytics=calculate_option_analytics(job.pricing_input),
        price_source=job.price_source,
    )


class SharedRunnerAnalyticsPreparer:
    """Pair option ticks with the latest matching spot on the parent consumer lane.

    There is deliberately no quote-age cutoff. Source timestamps are retained
    in each job so downstream consumers can assess timestamp separation.
    Price source and annual risk-free rate must be selected explicitly.
    An option received before its spot is skipped; a later option tick retries
    pairing using the then-latest spot without changing scanner behavior.
    """

    def __init__(
        self,
        *,
        option_price_source: Literal["ltp", "mid"],
        risk_free_rate: float,
        dividend_yield: float = 0.0,
    ) -> None:
        if option_price_source not in {"ltp", "mid"}:
            raise ValueError("option_price_source must be explicitly 'ltp' or 'mid'")
        for name, value in (("risk_free_rate", risk_free_rate), ("dividend_yield", dividend_yield)):
            if isinstance(value, bool) or not isinstance(value, (int, float)) or not isfinite(float(value)):
                raise ValueError(f"{name} must be a finite annual decimal rate")
        self.option_price_source = option_price_source
        self.risk_free_rate = float(risk_free_rate)
        self.dividend_yield = float(dividend_yield)
        self._spots: dict[str, MarketDataRecord] = {}
        self._lock = RLock()

    def __call__(self, record: MarketDataRecord) -> AnalyticsJob | None:
        if not isinstance(record, MarketDataRecord):
            raise TypeError("record must be MarketDataRecord")
        if record.instrument_type is InstrumentType.INDEX:
            symbol = record.symbol.strip().upper()
            if symbol in {"NIFTY", "BANKNIFTY"}:
                with self._lock:
                    previous = self._spots.get(symbol)
                    # Delayed broker frames must not roll the cached spot backwards.
                    if previous is None or record.timestamp_ns >= previous.timestamp_ns:
                        self._spots[symbol] = record
            return None
        if record.instrument_type is not InstrumentType.OPTION:
            return None
        underlying = str(record.underlying or "").strip().upper()
        if underlying not in {"NIFTY", "BANKNIFTY"}:
            return None
        with self._lock:
            spot = self._spots.get(underlying)
        if spot is None:
            return None
        if self.option_price_source == "ltp":
            price = record.ltp
        else:
            if not record.is_executable_quote:
                return None
            price = (float(record.bid) + float(record.ask)) / 2.0
        if price is None or price <= 0:
            return None
        valuation_time = datetime.fromtimestamp(record.timestamp_ns / 1_000_000_000, tz=timezone.utc)
        try:
            pricing_input = build_option_pricing_input(
                record,
                spot,
                option_price=float(price),
                risk_free_rate=self.risk_free_rate,
                valuation_time=valuation_time,
                dividend_yield=self.dividend_yield,
            )
        except (TypeError, ValueError, OverflowError):
            # Bad/incomplete observations must not poison the at-least-once lane.
            return None
        return AnalyticsJob(
            underlying=underlying,
            expiry=record.expiry or "",
            strike=float(record.strike),
            option_type=record.option_type.value,
            option_timestamp_ns=record.timestamp_ns,
            spot_timestamp_ns=spot.timestamp_ns,
            pricing_input=pricing_input,
            price_source=self.option_price_source,
        )


class BoundedAnalyticsResultStore:
    """Thread-safe bounded latest-result store keyed by option coordinates."""

    def __init__(self, *, max_entries: int = 4096) -> None:
        if isinstance(max_entries, bool) or not isinstance(max_entries, int) or max_entries < 1:
            raise ValueError("max_entries must be a positive integer")
        self.max_entries = max_entries
        self._lock = RLock()
        self._items: OrderedDict[tuple[str, str, float, str], AnalyticsResult] = OrderedDict()

    @staticmethod
    def _key(result: AnalyticsResult) -> tuple[str, str, float, str]:
        return (result.underlying, result.expiry, result.strike, result.option_type)

    def put(self, result: AnalyticsResult) -> None:
        if not isinstance(result, AnalyticsResult):
            raise TypeError("result must be AnalyticsResult")
        key = self._key(result)
        with self._lock:
            previous = self._items.get(key)
            if previous is not None and result.option_timestamp_ns < previous.option_timestamp_ns:
                return
            self._items[key] = result
            self._items.move_to_end(key)
            while len(self._items) > self.max_entries:
                self._items.popitem(last=False)

    def get(self, underlying: str, expiry: str, strike: float, option_type: str) -> AnalyticsResult | None:
        key = (underlying.strip().upper(), expiry, float(strike), option_type.upper())
        with self._lock:
            result = self._items.get(key)
            if result is not None:
                self._items.move_to_end(key)
            return result

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return {"entries": len(self._items), "capacity": self.max_entries}


__all__ = [
    "AnalyticsJob",
    "AnalyticsResult",
    "BoundedAnalyticsResultStore",
    "SharedRunnerAnalyticsPreparer",
    "calculate_analytics_job",
    "register_shared_runner_analytics",
]


def register_shared_runner_analytics(
    runner,
    *,
    executor,
    option_price_source: Literal["ltp", "mid"],
    risk_free_rate: float,
    dividend_yield: float = 0.0,
    capacity: int = 256,
    result_capacity: int = 4096,
) -> BoundedAnalyticsResultStore:
    """Explicitly attach analytics as a process-isolated read-only consumer.

    Call only after the runner has been constructed with the same configured
    analytics executor. This helper never changes scanner registration.
    """
    if getattr(runner, "_consumer_hub", None) is None:
        raise ValueError("runner must expose its Shared Runner consumer hub")
    if getattr(runner._consumer_hub, "_analytics_executor", None) is not executor:
        raise ValueError("runner and registration must use the same analytics executor")
    preparer = SharedRunnerAnalyticsPreparer(
        option_price_source=option_price_source,
        risk_free_rate=risk_free_rate,
        dividend_yield=dividend_yield,
    )
    results = BoundedAnalyticsResultStore(max_entries=result_capacity)
    runner.register_consumer(
        "model_iv_analytics",
        calculate_analytics_job,
        capacity=capacity,
        process_isolated=True,
        prepare_callback=preparer,
        result_callback=results.put,
    )
    return results

