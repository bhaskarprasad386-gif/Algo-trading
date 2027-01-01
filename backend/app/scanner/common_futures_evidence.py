"""Pure, bounded futures evidence. No network, wall-clock or trade decisions.

One lane per contract/provider generation/session; caller owns canonical ordering,
historical recovery and lane replacement. Older source observations are explicitly
non-forward, not age-rejected. Do not feed historical corrections as live alerts.
All flow/depletion metrics are quote-derived proxies, not aggressor trade truth.
"""
from dataclasses import dataclass
from math import isfinite

NS = 1_000_000_000
SYMBOLS = frozenset(("NIFTY", "BANKNIFTY"))
LIMIT = 10**15


def _number(value, *, positive=False):
    if type(value) not in (float, int) or abs(value) > LIMIT or not isfinite(value):
        return None
    return float(value) if (value > 0 if positive else value >= 0) else None


def _counter(value):
    return value if type(value) is int and 0 <= value <= LIMIT else None


@dataclass(frozen=True, slots=True)
class LaneIdentity:
    underlying: str
    contract: str
    expiry: str
    provider_session: str
    generation: str
    trading_session: str

    def __post_init__(self):
        if self.underlying not in SYMBOLS or not all(
            isinstance(v, str) and 0 < len(v) <= 256 and v.strip()
            for v in (self.contract, self.expiry, self.provider_session,
                      self.generation, self.trading_session)
        ):
            raise ValueError("Invalid futures lane identity")


@dataclass(frozen=True, slots=True)
class Observation:
    identity: LaneIdentity
    sequence: int
    source_ns: int
    price: float
    volume: int | None = None
    oi: int | None = None
    bid: float | None = None
    ask: float | None = None
    bid_qty: float | None = None
    ask_qty: float | None = None
    # Caller supplies same-session causal as-of spot, never a future spot tick.
    spot: float | None = None
    spot_source_ns: int | None = None


@dataclass(frozen=True, slots=True)
class Evidence:
    status: str
    sequence: int
    source_ns: int
    price: float | None = None
    price_delta: float | None = None
    volume_status: str = "UNAVAILABLE"
    volume_delta: int | None = None
    volume_rate: float | None = None
    volume_rate_ratio: float | None = None
    oi_delta: int | None = None
    oi_price_delta: float | None = None
    oi_interval_start_ns: int | None = None
    positioning: str | None = None
    spread: float | None = None
    spread_bps: float | None = None
    spread_delta: float | None = None
    book_imbalance: float | None = None
    microprice_displacement: float | None = None
    normalized_ofi: float | None = None
    ask_depletion: float | None = None
    bid_depletion: float | None = None
    ask_refill: float | None = None
    bid_refill: float | None = None
    signed_touch_volume_proxy: int | None = None
    price_impact_per_volume: float | None = None
    basis: float | None = None
    basis_delta: float | None = None


@dataclass(frozen=True, slots=True)
class _Point:
    price: float
    volume: int | None
    oi: int | None
    book: tuple[float, float, float, float] | None
    spread: float | None
    basis: float | None


def _book(o):
    bid, ask = _number(o.bid, positive=True), _number(o.ask, positive=True)
    bq, aq = _number(o.bid_qty), _number(o.ask_qty)
    valid_prices = bid is not None and ask is not None and bid <= ask
    spread = ask - bid if valid_prices else None
    if valid_prices and bq is not None and aq is not None and bq + aq > 0:
        return (bid, ask, bq, aq), spread
    return None, spread


def _ofi(previous, current):
    pb, pa, pqb, pqa = previous
    b, a, qb, qa = current
    # Best-level order flow imbalance: quote changes include cancellations.
    bid_flow = (qb if b >= pb else 0) - (pqb if b <= pb else 0)
    ask_flow = (qa if a <= pa else 0) - (pqa if a >= pa else 0)
    return (bid_flow - ask_flow) / (qb + qa + pqb + pqa)


def _positioning(dp, doi):
    if not dp or not doi:
        return None
    if dp > 0:
        return "LONG_BUILD_UP" if doi > 0 else "SHORT_COVERING"
    return "SHORT_BUILD_UP" if doi > 0 else "LONG_UNWINDING"


class FuturesEvidenceLane:
    """Constant-size, O(1) forward computation; single writer per lane."""
    __slots__ = ("identity", "_sequence", "_source", "_previous", "_oi_anchor",
                 "_rate_anchor", "_rate_ema")

    def __init__(self, identity: LaneIdentity):
        self.identity = identity
        self._sequence = self._source = 0
        self._previous = self._oi_anchor = self._rate_anchor = self._rate_ema = None

    def observe(self, o: Observation) -> Evidence:
        def result(status):
            return Evidence(status, o.sequence, o.source_ns)

        if o.identity != self.identity:
            return result("IDENTITY_MISMATCH")
        if (type(o.sequence) is not int or not 0 < o.sequence < 10**19
                or type(o.source_ns) is not int or not 0 < o.source_ns < 10**19):
            return result("INVALID_PROVENANCE")
        if o.sequence <= self._sequence:
            return result("NON_FORWARD_SEQUENCE")
        price = _number(o.price, positive=True)
        if price is None:
            return result("INVALID_PRICE")
        self._sequence = o.sequence
        if o.source_ns < self._source:
            return result("HISTORICAL_NON_FORWARD")

        prev = self._previous
        volume, oi = _counter(o.volume), _counter(o.oi)
        book, spread = _book(o)
        spot = _number(o.spot, positive=True)
        basis = (price - spot if spot is not None and type(o.spot_source_ns) is int
                 and 0 < o.spot_source_ns <= o.source_ns else None)
        dp = price - prev.price if prev is not None else None
        dv = None
        volume_status = "MISSING" if volume is None else "WARMING"
        if volume is not None and prev is not None and prev.volume is not None:
            if volume >= prev.volume:
                dv, volume_status = volume - prev.volume, "OBSERVED"
            else:
                volume_status = "CUMULATIVE_RESET"
        rate = ratio = None
        if volume is None or volume_status == "CUMULATIVE_RESET":
            self._rate_anchor = self._rate_ema = None
        if volume is not None:
            if self._rate_anchor is None:
                self._rate_anchor = (o.source_ns, volume)
            elif o.source_ns > self._rate_anchor[0]:
                start, count = self._rate_anchor
                rate = (volume - count) * NS / (o.source_ns - start)
                if self._rate_ema is not None and self._rate_ema > 0:
                    ratio = rate / self._rate_ema
                self._rate_ema = (rate if self._rate_ema is None
                                  else .8 * self._rate_ema + .2 * rate)
                self._rate_anchor = (o.source_ns, volume)
            # Same-source-time updates still contribute delta; rate is deferred.

        doi = oi_dp = oi_start = positioning = None
        if oi is None or oi <= 0:
            self._oi_anchor = None
        elif self._oi_anchor is None:
            self._oi_anchor = (oi, price, o.source_ns)
        elif oi != self._oi_anchor[0]:
            old_oi, old_price, oi_start = self._oi_anchor
            doi, oi_dp = oi - old_oi, price - old_price
            positioning = _positioning(oi_dp, doi)
            self._oi_anchor = (oi, price, o.source_ns)

        imbalance = displacement = ofi = ad = bd = ar = br = touch = None
        if book is not None:
            b, a, qb, qa = book
            imbalance = (qb - qa) / (qb + qa)
            displacement = (a - b) * imbalance / 2
            if prev is not None and prev.book is not None:
                pb, pa, pqb, pqa = prev.book
                ofi = _ofi(prev.book, book)
                # Compare size only at the same price level; moving the touch
                # does not prove that the old level was executed.
                if a == pa:
                    ad, ar = max(0., pqa - qa), max(0., qa - pqa)
                if b == pb:
                    bd, br = max(0., pqb - qb), max(0., qb - pqb)
                if dv is not None and dv > 0 and pb < pa:
                    if price >= pa and price > prev.price:
                        touch = dv
                    elif price <= pb and price < prev.price:
                        touch = -dv

        self._source = o.source_ns
        self._previous = _Point(price, volume, oi, book, spread, basis)
        return Evidence(
            status="OBSERVED" if prev is not None else "WARMING",
            sequence=o.sequence, source_ns=o.source_ns, price=price, price_delta=dp,
            volume_status=volume_status, volume_delta=dv, volume_rate=rate,
            volume_rate_ratio=ratio, oi_delta=doi, oi_price_delta=oi_dp,
            oi_interval_start_ns=oi_start, positioning=positioning, spread=spread,
            spread_bps=(spread / ((o.bid + o.ask) / 2) * 10000
                        if spread is not None else None),
            spread_delta=(spread - prev.spread if spread is not None
                          and prev is not None and prev.spread is not None else None),
            book_imbalance=imbalance, microprice_displacement=displacement,
            normalized_ofi=ofi, ask_depletion=ad, bid_depletion=bd,
            ask_refill=ar, bid_refill=br, signed_touch_volume_proxy=touch,
            price_impact_per_volume=dp / dv if dp is not None and dv else None,
            basis=basis, basis_delta=(basis - prev.basis if basis is not None
                                      and prev is not None and prev.basis is not None else None),
        )
