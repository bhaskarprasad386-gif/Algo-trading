"""Independent scanner decision lifecycle; no Telegram or order side effects.

The caller supplies the *existing scanner's* directional evidence. The engine
does not invent a BUY/SELL from book imbalance or authorize a trade. Output is a
candidate transition for an instrument-specific, separately validated outbox.
"""
from __future__ import annotations

from dataclasses import dataclass
from math import isfinite

from .market_intelligence_observation import MIN_WINDOW_NS
from .market_intelligence_previous_session import ContractIdentity

SECOND = 1_000_000_000
SCANNERS = frozenset({"VPT_X", "EARLY_IMPULSE_PRO", "VOLATILITY_PULSE_PRO"})


@dataclass(frozen=True, slots=True)
class DirectionalSetup:
    scanner: str
    contract: ContractIdentity
    setup_id: str
    direction: str
    source_ns: int
    observation_coverage_ns: int
    snapshot_ready: bool
    prearm: bool
    confirmed: bool
    reference_price: float
    invalidation_price: float


@dataclass(frozen=True, slots=True)
class MicrostructureQuote:
    contract: ContractIdentity
    source_ns: int
    bid: float
    ask: float
    bid_qty: float
    ask_qty: float


@dataclass(frozen=True, slots=True)
class TriggerPolicy:
    max_relative_spread: float
    min_book_imbalance: float
    max_chase_fraction: float
    cooldown_ns: int
    setup_age_ns: int
    min_persistence_ns: int = SECOND
    max_persistence_ns: int = 2 * SECOND
    max_quote_gap_ns: int = SECOND
    max_session_setups: int = 4096

    def __post_init__(self) -> None:
        if (not all(type(x) in (float, int) and isfinite(x) and 0 < x < 1
                    for x in (self.max_relative_spread, self.min_book_imbalance,
                              self.max_chase_fraction))
                or any(type(x) is not int or x <= 0 for x in
                       (self.cooldown_ns, self.setup_age_ns, self.min_persistence_ns,
                        self.max_persistence_ns, self.max_quote_gap_ns))
                or not SECOND <= self.min_persistence_ns <= self.max_persistence_ns <= 2 * SECOND
                or self.max_quote_gap_ns > self.max_persistence_ns
                or type(self.max_session_setups) is not int or self.max_session_setups < 1):
            raise ValueError("invalid trigger policy")


@dataclass(frozen=True, slots=True)
class TriggerTransition:
    state: str
    reason: str
    event_id: str | None = None


class IndependentTrigger:
    """One instance per scanner and exact futures contract/generation."""
    def __init__(self, *, scanner: str, contract: ContractIdentity, policy: TriggerPolicy):
        if scanner not in SCANNERS or contract.instrument_kind != "FUTURE":
            raise ValueError("unsupported scanner or trigger contract")
        self.scanner, self.contract, self.policy = scanner, contract, policy
        self._setup: DirectionalSetup | None = None
        self._last_source_ns = 0
        self._persistence_start: int | None = None
        self._last_quote_ns: int | None = None
        self._cooldown_until_ns = 0
        self._consumed_setup_ids: set[str] = set()

    def _invalidate(self, now_ns: int, reason: str) -> TriggerTransition:
        if self._setup is not None:
            self._consumed_setup_ids.add(self._setup.setup_id)
            self._cooldown_until_ns = now_ns + self.policy.cooldown_ns
        self._setup = None
        self._persistence_start = self._last_quote_ns = None
        return TriggerTransition("INVALIDATED", reason)

    def evaluate(self, setup: DirectionalSetup, quote: MicrostructureQuote, *, now_ns: int) -> TriggerTransition:
        if (type(now_ns) is not int or now_ns <= 0 or setup.scanner != self.scanner
                or setup.contract != self.contract or quote.contract != self.contract
                or type(setup.setup_id) is not str or not setup.setup_id
                or type(quote.source_ns) is not int or type(setup.source_ns) is not int
                or not 0 < setup.source_ns <= quote.source_ns <= now_ns):
            return TriggerTransition("OBSERVING", "IDENTITY_OR_TIME_MISMATCH")
        if quote.source_ns <= self._last_source_ns:
            return TriggerTransition("OBSERVING", "DUPLICATE_OR_DELAYED_QUOTE")
        self._last_source_ns = quote.source_ns
        if now_ns < self._cooldown_until_ns:
            return TriggerTransition("COOLDOWN", "STATE_AWARE_COOLDOWN")
        if setup.setup_id in self._consumed_setup_ids:
            return TriggerTransition("COOLDOWN", "SETUP_ALREADY_CONSUMED")
        if len(self._consumed_setup_ids) >= self.policy.max_session_setups:
            return TriggerTransition("COOLDOWN", "SESSION_DEDUP_CAPACITY_FENCED")
        if (type(setup.observation_coverage_ns) is not int or not setup.snapshot_ready
                or not MIN_WINDOW_NS <= setup.observation_coverage_ns <= 60 * 60 * SECOND
                or now_ns - setup.source_ns > self.policy.setup_age_ns
                or now_ns - quote.source_ns > self.policy.max_quote_gap_ns):
            return self._invalidate(now_ns, "STALE_OR_INSUFFICIENT_CONTEXT") if self._setup else TriggerTransition(
                "OBSERVING", "STALE_OR_INSUFFICIENT_CONTEXT")
        if (not setup.setup_id or setup.direction not in {"BUY", "SELL"}
                or type(setup.snapshot_ready) is not bool or type(setup.prearm) is not bool
                or type(setup.confirmed) is not bool
                or type(setup.observation_coverage_ns) is not int
                or any(type(x) not in (int, float) or not isfinite(x) or x <= 0
                       for x in (setup.reference_price, setup.invalidation_price))
                or (setup.direction == "BUY" and setup.invalidation_price >= setup.reference_price)
                or (setup.direction == "SELL" and setup.invalidation_price <= setup.reference_price)):
            return self._invalidate(now_ns, "INVALID_SETUP") if self._setup else TriggerTransition(
                "OBSERVING", "INVALID_SETUP")
        if self._setup and (self._setup.direction != setup.direction
                            or self._setup.setup_id != setup.setup_id
                            or self._setup.reference_price != setup.reference_price
                            or self._setup.invalidation_price != setup.invalidation_price):
            return self._invalidate(now_ns, "SETUP_CHANGED_BEFORE_ENTRY")
        if not setup.prearm:
            return self._invalidate(now_ns, "PREARM_LOST") if self._setup else TriggerTransition(
                "OBSERVING", "NO_PREARM")
        self._setup = setup
        if not setup.confirmed:
            self._persistence_start = self._last_quote_ns = None
            return TriggerTransition("PRE_ARM", "DIRECTIONAL_SETUP_ONLY")
        if (any(type(x) not in (int, float) or not isfinite(x) or x < 0
                for x in (quote.bid, quote.ask, quote.bid_qty, quote.ask_qty))
                or not 0 < quote.bid <= quote.ask or quote.bid_qty + quote.ask_qty <= 0):
            self._persistence_start = self._last_quote_ns = None
            return TriggerTransition("CONFIRMED", "INVALID_BOOK")
        price = quote.ask if setup.direction == "BUY" else quote.bid
        sign = 1 if setup.direction == "BUY" else -1
        if sign * (price - setup.invalidation_price) <= 0:
            return self._invalidate(now_ns, "PRICE_INVALIDATION")
        if sign * (price - setup.reference_price) / setup.reference_price > self.policy.max_chase_fraction:
            return self._invalidate(now_ns, "NO_CHASE")
        spread = (quote.ask - quote.bid) / ((quote.ask + quote.bid) / 2)
        imbalance = sign * (quote.bid_qty - quote.ask_qty) / (quote.bid_qty + quote.ask_qty)
        if spread > self.policy.max_relative_spread or imbalance < self.policy.min_book_imbalance:
            self._persistence_start = self._last_quote_ns = None
            return TriggerTransition("CONFIRMED", "BOOK_SPREAD_OR_PRESSURE")
        if (self._persistence_start is None or self._last_quote_ns is None
                or quote.source_ns - self._last_quote_ns > self.policy.max_quote_gap_ns
                or quote.source_ns - self._persistence_start > self.policy.max_persistence_ns):
            self._persistence_start = quote.source_ns
        self._last_quote_ns = quote.source_ns
        if quote.source_ns - self._persistence_start < self.policy.min_persistence_ns:
            return TriggerTransition("CONFIRMED", "AWAITING_MICROSTRUCTURE_PERSISTENCE")
        event_id = "|".join((self.scanner, self.contract.underlying, self.contract.exchange,
                             self.contract.token, self.contract.expiry, setup.setup_id))
        self._consumed_setup_ids.add(setup.setup_id)
        self._cooldown_until_ns = now_ns + self.policy.cooldown_ns
        self._setup = None
        self._persistence_start = self._last_quote_ns = None
        return TriggerTransition("EARLY_ENTRY", "QUOTE_PRESSURE_PROXY_CONFIRMED", event_id)


def qualified_microstructure(rows, direction, cutoff, *, confirmed_since_ns=0):
    """Qualify already-observed quote suffix after causal confirmation."""
    sign = 1 if direction=="BUY" else -1
    accepted = []
    # Last continuous suffix up to the actual decision source. No future quote
    # and no carry of a failed spread/pressure sample.
    previous = None
    for item in rows:
        if not isinstance(item,(tuple,list)) or len(item)!=6:
            return None
        stamp,price,bid,ask,bq,aq=item
        if type(stamp) is not int or stamp<=0 or (previous is not None and stamp<=previous):
            return None
        previous=stamp
        if stamp>cutoff:
            break
        if cutoff-stamp>2*SECOND or stamp<confirmed_since_ns:
            continue
        if (not all((type(v) in (int,float) and isfinite(v)) for v in (price,bid,ask,bq,aq)) or not 0<bid<=ask
                or bq<0 or aq<0 or bq+aq<=0 or (ask-bid)/((ask+bid)/2)>.001
                or sign*(bq-aq)/(bq+aq)<.20):
            accepted=[]
            continue
        if accepted and stamp-accepted[-1][0]>SECOND:
            accepted=[]
        accepted.append((stamp,bid,ask))
    if (len(accepted)<2 or cutoff-accepted[-1][0]>SECOND
            or not SECOND<=accepted[-1][0]-accepted[0][0]<=2*SECOND):
        return None
    return {"persistence_ns":accepted[-1][0]-accepted[0][0],
            "first_quote_ns":accepted[0][0],"last_quote_ns":accepted[-1][0],"samples":len(accepted),
            "provenance":"BOOK_IMBALANCE_PROXY_NOT_ACTUAL_AGGRESSOR_SIDE"}

