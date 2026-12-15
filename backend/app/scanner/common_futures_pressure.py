"""Descriptive futures pressure layer; no signal admission or broker I/O.

Compose with the canonical evidence lane, so a pressure lane cannot mix
contract identities. All persistence counts are distinct forward observations,
not wall-clock durations. Quote/volume proxies cannot identify actual aggressors.
"""
from dataclasses import dataclass
from math import isfinite

from .common_futures_evidence import Evidence, FuturesEvidenceLane, LaneIdentity, Observation


@dataclass(frozen=True, slots=True)
class Pressure:
    evidence: Evidence
    status: str
    direction: str | None = None
    persistence: int = 0
    control_shift: str | None = None
    flow_ema: float | None = None
    flow_acceleration: float | None = None
    touch_volume_bias: float | None = None
    volume_expansion: bool | None = None
    spread_ratio: float | None = None
    spread_expansion: bool | None = None
    absorption_proxy: str | None = None
    exhaustion_proxy: str | None = None
    liquidity_thinning_proxy: str | None = None
    refill_support: str | None = None
    impact_ratio: float | None = None
    price_flow_divergence: bool | None = None


def _ema(old, new):
    return new if old is None else .8 * old + .2 * new


def _ratio(new, old):
    return new / old if new is not None and old is not None and old > 0 else None


def _side(value):
    return 1 if value > 0 else -1 if value < 0 else 0


def _name(side):
    return "BULLISH" if side == 1 else "BEARISH" if side == -1 else None


class FuturesPressureLane:
    """Constant state, single writer; no shared locks or history rescans.

    Defaults are descriptive research thresholds, not calibrated trade gates.
    A quote-only update can inform diagnostics but cannot confirm direction.
    An intervening non-supporting observation resets the consecutive streak.
    """
    __slots__ = ("_evidence", "_flow", "_signed", "_total", "_spread", "_impact",
                 "_candidate", "_streak", "_control")

    def __init__(self, identity: LaneIdentity):
        self._evidence = FuturesEvidenceLane(identity)
        self._clear()

    def _clear(self):
        self._flow = self._spread = self._impact = None
        self._signed = self._total = 0.
        self._candidate = self._streak = self._control = 0

    def observe(self, observation: Observation) -> Pressure:
        e = self._evidence.observe(observation)
        if e.status != "OBSERVED":
            # Duplicates and historical revisions cannot advance pressure.
            return Pressure(e, e.status)
        if e.volume_status == "CUMULATIVE_RESET":
            self._clear()
            return Pressure(e, "VOLUME_RESET")
        flow, book, dp, dv = e.normalized_ofi, e.book_imbalance, e.price_delta, e.volume_delta
        if flow is None or book is None or dp is None or dv is None or not e.spread:
            # Avoid carrying old control through an evidence discontinuity.
            self._clear()
            return Pressure(e, "PARTIAL_EVIDENCE")

        old_flow = self._flow
        self._flow = _ema(old_flow, flow)
        acceleration = None if old_flow is None else self._flow - old_flow
        spread_ratio = _ratio(e.spread, self._spread)
        self._spread = _ema(self._spread, e.spread)
        spread_expansion = None if spread_ratio is None else spread_ratio > 1.5
        volume_expansion = None if e.volume_rate_ratio is None else e.volume_rate_ratio >= 1.5

        # Unclassified traded volume remains in the denominator. A touch
        # proxy classifies an entire quote interval, not individual trades.
        self._signed = .8 * self._signed + .2 * (e.signed_touch_volume_proxy or 0)
        self._total = .8 * self._total + .2 * dv
        touch_bias = self._signed / self._total if self._total > 0 else None
        impact = abs(e.price_impact_per_volume) if e.price_impact_per_volume is not None else None
        impact_ratio = _ratio(impact, self._impact)
        if impact is not None:
            self._impact = _ema(self._impact, impact)

        side = _side(flow)
        refill = (1 if (e.bid_refill or 0) > 0 and (e.ask_refill or 0) == 0
                  else -1 if (e.ask_refill or 0) > 0 and (e.bid_refill or 0) == 0
                  else 0)
        # Positive flow must be backed by actual cumulative-volume increment,
        # price response, displayed book agreement and touch evidence.
        supported = bool(side and dv > 0 and side * dp > 0 and side * book >= .1
                         and abs(flow) >= .1 and e.signed_touch_volume_proxy is not None
                         and side * e.signed_touch_volume_proxy > 0
                         and spread_expansion is not True)
        shift = None
        old_control = self._control
        if supported:
            self._streak = min(255, self._streak + 1) if self._candidate == side else 1
            self._candidate = side
            if self._streak >= 2:
                if old_control == -side:
                    shift = _name(side)
                self._control = side
        else:
            self._candidate = self._streak = 0
        # Report current direction only for current supported persistence.
        direction = _name(side) if supported and self._streak >= 2 else None
        divergence = bool(dv > 0 and side and side * dp < 0)
        # Absorption proxy: actual volume, adverse quote flow, weak price
        # progress and opposing-side refill. No claim of executed aggressors.
        absorption = (_name(-side) if dv > 0 and abs(flow) >= .1
                      and side * dp <= e.spread * .25 and refill == -side
                      and abs(dp) <= e.spread * .25 else None)
        exhaustion = (_name(old_control) if old_control and dv > 0
                      and old_flow is not None and old_control * old_flow >= .1
                      and old_control * flow <= 0
                      and (old_control * dp <= 0 or abs(dp) <= e.spread * .25)
                      else None)
        if exhaustion is not None and not supported:
            self._control = 0
        depletion = e.ask_depletion if side == 1 else e.bid_depletion
        thinning = (_name(side) if supported and depletion is not None and depletion > 0
                    and impact_ratio is not None and impact_ratio >= 1.5
                    and volume_expansion is True else None)
        return Pressure(
            e, "PERSISTENT" if direction else "BUILDING" if supported else "OBSERVED",
            direction=direction, persistence=self._streak, control_shift=shift,
            flow_ema=self._flow, flow_acceleration=acceleration,
            touch_volume_bias=touch_bias, volume_expansion=volume_expansion,
            spread_ratio=spread_ratio, spread_expansion=spread_expansion,
            absorption_proxy=absorption, exhaustion_proxy=exhaustion,
            liquidity_thinning_proxy=thinning, refill_support=_name(refill),
            impact_ratio=impact_ratio, price_flow_divergence=divergence,
        )
