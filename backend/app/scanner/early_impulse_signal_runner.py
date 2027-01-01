"""Early Impulse signal runner with explicit latest-available/legacy policies.

The runner evaluates only explicitly role-mapped canonical market-data records;
it has no broker connection, subscription lifecycle, or order-routing behavior.
"""
from __future__ import annotations

from collections import deque
from copy import deepcopy
from datetime import datetime, timezone
from math import isfinite
from threading import RLock
from time import monotonic_ns, time_ns
from typing import Any, Callable

from app.market_data.contracts import MarketDataRecord
from app.scanner.early_impulse_engine import evaluate_market_features
from app.scanner.early_impulse_futures_intelligence import BasisCache, futures_observation
from app.scanner.common_futures_pressure import FuturesPressureLane
from app.scanner.early_impulse_synchronized_snapshot import TimedQuote, build_synchronized_snapshot
from app.scanner.early_impulse_signal_store import EarlyImpulseSignalStore
from app.scanner.early_impulse_lifecycle import ImpulseLifecycle
from app.scanner.early_impulse_time_windows import (
    EVALUATION_INTERVAL_NS, HORIZONS, MAX_ALIGNED_FRAMES, NS, elapsed_ns, windows, observation_coverage,
)

MAX_HISTORY = 120
MAX_ROLE_COUNT = 5
AUCTION_REFERENCE_SAMPLES = 10


def _auction_reference(prices: list[float]) -> tuple[float | None, float | None]:
    # Exclude the breakout and rejection observations; including either
    # would make a strict breakout of the reference impossible.
    prior = prices[:-2][-AUCTION_REFERENCE_SAMPLES:]
    return (max(prior), min(prior)) if len(prior) >= 3 else (None, None)


def _aligned_impact_window(quotes: list[TimedQuote]) -> tuple[list[float], list[float]]:
    """Use cumulative futures volume over each aligned interval, not raw tick deltas.

    A missing counter or reset breaks continuity. The first observation is
    a baseline (zero interval), not a claim of zero actual traded volume.
    """
    prices: list[float] = []
    volumes: list[float] = []
    previous = None
    for quote in quotes:
        if quote.cumulative_volume is None or quote.volume_segment is None:
            prices, volumes = [], []
            previous = None
            continue
        if (previous is None or quote.volume_segment != previous.volume_segment
                or quote.cumulative_volume < previous.cumulative_volume):
            prices, volumes = [quote.price], [0.0]
        else:
            prices.append(quote.price)
            volumes.append(float(quote.cumulative_volume - previous.cumulative_volume))
        previous = quote
    return (prices, volumes) if len(prices) >= 3 else ([], [])



class EarlyImpulseLiveRunner:
    def __init__(self, *, signal_store: EarlyImpulseSignalStore | None = None,
                 max_age_seconds: float = 2.0, max_skew_ms: float = 500.0,
                 elapsed_time_windows: bool = False,
                 latest_available: bool = False,
                 impulse_lifecycle: bool = False,
                 futures_intelligence: bool = False,
                 feature_isolation: bool = False,
                 confirmation_only: bool = False,
                 monotonic_clock: Callable[[], int] | None = None,
                 wall_clock: Callable[[], int] | None = None):
        if max_age_seconds <= 0 or max_skew_ms < 0:
            raise ValueError("age/skew limits invalid")
        self.store = signal_store if signal_store is not None else EarlyImpulseSignalStore(confirmation_only=confirmation_only)
        if self.store.confirmation_only is not confirmation_only:
            raise ValueError("signal store policy mismatch")
        self._elapsed_time_windows = elapsed_time_windows
        self._latest_available = latest_available
        if confirmation_only and not (latest_available and impulse_lifecycle):
            raise ValueError("confirmation requires latest-available lifecycle")
        self._confirmation_only = confirmation_only
        self._confirmation_oi = None
        self._confirmation_structure = None
        self._futures_intelligence = (futures_intelligence or confirmation_only) and latest_available
        self._pressure_lane = None
        self._pressure_identity = None
        self._pressure_latest = None
        self._basis_cache = BasisCache()
        self._feature_worker = None
        if feature_isolation and latest_available and not confirmation_only:
            from app.scanner.early_impulse_feature_process import FeatureProcess
            self._feature_worker = FeatureProcess()
        self._impulse = ImpulseLifecycle(confirmation_only=confirmation_only) if impulse_lifecycle else None
        # Use late-bound defaults so existing direct callers and test clock
        # patches keep their semantics; replay injects instance-local clocks.
        self._mono = monotonic_clock or (lambda: monotonic_ns())
        self._wall = wall_clock or (lambda: time_ns())
        self.max_age_ns = int(max_age_seconds * 1e9)
        self.max_skew_ns = int(max_skew_ms * 1e6)
        self._lock = RLock()
        self._epoch: int | None = None
        self._consumer_generation: int | None = None
        self._feed_ready = False
        self._authenticated = False  # deprecated compatibility diagnostic; not broker-auth evidence
        self._roles: dict[str, str] = {}
        self._history: dict[str, deque[TimedQuote]] = {}
        self._aligned_history: deque[dict[str, TimedQuote]] = deque(maxlen=MAX_ALIGNED_FRAMES if elapsed_time_windows and not latest_available else MAX_HISTORY)
        self._last_alignment_signature: tuple[tuple[str, int], ...] | None = None
        self._last_volume: dict[str, int] = {}
        self._volume_segment: dict[str, int] = {}
        self._last_received_ns: dict[str, int] = {}
        self._last_eval_ns = 0
        self._evaluations = 0
        self._aligned_evaluations = 0
        self._signals = 0
        self._last_result: dict[str, Any] | None = None
        self._option_quotes: dict[str, dict[str, Any]] = {}
        self._option_invalidation_reasons: dict[str, str] = {}
        self._option_underlying: str | None = None
        self._option_pair_selection: dict[str, Any] | None = None
        self._enabled = False

    def set_confirmation_structure(self, structure) -> None:
        """Supervisor/replay supplies immutable prior-session levels, never disk on a tick."""
        if not self._confirmation_only:
            return
        from .early_impulse_structure import validate_structure
        clean=validate_structure(structure) if structure is not None else None
        with self._lock:
            if clean != self._confirmation_structure:
                self._confirmation_structure=clean
                self._last_result=None
                self._impulse.fence()

    def confirmation_structure_snapshot(self):
        with self._lock:
            return deepcopy(self._confirmation_structure)

    def configure_roles(self, roles: dict[str, str]) -> dict:
        allowed = {"spot", "future", "cross"}
        if not isinstance(roles, dict) or len(roles) > MAX_ROLE_COUNT:
            raise ValueError("role map must be a dictionary with at most 5 instruments")
        staged = {}
        for instrument, role in roles.items():
            key, val = str(instrument).strip(), str(role).strip().lower()
            if not key or val not in allowed or val in staged.values():
                raise ValueError("instrument names must be unique and each role (spot/future/cross) used once")
            staged[key] = val
        if not {"spot", "future", "cross"}.issubset(set(staged.values())):
            raise ValueError("role map must include spot, future and cross instruments")
        with self._lock:
            self._roles = staged
            if self._impulse is not None:
                self._impulse.bind(next(key for key, role in staged.items() if role == "spot"))
            self._history.clear()
            self._basis_cache.clear()
            self._pressure_lane = self._pressure_identity = self._pressure_latest = None
            self._confirmation_oi = None
            self._aligned_history.clear()
            self._last_alignment_signature = None
            self._last_volume.clear()
            self._volume_segment.clear()
            self._last_received_ns.clear()
            self._last_result = None
            self._option_quotes.clear()
            self._option_invalidation_reasons.clear()
            self._last_eval_ns = 0
        return self.snapshot()

    def set_option_underlying(self, underlying: str | None) -> None:
        value = str(underlying or "").strip().upper()
        with self._lock:
            normalized = value if value in {"NIFTY", "BANKNIFTY"} else None
            if normalized != self._option_underlying:
                # Retire both the previous pair and its last evaluated option
                # context; it must not appear current after underlying rotation.
                self._option_pair_selection = None
                self._option_quotes.clear()
                self._option_invalidation_reasons.clear()
                self._last_result = None
            self._option_underlying = normalized

    def set_option_pair_selection(self, selection: dict[str, Any] | None) -> None:
        """Configure one fully identified, exact CE/PE contract pair."""
        normalized = None
        if isinstance(selection, dict):
            underlying = str(selection.get("underlying") or "").strip().upper()
            strike = selection.get("strike")
            expiry = selection.get("expiry")
            expiry_type = str(selection.get("expiry_type") or "").strip().upper()
            ce_key = str(selection.get("ce_key") or "").strip()
            pe_key = str(selection.get("pe_key") or "").strip()
            valid_strike = (
                isinstance(strike, (int, float)) and not isinstance(strike, bool)
                and isfinite(strike) and strike > 0
            )
            if (
                underlying in {"NIFTY", "BANKNIFTY"} and valid_strike
                and isinstance(expiry, str) and bool(expiry.strip())
                and bool(expiry_type) and bool(ce_key) and bool(pe_key)
                and ce_key != pe_key
            ):
                normalized = {
                    "underlying": underlying, "strike": float(strike),
                    "expiry": expiry.strip(), "expiry_type": expiry_type,
                    "ce_key": ce_key, "pe_key": pe_key,
                }
        with self._lock:
            if (
                normalized is not None
                and self._option_underlying is not None
                and normalized["underlying"] != self._option_underlying
            ):
                normalized = None
            if normalized != self._option_pair_selection:
                # Pair rotation invalidates the previous evaluation's option
                # context. Core aligned market history is independent of the
                # CE/PE identity, so retain it and require fresh pair quotes to
                # match a subsequent synchronized market frame.
                self._option_pair_selection = normalized
                self._option_quotes.clear()
                self._option_invalidation_reasons.clear()
                self._last_result = None

    def _option_pair_ready_locked(self, now_monotonic: int | None = None, now_wall: int | None = None) -> bool:
        selection = self._option_pair_selection
        if not selection:
            return False
        ce = self._option_quotes.get(str(selection["ce_key"]))
        pe = self._option_quotes.get(str(selection["pe_key"]))
        if not ce or not pe:
            if self._latest_available:
                return False
            # A lone cached leg can expire while its opposite has never
            # arrived. Retire it just as we would retire an expired full pair.
            now_monotonic = self._mono() if now_monotonic is None else now_monotonic
            now_wall = self._wall() if now_wall is None else now_wall
            for key, quote, side in ((str(selection["ce_key"]), ce, "CE"),
                                     (str(selection["pe_key"]), pe, "PE")):
                if not quote:
                    continue
                receive_age = now_monotonic - int(quote.get("received_at_monotonic_ns") or 0)
                source_age = now_wall - int(quote.get("exchange_timestamp_ns") or 0)
                reason = ("STALE_OR_FUTURE_RECEIVE_TIMESTAMP"
                          if not 0 <= receive_age <= self.max_age_ns
                          else "STALE_OR_FUTURE_EXCHANGE_TIMESTAMP"
                          if not -1_000_000_000 <= source_age <= self.max_age_ns else None)
                if reason:
                    self._option_quotes.clear()
                    self._option_invalidation_reasons[key] = reason
                    self._last_result = None
            return False
        # Option legs must come from the same Shared Runner epoch and local
        # consumer generation. Legacy direct callers may omit both fields,
        # but partially stamped or cross-generation pairs fail closed.
        for provenance_key in ("feed_epoch", "consumer_generation"):
            ce_has, pe_has = provenance_key in ce, provenance_key in pe
            ce_value, pe_value = ce.get(provenance_key), pe.get(provenance_key)
            if ce_has or pe_has:
                valid_values = (
                    isinstance(ce_value, int) and not isinstance(ce_value, bool)
                    and isinstance(pe_value, int) and not isinstance(pe_value, bool)
                    and ce_value == pe_value
                )
                if not valid_values:
                    ce_key, pe_key = str(selection["ce_key"]), str(selection["pe_key"])
                    self._option_quotes.pop(ce_key, None)
                    self._option_quotes.pop(pe_key, None)
                    self._option_invalidation_reasons[ce_key] = (
                        f"OPTION_PAIR_{provenance_key.upper()}_MISMATCH"
                    )
                    self._option_invalidation_reasons[pe_key] = (
                        f"OPTION_PAIR_{provenance_key.upper()}_MISMATCH"
                    )
                    self._last_result = None
                    return False
        now_monotonic = self._mono() if now_monotonic is None else now_monotonic
        now_wall = self._wall() if now_wall is None else now_wall
        stale_leg = None
        stale_reason = None
        for quote, side in ((ce, "CE"), (pe, "PE")):
            received_ns = int(quote.get("received_at_monotonic_ns") or 0)
            exchange_ns = int(quote.get("exchange_timestamp_ns") or 0)
            if not self._latest_available and (now_monotonic - received_ns < 0 or now_monotonic - received_ns > self.max_age_ns):
                stale_leg, stale_reason = side, "STALE_OR_FUTURE_RECEIVE_TIMESTAMP"
                break
            if not self._latest_available and (exchange_ns - now_wall > 1_000_000_000 or now_wall - exchange_ns > self.max_age_ns):
                stale_leg, stale_reason = side, "STALE_OR_FUTURE_EXCHANGE_TIMESTAMP"
                break
            if (
                str(quote.get("underlying") or "").upper() != str(selection["underlying"]).upper()
                or quote.get("option_type") != side
                or quote.get("strike") != selection["strike"]
                or quote.get("expiry") != selection["expiry"]
                or str(quote.get("expiry_type") or "").strip().upper()
                != str(selection.get("expiry_type") or "").strip().upper()
            ):
                stale_leg, stale_reason = side, "CONTRACT_IDENTITY_MISMATCH"
                break
        if stale_leg:
            ce_key, pe_key = str(selection["ce_key"]), str(selection["pe_key"])
            self._option_quotes.pop(ce_key, None)
            self._option_quotes.pop(pe_key, None)
            stale_key = ce_key if stale_leg == "CE" else pe_key
            other_key = pe_key if stale_leg == "CE" else ce_key
            self._option_invalidation_reasons[stale_key] = str(stale_reason)
            self._option_invalidation_reasons[other_key] = (
                f"PAIR_RESET_AFTER_{stale_leg}_EXPIRY"
            )
            # The previous result may still expose option confirmation derived
            # from the now-retired pair. Retire that snapshot atomically with
            # the pair so status consumers cannot mistake it for current flow.
            self._last_result = None
            return False
        if self._latest_available:
            return True
        receive_skew_ns = abs(
            int(ce["received_at_monotonic_ns"]) - int(pe["received_at_monotonic_ns"])
        )
        exchange_skew_ns = abs(
            int(ce["exchange_timestamp_ns"]) - int(pe["exchange_timestamp_ns"])
        )
        ce_key, pe_key = str(selection["ce_key"]), str(selection["pe_key"])
        if receive_skew_ns > self.max_skew_ns or exchange_skew_ns > self.max_skew_ns:
            # A skewed pair is temporarily unusable, but both individually
            # valid legs remain cached so the lagging side can refresh and
            # realign without forcing an unnecessary two-leg resubscription.
            # Retire any result derived from the pair while it is misaligned.
            reason = (
                "OPTION_PAIR_RECEIVE_SKEW"
                if receive_skew_ns > self.max_skew_ns
                else "OPTION_PAIR_EXCHANGE_SKEW"
            )
            self._option_invalidation_reasons[ce_key] = reason
            self._option_invalidation_reasons[pe_key] = reason
            self._last_result = None
            return False
        # A later refresh can bring a temporarily skewed pair back into sync.
        for key in (ce_key, pe_key):
            if self._option_invalidation_reasons.get(key) in {
                "OPTION_PAIR_RECEIVE_SKEW", "OPTION_PAIR_EXCHANGE_SKEW",
            }:
                self._option_invalidation_reasons.pop(key, None)
        return True

    def _option_pair_frame_aligned_locked(
        self, frame_received_ns: int, now_monotonic: int | None = None,
        now_wall: int | None = None,
        frame_exchange_ns: int | None = None,
    ) -> bool:
        """Require exact pair identity; latest mode does not require clock alignment."""
        if self._latest_available:
            return bool(self._aligned_history) and self._option_pair_ready_locked(now_monotonic, now_wall)
        now_monotonic = self._mono() if now_monotonic is None else now_monotonic
        if (
            not isinstance(frame_received_ns, int)
            or isinstance(frame_received_ns, bool)
            or frame_received_ns <= 0
            or frame_received_ns > now_monotonic
            or now_monotonic - frame_received_ns > self.max_age_ns
            or not self._option_pair_ready_locked(now_monotonic, now_wall)
        ):
            return False
        selection = self._option_pair_selection or {}
        for key in (selection.get("ce_key"), selection.get("pe_key")):
            quote = self._option_quotes.get(str(key or ""))
            if not quote:
                return False
            received_ns = quote.get("received_at_monotonic_ns")
            if (
                not isinstance(received_ns, int)
                or isinstance(received_ns, bool)
                or abs(received_ns - frame_received_ns) > self.max_skew_ns
                or (frame_exchange_ns is not None
                    and abs(quote["exchange_timestamp_ns"] - frame_exchange_ns) > self.max_skew_ns)
            ):
                return False
        return True

    def set_consumer_generation(self, generation: int) -> None:
        """Fence all option/core data to one local consumer lifecycle."""
        if isinstance(generation, bool) or not isinstance(generation, int) or generation <= 0:
            raise ValueError("consumer generation must be a positive integer")
        with self._lock:
            if self._consumer_generation != generation:
                self._consumer_generation = generation
                if self._impulse is not None:
                    self._impulse.fence()
                # A local consumer restart can occur without a Shared Runner
                # epoch change. Retire every frame/quote from the old consumer.
                self._history.clear()
                self._basis_cache.clear()
                self._pressure_lane = self._pressure_identity = self._pressure_latest = None
                self._confirmation_oi = None
                self._aligned_history.clear()
                self._last_alignment_signature = None
                self._last_volume.clear()
                self._volume_segment.clear()
                self._last_received_ns.clear()
                self._last_eval_ns = 0
                self._last_result = None
                self._option_quotes.clear()
                self._option_invalidation_reasons.clear()

    def enable(self) -> dict:
        with self._lock:
            if not self._roles:
                raise ValueError("configure spot, future and cross instruments first")
            self._enabled = True
        return self.snapshot()

    def close_feature_worker(self) -> None:
        # Only after the hub lane has retired; never under an owner guard.
        with self._lock:
            if self._feature_worker is not None:
                self._feature_worker.close()

    def reset_impulse_session(self) -> None:
        with self._lock:
            if self._impulse is not None:
                self._impulse.reset_session()
            self._pressure_lane = self._pressure_identity = self._pressure_latest = None
            self._confirmation_oi = None

    def disable(self) -> dict:
        with self._lock:
            self._enabled = False
            if self._impulse is not None:
                self._impulse.fence()
            self._history.clear()
            self._basis_cache.clear()
            self._pressure_lane = self._pressure_identity = self._pressure_latest = None
            self._confirmation_oi = None
            self._aligned_history.clear()
            self._last_alignment_signature = None
            self._last_volume.clear()
            self._volume_segment.clear()
            self._last_received_ns.clear()
            self._last_result = None
            self._option_quotes.clear()
            self._option_invalidation_reasons.clear()
            self._last_eval_ns = 0
        return self.snapshot()

    def on_session(self, state: str, epoch: int, feed_ready: bool, connected: bool) -> None:
        with self._lock:
            if self._epoch is not None and epoch < self._epoch:
                return
            changed = epoch != self._epoch
            self._epoch = epoch
            if changed:
                self.store.begin_epoch(epoch)
            self._feed_ready = bool(feed_ready and connected and str(state).upper() == "LIVE")
            self._authenticated = self._feed_ready
            if changed or not connected or not self._feed_ready:
                if self._impulse is not None:
                    self._impulse.fence()
                self._last_eval_ns = 0
                self._history.clear()
                self._basis_cache.clear()
                self._pressure_lane = self._pressure_identity = self._pressure_latest = None
                self._confirmation_oi = None
                self._aligned_history.clear()
                self._last_alignment_signature = None
                self._last_volume.clear()
                self._volume_segment.clear()
                self._last_received_ns.clear()
                self._last_result = None
                self._option_quotes.clear()
                self._option_invalidation_reasons.clear()

    def on_option_quote(self, quote: dict[str, Any], epoch: int) -> bool | None:
        """Accept a refresh only when valid; invalidate a cached leg on bad refresh."""
        if (
            not isinstance(quote, dict)
            or isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0
        ):
            return
        raw_key = quote.get("key")
        if not isinstance(raw_key, str):
            return
        key = raw_key.strip()
        if not key:
            return

        def valid_positive(value: Any) -> bool:
            return (
                isinstance(value, (int, float)) and not isinstance(value, bool)
                and isfinite(value) and value > 0
            )

        def valid_nonnegative(value: Any) -> bool:
            return (
                isinstance(value, (int, float)) and not isinstance(value, bool)
                and isfinite(value) and value >= 0
            )

        with self._lock:
            if not self._enabled or epoch != self._epoch or not self._feed_ready:
                return
            selection = self._option_pair_selection
            if not selection or key not in (selection["ce_key"], selection["pe_key"]):
                return
            # A live local consumer must supply exact integer provenance. Do
            # not rely on equality alone: bool and float values can compare
            # equal to an integer generation in Python.
            if self._consumer_generation is not None:
                incoming_generation = quote.get("consumer_generation")
                if (
                    isinstance(incoming_generation, bool)
                    or not isinstance(incoming_generation, int)
                    or incoming_generation <= 0
                    or incoming_generation != self._consumer_generation
                ):
                    self._option_invalidation_reasons[key] = "CONSUMER_GENERATION_PROVENANCE_MISMATCH"
                    return
                incoming_epoch = quote.get("feed_epoch")
                if (
                    isinstance(incoming_epoch, bool)
                    or not isinstance(incoming_epoch, int)
                    or incoming_epoch < 0
                    or incoming_epoch != epoch
                ):
                    self._option_invalidation_reasons[key] = "FEED_EPOCH_PROVENANCE_MISMATCH"
                    return
            elif "consumer_generation" in quote:
                incoming_generation = quote.get("consumer_generation")
                if (
                    isinstance(incoming_generation, bool)
                    or not isinstance(incoming_generation, int)
                    or incoming_generation <= 0
                ):
                    self._option_invalidation_reasons[key] = "INVALID_CONSUMER_GENERATION"
                    return
            if "feed_epoch" in quote:
                incoming_epoch = quote.get("feed_epoch")
                if (
                    isinstance(incoming_epoch, bool)
                    or not isinstance(incoming_epoch, int)
                    or incoming_epoch < 0
                    or incoming_epoch != epoch
                ):
                    self._option_invalidation_reasons[key] = "FEED_EPOCH_PROVENANCE_MISMATCH"
                    return
            selection = self._option_pair_selection
            if not selection:
                return
            expected = {
                str(selection["ce_key"]): ("CE", selection),
                str(selection["pe_key"]): ("PE", selection),
            }
            if key not in expected:
                return
            side, pair = expected[key]

            # Pair provenance is checked before timestamps so a cross-consumer
            # leg is diagnosed as a generation violation, not misclassified as
            # a future/stale packet merely because its timestamp differs.
            other_key = str(pair["pe_key"] if side == "CE" else pair["ce_key"])
            other_quote = self._option_quotes.get(other_key)
            if other_quote is not None:
                for provenance_key in ("feed_epoch", "consumer_generation"):
                    incoming_has = provenance_key in quote
                    other_has = provenance_key in other_quote
                    if incoming_has or other_has:
                        incoming_value = quote.get(provenance_key)
                        other_value = other_quote.get(provenance_key)
                        if (
                            not incoming_has or not other_has
                            or isinstance(incoming_value, bool)
                            or not isinstance(incoming_value, int)
                            or isinstance(other_value, bool)
                            or not isinstance(other_value, int)
                            or incoming_value != other_value
                        ):
                            ce_key = str(pair["ce_key"])
                            pe_key = str(pair["pe_key"])
                            self._option_quotes.pop(ce_key, None)
                            self._option_quotes.pop(pe_key, None)
                            reason = (
                                "OPTION_PAIR_CONSUMER_GENERATION_MISMATCH"
                                if provenance_key == "consumer_generation"
                                else "OPTION_PAIR_FEED_EPOCH_MISMATCH"
                            )
                            self._option_invalidation_reasons[ce_key] = reason
                            self._option_invalidation_reasons[pe_key] = reason
                            self._last_result = None
                            return

            def invalidate(reason: str) -> None:
                # A bad refresh breaks the synchronization contract for the
                # whole pair. Retire both cached legs so recovery requires two
                # fresh quotes from the same post-invalidation window.
                ce_key = str(pair["ce_key"])
                pe_key = str(pair["pe_key"])
                self._option_quotes.pop(ce_key, None)
                self._option_quotes.pop(pe_key, None)
                self._option_invalidation_reasons[key] = reason
                other_key = pe_key if side == "CE" else ce_key
                self._option_invalidation_reasons[other_key] = (
                    f"PAIR_RESET_AFTER_{side}_INVALIDATION"
                )
                # Never retain a last-result payload whose option-derived
                # confirmation came from the pair that has just been cleared.
                self._last_result = None

            strike = quote.get("strike")
            underlying = quote.get("underlying")
            expiry = quote.get("expiry")
            expiry_type = quote.get("expiry_type")
            option_type = quote.get("option_type")
            if (
                not isinstance(underlying, str)
                or not isinstance(expiry, str) or not expiry.strip()
                or not isinstance(expiry_type, str) or not expiry_type.strip()
                or isinstance(strike, bool) or not isinstance(strike, (int, float))
                or not isfinite(strike) or strike <= 0
                or option_type not in {"CE", "PE"}
                or underlying.strip().upper() != str(pair["underlying"]).upper()
                or option_type != side
                or strike != pair["strike"]
                or expiry != pair["expiry"]
                or expiry_type.strip().upper() != str(pair.get("expiry_type") or "").strip().upper()
            ):
                # A row carrying the selected token but a different contract
                # identity is not a refresh of that contract. Reject it without
                # evicting the valid opposite leg already cached for this pair.
                self._option_invalidation_reasons[key] = "CONTRACT_IDENTITY_MISMATCH"
                return
            received_ns = quote.get("received_at_monotonic_ns")
            exchange_ns = quote.get("exchange_timestamp_ns")
            if not isinstance(received_ns, int) or isinstance(received_ns, bool) or received_ns <= 0:
                invalidate("INVALID_RECEIVE_TIMESTAMP")
                return
            if not self._latest_available and (not isinstance(exchange_ns, int) or isinstance(exchange_ns, bool) or exchange_ns <= 0):
                invalidate("INVALID_EXCHANGE_TIMESTAMP")
                return
            previous = self._option_quotes.get(key)
            if previous:
                previous_received_ns = int(previous.get("received_at_monotonic_ns") or 0)
                previous_exchange_ns = int(previous.get("exchange_timestamp_ns") or 0)
                # A delayed callback must never evict a newer valid quote.
                # Compare both clocks: receive order alone cannot detect a
                # packet that arrived later but represents an older exchange frame.
                if received_ns <= previous_received_ns:
                    # An older receive frame is delayed, not a new failure of
                    # the currently cached pair. Reject only this packet and
                    # preserve the last accepted quote for the leg.
                    self._option_invalidation_reasons[key] = "OUT_OF_ORDER_RECEIVE_TIMESTAMP"
                    return
                if not self._latest_available and exchange_ns <= previous_exchange_ns:
                    # A later-arriving packet can still describe an older
                    # exchange frame. Keep the newer accepted quote; only the
                    # delayed packet is rejected.
                    self._option_invalidation_reasons[key] = "OUT_OF_ORDER_EXCHANGE_TIMESTAMP"
                    return
            now_monotonic, now_wall = self._mono(), self._wall()
            if not self._latest_available and (received_ns > now_monotonic or now_monotonic - received_ns > self.max_age_ns):
                invalidate("STALE_OR_FUTURE_RECEIVE_TIMESTAMP")
                return
            if not self._latest_available and (exchange_ns > now_wall + 1_000_000_000 or now_wall - exchange_ns > self.max_age_ns):
                invalidate("STALE_OR_FUTURE_EXCHANGE_TIMESTAMP")
                return
            ltp, bid, ask = quote.get("ltp"), quote.get("bid"), quote.get("ask")
            bid_qty, ask_qty = quote.get("bid_qty"), quote.get("ask_qty")
            if not valid_positive(ltp):
                invalidate("INVALID_LTP")
                return
            # A quote can be fresh and correctly identified yet still be
            # unusable as option-flow confirmation when any side of the book
            # is absent. Require a complete, non-crossed, non-empty top of book.
            if bid is None:
                invalidate("MISSING_BID")
                return
            if not valid_positive(bid):
                invalidate("INVALID_BID")
                return
            if ask is None:
                invalidate("MISSING_ASK")
                return
            if not valid_positive(ask):
                invalidate("INVALID_ASK")
                return
            if bid > ask:
                invalidate("CROSSED_BOOK")
                return
            if bid_qty is None:
                invalidate("MISSING_BID_QUANTITY")
                return
            if not valid_nonnegative(bid_qty):
                invalidate("INVALID_BID_QUANTITY")
                return
            if ask_qty is None:
                invalidate("MISSING_ASK_QUANTITY")
                return
            if not valid_nonnegative(ask_qty):
                invalidate("INVALID_ASK_QUANTITY")
                return
            if bid_qty + ask_qty <= 0:
                invalidate("EMPTY_BOOK_DEPTH")
                return

            accepted = dict(quote)
            if self._latest_available and (type(exchange_ns) is not int or exchange_ns <= 0):
                accepted["exchange_timestamp_ns"] = None
            self._option_quotes[key] = accepted
            self._option_invalidation_reasons.pop(key, None)
            return True

    def on_tick(self, record: Any, epoch: int, feed_ready: bool, received_ns: int, consumer_generation: int | None = None, *, publish: bool = True) -> dict | None:
        # This is the final trust boundary for local-feed observations. Python
        # bool is an int subclass, and floats compare equal to integers; reject
        # both so malformed direct callers cannot bypass epoch/clock fencing.
        if (
            not isinstance(record, MarketDataRecord)
            or isinstance(epoch, bool) or not isinstance(epoch, int) or epoch < 0
            or feed_ready is not True
            or isinstance(received_ns, bool) or not isinstance(received_ns, int) or received_ns <= 0
        ):
            return None
        # A previous close is not a live quote. Missing, zero or invalid
        # LTP must fail closed rather than masquerading as the current price.
        price = record.ltp
        if not isinstance(price, (int, float)) or isinstance(price, bool) or not isfinite(price) or price <= 0:
            return None
        identity = f"{record.instrument.exchange.strip().upper()}:{record.instrument.segment.strip().upper()}:{record.instrument.token.strip()}"
        with self._lock:
            if not self._enabled or epoch != self._epoch or not feed_ready or not self._feed_ready or identity not in self._roles:
                return None
            if self._consumer_generation is not None and (
                isinstance(consumer_generation, bool)
                or not isinstance(consumer_generation, int)
                or consumer_generation <= 0
                or self._consumer_generation != consumer_generation
            ):
                return None
            role = self._roles[identity]
            previous_received_ns = self._last_received_ns.get(identity)
            if previous_received_ns is not None and received_ns <= previous_received_ns:
                return None
            exchange_ns = record.exchange_timestamp_ns
            if not self._latest_available and (self._consumer_generation is not None or self._elapsed_time_windows):
                now_mono, now_wall = self._mono(), self._wall()
                if (received_ns > now_mono or now_mono - received_ns > self.max_age_ns
                        or exchange_ns is None or exchange_ns <= 0
                        or exchange_ns > now_wall + 1_000_000_000
                        or now_wall - exchange_ns > self.max_age_ns):
                    return None
            history = self._history.get(identity)
            if (not self._latest_available and history and exchange_ns is not None
                    and history[-1].exchange_timestamp_ns is not None
                    and exchange_ns < history[-1].exchange_timestamp_ns):
                return None
            self._last_received_ns[identity] = received_ns
            volume_delta = None
            if record.volume is not None:
                previous = self._last_volume.get(identity)
                # A decreasing cumulative counter is a reset/rebase, not zero
                # trading activity. Mark this sample unavailable and establish
                # the new baseline for the next observation.
                volume_delta = (
                    record.volume - previous
                    if previous is not None and record.volume >= previous
                    else None
                )
                if previous is None or record.volume < previous:
                    self._volume_segment[identity] = self._volume_segment.get(identity, 0) + 1
                self._last_volume[identity] = record.volume
            else:
                self._last_volume.pop(identity, None)
            self._history.setdefault(identity, deque(maxlen=MAX_HISTORY)).append(TimedQuote(
                instrument=identity, timestamp_ns=received_ns, price=float(price), bid=record.bid,
                ask=record.ask, bid_qty=record.bid_qty, ask_qty=record.ask_qty,
                volume_delta=volume_delta, cumulative_volume=record.volume,
                volume_segment=self._volume_segment.get(identity) if record.volume is not None else None,
                exchange_timestamp_ns=exchange_ns,
            ))
            if role == "future" and self._futures_intelligence:
                spot_key = next(key for key, kind in self._roles.items() if kind == "spot")
                spots = self._history.get(spot_key)
                observation = futures_observation(record, received_ns, epoch,
                                                  self._consumer_generation,
                                                  spots[-1] if spots else None)
                if observation is None:
                    self._pressure_lane = self._pressure_identity = self._pressure_latest = None
                    self._confirmation_oi = None
                else:
                    if observation.identity != self._pressure_identity:
                        self._confirmation_oi = None
                        self._pressure_identity = observation.identity
                        self._pressure_lane = FuturesPressureLane(observation.identity)
                    self._pressure_latest = self._pressure_lane.observe(observation)
                    if self._confirmation_only:
                        evidence = self._pressure_latest.evidence
                        if (type(record.oi) is not int or not 0 < record.oi <= 10**15
                                or evidence.status != "OBSERVED" or evidence.volume_status == "CUMULATIVE_RESET"):
                            self._confirmation_oi = None
                        elif evidence.oi_delta is not None:
                            self._confirmation_oi = {"positioning": evidence.positioning,
                                "price": evidence.price, "sequence": evidence.sequence}
            if role == "spot" and self._impulse is not None:
                if self._confirmation_only:
                    from .early_impulse_structure import session_matches,source_day
                    session=source_day(self._wall())
                    prior_sources=[q.exchange_timestamp_ns for q in list(self._history[identity])[:-1]
                                   if session_matches(q.exchange_timestamp_ns,session)]
                    if not session_matches(exchange_ns,session) or (prior_sources and exchange_ns<max(prior_sources)):
                        self._impulse.fence()
                    else:
                        self._impulse.observe_spot(float(price))
                else:
                    self._impulse.observe_spot(float(price))
            self._evaluations += 1
            # Legacy compatibility only: a tick from another role can be older than the last evaluation even
            # when its own instrument stream is monotonic. Never rewind the global
            # throttle clock on such cross-role delivery.
            if not self._latest_available and (received_ns <= self._last_eval_ns or received_ns - self._last_eval_ns < EVALUATION_INTERVAL_NS):
                return None
            self._last_eval_ns = max(self._last_eval_ns, received_ns)
            required = tuple(self._roles.keys())
            sync = build_synchronized_snapshot(
                {key: (items[-1],) if self._latest_available else tuple(items) for key, items in self._history.items()},
                now_ns=received_ns, max_age_ns=self.max_age_ns,
                max_skew_ns=self.max_skew_ns, required_instruments=required,
                latest_available=self._latest_available,
            )
            if not self._latest_available and sync["aligned"] and (self._consumer_generation is not None or self._elapsed_time_windows):
                now_mono, now_wall = self._mono(), self._wall()
                sources = [q["exchange_timestamp_ns"] for q in sync["quotes"].values()]
                if (any(q["timestamp_ns"] > now_mono or now_mono - q["timestamp_ns"] > self.max_age_ns
                        for q in sync["quotes"].values())
                        or any(t is None or t <= 0 or t > now_wall + 1_000_000_000
                               or now_wall - t > self.max_age_ns for t in sources)
                        or max(sources) - min(sources) > self.max_skew_ns):
                    sync["aligned"] = False
                    sync["source_alignment_rejected"] = True
            if not sync["aligned"]:
                self._last_result = {"status": "UNALIGNED_OR_INSUFFICIENT_HISTORY", "diagnostics": sync, "minimum_aligned_samples": 3}
                return None
            signature = tuple((key, int(sync["quotes"][key]["timestamp_ns"])) for key in required)
            if self._elapsed_time_windows and signature == self._last_alignment_signature:
                return None
            if signature != self._last_alignment_signature:
                previous_sample = self._aligned_history[-1] if self._aligned_history else None
                if previous_sample is not None and not self._latest_available:
                    deltas = {
                        key: int(sync["quotes"][key]["timestamp_ns"]) - previous_sample[key].timestamp_ns
                        for key in required
                    }
                    # A frame is a new synchronized observation only after every
                    # configured role has advanced. Repeated stale role samples
                    # must not be appended as if they were independent history.
                    if any(delta <= 0 for delta in deltas.values()):
                        if self._elapsed_time_windows:
                            return None  # Retain the last evaluated frame until stale.
                        self._last_result = {
                            "status": "WAITING_FOR_ALL_ROLE_ADVANCE",
                            "diagnostics": sync,
                            "role_timestamp_deltas_ns": deltas,
                            "aligned_history_size": len(self._aligned_history),
                        }
                        return None
                    # A long gap breaks continuity; do not calculate momentum
                    # across a missing interval. Start a fresh aligned window.
                    source_gap = self._elapsed_time_windows and any(
                        sync["quotes"][key]["exchange_timestamp_ns"] - previous_sample[key].exchange_timestamp_ns > self.max_age_ns
                        for key in required
                    )
                    if source_gap or any(delta > self.max_age_ns for delta in deltas.values()):
                        self._aligned_history.clear()
                        self._last_alignment_signature = None
                sample = {}
                for key in required:
                    quote = sync["quotes"][key]
                    sample[key] = TimedQuote(
                        instrument=key, timestamp_ns=int(quote["timestamp_ns"]),
                        price=float(quote["price"]), bid=quote.get("bid"),
                        ask=quote.get("ask"), bid_qty=quote.get("bid_qty"),
                        ask_qty=quote.get("ask_qty"), volume_delta=quote.get("volume_delta"),
                        cumulative_volume=quote.get("cumulative_volume"),
                        volume_segment=quote.get("volume_segment"),
                        exchange_timestamp_ns=quote.get("exchange_timestamp_ns"),
                    )
                self._aligned_history.append(sample)
                self._last_alignment_signature = signature
                if self._elapsed_time_windows and not self._latest_available:
                    # Keep a causal predecessor just beyond the longest
                    # horizon, but not arbitrary old history.
                    while len(self._aligned_history) > 1 and elapsed_ns(self._aligned_history[1], sample) >= (HORIZONS[-1] * NS + self.max_age_ns):
                        self._aligned_history.popleft()
            return self._evaluate_locked(self._last_eval_ns, epoch, publish, sync)

    def evaluate_latest_option(self, epoch: int, received_ns: int, *, publish: bool = True) -> dict | None:
        """Re-evaluate on accepted option refresh without inventing a core sample."""
        with self._lock:
            if (not self._latest_available or not self._enabled or not self._feed_ready
                    or epoch != self._epoch or not self._aligned_history):
                return None
            self._last_eval_ns = max(self._last_eval_ns, received_ns)
            sync = build_synchronized_snapshot(
                {key: (items[-1],) for key, items in self._history.items()},
                now_ns=self._last_eval_ns, max_age_ns=self.max_age_ns,
                max_skew_ns=self.max_skew_ns, required_instruments=tuple(self._roles),
                latest_available=True,
            )
            if not sync["aligned"]:
                return None
            return self._evaluate_locked(self._last_eval_ns, epoch, publish, sync)

    def _evaluate_locked(self, received_ns: int, epoch: int, publish: bool, sync: dict) -> dict | None:
        required = tuple(self._roles)
        role_keys = {role: key for key, role in self._roles.items()}
        if (len(self._aligned_history) < 3 if not self._latest_available else
                len(self._history.get(role_keys["spot"], ())) < 3):
            self._last_result = {"status": "UNALIGNED_OR_INSUFFICIENT_HISTORY", "diagnostics": sync, "minimum_aligned_samples": 3, "aligned_history_size": len(self._aligned_history)}
            return None
        spot_key, future_key, cross_key = role_keys["spot"], role_keys["future"], role_keys["cross"]
        aligned = list(self._aligned_history)
        time_windows = None
        if self._latest_available:
            time_windows = observation_coverage(self._history, required)
        elif self._elapsed_time_windows:
            selected, time_windows = windows(
                aligned, max_anchor_age_ns=self.max_age_ns, spot_key=spot_key, future_key=future_key,
            )
            if HORIZONS[0] not in selected:
                self._last_result = {"status": "WARMING_UP_TIME_WINDOW"}
                return None
            aligned = selected[HORIZONS[0]]
        self._aligned_evaluations += 1
        spot_quotes = [sample[spot_key] for sample in aligned]
        spot_prices = [q.price for q in spot_quotes]
        future_quotes = [sample[future_key] for sample in aligned]
        fut_prices = [q.price for q in future_quotes]
        cross_prices = [sample[cross_key].price for sample in aligned]
        last = spot_quotes[-1]
        prices = spot_prices if self._elapsed_time_windows else spot_prices[-MAX_HISTORY:]
        # As-of basis uses carried latest prices, but momentum/depth/volume
        # must use actual per-instrument observations, not duplicated frames.
        basis_spot, basis_future = spot_prices, fut_prices
        if self._latest_available:
            spot_quotes = list(self._history[spot_key])
            future_quotes = list(self._history[future_key])
            prices = [q.price for q in spot_quotes]
            fut_prices = [q.price for q in future_quotes]
            cross_prices = [q.price for q in self._history[cross_key]]
            last = spot_quotes[-1]
            if len(spot_quotes) < 2 or len(future_quotes) < 2:
                basis_spot, basis_future = [], []
            if self._futures_intelligence and not self._confirmation_only:
                basis_future, basis_spot = self._basis_cache.evaluate(future_quotes, spot_quotes)
        executable = future_quotes[-1]
        impact_prices, volumes = ([], []) if self._confirmation_only else _aligned_impact_window(future_quotes)
        reference_high, reference_low = (
            (max(prices[:-2]), min(prices[:-2])) if (self._elapsed_time_windows or self._latest_available) and len(prices) >= 5
            else _auction_reference(prices)
        )
        # Exchange timestamps are never mixed with receive-monotonic time.
        age_seconds = max(0, self._mono() - last.timestamp_ns) / 1e9
        # Capture the pair exactly once while holding the runner lock.
        # Re-checking readiness for quotes and diagnostics separately can
        # observe different clock instants and produce contradictory context.
        option_now_received_ns = self._mono()
        option_now_exchange_ns = self._wall()
        option_pair_aligned = self._option_pair_frame_aligned_locked(
            last.timestamp_ns, option_now_received_ns, option_now_exchange_ns,
            frame_exchange_ns=last.exchange_timestamp_ns,
        )
        option_pair_quotes = ()
        if option_pair_aligned and self._option_pair_selection:
            option_pair_quotes = tuple(
                dict(self._option_quotes[key])
                for key in (
                    self._option_pair_selection["ce_key"],
                    self._option_pair_selection["pe_key"],
                )
            )
        option_rejection_reasons = dict(self._option_invalidation_reasons)
        if not option_pair_aligned:
            option_rejection_reasons["pair"] = (
                "OPTION_PAIR_NOT_SELECTED"
                if not self._option_pair_selection
                else "OPTION_PAIR_UNAVAILABLE" if self._latest_available else "OPTION_PAIR_FRAME_MISALIGNED"
            )
            if self._option_pair_selection:
                if self._option_pair_selection["ce_key"] not in self._option_quotes:
                    option_rejection_reasons["CE"] = "MISSING_CE_QUOTE"
                if self._option_pair_selection["pe_key"] not in self._option_quotes:
                    option_rejection_reasons["PE"] = "MISSING_PE_QUOTE"
        features = {
            "prices": prices, "volumes": volumes, "current_price": last.price,
            "bid": executable.bid, "ask": executable.ask, "bid_qty": executable.bid_qty,
            "ask_qty": executable.ask_qty, "quote_age_seconds": age_seconds,
            "execution_prices": fut_prices, "impact_prices": impact_prices,
            "quote_reference_price": executable.price,
            "reference_high": reference_high, "reference_low": reference_low,
            "feed_ready": True, "future_prices": basis_future,
            "spot_prices": basis_spot, "cross_prices": cross_prices,
            "option_quotes": option_pair_quotes,
            "option_underlying": self._option_underlying,
            "option_max_age_seconds": self.max_age_ns / 1e9,
            "option_max_skew_ms": self.max_skew_ns / 1e6,
            "option_now_received_ns": option_now_received_ns,
            "option_now_exchange_ns": option_now_exchange_ns,
            "option_frame_received_ns": last.timestamp_ns,
            "option_rejection_reasons": option_rejection_reasons,
        }
        if self._latest_available:
            features.update(entry_reference_high=max(prices), entry_reference_low=min(prices))
        elif self._elapsed_time_windows:
            # The price impact denominator is a time rate rather than a
            # per-tick average: faster quote delivery is not extra volume.
            # A reset/missing volume invalidates the full primary window.
            impact_span = elapsed_ns(aligned[0], aligned[-1]) / NS
            if len(impact_prices) != len(aligned):
                features.update(impact_prices=[], volumes=[])
            features.update(impact_elapsed_seconds=impact_span,
                            entry_reference_high=max(prices), entry_reference_low=min(prices))
        if self._confirmation_only:
            from .early_impulse_engine import confirmation_option_features
            # Null is a compatibility marker only; no legacy score is computed.
            result = {"score": None, "features": confirmation_option_features(features)}
        elif self._feature_worker is not None:
            result = self._feature_worker.evaluate(features, pressure=self._pressure_latest,
                futures_intelligence=self._futures_intelligence)
            if result is None:
                # No stale result, local fallback, or fabricated signal. The
                # accepted observation remains in history for later evaluation.
                self._last_result = None
                if self._impulse is not None:
                    self._impulse.fence()
                return None
        elif self._futures_intelligence:
            result = evaluate_market_features(features, latest_available=True,
                                              futures_pressure=self._pressure_latest,
                                              use_futures_intelligence=True)
        else:
            result = (evaluate_market_features(features, latest_available=True) if self._latest_available
                      else evaluate_market_features(features))
        if self._confirmation_only:
            from .early_impulse_confirmation import apply_confirmation
            from .early_impulse_structure import source_day
            from .early_impulse_confirmation_observations import forward_quotes
            from .early_impulse_futures_intelligence import causal_basis_series
            session=source_day(option_now_exchange_ns)
            spot_forward=forward_quotes(spot_quotes,session)
            future_forward=forward_quotes(future_quotes,session)
            cross_forward=forward_quotes(self._history[cross_key],session)
            fp,sp=causal_basis_series(future_forward,spot_forward)
            confirmation_features={**features,"prices":[q.price for q in spot_forward],
                "future_prices":fp,"spot_prices":sp,"cross_prices":[q.price for q in cross_forward],
                "feed_ready":bool(spot_forward and future_forward and cross_forward)}
            result = apply_confirmation(result, confirmation_features, self._pressure_latest,
                                        self._option_underlying, self._confirmation_oi,
                                        structure=self._confirmation_structure, session=session)
        if time_windows is not None:
            result["time_windows"] = time_windows
            result["primary_window_seconds"] = None if self._latest_available else HORIZONS[0]
            result["frame_oldest_receive_ns"] = min(q.timestamp_ns for q in aligned[-1].values())
            result["frame_oldest_exchange_ns"] = min((q.exchange_timestamp_ns for q in aligned[-1].values()
                 if type(q.exchange_timestamp_ns) is int and q.exchange_timestamp_ns > 0), default=None)
        result["age_policy"] = "INFORMATION_ONLY" if self._latest_available else "STRICT"
        result["calculation_window_kind"] = "OBSERVATION_COUNT" if self._latest_available else "LEGACY"
        # Report evaluated option evidence, not merely cache readiness.
        evaluation_usable = bool(option_pair_aligned and result.get("features", {}).get("option_pair_available"))
        result.update({"underlying": self._option_underlying or "UNKNOWN", "received_at_ns": received_ns,
            "timestamp": datetime.fromtimestamp(option_now_exchange_ns / 1e9, tz=timezone.utc).isoformat(),
            "execution_instrument": future_key, "reference_instrument": spot_key,
            "feed_epoch": epoch,
            "consumer_generation": self._consumer_generation,
            # Persist the exact option contract identity with each emitted
            # signal. Signal history intentionally survives pair rotation
            # for audit/TTL, but must never look like an unlabelled signal
            # from whichever pair happens to be selected later.
            "option_pair_selection": (
                dict(self._option_pair_selection)
                if self._option_pair_selection is not None else None
            ),
            "option_pair_evaluation_usable": evaluation_usable,
            "option_pair_frame_received_ns": (
                last.timestamp_ns if evaluation_usable else None
            ),
            "sync": {"aligned": True,
            "observed_skew_ns": sync["observed_skew_ns"],
            "required_instruments": required, "role_map": dict(self._roles)}})
        if self._impulse is not None:
            result["publication_ready"] = self._impulse.evaluate(result)
        self._last_result = result
        if publish:
            self.commit_candidate(result)
        return result

    def commit_warning(self, result: dict) -> bool:
        with self._lock:
            return bool(self._enabled and self._feed_ready and self._latest_available
                        and self._impulse is not None and result is self._last_result
                        and self._impulse.admit_warning(result))

    def commit_candidate(self, result: dict) -> bool:
        """Commit only the exact still-current evaluation; caller may add owner fencing."""
        with self._lock:
            if (not self._enabled or not self._feed_ready or result is not self._last_result
                    or not result.get("eligible")
                    or (self._impulse is not None and (not result.get("publication_ready") or not self._impulse.ready))):
                return False
            if self._confirmation_only:
                from .early_impulse_confirmation import is_confirmed
                if not is_confirmed(result):
                    return False
            if self._elapsed_time_windows and not self._latest_available and (
                not 0 <= self._mono() - result["frame_oldest_receive_ns"] <= self.max_age_ns
                or not -NS <= self._wall() - result["frame_oldest_exchange_ns"] <= self.max_age_ns
            ):
                return False
            if self._elapsed_time_windows and result.get("option_pair_evaluation_usable"):
                spot_key = next(key for key, role in self._roles.items() if role == "spot")
                spot = self._aligned_history[-1][spot_key]
                if not self._option_pair_frame_aligned_locked(
                    spot.timestamp_ns, self._mono(), self._wall(), spot.exchange_timestamp_ns,
                ):
                    return False
            # Publication time is alert-retention metadata, not broker quote age.
            published_ns = max(self._mono(), result["received_at_ns"]) if self._latest_available else result["received_at_ns"]
            if self.store.publish(result, now=published_ns / 1e9):
                self._signals += 1
                if self._impulse is not None:
                    self._impulse.admitted_signal(result)
                return True
            return False

    def accepted_option_quotes(self) -> dict[str, dict]:
        with self._lock:
            self._option_pair_ready_locked()
            return deepcopy(self._option_quotes)

    def snapshot(self) -> dict:
        with self._lock:
            now_ns = self._mono()
            option_now_wall = self._wall()
            option_now_mono = now_ns
            latest = {key: quotes[-1] for key, quotes in self._history.items() if quotes}
            ages = {key: (now_ns - quote.timestamp_ns) / 1e9 for key, quote in latest.items()}
            fresh = {
                key for key, age in ages.items()
                if 0 <= age <= self.max_age_ns / 1e9
                and (self._consumer_generation is None or (
                    latest[key].exchange_timestamp_ns is not None
                    and -1_000_000_000 <= option_now_wall - latest[key].exchange_timestamp_ns <= self.max_age_ns
                ))
            }
            fresh_count = len(fresh)
            core_ready = bool(self._roles) and (set(latest) if self._latest_available else fresh) == set(self._roles) and bool(self._enabled and self._feed_ready)
            if core_ready and not self._latest_available:
                receive_times = [latest[key].timestamp_ns for key in self._roles]
                core_ready = max(receive_times) - min(receive_times) <= self.max_skew_ns
                if core_ready and self._consumer_generation is not None:
                    exchange_times = [latest[key].exchange_timestamp_ns for key in self._roles]
                    core_ready = max(exchange_times) - min(exchange_times) <= self.max_skew_ns
            selection = self._option_pair_selection or {}
            # Readiness may retire an expired pair. Resolve it before taking
            # quote references so diagnostics cannot report evicted stale legs.
            option_pair_ready = self._option_pair_ready_locked(
                option_now_mono, option_now_wall
            )
            ce = self._option_quotes.get(str(selection.get("ce_key") or ""))
            pe = self._option_quotes.get(str(selection.get("pe_key") or ""))
            def option_age(quote):
                if not quote:
                    return None
                return {
                    "receive_age_ms": round((option_now_mono - int(quote["received_at_monotonic_ns"])) / 1e6, 3),
                    "exchange_age_ms": round((option_now_wall - quote["exchange_timestamp_ns"]) / 1e6, 3) if type(quote.get("exchange_timestamp_ns")) is int and quote["exchange_timestamp_ns"] > 0 else None,
                }
            receive_skew_ms = (
                round(abs(int(ce["received_at_monotonic_ns"]) - int(pe["received_at_monotonic_ns"])) / 1e6, 3)
                if ce and pe else None
            )
            exchange_skew_ms = (
                round(abs(int(ce["exchange_timestamp_ns"]) - int(pe["exchange_timestamp_ns"])) / 1e6, 3)
                if ce and pe and all(type(q.get("exchange_timestamp_ns")) is int and q["exchange_timestamp_ns"] > 0 for q in (ce, pe)) else None
            )
            spot_key = next(
                (key for key, role in self._roles.items() if role == "spot"), None
            )
            latest_frame_received_ns = (
                self._aligned_history[-1][spot_key].timestamp_ns
                if self._aligned_history and spot_key in self._aligned_history[-1]
                else None
            )
            option_pair_frame_aligned = (
                self._option_pair_frame_aligned_locked(
                    latest_frame_received_ns, option_now_mono, option_now_wall,
                    frame_exchange_ns=self._aligned_history[-1][spot_key].exchange_timestamp_ns,
                )
                if latest_frame_received_ns is not None else False
            )
            if not selection:
                option_pair_state = "NOT_SELECTED"
                option_pair_rejection_reason = "OPTION_PAIR_NOT_SELECTED"
            elif ce is None or pe is None:
                option_pair_state = (
                    "WAITING_FOR_BOTH_LEGS" if ce is None and pe is None
                    else "WAITING_FOR_CE" if ce is None else "WAITING_FOR_PE"
                )
                option_pair_rejection_reason = "OPTION_PAIR_LEG_MISSING"
            elif not option_pair_ready:
                option_pair_state = "PAIR_NOT_SYNCHRONIZED"
                option_pair_rejection_reason = "OPTION_PAIR_NOT_SYNCHRONIZED"
            elif not option_pair_frame_aligned:
                option_pair_state = "FRAME_MISALIGNED"
                option_pair_rejection_reason = "OPTION_PAIR_FRAME_MISALIGNED"
            else:
                option_pair_state = "READY"
                option_pair_rejection_reason = None
            frame_fresh = core_ready and bool(self._aligned_history)
            if self._elapsed_time_windows and frame_fresh and not self._latest_available:
                frame_fresh = all(
                    0 <= now_ns - q.timestamp_ns <= self.max_age_ns
                    and q.exchange_timestamp_ns is not None
                    and -NS <= option_now_wall - q.exchange_timestamp_ns <= self.max_age_ns
                    for q in self._aligned_history[-1].values()
                )
            current_result = self._last_result
            if current_result and ("components" in current_result or "decision_policy" in current_result):
                if (not core_ready
                        or (self._elapsed_time_windows and not frame_fresh)
                        or (not self._latest_available and now_ns - current_result.get("received_at_ns", 0) > self.max_age_ns)
                        or (current_result.get("option_pair_evaluation_usable") and not option_pair_frame_aligned)):
                    current_result = None
            window_status = None
            if self._latest_available:
                window_status = observation_coverage(self._history if core_ready else {}, tuple(self._roles))
            elif self._elapsed_time_windows:
                role_keys = {role: key for key, role in self._roles.items()}
                _, window_status = windows(
                    list(self._aligned_history) if frame_fresh else [],
                    max_anchor_age_ns=self.max_age_ns,
                    spot_key=role_keys.get("spot", ""), future_key=role_keys.get("future", ""),
                )
            return {"enabled": self._enabled, "feed_ready": self._feed_ready,
                "time_windows": window_status,
                "primary_window_seconds": HORIZONS[0] if self._elapsed_time_windows and not self._latest_available else None,
                "age_policy": "INFORMATION_ONLY" if self._latest_available else "STRICT",
                "calculation_window_kind": "OBSERVATION_COUNT" if self._latest_available else "LEGACY",
                "calculation_window_samples": MAX_HISTORY if self._latest_available else None,
                "futures_intelligence_enabled": self._futures_intelligence,
                 "confirmation_only_enabled": self._confirmation_only,
                "feature_process": self._feature_worker.snapshot() if self._feature_worker is not None else {"enabled":False},
                "futures_pressure_status": (self._pressure_latest.status if self._pressure_latest is not None else "UNAVAILABLE"),
                "futures_basis_computations": self._basis_cache.computations,
                "available_quote_count": len(latest),
                "exchange_age_seconds_by_instrument": {key: (option_now_wall - q.exchange_timestamp_ns) / NS
                    if type(q.exchange_timestamp_ns) is int and q.exchange_timestamp_ns > 0 else None for key, q in latest.items()},
                "core_frame_ready": core_ready,
                "feed_epoch": self._epoch, "consumer_generation": self._consumer_generation,
                "configured_roles": dict(self._roles),
                "history_sizes": {k: len(v) for k, v in self._history.items()},
                "aligned_history_size": len(self._aligned_history),
                "quote_age_seconds_by_instrument": ages,
                "fresh_quote_count": fresh_count,
                "stale_quote_count": max(0, len(self._roles) - fresh_count),
                "evaluations": self._evaluations, "aligned_evaluations": self._aligned_evaluations,
                "generated_signals": self._signals, "last_result": deepcopy(current_result),
                "progress": {
                    "inputs_received": self._evaluations,
                    "eligible_evaluations": self._aligned_evaluations,
                    "completed_evaluations": self._aligned_evaluations,
                    "committed_candidates": self._signals,
                },
                "impulse_lifecycle": self._impulse.snapshot() if self._impulse is not None else None,
                "option_quote_count": len(self._option_quotes),
                "option_pair_selection": (dict(self._option_pair_selection) if self._option_pair_selection is not None else None),
                "option_fresh_quote_count": sum(
                    0 <= now_ns - q["received_at_monotonic_ns"] <= self.max_age_ns
                    and type(q.get("exchange_timestamp_ns")) is int and q["exchange_timestamp_ns"] > 0
                    and -NS <= option_now_wall - q["exchange_timestamp_ns"] <= self.max_age_ns
                    for q in self._option_quotes.values()),
                "option_pair_ready": option_pair_ready,
                "option_pair_frame_aligned": option_pair_frame_aligned,
                "option_pair_state": option_pair_state,
                "option_pair_rejection_reason": option_pair_rejection_reason,
                "option_pair_evaluation_usable": bool(core_ready and option_pair_ready and option_pair_frame_aligned
                    and current_result and current_result.get("option_pair_evaluation_usable")),
                "option_pair_frame_received_ns": latest_frame_received_ns,
                "option_pair_skew_limit_ms": None if self._latest_available else self.max_skew_ns / 1e6,
                "option_pair_refresh": {
                    "ce_age": option_age(ce),
                    "pe_age": option_age(pe),
                    "receive_skew_ms": receive_skew_ms,
                    "exchange_skew_ms": exchange_skew_ms,
                    "invalidation_reasons": dict(self._option_invalidation_reasons),
                    "missing_legs": [
                        side for side, item in (("CE", ce), ("PE", pe)) if item is None
                    ],
                },
                "scanner_only": True, "order_routing_enabled": False}


