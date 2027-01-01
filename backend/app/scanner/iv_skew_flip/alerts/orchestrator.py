"""Alert-only orchestration for isolated NIFTY Weekly and BANKNIFTY Monthly samplers."""
from __future__ import annotations

from collections import Counter
from dataclasses import replace
from datetime import datetime
from typing import Any
from .aggregation import SourceMinuteAggregator
from .data_adapter import contract_identity, option_observation
from .oi_memory import OISessionMemory
from .quant_observation import atm_premium_scale
from .native_iv_trend_adapter import paired_trend_from_observations
from .wall_dissolution import WallPoint, observe_wall_dissolution
from .conditions import consolidation_shadow, evaluate_strategy_a, evaluate_strategy_b, even_strikes
from .session_notice import session_window
from .market_structure import directional_context, market_structure
from .strike_participation import adjacent_strike_evidence, strike_migration_evidence
from ..iv_provenance import valid_native_iv
from ..futures_context import (directional_alignment, unavailable_context,
                               combined_alert_decision, combined_directional_evidence, classify_directional_evidence)


def _unambiguous_current_samples(samples, underlying, expiry):
    """Do not let an ambiguous token or strike-side silently overwrite a leg.

    Isolate the affected strike, not the whole active chain. Incomplete but
    unambiguous legs remain observable for history and independent strategies.
    """
    rows = [row for row in samples if row.underlying.upper() == underlying and row.expiry == expiry]
    token_counts = Counter(str(row.token) for row in rows)
    leg_counts = Counter((row.strike,row.option_type) for row in rows)
    ambiguous = {row.strike for row in rows
                 if token_counts[str(row.token)] > 1 or leg_counts[(row.strike,row.option_type)] > 1}
    return {str(row.token):row for row in rows if row.strike not in ambiguous}, sorted(ambiguous)



def _bounded_shadow_pairs(by_strike, live_rows):
    """Select at most 16 complete current pairs, without copying quote history."""
    eligible = sorted(strike for strike, pair in by_strike.items()
                      if "CE" in pair and "PE" in pair)
    for strike in eligible[:16]:
        pair = by_strike[strike]
        yield strike, live_rows[pair["CE"]], live_rows[pair["PE"]], len(eligible)


def _native_pair_coverage(by_strike, live_rows, now_ns):
    """Coverage only, never an extra eligibility or capture-age gate."""
    counts = Counter(complete_native_pairs=0, incomplete_native_pairs=0, missing_quote_leg_pairs=0)
    for pair in by_strike.values():
        if not {"CE","PE"} <= pair.keys():
            counts["missing_quote_leg_pairs"] += 1
            continue
        legs = (live_rows[pair["CE"]],live_rows[pair["PE"]])
        complete = all(row.iv_input == "BROKER_NATIVE"
                       and valid_native_iv(row.iv,row.iv_source,row.iv_timestamp_ns,now_ns)
                       for row in legs)
        counts["complete_native_pairs" if complete else "incomplete_native_pairs"] += 1
    return dict(counts)


def _publication_candidates(candidates, *, now, now_ns, spot_price):
    """Publication only: keep calculations independent of the exchange clock.

    Within one directional evaluation, use the closest qualified momentum
    strike as the representative. Preserve all qualified strike identities in
    its evidence; never select an unqualified leg. OI-wall events stay distinct.
    """
    window = session_window(now)
    if window is None or not window[1] <= now_ns < window[2]:
        return [], "MARKET_CLOSED"
    if len({c.direction for c in candidates}) > 1:
        return list(candidates), None
    momentum = [c for c in candidates if c.strategy == "IV_VOLUME_MOMENTUM"]
    others = [c for c in candidates if c.strategy != "IV_VOLUME_MOMENTUM"]
    if not momentum:
        return others, None
    ranked = sorted(momentum, key=lambda c: (abs(c.strike - spot_price), c.strike))
    representative = ranked[0]
    if len(ranked) > 1:
        representative = replace(representative, metadata={**representative.metadata,
            "qualified_momentum_strikes": [
                {"strike": c.strike, "option_type": c.option_type,
                 "spot": c.spot, "premium": c.premium, "iv_change_points": c.iv_change_points,
                 "volume_ratio": c.volume_ratio,
                 "source_changes": c.metadata.get("checks", {}).get("change_timestamps_ns", {})}
                for c in ranked
            ], "qualified_momentum_count": len(ranked)})
    representative = replace(representative, metadata={
        **representative.metadata, "_directional_episode_claim": True})
    return [representative, *others], None


class IVEarlyEntryAlertEngine:
    """Consumes existing sampler data; never creates feeds or sends orders."""

    def __init__(self, store: Any, *, retention_minutes: int = 390,
                 frame_capture=None, research_observer=None, ai_shadow_lane=None,
                 max_iv_age_ns: int | None = None,
                 max_iv_comparison_interval_ns: int | None = None,
                 require_combined_futures: bool = False,
                 oi_memory_lane=None, market_intelligence_reader=None,
                 market_intelligence_mode="off", gradual_iv_shadow=False,
                 wall_dissolution_shadow=False) -> None:
        self.store = store
        self._mi_reader = market_intelligence_reader
        self._mi_mode = market_intelligence_mode
        self._require_combined_futures = require_combined_futures
        self._gradual_iv_shadow = bool(gradual_iv_shadow)
        self._wall_dissolution_shadow = bool(wall_dissolution_shadow)
        self._max_iv_age_ns = max_iv_age_ns
        self._max_iv_comparison_interval_ns = max_iv_comparison_interval_ns
        # Injection only, disabled in normal production construction.
        self._frame_capture = frame_capture
        # Offline replay injection only; no production observer is configured.
        self._research_observer = research_observer
        self._ai_shadow_lane = ai_shadow_lane
        self.aggregators = {
            "NIFTY": SourceMinuteAggregator(retention_minutes=retention_minutes),
            "BANKNIFTY": SourceMinuteAggregator(retention_minutes=retention_minutes),
        }
        self._last_results: dict[str, dict[str, Any]] = {}
        self._oi_memory_lane = oi_memory_lane
        self._oi_memory = OISessionMemory() if oi_memory_lane is None else None
        # Restore durable history once per underlying for the first authoritative
        # WebSocket snapshot after a process restart, even before a new signal.
        self._history_loaded: set[str] = set()
        # Restore each newly active identity once; a later ATM/expiry
        # attachment can expose contracts that were absent at startup.
        self._sampler_history_loaded: set[str] = set()  # spot journal only
        self._sampler_history_owners: dict[str, Any] = {}
        self._sampler_history_identities: dict[str, dict[str, tuple]] = {}
        self._history_retry_after: dict[str, float] = {}
        # Expiry/session cleanup is maintenance work, not a per-tick operation.
        # Run it at most once per minute per underlying; a backward clock jump
        # triggers an immediate sweep rather than postponing cleanup indefinitely.
        # The store sweep is global (it expires rows across both indices), so
        # one process-wide watermark prevents duplicate NIFTY/BANKNIFTY scans.
        self._last_expiry_sweep_ns: int | None = None
        self._expiry_sweep_interval_ns = 60_000_000_000
        self._last_spot_invalidation_ns: dict[str, int] = {}

    def watch(self, underlying: str, reason: str, now_ns: int) -> dict[str, Any]:
        """Clear live authorization on every failed gate; retain durable history."""
        stream_id = "NIFTY_WEEKLY" if underlying == "NIFTY" else "BANKNIFTY_MONTHLY"
        previous = self._last_results.get(stream_id, {})
        result = {**previous, "state": "WATCH", "underlying": underlying,
                  "signals_allowed": False, "reason": reason, "accepted_alerts": [],
                  "evaluated_at_ns": now_ns,
                  "reasons": [reason], "reason_counts": {}, "pressure_warning": None,
                  "evaluation_diagnostics": {"status": "BLOCKED", "reason": reason}}
        self._last_results[stream_id] = result
        return result

    def evaluate(
        self, *, sampler: Any, spot: Any, expiry: str, now: datetime, now_ns: int,
        underlying: str = "NIFTY", strike_step: float = 50.0,
        max_consolidation_points: float = 55.0, wall_tolerance_points: float = 15.0,
        spot_sync_tolerance_points: float = 5.0,
        sampler_snapshot: dict[str, Any] | None = None,
        futures_context: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if now.tzinfo is None:
            raise ValueError("alert engine requires timezone-aware datetime")
        underlying = str(underlying).strip().upper()
        if underlying not in self.aggregators:
            raise ValueError("early-entry alerts support only NIFTY and BANKNIFTY")
        aggregator = self.aggregators[underlying]
        last_expiry_sweep_ns = self._last_expiry_sweep_ns
        should_sweep_expiry = (
            last_expiry_sweep_ns is None
            or now_ns < last_expiry_sweep_ns
            or now_ns - last_expiry_sweep_ns >= self._expiry_sweep_interval_ns
        )
        from .async_persistence import AsyncIVAlertPersistence, PersistenceBackpressure
        maintenance_block = None
        expired_count = 0
        if should_sweep_expiry:
            try:
                expired_count = self.store.expire_session_alerts(now=now)
            except PersistenceBackpressure:
                maintenance_block = "ALERT_PERSISTENCE_BACKPRESSURE"
            else:
                # Advance only after durable-store ownership or explicit
                # pending-write admission. A refusal must be retried.
                self._last_expiry_sweep_ns = now_ns
        live_spot_stamp = int(getattr(spot, "timestamp_ns", 0) or 0)
        live_spot_price = float(getattr(spot, "price", 0) or 0)
        invalidated_count = 0
        # Apply the latest valid broker spot observation regardless of age.
        # A source-time watermark ensures one observation is never replayed as
        # a new lifecycle event on every sampler refresh.
        previous_spot_stamp = self._last_spot_invalidation_ns.get(underlying, 0)
        if (0 < live_spot_stamp <= now_ns and live_spot_stamp > previous_spot_stamp
                and live_spot_price > 0
                and not aggregator.conflicts_with_spot(live_spot_stamp, live_spot_price)):
            try:
                invalidated_count = self.store.invalidate_breached_oi_walls(
                    spot=live_spot_price, observed_at_ns=live_spot_stamp,
                    underlying=underlying,
                )
            except PersistenceBackpressure:
                maintenance_block = "ALERT_PERSISTENCE_BACKPRESSURE"
            else:
                self._last_spot_invalidation_ns[underlying] = live_spot_stamp
        # Lifecycle transitions update durable rows before strategy sampling.
        # Refresh the cached per-index history immediately, including when the
        # sampler is degraded and the evaluation returns WATCH below; otherwise
        # PagePush can keep presenting an obsolete EARLY_ENTRY state indefinitely.
        if expired_count or invalidated_count:
            try:
                refreshed = self.store.latest(limit=30, underlying=underlying)
            except Exception:
                # History is observational: a read outage must not block sampling.
                pass
            else:
                stream_id = "NIFTY_WEEKLY" if underlying == "NIFTY" else "BANKNIFTY_MONTHLY"
                cached = dict(self._last_results.get(stream_id, {
                    "state": "WATCH", "underlying": underlying,
                    "signals_allowed": False, "reason": "NOT_EVALUATED",
                }))
                cached["alerts"] = refreshed
                self._last_results[stream_id] = cached
        if not expiry:
            return self.watch(underlying, "WAITING_FOR_EXPIRY", now_ns)
        snapshot = sampler_snapshot if sampler_snapshot is not None else sampler.snapshot()
        if self._frame_capture is not None:
            try:
                self._frame_capture.offer(underlying=underlying, expiry=expiry,
                    now_ns=now_ns, snapshot=snapshot, spot=spot,
                    futures_context=futures_context, policy={
                        "strike_step":strike_step,
                        "max_consolidation_points":max_consolidation_points,
                        "wall_tolerance_points":wall_tolerance_points,
                        "spot_sync_tolerance_points":spot_sync_tolerance_points})
            except Exception:
                # Research capture must never suppress native signal evaluation.
                pass
        if snapshot.get("status") not in {"LIVE", "LAST_KNOWN"}:
            return self.watch(underlying, "SAMPLER_NOT_AVAILABLE", now_ns)
        # Never use display samples here: snapshot()["samples"] deliberately
        # carries forward last-good IV for UI continuity when current IV is None.
        # Only raw, source-timestamped broker observations may authorize an alert.
        samples = tuple(snapshot.get("live_samples", ()))
        if not samples:
            return self.watch(underlying, "NO_LIVE_OPTION_SAMPLES", now_ns)
        # Retired same-expiry strikes must not win the OI-wall selection.
        # Keep their history for replay, but evaluate only current identities.
        current, ambiguous_strikes = _unambiguous_current_samples(samples, underlying, expiry)
        if not current:
            return self.watch(underlying, "AMBIGUOUS_OPTION_PAIRS" if ambiguous_strikes
                              else "NO_CURRENT_EXPIRY_OPTION_SAMPLES", now_ns)
        identities = {token: contract_identity(row) for token, row in current.items()}
        restored = self._sampler_history_identities.setdefault(underlying, {})
        if self._sampler_history_owners.get(underlying) is not sampler:
            # Keep the overlap already in the aggregator. The new attachment
            # retires absent contracts; if they return later, restore again.
            restored = {token: identity for token, identity in restored.items()
                        if identities.get(token) == identity}
            self._sampler_history_identities[underlying] = restored
            self._sampler_history_owners[underlying] = sampler
        new_tokens = tuple(token for token, identity in identities.items()
                           if restored.get(token) != identity)
        restore_spot = underlying not in self._sampler_history_loaded
        if new_tokens or restore_spot:
            aggregator.restore_sampler_history(
                sampler, new_tokens, now_ns=now_ns,
                expected_identities=identities, restore_spot=restore_spot,
            )
            restored.update({token: identities[token] for token in new_tokens})
            self._sampler_history_loaded.add(underlying)
        # One immutable normalization per active token, shared by history
        # ingestion, both directional evaluations and OI-wall entry checks.
        # Never cache a decision across cycles: spot/futures/session inputs
        # can change even when the option source timestamp is unchanged.
        live_rows = {token: option_observation(row) for token, row in current.items()}
        aggregator.ingest_observations(live_rows.values(), spot, now_ns=now_ns)
        spot_conflict = aggregator.conflicts_with_spot(live_spot_stamp, live_spot_price)
        bars = aggregator.spot_bars(now_ns=now_ns)
        window = session_window(now)
        # Advisory only: OI session memory never joins any signal condition.
        # Degrade diagnostics independently if an observation cannot be processed.
        try:
            # Production receives raw accepted quote observations separately
            # in the runtime, even if broker IV is unavailable. Alert logic
            # only reads the latest advisory snapshot and never waits for it.
            oi_intelligence = (self._oi_memory_lane.snapshot(underlying, window=window, now_ns=now_ns)
                               if self._oi_memory_lane is not None else self._oi_memory.observe(
                                   underlying, live_rows.values(), window=window, now_ns=now_ns))
            if self._oi_memory_lane is not None:
                # Full per-contract intelligence is exposed once by the runtime.
                # Do not duplicate dozens of rows in each alert diagnostic.
                oi_intelligence = {key: value for key, value in oi_intelligence.items() if key != "contracts"}
                if isinstance(oi_intelligence.get("quant_observation"), dict):
                    oi_intelligence["quant_observation"] = {
                        key: value for key, value in oi_intelligence["quant_observation"].items()
                        if key != "contracts"}
        except Exception as exc:
            oi_intelligence = {"status": "UNAVAILABLE", "authorization": "OBSERVATION_ONLY",
                               "error": type(exc).__name__}
        structure = market_structure(bars, window=window, now_ns=now_ns,
                                     spot=live_spot_price, spot_timestamp_ns=live_spot_stamp)
        calibration = (consolidation_shadow(bars, fixed_limit=max_consolidation_points,
                       session_start_ns=window[1], now_ns=now_ns)
                       if window is not None and window[1] <= now_ns < window[2]
                       else {"status": "MARKET_CLOSED", "authorization": "OBSERVATION_ONLY"})
        shadow_only = calibration.get("fixed_pass") is False and calibration.get("shadow_pass") is True
        shadow_counts = Counter()
        # Strategy A uses at most four previous observations per leg. Do not
        # materialize and sort the entire retained session on every refresh.
        before_keys = {token: (int(getattr(live, "source_timestamp_ns", 0) or 0),
                               int(getattr(live, "oi_timestamp_ns", 0) or 0))
                       for token, live in current.items()}
        token_rows = {
            token: aggregator.option_tail(
                token, before=before_keys[token], now_ns=now_ns, limit=4,
                distinct_quotes=True,
                predicate=lambda row, identity=identities[token]: contract_identity(row) == identity,
            ) for token in current
        }
        by_strike: dict[float, dict[str, str]] = {}
        for token, row in current.items():
            if row.underlying.upper() != underlying or row.expiry != expiry:
                continue
            if row.option_type in {"CE", "PE"} and row.strike in even_strikes([row.strike], strike_step):
                by_strike.setdefault(float(row.strike), {})[row.option_type] = token

        # Current ATM premium scale is observational, using the existing exact
        # pair. Neither the fixed nor shadow consolidation gate is changed.
        premium_scale = {"status": "UNAVAILABLE", "authorization": "OBSERVATION_ONLY"}
        try:
            from math import floor
            atm = floor(live_spot_price/strike_step+.5)*strike_step
            pair = by_strike.get(float(atm), {})
            premium_scale = atm_premium_scale(
                pair=(live_rows.get(pair.get("CE")), live_rows.get(pair.get("PE"))),
                bars=bars, spot=live_spot_price, spot_timestamp_ns=live_spot_stamp,
                strike_step=strike_step, expiry=expiry, underlying=underlying,
                window=window, now_ns=now_ns, fixed_limit_points=max_consolidation_points)
        except Exception:
            pass
        pair_coverage = _native_pair_coverage(by_strike, live_rows, now_ns)
        # Compute once per index evaluation, not once per strike or direction.
        futures_shadow = futures_context or unavailable_context("NOT_PROVIDED")
        early_futures = combined_directional_evidence(
            futures_shadow, underlying=underlying, now_ns=now_ns,
            spot_price=live_spot_price, spot_stamp=live_spot_stamp, early_only=True)
        confirmed_futures = (combined_directional_evidence(
            futures_shadow, underlying=underlying, now_ns=now_ns,
            spot_price=live_spot_price, spot_stamp=live_spot_stamp)
            if self._require_combined_futures else None)
        candidates: list[Any] = []
        reasons: list[str] = []
        reason_counts = {"IV_VOLUME_MOMENTUM": Counter(), "OI_WALL_REJECTION": Counter()}
        pair_count = 0
        pressure_warnings: list[dict] = []
        for strike, pair in by_strike.items():
            if "CE" not in pair or "PE" not in pair:
                reason_counts["IV_VOLUME_MOMENTUM"]["MISSING_CE_PE_PAIR"] += 1
                continue
            pair_count += 1
            ce = token_rows.get(pair["CE"], ())
            pe = token_rows.get(pair["PE"], ())
            live_ce = live_rows[pair["CE"]]
            live_pe = live_rows[pair["PE"]]
            for direction, target_type in (("BULLISH", "CE"), ("BEARISH", "PE")):
                live_target = live_rows[pair[target_type]]
                strategy_inputs = dict(
                    now_ns=now_ns, expiry=expiry, bars=bars, ce=ce, pe=pe,
                    target=token_rows.get(pair[target_type], ()), direction=direction,
                    underlying=underlying, max_consolidation_points=max_consolidation_points,
                    spot_sync_tolerance_points=spot_sync_tolerance_points,
                    live_ce=live_ce, live_pe=live_pe, live_target=live_target,
                    current_spot=live_spot_price, current_spot_timestamp_ns=live_spot_stamp,
                    early_futures=early_futures,
                    confirmed_futures=confirmed_futures,
                    require_joint_futures=self._require_combined_futures,
                    ce_iv_previous=aggregator.previous_iv_capture(live_ce, now_ns=now_ns),
                    pe_iv_previous=aggregator.previous_iv_capture(live_pe, now_ns=now_ns),
                    max_iv_age_ns=self._max_iv_age_ns,
                    max_iv_comparison_interval_ns=self._max_iv_comparison_interval_ns,
                )
                result = evaluate_strategy_a(**strategy_inputs)
                # Re-evaluate only where the range gate differs. Shadow outputs
                # never join candidates, warnings, persistence or Telegram.
                if shadow_only and result.reasons == ("NOT_CONSOLIDATING",):
                    shadow = evaluate_strategy_a(**{**strategy_inputs,
                        "max_consolidation_points": calibration["shadow_limit"]})
                    if shadow.candidate is not None:
                        shadow_counts["QUALIFIED_" + direction] += 1
                    elif shadow.pressure_warning is not None:
                        shadow_counts[str(shadow.pressure_warning.get("state", "WATCH")) + "_" + direction] += 1
                    else:
                        shadow_counts.update(shadow.reasons or ("WATCH",))
                if result.pressure_warning is not None:
                    pressure_warnings.append(result.pressure_warning)
                if result.candidate is not None:
                    candidate = result.candidate
                    if candidate.metadata.get("joint_early_pressure"):
                        breadth = adjacent_strike_evidence(candidate, strike_step=strike_step,
                            by_strike=by_strike, live_rows=live_rows, token_rows=token_rows,
                            now_ns=now_ns)
                        migration = strike_migration_evidence(candidate, strike_step=strike_step,
                            by_strike=by_strike, live_rows=live_rows, token_rows=token_rows,
                            now_ns=now_ns, session_start_ns=window[1] if window else None,
                            reference_spot=live_spot_price)
                        candidate = replace(candidate, metadata={**candidate.metadata,
                            "adjacent_strike_participation": breadth,
                            "strike_pressure_migration": migration})
                    candidates.append(candidate)
                elif result.reasons:
                    reasons.extend(result.reasons)
                    reason_counts["IV_VOLUME_MOMENTUM"].update(result.reasons)

        # Opt-in shadow diagnostics only: no candidates, gates, persistence,
        # Telegram, or order side effects. Default OFF to protect live latency.
        gradual_shadow = {"status": "DISABLED", "authorization": "OBSERVATION_ONLY"}
        shadow_session_open = window is not None and window[1] <= now_ns < window[2]
        if self._gradual_iv_shadow and not shadow_session_open:
            gradual_shadow["status"] = "MARKET_CLOSED"
        if self._gradual_iv_shadow and shadow_session_open:
            counts = Counter()
            observed = []
            eligible_count = sum("CE" in pair and "PE" in pair for pair in by_strike.values())
            for strike, live_ce, live_pe, _ in _bounded_shadow_pairs(by_strike, live_rows):
                try:
                    ce_history = aggregator.native_iv_tail(
                        live_ce, now_ns=now_ns, session_start_ns=window[1])
                    pe_history = aggregator.native_iv_tail(
                        live_pe, now_ns=now_ns, session_start_ns=window[1])
                    observation = paired_trend_from_observations(
                        ce_history, pe_history, now_ns=now_ns,
                        session=str(window[0]), expiry=expiry, underlying=underlying)
                except Exception:
                    # Shadow research must never block live signal evaluation.
                    counts["SHADOW_ERROR"] += 1
                    continue
                counts[observation["status"]] += 1
                if observation["status"] == "OBSERVED":
                    observed.append({"strike": strike,
                        "divergence_pp": observation["directional_divergence_pp"]})
            gradual_shadow = {"status": "OBSERVATION_ONLY",
                "authorization": "OBSERVATION_ONLY",
                "counts": dict(counts), "observed_pairs": observed,
                "eligible_pairs": eligible_count,
                "evaluated_pairs": min(eligible_count, 16),
                "truncated_pairs": max(0, eligible_count-16)}
        # Rank current-roster walls by OI, but qualify each independently.
        # A distant or invalid high-OI wall must not hide a smaller valid
        # support/resistance rejection. At most one qualified wall per side
        # is published; all existing condition gates remain mandatory.
        def wall_histories(option_type: str):
            eligible: list[tuple[int, tuple[Any, ...]]] = []
            for token, live in live_rows.items():
                if live.option_type != option_type or live.strike not in even_strikes([live.strike], strike_step):
                    continue
                if live.oi is None or type(live.oi_timestamp_ns) is not int:
                    continue
                # Use the actual current wall quote, never the previous
                # sampled wall. Exclude its OI timestamp from the prior tail,
                # including carried-forward OI on newer price quotes.
                recent = aggregator.option_tail(
                    token, before=before_keys[token], now_ns=now_ns, limit=2,
                    predicate=lambda row: contract_identity(row) == identities[token],
                    oi_only=True, oi_before_ns=live.oi_timestamp_ns,
                )
                if len(recent) == 2:
                    eligible.append((int(live.oi), (*recent, live)))
            return [history for _, history in sorted(
                eligible, key=lambda item: (-item[0], float(item[1][-1].strike)))]

        ce_walls, pe_walls = wall_histories("CE"), wall_histories("PE")
        wall_dissolution_shadow = {"status": "DISABLED",
                                   "authorization": "OBSERVATION_ONLY"}
        if self._wall_dissolution_shadow and not shadow_session_open:
            wall_dissolution_shadow["status"] = "MARKET_CLOSED"
        if self._wall_dissolution_shadow and shadow_session_open:
            wall_shadow_counts = Counter()
            wall_shadow_observed = []
            for wall_rows in (*ce_walls, *pe_walls):
                previous, current_wall = wall_rows[-2:]
                try:
                    if any(row.source_timestamp_ns < window[1] or
                           row.oi_timestamp_ns < window[1] for row in (previous, current_wall)):
                        wall_shadow_counts["OUTSIDE_CURRENT_SESSION"] += 1
                        continue
                    if aggregator.wall_capture_conflict((previous, current_wall), prior_iv=None):
                        wall_shadow_counts["CONFLICTING_CAPTURE"] += 1
                        continue
                    def wall_point(row):
                        return WallPoint(
                            token=str(row.token), expiry=row.expiry,
                            session=str(window[0]), option_type=row.option_type,
                            strike=float(row.strike), oi=row.oi,
                            oi_observed_ns=row.oi_timestamp_ns,
                            quote_ns=row.source_timestamp_ns,
                            premium=row.ask, spot=row.spot_price)
                    observation = observe_wall_dissolution(
                        wall_point(previous), wall_point(current_wall),
                        now_ns=now_ns)
                except Exception:
                    wall_shadow_counts["SHADOW_ERROR"] += 1
                    continue
                wall_shadow_counts[observation["status"]] += 1
                if observation["status"] == "OBSERVED":
                    wall_shadow_observed.append({
                        "strike": current_wall.strike,
                        "option_type": current_wall.option_type,
                        "weakening_hypothesis": observation["weakening_hypothesis"],
                        "oi_change": observation["wall_oi_change"]})
            wall_dissolution_shadow = {
                "status": "OBSERVATION_ONLY", "authorization": "OBSERVATION_ONLY",
                "counts": dict(wall_shadow_counts),
                "observed_walls": wall_shadow_observed[:16]}
        wall_evaluations = {"BULLISH": 0, "BEARISH": 0}
        for direction in ("BULLISH", "BEARISH"):
            histories = pe_walls if direction == "BULLISH" else ce_walls
            entry_type = "CE" if direction == "BULLISH" else "PE"
            if not histories:
                reason = "INSUFFICIENT_WALL_OR_PRICE_HISTORY"
                reasons.append(reason)
                reason_counts["OI_WALL_REJECTION"][reason] += 1
                continue
            for wall_rows in histories:
                wall_strike = wall_rows[-1].strike
                entry_token = by_strike.get(float(wall_strike), {}).get(entry_type)
                entry_quote = live_rows.get(entry_token) if entry_token else None
                if entry_quote is None:
                    reason = "WAITING_FOR_FRESH_ENTRY_LEG_QUOTE"
                    reasons.append(reason)
                    reason_counts["OI_WALL_REJECTION"][reason] += 1
                    continue
                wall_evaluations[direction] += 1
                prior_wall_iv = aggregator.previous_iv_capture(wall_rows[-1], now_ns=now_ns)
                result = evaluate_strategy_b(
                    now_ns=now_ns, expiry=expiry, spot_bars=bars,
                    ce_wall_history=wall_rows if direction == "BEARISH" else (),
                    pe_wall_history=wall_rows if direction == "BULLISH" else (),
                    entry_quote=entry_quote, direction=direction,
                    underlying=underlying, wall_tolerance_points=wall_tolerance_points,
                    spot_sync_tolerance_points=spot_sync_tolerance_points,
                    max_iv_age_ns=self._max_iv_age_ns,
                    max_iv_comparison_interval_ns=self._max_iv_comparison_interval_ns,
                    wall_iv_previous=prior_wall_iv,
                    wall_capture_conflict=aggregator.wall_capture_conflict(wall_rows, prior_iv=prior_wall_iv),
                    current_spot=live_spot_price,
                    current_spot_timestamp_ns=live_spot_stamp,
                )
                if result.candidate is not None:
                    candidates.append(result.candidate)
                    break
                if result.reasons:
                    reasons.extend(result.reasons)
                    reason_counts["OI_WALL_REJECTION"].update(result.reasons)
        qualified_count = len(candidates)
        research_qualified = tuple(candidates) if self._research_observer is not None else None
        candidates, publication_block = _publication_candidates(
            candidates, now=now, now_ns=now_ns, spot_price=live_spot_price,
        )
        if spot_conflict:
            # Preserve raw source observations and diagnostics, but never
            # publish a decision using different prices for the same event.
            publication_block = "AMBIGUOUS_SPOT_SOURCE_TIMESTAMP"
            candidates = []
        if publication_block:
            reasons.append(publication_block)
        # Keep the exact observed geometry with any admitted signal so future
        # replay can compare outcomes without recomputing from later candles.
        directional = {direction: directional_context(structure, direction)
                       for direction in ("BULLISH", "BEARISH")}
        futures_directional = {
            direction: {**directional_alignment(futures_shadow, direction),
                        "combined_decision": (classify_directional_evidence(confirmed_futures, direction)
                            if confirmed_futures is not None else combined_alert_decision(
                                futures_shadow, underlying=underlying, now_ns=now_ns,
                                spot_price=live_spot_price, spot_stamp=live_spot_stamp,
                                direction=direction))}
            for direction in ("BULLISH", "BEARISH")}
        # A genuine simultaneous native CE/PE conflict remains a conflict.
        # Futures cannot choose a winner or independently authorize an alert.
        # Production requires positive direction evidence, not merely the
        # absence of opposition. Research callers retain their explicit legacy
        # policy. No persistence or Telegram mutation before this gate.
        directions = {candidate.direction for candidate in candidates}
        if len(directions) == 1:
            direction = next(iter(directions))
            combined = futures_directional[direction]["combined_decision"]
            early_aligned = (early_futures.get("label") == "EARLY_PRESSURE"
                             and early_futures.get("direction") == direction)
            early_opposed = (early_futures.get("label") == "EARLY_PRESSURE"
                             and early_futures.get("direction") != direction)
            if combined["blocks_alert"] or (self._require_combined_futures and early_opposed):
                publication_block = "FUTURES_DIRECTION_CONFLICT"
                reasons.append(publication_block)
                candidates = []
            elif self._require_combined_futures:
                # A short early-pressure lane requires its own sampled trade
                # corroboration. A wall entry needs independently strong
                # futures confirmation; OI remains fundamental to wall setups.
                candidates = [c for c in candidates if
                              combined["label"] == "ALIGNED" or
                              (early_aligned and c.strategy == "IV_VOLUME_MOMENTUM"
                               and c.metadata.get("joint_futures_confirmation") == "EARLY_PRESSURE")]
                if not candidates:
                    publication_block = "FUTURES_CONFIRMATION_REQUIRED"
                    reasons.append(publication_block)
        candidates = [replace(candidate, metadata={**candidate.metadata,
                       "futures_positioning_shadow": futures_shadow,
                       "futures_directional_alignment": futures_directional[candidate.direction],
                       "market_structure": structure,
                       "_directional_publication_guard": True,
                       "directional_context": directional.get(candidate.direction, {})})
                      for candidate in candidates]
        if self._mi_mode != "off" and candidates:
            from app.market_data.market_intelligence_admission import assess_context, publication_allowed
            from app.market_data.market_intelligence_live_evidence import native_pair_evidence
            context = futures_context if isinstance(futures_context,dict) else {}
            latest = context.get("latest") if isinstance(context.get("latest"),dict) else {}
            future_stamp = latest.get("future_timestamp_ns")
            generation,frames = self._mi_reader() if callable(self._mi_reader) else (None,())
            gated=[]
            for candidate in candidates:
                pair = by_strike.get(float(candidate.strike), {})
                native_pair = _native_pair_coverage({candidate.strike: pair},live_rows,now_ns)["complete_native_pairs"] == 1
                ce,pe=live_rows.get(pair.get("CE")),live_rows.get(pair.get("PE"))
                direction="BUY" if candidate.direction=="BULLISH" else "SELL"
                native=native_pair_evidence(ce,pe,
                    aggregator.previous_iv_capture(ce,now_ns=now_ns) if ce is not None else None,
                    aggregator.previous_iv_capture(pe,now_ns=now_ns) if pe is not None else None,
                    now_ns=now_ns,session_day=now.date(),direction=direction,
                    max_age_ns=self._max_iv_age_ns or 60_000_000_000,
                    max_interval_ns=self._max_iv_comparison_interval_ns or 120_000_000_000)
                # At the actual evaluation clock (not a historical tick),
                # require an already-published frame containing the exact
                # futures and option source quotes used by this candidate.
                cutoff=now_ns
                shared=assess_context(frames,scanner="VOLATILITY_PULSE_PRO",underlying=underlying,
                    direction="BUY" if candidate.direction=="BULLISH" else "SELL",
                    now_ns=now_ns,source_ns=cutoff,
                    future_key=f"NFO:NFO:{context.get('future_token')}" if context.get("future_token") else None,
                    future_expiry=context.get("future_expiry"),generation=generation,
                    option_expiry=expiry,native_confirmed=native_pair,native_evidence=native,require_native_alignment=True,
                    expected_future_source_ns=future_stamp,require_directional=True)
                if publication_allowed(self._mi_mode,shared):
                    gated.append(replace(candidate,metadata={**candidate.metadata,"market_intelligence":shared}))
                else:
                    reasons.append(shared["reason"])
            # Do not let the new gate arbitrate existing opposite candidates
            # into a unilateral entry. Native conflicts remain conflicts.
            if len({c.direction for c in candidates}) <= 1:
                candidates=gated
                if not candidates:
                    publication_block="SHARED_MARKET_INTELLIGENCE_GATE"
            else:
                # Preserve existing conflict handling without alert authority.
                pass
        if maintenance_block:
            # Compute strategy evidence despite storage pressure, but never
            # publish a candidate ahead of necessary lifecycle operations.
            reasons.append(maintenance_block)
            publication_block = maintenance_block
            candidates = []
        # Warning is observational only and suppressed on opposing pressure,
        # closed sessions or any qualified entry. Never arbitrate a conflict
        # into a directional warning.
        warning = None
        warning_directions = {item["direction"] for item in pressure_warnings}
        if (self._mi_mode != "enforce" and not publication_block and not candidates and len(warning_directions) == 1
                and pressure_warnings):
            ranked_warnings = sorted(pressure_warnings,
                key=lambda item: (item.get("state") != "PRE_MOVE",
                                  abs(item["strike"] - live_spot_price), item["strike"]))
            warning = {**ranked_warnings[0], "qualified_strikes": len(ranked_warnings),
                       "market_structure": structure,
                       "futures_positioning_shadow": futures_shadow,
                       "futures_directional_alignment": futures_directional[ranked_warnings[0]["direction"]],
                       "directional_context": directional.get(ranked_warnings[0]["direction"], {})}
        # Persist only valid EARLY_ENTRY transitions; store enforces durable cooldown.
        persisted = []
        conflicts = []
        conflict_records = []
        directions = {candidate.direction for candidate in candidates}
        if len(directions) > 1:
            conflicts = candidates
            for candidate in conflicts:
                conflict_records.append(self.store.record_conflict(candidate))
        else:
            for candidate in candidates:
                if isinstance(self.store, AsyncIVAlertPersistence):
                    persisted.append(self.store.record(candidate, context={
                        "now_ns": now_ns, "spot_price": live_spot_price,
                        "spot_timestamp_ns": live_spot_stamp,
                    }))
                else:
                    persisted.append(self.store.record(candidate))
        if self._ai_shadow_lane is not None and not conflicts:
            for candidate, decision in zip(candidates,persisted):
                if decision.get("accepted"):
                    try:
                        self._ai_shadow_lane.offer(candidate,event_id=decision["event_id"],
                            now_ns=now_ns,spot_price=live_spot_price,spot_timestamp_ns=live_spot_stamp)
                    except Exception:
                        # Native persistence already completed. Shadow failure
                        # cannot alter publication, Telegram or signal state.
                        pass
        if research_qualified is not None:
            # The observer cannot authorize publication: it runs only after
            # the private replay store has made the actual decision.
            self._research_observer(qualified=research_qualified, selected=candidates,
                persisted=persisted, conflicts=conflicts, conflict_records=conflict_records,
                publication_block=publication_block, structure=structure,
                futures_shadow=futures_shadow, futures_directional=futures_directional,
                now_ns=now_ns, spot_price=live_spot_price, spot_timestamp_ns=live_spot_stamp)
        state = "CONFLICT" if conflicts else ("EARLY_ENTRY" if any(item.get("accepted") for item in persisted) else "WATCH")
        # Read the durable alert rows only when a new alert was accepted.
        # The cached list is then carried by runtime snapshots so the browser
        # receives new alerts over the page WebSocket without polling every 3s.
        stream_id = "NIFTY_WEEKLY" if underlying == "NIFTY" else "BANKNIFTY_MONTHLY"
        previous_alerts = self._last_results.get(stream_id, {}).get("alerts", [])
        latest_alerts = (
            self.store.latest(limit=30, underlying=underlying)
            if any(item.get("accepted") for item in persisted)
            else previous_alerts
        )
        result = {
            "state": state, "underlying": underlying, "expiry": expiry,
            "calibration_status": "PILOT" if underlying == "BANKNIFTY" else "ESTABLISHED_NIFTY_RULESET",
            "signals_allowed": state == "EARLY_ENTRY",
            "accepted_alerts": persisted,
            "pressure_warning": warning,
            "alerts": latest_alerts,
            "conflict_records": conflict_records,
            "conflicts": [
                {"strategy": item.strategy, "strike": item.strike, "direction": item.direction,
                 "option_type": item.option_type, "reason": item.reason}
                for item in conflicts
            ],
            "reasons": sorted(set(reasons))[-20:],
            "reason_counts": {name: dict(counts) for name, counts in reason_counts.items()},
            "evaluation_diagnostics": {
                "status": "EVALUATED", "publication_block": publication_block,
                "combined_futures_required": self._require_combined_futures,
                "spot_timestamp_conflicts": aggregator.spot_timestamp_conflicts,
                "spot_range_points": (max(b.high for b in bars[-15:]) - min(b.low for b in bars[-15:])) if bars else None,
                "max_consolidation_points": max_consolidation_points,
                "volatility_calibration": {**calibration, "shadow_only_results": dict(shadow_counts),
                                           "atm_premium_scale": premium_scale},
                "market_structure": structure,
                "futures_positioning_shadow": futures_shadow,
                "futures_directional_alignment": futures_directional,
                "futures_early_pressure": early_futures,
                "directional_context": directional,
                "spot_sync_tolerance_points": spot_sync_tolerance_points,
                "wall_tolerance_points": wall_tolerance_points,
                "active_option_samples": len(current), "matched_pairs": pair_count,
                "native_pair_coverage": {**pair_coverage, "ambiguous_strikes": ambiguous_strikes,
                                         "authorization": "DIAGNOSTIC_ONLY"},
                "gradual_iv_shadow": gradual_shadow,
                "wall_dissolution_shadow": wall_dissolution_shadow,
                "oi_intelligence": oi_intelligence,
                "wall_candidates": {"CE": len(ce_walls), "PE": len(pe_walls)},
                "wall_evaluations": wall_evaluations,
                "qualified_candidates": qualified_count, "publication_candidates": len(candidates),
                "pressure_warning_candidates": len(pressure_warnings),
                "continuation_candidates": sum(item.get("state") == "CONTINUATION"
                                               for item in pressure_warnings),
                "pressure_warning_conflict": len(warning_directions) > 1,
                "store_rejections": dict(Counter(str(item.get("reason") or "UNKNOWN")
                    for item in persisted if not item.get("accepted"))),
            },
            "completed_spot_bars": len(bars),
            "completed_option_contracts": len(token_rows),
            "evaluated_at_ns": now_ns,
        }
        self._last_results[stream_id] = result
        return result

    def snapshot(self, underlying: str = "NIFTY") -> dict[str, Any]:
        symbol = str(underlying).strip().upper()
        if symbol not in self.aggregators:
            raise ValueError("early-entry alerts support only NIFTY and BANKNIFTY")
        stream_id = "NIFTY_WEEKLY" if symbol == "NIFTY" else "BANKNIFTY_MONTHLY"
        result = dict(self._last_results.get(stream_id, {
            "state": "WATCH", "underlying": symbol,
            "signals_allowed": False, "reason": "NOT_EVALUATED",
        }))
        # The production store exposes only in-memory receipt/history views.
        # Snapshot callers cannot re-enter SQL or authorize pending candidates.
        async_health = getattr(self.store, "health", None)
        decision_at = getattr(self.store, "decision_at", None)
        if callable(async_health) and callable(decision_at):
            health = async_health()
            result["persistence"] = health
            if symbol in health["history_ready"]:
                result["alerts"] = self.store.latest(limit=30, underlying=symbol)
                result["history_recovery"] = "RESTORED"
            else:
                result["history_recovery"] = "RETRY_PENDING"
            stamp = result.get("evaluated_at_ns")
            if (type(stamp) is int and result.get("evaluation_diagnostics", {}).get("status") == "EVALUATED"
                    and not result.get("evaluation_diagnostics", {}).get("publication_block")
                    and result.get("accepted_alerts")):
                receipts = decision_at(symbol, stamp)
                if receipts:
                    result["accepted_alerts"] = receipts
                    if any(item.get("accepted") is True for item in receipts):
                        result["state"] = "EARLY_ENTRY"
                        result["signals_allowed"] = True
            return result
        if symbol not in self._history_loaded:
            from time import monotonic
            if monotonic() >= self._history_retry_after.get(symbol, 0.0):
                latest = getattr(self.store, "latest", None)
                if not callable(latest):
                    self._history_loaded.add(symbol)
                else:
                    try:
                        recovered = latest(limit=30, underlying=symbol)
                    except Exception as exc:
                        # History recovery is observational; retry at a bounded cadence.
                        result["history_recovery"] = "RETRY_PENDING"
                        result["history_recovery_error"] = type(exc).__name__
                        self._history_retry_after[symbol] = monotonic() + 5.0
                    else:
                        result["alerts"] = recovered
                        result["history_recovery"] = "RESTORED"
                        self._history_loaded.add(symbol)
                        self._history_retry_after.pop(symbol, None)
                        self._last_results[stream_id] = dict(result)
            else:
                result["history_recovery"] = "RETRY_PENDING"
        return result

    def snapshot_all(self) -> dict[str, dict[str, Any]]:
        return {"NIFTY": self.snapshot("NIFTY"), "BANKNIFTY": self.snapshot("BANKNIFTY")}


__all__ = ["IVEarlyEntryAlertEngine"]


