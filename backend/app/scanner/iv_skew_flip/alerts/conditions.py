"""Pure early-entry condition evaluators. No I/O, broker calls, or order placement."""
from __future__ import annotations

from collections.abc import Sequence
from math import isfinite
from statistics import median

from ..iv_provenance import valid_alert_iv_input
from ..nse_fno_session import same_ist_session
from .models import AlertCandidate, AlertState, OptionObservation, SpotBar, StrategyEvaluation

NS = 1_000_000_000

def _positive(value: float | int | None) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and isfinite(value) and value > 0


def _structurally_valid(row: OptionObservation, underlying: str = "NIFTY", now_ns: int | None = None) -> tuple[str, ...]:
    errors: list[str] = []
    if not row.token or not row.expiry or row.underlying.upper() != underlying.upper(): errors.append("WRONG_UNIVERSE")
    if row.option_type not in {"CE", "PE"}: errors.append("INVALID_OPTION_TYPE")
    if row.source_timestamp_ns <= 0 or row.spot_timestamp_ns <= 0: errors.append("INVALID_SOURCE_TIMESTAMP")
    if not _positive(row.spot_price): errors.append("INVALID_SPOT")
    if not _positive(row.iv): errors.append("INVALID_IV")
    if not valid_alert_iv_input(row.iv_input, getattr(row, "iv_source", None),
                                getattr(row, "iv_timestamp_ns", None), now_ns):
        errors.append("INVALID_IV_PROVENANCE")
    if not (_positive(row.bid) and _positive(row.ask) and row.ask >= row.bid): errors.append("INVALID_MARKET_DEPTH")
    if (row.oi is None or isinstance(row.oi, bool) or not isinstance(row.oi, int) or row.oi < 0
            or isinstance(row.oi_timestamp_ns, bool)
            or not isinstance(row.oi_timestamp_ns, int) or row.oi_timestamp_ns <= 0):
        errors.append("INVALID_OI")
    if row.volume is None or row.volume < 0: errors.append("INVALID_VOLUME")
    return tuple(errors)


def _oi_absent(row: OptionObservation) -> bool:
    return row.oi is None and row.oi_timestamp_ns is None


def _momentum_errors(row: OptionObservation, underlying: str, now_ns: int) -> tuple[str, ...]:
    errors = _structurally_valid(row, underlying, now_ns)
    # Only explicit absence may be observed without OI; malformed, negative
    # or future OI data must not be treated as a missing field.
    return tuple(error for error in errors if not (error == "INVALID_OI" and _oi_absent(row)))


def _same_contract(rows: Sequence[OptionObservation], option_type: str) -> bool:
    return bool(rows) and all(
        row.option_type == option_type and row.expiry == rows[0].expiry
        and row.strike == rows[0].strike and row.token == rows[0].token
        for row in rows
    )


def consolidation_shadow(bars: Sequence[SpotBar], *, fixed_limit: float,
                         session_start_ns: int, now_ns: int) -> dict[str, object]:
    """Observe bounded, non-authorizing calibration from prior spot ranges.

    Three disjoint earlier 15-bar windows provide the reference. Current
    evaluation bars never enter the proposed limit. No live gate changes.
    """
    result = {"status": "WARMING", "fixed_limit": fixed_limit,
              "shadow_limit": None, "current_range": None,
              "fixed_pass": None, "shadow_pass": None,
              "authorization": "OBSERVATION_ONLY"}
    if not _positive(fixed_limit):
        return {**result, "status": "INVALID_LIMIT"}
    recent = tuple(bars[-60:])
    if len(recent) < 60 or any(
        type(b.timestamp_ns) is not int or not session_start_ns <= b.timestamp_ns <= now_ns
        for b in recent
    ):
        return result
    if any(b.timestamp_ns <= a.timestamp_ns for a,b in zip(recent,recent[1:])):
        return {**result, "status": "INVALID_BAR_ORDER"}
    if any(not all(_positive(v) for v in (b.open,b.high,b.low,b.close))
           or b.high < max(b.open,b.close,b.low) or b.low > min(b.open,b.close,b.high)
           for b in recent):
        return {**result, "status": "INVALID_BAR"}
    def price_range(rows):
        return max(b.high for b in rows)-min(b.low for b in rows)
    prior_ranges = [price_range(recent[i:i+15]) for i in (0,15,30)]
    current_range = price_range(recent[-15:])
    # Research-only bound, not a calibrated live threshold.
    shadow_limit = min(1.5*fixed_limit, max(fixed_limit, float(median(prior_ranges))))
    return {**result, "status": "READY", "prior_ranges": prior_ranges,
            "current_range": current_range, "shadow_limit": shadow_limit,
            "fixed_pass": current_range <= fixed_limit,
            "shadow_pass": current_range <= shadow_limit,
            "reference_end_ns": recent[44].timestamp_ns,
            "evaluation_end_ns": recent[-1].timestamp_ns}


def _established_breakout(bars: Sequence[SpotBar], direction: str,
                          spot: float, spot_timestamp_ns: int) -> dict[str, object] | None:
    """Detect a completed two-close continuation, not an age or cooldown gate.

    Use the preceding 13 completed bars as the reference range. One initial
    breakout close is deliberately insufficient. Require the latest spot to
    remain outside the range; a reclaim back into the range is not a chase.
    This is a provisional structure rule, not a calibrated probability.
    """
    if len(bars) != 15 or not _positive(spot) or type(spot_timestamp_ns) is not int:
        return None
    if spot_timestamp_ns < bars[-1].timestamp_ns:
        return None
    reference = bars[:-2]
    high, low = max(b.high for b in reference), min(b.low for b in reference)
    closes = [b.close for b in bars[-2:]]
    beyond = (all(close > high for close in closes) and spot > high
              if direction == "BULLISH" else
              all(close < low for close in closes) and spot < low)
    if not beyond:
        return None
    return {"reference_high": high, "reference_low": low,
            "breakout_closes": closes, "spot": spot,
            "spot_timestamp_ns": spot_timestamp_ns,
            "breakout_bar_timestamps_ns": [b.timestamp_ns for b in bars[-2:]]}


def _opposite_trade_evidence(target_previous, target_live, opposite_history, opposite_live):
    """Bounded same-strike counterflow inference using actual source intervals.

    No maximum age or pair-skew restriction. Overlap is needed only to call
    two changes competing evidence, never to accept an otherwise valid tick.
    Reuse the existing 2.5x participation and 2x spread-quality conventions.
    """
    a, b = opposite_history[-2:]
    z = opposite_live
    result = {"status": "UNAVAILABLE", "conflict": False,
              "opposite_option_type": z.option_type,
              "provenance": "SAMPLED_TRADE_INFERENCE_NOT_AGGRESSOR_PROOF"}
    if (not all(type(row.volume) is int and row.volume >= 0 for row in (a,b,z))
            or not all(_positive(row.ltp) for row in (b,z,target_previous,target_live))):
        return result
    baseline_volume = b.volume-a.volume
    baseline_interval = b.source_timestamp_ns-a.source_timestamp_ns
    current_volume = z.volume-b.volume
    current_interval = z.source_timestamp_ns-b.source_timestamp_ns
    if (baseline_volume <= 0 or baseline_interval <= 0
            or current_interval <= 0 or current_volume < 0):
        return result
    overlap = (max(b.source_timestamp_ns,target_previous.source_timestamp_ns)
               < min(z.source_timestamp_ns,target_live.source_timestamp_ns))
    ratio = (current_volume*baseline_interval)/(baseline_volume*current_interval)
    opposite_return = (z.ltp-b.ltp)/b.ltp
    target_return = (target_live.ltp-target_previous.ltp)/target_previous.ltp
    checks = {
        "overlapping_observed_changes": overlap,
        "volume_rate_expansion": ratio >= 2.5,
        "rising_traded_premium": z.ltp > b.ltp and z.ltp >= b.ask and z.ltp > z.bid,
        "supportive_quotes": z.ask > b.ask and z.bid >= b.bid,
        "spread_quality": 0 < z.ask-z.bid <= 2*(b.ask-b.bid) and b.ask > b.bid,
        "relative_premium_progress": opposite_return >= target_return > 0,
    }
    conflict = all(checks.values())
    return {**result, "status": "OPPOSING_PARTICIPATION" if conflict else "NO_CONFIRMED_CONFLICT",
            "conflict": conflict, "checks": checks,
            "opposite_volume_increment": current_volume, "opposite_volume_rate_ratio": ratio,
            "opposite_premium_return": opposite_return, "target_premium_return": target_return,
            "opposite_source_interval_ns": [b.source_timestamp_ns,z.source_timestamp_ns],
            "target_source_interval_ns": [target_previous.source_timestamp_ns,target_live.source_timestamp_ns]}


def evaluate_strategy_a(*, now_ns: int, expiry: str, bars: Sequence[SpotBar], underlying: str = "NIFTY", max_consolidation_points: float = 55.0, spot_sync_tolerance_points: float = 5.0,
                         ce: Sequence[OptionObservation], pe: Sequence[OptionObservation],
                         target: Sequence[OptionObservation], direction: str,
                         live_ce: OptionObservation, live_pe: OptionObservation,
                         live_target: OptionObservation,
                         current_spot: float | None = None,
                         current_spot_timestamp_ns: int | None = None,
                         early_futures: dict | None = None,
                         confirmed_futures: dict | None = None,
                         require_joint_futures: bool = False,
                         max_iv_age_ns: int | None = None,
                         max_iv_comparison_interval_ns: int | None = None,
                         ce_iv_previous: OptionObservation | None = None,
                         pe_iv_previous: OptionObservation | None = None,
                         _short_joint: bool = False) -> StrategyEvaluation:
    """Evaluate independent source-event history against current live observations.

    CE/PE use two prior source observations. Target volume uses four prior
    observations (three baseline increments) plus the current cumulative
    volume increment. No trading-time window or fixed observation cadence is
    imposed; source timestamps and event ordering are integrity gates; observation age is diagnostic only.
    """
    direction = direction.upper()
    if direction not in {"BULLISH", "BEARISH"}:
        return StrategyEvaluation(AlertState.INVALIDATED, reasons=("INVALID_DIRECTION",))
    # Try a short joint lane only when the longer native setup would be
    # delayed by its history or range requirement. Never relax native rules.
    if (not _short_joint and early_futures
            and early_futures.get("label") == "EARLY_PRESSURE"
            and early_futures.get("direction") == direction
            and (len(bars) < 15 or len(target) < 4
                 or max(b.high for b in bars[-15:])-min(b.low for b in bars[-15:]) > max_consolidation_points)):
        short = evaluate_strategy_a(now_ns=now_ns, expiry=expiry, bars=bars,
            underlying=underlying, max_consolidation_points=max_consolidation_points,
            spot_sync_tolerance_points=spot_sync_tolerance_points,
            ce=ce, pe=pe, target=target, direction=direction,
            live_ce=live_ce, live_pe=live_pe, live_target=live_target,
            current_spot=current_spot, current_spot_timestamp_ns=current_spot_timestamp_ns,
            early_futures=early_futures,
            confirmed_futures=confirmed_futures, require_joint_futures=require_joint_futures,
            max_iv_age_ns=max_iv_age_ns,
            max_iv_comparison_interval_ns=max_iv_comparison_interval_ns,
            ce_iv_previous=ce_iv_previous, pe_iv_previous=pe_iv_previous,
            _short_joint=True)
        if short.candidate is not None or short.reasons == ("JOINT_OPPOSITE_OPTION_PARTICIPATION",):
            return short
    min_bars = 2 if _short_joint else 15
    target_count = 2 if _short_joint else 4
    if len(bars) < min_bars:
        return StrategyEvaluation(AlertState.WATCH, reasons=("INSUFFICIENT_SPOT_BUCKETS",))
    last_bars = tuple(bars[-3:] if _short_joint else bars[-15:])
    stamps = [b.timestamp_ns for b in last_bars]
    if (any(b.timestamp_ns <= 0 or b.timestamp_ns > now_ns for b in last_bars)
            or any(b <= a for a, b in zip(stamps, stamps[1:]))):
        return StrategyEvaluation(AlertState.WATCH, reasons=("INVALID_SPOT_BUCKET_ORDER",))
    if any(not (_positive(b.open) and _positive(b.high) and _positive(b.low) and _positive(b.close))
           or b.high < max(b.open, b.close, b.low) or b.low > min(b.open, b.close, b.high)
           for b in last_bars):
        return StrategyEvaluation(AlertState.WATCH, reasons=("INVALID_SPOT_BAR",))
    if max(b.high for b in last_bars)-min(b.low for b in last_bars) > max_consolidation_points:
        return StrategyEvaluation(AlertState.WATCH, reasons=("NOT_CONSOLIDATING",))
    if len(ce) < 2 or len(pe) < 2 or len(target) < target_count:
        return StrategyEvaluation(AlertState.WATCH, reasons=("INSUFFICIENT_OPTION_HISTORY",))

    ce3, pe3, tgt = tuple(ce[-2:]), tuple(pe[-2:]), tuple(target[-target_count:])
    if (not _same_contract(ce3, "CE") or not _same_contract(pe3, "PE")
            or not _same_contract(tgt, tgt[-1].option_type)):
        return StrategyEvaluation(AlertState.WATCH, reasons=("CONTRACT_OR_EXPIRY_MISMATCH",))
    live_rows = (live_ce, live_pe, live_target)
    for live, history in ((live_ce, ce3), (live_pe, pe3), (live_target, tgt)):
        if (live.token != history[-1].token or live.expiry != expiry
                or live.strike != history[-1].strike
                or live.option_type != history[-1].option_type):
            return StrategyEvaluation(AlertState.WATCH, reasons=("LIVE_CONTRACT_MISMATCH",))
    if (ce3[-1].strike != pe3[-1].strike or ce3[-1].expiry != expiry
            or pe3[-1].expiry != expiry or tgt[-1].expiry != expiry
            or ce3[-1].strike != tgt[-1].strike):
        return StrategyEvaluation(AlertState.WATCH, reasons=("PAIR_NOT_SAME_STRIKE_EXPIRY",))
    # Reject malformed observations before event-order checks so corrupt
    # source/OI timestamps cannot be hidden by a secondary validation result.
    for series in (ce3, pe3, tgt):
        if any(_momentum_errors(row, underlying, now_ns) for row in series):
            return StrategyEvaluation(AlertState.WATCH, reasons=("INVALID_HISTORICAL_OBSERVATION",))
        if any(row.source_timestamp_ns > now_ns or row.spot_timestamp_ns > now_ns
               or (row.oi_timestamp_ns is not None and row.oi_timestamp_ns > now_ns) for row in series):
            return StrategyEvaluation(AlertState.WATCH, reasons=("INVALID_HISTORICAL_TIMESTAMP",))

    # Each feed is asynchronous. Compare ordered changes from each source;
    # observation age and inter-arrival spacing are diagnostic, not eligibility gates.
    for series in (ce3, pe3, tgt):
        if len({row.source_timestamp_ns for row in series}) != len(series):
            return StrategyEvaluation(AlertState.WATCH, reasons=("INSUFFICIENT_DISTINCT_QUOTE_HISTORY",))
        event_keys = [(row.source_timestamp_ns, int(row.oi_timestamp_ns or 0)) for row in series]
        if any(b <= a for a, b in zip(event_keys, event_keys[1:])):
            return StrategyEvaluation(AlertState.WATCH, reasons=("INVALID_OBSERVATION_ORDER",))
    for row, history in ((live_ce, ce3), (live_pe, pe3), (live_target, tgt)):
        if _momentum_errors(row, underlying, now_ns):
            return StrategyEvaluation(AlertState.WATCH, reasons=("INVALID_LIVE_OBSERVATION",))
        if (row.source_timestamp_ns > now_ns or row.spot_timestamp_ns > now_ns
                or (row.oi_timestamp_ns is not None and row.oi_timestamp_ns > now_ns)):
            return StrategyEvaluation(AlertState.WATCH, reasons=("INVALID_LIVE_TIMESTAMP",))
        # A recently sampled snapshot may still contain the exact last quote
        # from the prior captured event. Require each live leg to advance its
        # source-event key; this prevents reusing an unchanged snapshot without
        # imposing any maximum age or synchronization interval.
        if (max_iv_age_ns is not None and row.iv_timestamp_ns is not None
                and now_ns - row.iv_timestamp_ns > max_iv_age_ns):
            return StrategyEvaluation(AlertState.WATCH, reasons=("STALE_LIVE_IV",))
        live_event = (row.source_timestamp_ns, int(row.oi_timestamp_ns or 0))
        prior_event = (history[-1].source_timestamp_ns, int(history[-1].oi_timestamp_ns or 0))
        if live_event <= prior_event or row.source_timestamp_ns <= history[-1].source_timestamp_ns:
            return StrategyEvaluation(AlertState.WATCH, reasons=("LIVE_OBSERVATION_NOT_ADVANCED",))
    # A quote refresh does not prove that OI itself was refreshed. The target
    # leg must carry a strictly newer broker OI observation than its prior
    # event before an OI-decrease condition can authorize an alert.
    oi_missing = any(_oi_absent(row) for row in (*ce3, *pe3, *tgt, *live_rows))
    oi_pending = oi_missing or live_target.oi_timestamp_ns <= (tgt[-1].oi_timestamp_ns or 0)
    if (abs(live_ce.spot_price-live_pe.spot_price) > spot_sync_tolerance_points
            or abs(live_target.spot_price-live_ce.spot_price) > spot_sync_tolerance_points):
        return StrategyEvaluation(AlertState.WATCH, reasons=("UNSYNCHRONIZED_SPOT",))

    wanted, opposite = ((ce3, live_ce), (pe3, live_pe)) if direction == "BULLISH" else ((pe3, live_pe), (ce3, live_ce))
    def prior_capture(live, history, explicit):
        if live.iv_input != "BROKER_NATIVE":
            return history[-2]
        stamp = live.iv_timestamp_ns
        if type(stamp) is not int:
            return None
        rows = [row for row in (*history, explicit) if row is not None
                and _same_contract((live, row), live.option_type)
                and type(row.iv_timestamp_ns) is int
                and 0 < row.iv_timestamp_ns < stamp
                and _positive(row.iv)
                and row.iv_input == "BROKER_NATIVE"
                and valid_alert_iv_input(row.iv_input, row.iv_source, row.iv_timestamp_ns, now_ns)]
        return max(rows, key=lambda row: row.iv_timestamp_ns, default=None)

    ce_previous = prior_capture(live_ce, ce3, ce_iv_previous)
    pe_previous = prior_capture(live_pe, pe3, pe_iv_previous)
    if ce_previous is None or pe_previous is None:
        return StrategyEvaluation(AlertState.WATCH, reasons=("DISTINCT_NATIVE_IV_BASELINE_MISSING",))
    for prior_iv_row, live_iv_row in ((ce_previous, live_ce), (pe_previous, live_pe)):
        prior_iv_ts, live_iv_ts = prior_iv_row.iv_timestamp_ns, live_iv_row.iv_timestamp_ns
        if type(prior_iv_ts) is int and type(live_iv_ts) is int and prior_iv_ts > 0 and live_iv_ts > 0:
            if not same_ist_session(prior_iv_ts, live_iv_ts):
                return StrategyEvaluation(AlertState.WATCH, reasons=("CROSS_SESSION_IV_COMPARISON",))
            if (max_iv_comparison_interval_ns is not None
                    and not 0 < live_iv_ts - prior_iv_ts <= max_iv_comparison_interval_ns):
                return StrategyEvaluation(AlertState.WATCH, reasons=("EXCESSIVE_IV_COMPARISON_INTERVAL",))
    ce_jump = float(live_ce.iv) - float(ce_previous.iv)
    pe_jump = float(live_pe.iv) - float(pe_previous.iv)
    iv_jump, opposite_jump = (ce_jump, pe_jump) if direction == "BULLISH" else (pe_jump, ce_jump)
    threshold = 0.18 if direction == "BULLISH" else 0.20
    if iv_jump < threshold or opposite_jump > 0.05:
        return StrategyEvaluation(AlertState.WATCH, reasons=("IV_FLIP_NOT_CONFIRMED",))

    baseline_increments = [
        int(tgt[i].volume)-int(tgt[i-1].volume) for i in range(1, len(tgt))
    ]
    current_increment = int(live_target.volume)-int(tgt[-1].volume)
    if any(delta < 0 for delta in baseline_increments) or current_increment < 0:
        return StrategyEvaluation(AlertState.WATCH, reasons=("CUMULATIVE_VOLUME_RESET",))
    # Normalize all lanes to the actual source intervals. OI-only updates
    # with identical quote timestamps cannot manufacture traded volume.
    previous_interval = tgt[-1].source_timestamp_ns - tgt[0].source_timestamp_ns
    current_interval = live_target.source_timestamp_ns - tgt[-1].source_timestamp_ns
    if previous_interval <= 0 or current_interval <= 0:
        return StrategyEvaluation(AlertState.WATCH, reasons=("INVALID_VOLUME_SOURCE_INTERVAL",))
    baseline = sum(baseline_increments) * current_interval / previous_interval
    volume_basis = "SOURCE_INTERVAL_NORMALIZED"
    if _short_joint:
        # Preserve a genuine local structure reference; do not chase a move
        # already extended outside the observed spot corridor.
        low, high = min(b.low for b in last_bars), max(b.high for b in last_bars)
        if (not _positive(current_spot) or type(current_spot_timestamp_ns) is not int
                or not last_bars[-1].timestamp_ns <= current_spot_timestamp_ns <= now_ns
                or not low <= current_spot <= high):
            return StrategyEvaluation(AlertState.WATCH, reasons=("SHORT_JOINT_SPOT_OUTSIDE_CORRIDOR",))
    if baseline <= 0 or current_increment < 2.5*baseline:
        return StrategyEvaluation(AlertState.WATCH, reasons=("VOLUME_EXPANSION_MISSING",))

    premium_now, premium_prev = live_target.ask, tgt[-1].ask
    if not (_positive(premium_now) and _positive(premium_prev) and premium_now > premium_prev):
        return StrategyEvaluation(AlertState.WATCH, reasons=("PREMIUM_NOT_RISING",))
    # Separate a confirmed price continuation from an early entry. Use the
    # authoritative spot passed by the live runtime; do not infer a new move
    # from the evaluation clock or a cached option-side spot alone.
    if (current_spot is not None and type(current_spot_timestamp_ns) is int
            and 0 < current_spot_timestamp_ns <= now_ns):
        breakout = _established_breakout(tuple(bars[-15:]), direction, current_spot,
                                         current_spot_timestamp_ns)
        if breakout is not None:
            return StrategyEvaluation(AlertState.WATCH, reasons=("BREAKOUT_ALREADY_ESTABLISHED",),
                pressure_warning={
                    "state": "CONTINUATION", "reason": "BREAKOUT_ALREADY_ESTABLISHED",
                    "underlying": underlying.upper(), "expiry": expiry,
                    "strike": live_target.strike, "direction": direction,
                    "option_type": "CE" if direction == "BULLISH" else "PE",
                    "spot": current_spot, "iv_change_points": iv_jump,
                    "volume_ratio": current_increment/baseline, "premium": premium_now,
                    "source_timestamp_ns": live_target.source_timestamp_ns,
                    "signals_allowed": False, "structure": breakout,
                })
    # All native IV/volume/structure checks above remain mandatory.
    # Aligned early pressure OR independently strong combined futures evidence
    # can authorize the OI-independent lane, but only with actual option trade
    # progression and spread/counterflow checks. OI-wall logic is separate.
    joint_futures = next((e for e, label in ((early_futures, "EARLY_PRESSURE"),
                         (confirmed_futures, "STRONG"))
                         if e and e.get("label") == label and e.get("direction") == direction), None)
    joint_early = bool(
        joint_futures
        and all(live.source_timestamp_ns > prior[-1].source_timestamp_ns
                for live, prior in ((live_ce, ce3), (live_pe, pe3), (live_target, tgt)))
        and _positive(live_target.ltp) and _positive(tgt[-1].ltp)
        and live_target.ltp > tgt[-1].ltp
        and live_target.ltp >= tgt[-1].ask
        # Both CE and PE entries buy the target premium. An LTP at/below
        # the repriced bid is ambiguous, even after reaching the prior ask.
        and live_target.ltp > live_target.bid
        and live_target.ask > live_target.bid
        and tgt[-1].ask > tgt[-1].bid
        and live_target.ask-live_target.bid <= 2*(tgt[-1].ask-tgt[-1].bid)
    )
    counterflow = None
    if joint_early:
        counterflow = _opposite_trade_evidence(tgt[-1], live_target, opposite[0], opposite[1])
        if counterflow["conflict"]:
            # Do not turn an explicitly conflicted joint candidate into a
            # native fallback simply because OI happened to qualify as well.
            return StrategyEvaluation(AlertState.WATCH, reasons=("JOINT_OPPOSITE_OPTION_PARTICIPATION",))
    if _short_joint and not joint_early:
        return StrategyEvaluation(AlertState.WATCH, reasons=("SHORT_JOINT_TRADE_EVIDENCE_MISSING",))
    if require_joint_futures and not joint_early:
        return StrategyEvaluation(AlertState.WATCH, reasons=(
            "FUTURES_CONFIRMATION_REQUIRED" if joint_futures is None
            else "JOINT_OPTION_TRADE_EVIDENCE_MISSING",))
    if oi_pending and not joint_early:
        # Warning only: require real quote progression, not an OI-only change.
        # No new trade candidate, persistence claim or Telegram outbox row.
        warning = None
        if (live_ce.source_timestamp_ns > ce3[-1].source_timestamp_ns
                and live_pe.source_timestamp_ns > pe3[-1].source_timestamp_ns
                and live_target.source_timestamp_ns > tgt[-1].source_timestamp_ns):
            warning = {
                "state": "PRE_MOVE", "reason": "OI_MISSING" if oi_missing else "OI_PENDING",
                "underlying": underlying.upper(), "expiry": expiry,
                "strike": live_target.strike, "direction": direction,
                "option_type": "CE" if direction == "BULLISH" else "PE",
                "spot": live_target.spot_price,
                "iv_change_points": iv_jump, "volume_ratio": current_increment/baseline,
                "premium": premium_now, "previous_premium": premium_prev,
                "source_timestamp_ns": live_target.source_timestamp_ns,
                "oi_timestamp_ns": live_target.oi_timestamp_ns,
                "signals_allowed": False,
            }
        return StrategyEvaluation(AlertState.WATCH,
                                  reasons=("OI_MISSING" if oi_missing else "LIVE_OI_NOT_UPDATED",),
                                  pressure_warning=warning)
    if not joint_early and (live_target.oi is None or tgt[-1].oi is None or live_target.oi >= tgt[-1].oi):
        return StrategyEvaluation(AlertState.WATCH, reasons=("OI_NOT_DECREASING",))
    candidate = AlertCandidate(
        "IV_VOLUME_MOMENTUM", underlying.upper(), expiry, live_target.strike, direction,
        "CE" if direction == "BULLISH" else "PE", AlertState.EARLY_ENTRY, now_ns,
        live_target.spot_price, float(premium_now), iv_jump,
        current_increment/baseline,
        ("Joint IV/option traded participation and aligned futures evidence before confirmed breakout"
         if joint_early else
         "IV expansion, source-interval normalized volume surge, rising premium and falling OI before confirmed breakout"),
        {
            "checks": {
                "spot_bars_minimum": {"threshold": min_bars, "actual": len(last_bars), "passed": len(last_bars) >= min_bars},
                "spot_range_points": {"threshold_max": max_consolidation_points, "actual": max(b.high for b in last_bars)-min(b.low for b in last_bars), "passed": max(b.high for b in last_bars)-min(b.low for b in last_bars) <= max_consolidation_points},
                "consolidation_geometry": {"low": min(b.low for b in last_bars),
                    "high": max(b.high for b in last_bars)},
                "option_history": {"threshold": f"CE/PE 2 each; target {target_count}", "actual": {"ce": len(ce3), "pe": len(pe3), "target": len(tgt)}, "passed": True},
                "change_timestamps_ns": {"ce_quote": live_ce.source_timestamp_ns, "pe_quote": live_pe.source_timestamp_ns, "target_quote": live_target.source_timestamp_ns, "ce_spot": live_ce.spot_timestamp_ns, "pe_spot": live_pe.spot_timestamp_ns, "target_spot": live_target.spot_timestamp_ns, "target_oi": live_target.oi_timestamp_ns},
                "history_timestamps_ns": {
                    "ce": [{"quote": row.source_timestamp_ns, "oi": row.oi_timestamp_ns} for row in ce3],
                    "pe": [{"quote": row.source_timestamp_ns, "oi": row.oi_timestamp_ns} for row in pe3],
                    "target": [{"quote": row.source_timestamp_ns, "oi": row.oi_timestamp_ns} for row in tgt],
                    "spot_bars": [bar.timestamp_ns for bar in last_bars],
                },
                "iv_change_points": {"threshold_min": threshold, "actual": iv_jump, "opposite_max": 0.05, "opposite_actual": opposite_jump, "passed": iv_jump >= threshold and opposite_jump <= 0.05},
                "volume_expansion": {"threshold_min_ratio": 2.5, "basis": volume_basis, "baseline_increment": baseline, "live_increment": current_increment, "actual_ratio": current_increment/baseline, "passed": current_increment >= 2.5*baseline},
                "premium_rising": {"previous_ask": premium_prev, "live_ask": premium_now, "passed": premium_now > premium_prev},
                "oi_falling": {"previous": tgt[-1].oi, "live": live_target.oi,
                    "required": not joint_early,
                    "fresh": not oi_pending,
                    "passed": (not oi_pending and live_target.oi < tgt[-1].oi
                               if live_target.oi is not None and tgt[-1].oi is not None else False)},
                "iv_provenance": {"actual": [row.iv_input for row in live_rows], "sources": [row.iv_source for row in live_rows], "capture_timestamps_ns": [row.iv_timestamp_ns for row in live_rows], "baseline_capture_timestamps_ns": [ce_previous.iv_timestamp_ns, pe_previous.iv_timestamp_ns], "passed": True},
                "market_depth": {"required": "positive bid/ask; ask >= bid", "passed": True},
                "same_strike_expiry": {"strike": live_target.strike, "expiry": expiry, "passed": True},
                "spot_sync": {"threshold_max_points": spot_sync_tolerance_points, "actual_max_points": max(abs(live_ce.spot_price-live_pe.spot_price), abs(live_target.spot_price-live_ce.spot_price)), "passed": max(abs(live_ce.spot_price-live_pe.spot_price), abs(live_target.spot_price-live_ce.spot_price)) <= spot_sync_tolerance_points},
            },
            **({"short_joint_geometry": "OBSERVED_SPOT_BARS_V1"} if _short_joint else {}),
            **({"joint_early_pressure": joint_futures,
                "joint_futures_confirmation": joint_futures.get("label"),
                "opposite_option_participation": counterflow,
                "option_trade_evidence": {"previous_ltp": tgt[-1].ltp,
                    "live_ltp": live_target.ltp, "previous_ask": tgt[-1].ask,
                    "current_bid": live_target.bid, "current_ask": live_target.ask,
                    "volume_increment": current_increment,
                    "provenance": "SAMPLED_TRADE_INFERENCE"}}
               if joint_early else {}),
            "live_quotes": {
                "ce": {"bid": live_ce.bid, "ask": live_ce.ask, "iv": live_ce.iv, "oi": live_ce.oi, "volume": live_ce.volume},
                "pe": {"bid": live_pe.bid, "ask": live_pe.ask, "iv": live_pe.iv, "oi": live_pe.oi, "volume": live_pe.volume},
                "target": {"bid": live_target.bid, "ask": live_target.ask, "iv": live_target.iv, "oi": live_target.oi, "volume": live_target.volume},
            },
            "evaluated_at_ns": now_ns,
        },
    )
    return StrategyEvaluation(AlertState.EARLY_ENTRY, candidate)


def even_strikes(strikes: Sequence[float], step: float = 50.0) -> tuple[float, ...]:
    """Return strikes on the underlying's configured exchange strike grid."""
    if not _positive(step):
        raise ValueError("strike step must be positive")
    return tuple(sorted({float(s) for s in strikes if _positive(s) and abs(float(s) / step - round(float(s) / step)) < 1e-9}))


def evaluate_strategy_b(*, now_ns: int, expiry: str, spot_bars: Sequence[SpotBar], underlying: str = "NIFTY", wall_tolerance_points: float = 15.0, spot_sync_tolerance_points: float = 5.0,
                         ce_wall_history: Sequence[OptionObservation],
                         pe_wall_history: Sequence[OptionObservation],
                         entry_quote: OptionObservation,
                         direction: str,
                         max_iv_age_ns: int | None = None,
                         max_iv_comparison_interval_ns: int | None = None,
                         wall_iv_previous: OptionObservation | None = None,
                         wall_capture_conflict: bool = False,
                         current_spot: float | None = None,
                         current_spot_timestamp_ns: int | None = None) -> StrategyEvaluation:
    """Early OI-wall rejection trigger, before a full reversal is confirmed.

    For BULLISH, the PE-OI support wall must persist across three distinct
    source observations; spot must probe within 15 points and print an
    initial bullish rejection candle. BEARISH mirrors this at the CE wall.
    The function deliberately emits an early alert on the first completed
    rejection candle; it does not wait for a second candle confirmation.
    """
    direction = direction.upper()
    if direction not in {"BULLISH", "BEARISH"}:
        return StrategyEvaluation(AlertState.INVALIDATED, reasons=("INVALID_DIRECTION",))
    wall_rows = tuple(pe_wall_history[-3:] if direction == "BULLISH" else ce_wall_history[-3:])
    if len(wall_rows) != 3 or len(spot_bars) < 2:
        return StrategyEvaluation(AlertState.WATCH, reasons=("INSUFFICIENT_WALL_OR_PRICE_HISTORY",))
    option_type = "PE" if direction == "BULLISH" else "CE"
    if not _same_contract(wall_rows, option_type):
        return StrategyEvaluation(AlertState.WATCH, reasons=("WALL_CONTRACT_SHIFTED",))
    if any(row.expiry != expiry for row in wall_rows):
        return StrategyEvaluation(AlertState.WATCH, reasons=("WALL_EXPIRY_MISMATCH",))
    for row in wall_rows:
        if _structurally_valid(row, underlying, now_ns):
            return StrategyEvaluation(AlertState.WATCH, reasons=("INVALID_WALL_OBSERVATION",))
    event_keys = [(row.source_timestamp_ns, int(row.oi_timestamp_ns or 0)) for row in wall_rows]
    if any(b <= a for a, b in zip(event_keys, event_keys[1:])):
        return StrategyEvaluation(AlertState.WATCH, reasons=("INVALID_WALL_OBSERVATION_ORDER",))
    if wall_capture_conflict:
        return StrategyEvaluation(AlertState.WATCH, reasons=("AMBIGUOUS_WALL_CAPTURE",))
    if len({row.strike for row in wall_rows}) != 1:
        return StrategyEvaluation(AlertState.WATCH, reasons=("WALL_NOT_PERSISTENT",))
    latest = wall_rows[-1]
    if any(row.source_timestamp_ns > now_ns or row.spot_timestamp_ns > now_ns
           or row.oi_timestamp_ns is None or row.oi_timestamp_ns > now_ns for row in wall_rows):
        return StrategyEvaluation(AlertState.WATCH, reasons=("INVALID_WALL_TIMESTAMP",))
    if (max_iv_age_ns is not None and latest.iv_timestamp_ns is not None
            and now_ns - latest.iv_timestamp_ns > max_iv_age_ns):
        return StrategyEvaluation(AlertState.WATCH, reasons=("STALE_LIVE_IV",))
    wall_oi_timestamps = [row.oi_timestamp_ns for row in wall_rows]
    if any(
        current is None or previous is None or current <= previous
        for previous, current in zip(wall_oi_timestamps, wall_oi_timestamps[1:])
    ):
        return StrategyEvaluation(AlertState.WATCH, reasons=("WALL_OI_TIMESTAMP_NOT_ADVANCING",))
    entry_type = "CE" if direction == "BULLISH" else "PE"
    if (entry_quote.underlying.upper() != underlying.upper() or entry_quote.option_type != entry_type
            or entry_quote.expiry != expiry or entry_quote.strike != latest.strike):
        return StrategyEvaluation(AlertState.WATCH, reasons=("ENTRY_CONTRACT_MISMATCH",))
    if _structurally_valid(entry_quote, underlying, now_ns):
        return StrategyEvaluation(AlertState.WATCH, reasons=("INVALID_ENTRY_OBSERVATION",))
    if (max_iv_age_ns is not None and entry_quote.iv_timestamp_ns is not None
            and now_ns - entry_quote.iv_timestamp_ns > max_iv_age_ns):
        return StrategyEvaluation(AlertState.WATCH, reasons=("STALE_LIVE_IV",))
    if (entry_quote.source_timestamp_ns > now_ns or entry_quote.spot_timestamp_ns > now_ns
            or entry_quote.oi_timestamp_ns is None or entry_quote.oi_timestamp_ns > now_ns):
        return StrategyEvaluation(AlertState.WATCH, reasons=("INVALID_ENTRY_TIMESTAMP",))
    if abs(entry_quote.spot_price-latest.spot_price) > spot_sync_tolerance_points:
        return StrategyEvaluation(AlertState.WATCH, reasons=("UNSYNCHRONIZED_ENTRY_SPOT",))
    if any(not same_ist_session(row.oi_timestamp_ns, now_ns) for row in wall_rows):
        return StrategyEvaluation(AlertState.WATCH, reasons=("CROSS_SESSION_WALL_OI",))
    # Equal quote-carried values confirm only the observed level, not another
    # exchange OI publication. Permit retained accumulation, not a flat wall
    # or a wall that is already unwinding. Calibrated magnitude is not yet an
    # authorization threshold.
    oi_values = [row.oi for row in wall_rows]
    if not (oi_values[0] <= oi_values[1] <= oi_values[2] and oi_values[2] > oi_values[0]):
        return StrategyEvaluation(AlertState.WATCH, reasons=("WALL_OI_NOT_RISING",))
    prior_iv = wall_rows[-2]
    if latest.iv_input == "BROKER_NATIVE":
        # Native IV has a separate response clock. A new quote or a repeated
        # OI level does not establish a new IV capture.
        capture = latest.iv_timestamp_ns
        if not capture <= latest.sampled_at_ns <= now_ns:
            return StrategyEvaluation(AlertState.WATCH, reasons=("INVALID_WALL_IV_CAPTURE_AVAILABILITY",))
        eligible = [row for row in (*wall_rows[:-1], wall_iv_previous)
                    if row is not None and _same_contract((latest, row), option_type)
                    and row.underlying == latest.underlying
                    and row.iv_input == "BROKER_NATIVE"
                    and type(row.iv_timestamp_ns) is int
                    and 0 < row.iv_timestamp_ns <= capture
                    and 0 < row.source_timestamp_ns <= now_ns
                    and row.iv_timestamp_ns <= row.sampled_at_ns <= now_ns
                    and _positive(row.iv)
                    and valid_alert_iv_input(row.iv_input, row.iv_source, row.iv_timestamp_ns, now_ns)]
        by_capture = {capture: latest.iv}
        for row in eligible:
            if row.iv_timestamp_ns in by_capture and by_capture[row.iv_timestamp_ns] != row.iv:
                return StrategyEvaluation(AlertState.WATCH, reasons=("AMBIGUOUS_WALL_CAPTURE",))
            by_capture[row.iv_timestamp_ns] = row.iv
        prior_iv = max((row for row in eligible if row.iv_timestamp_ns < capture),
                       key=lambda row: row.iv_timestamp_ns, default=None)
        if prior_iv is None:
            return StrategyEvaluation(AlertState.WATCH, reasons=("DISTINCT_NATIVE_IV_BASELINE_MISSING",))
        if not same_ist_session(prior_iv.iv_timestamp_ns, capture) or not same_ist_session(capture, now_ns):
            return StrategyEvaluation(AlertState.WATCH, reasons=("CROSS_SESSION_IV_COMPARISON",))
        if (max_iv_comparison_interval_ns is not None
                and capture - prior_iv.iv_timestamp_ns > max_iv_comparison_interval_ns):
            return StrategyEvaluation(AlertState.WATCH, reasons=("EXCESSIVE_IV_COMPARISON_INTERVAL",))
    elif prior_iv.iv_input != latest.iv_input:
        return StrategyEvaluation(AlertState.WATCH, reasons=("MIXED_WALL_IV_PROVENANCE",))
    iv_change = float(latest.iv)-float(prior_iv.iv)
    if iv_change > -0.10:
        return StrategyEvaluation(AlertState.WATCH, reasons=("WALL_IV_NOT_COOLING",))
    bars = tuple(spot_bars[-2:])
    if any(bar.timestamp_ns <= 0 or now_ns < bar.timestamp_ns
           or not (_positive(bar.open) and _positive(bar.high) and _positive(bar.low) and _positive(bar.close))
           or bar.high < max(bar.open, bar.close, bar.low) or bar.low > min(bar.open, bar.close, bar.high)
           for bar in bars) or bars[-1].timestamp_ns <= bars[-2].timestamp_ns:
        return StrategyEvaluation(AlertState.WATCH, reasons=("INVALID_PRICE_BAR_ORDER",))
    prior, current = bars
    wall = latest.strike
    if current_spot is not None:
        # Live publication must use the latest completed, consecutive minute
        # rejection and must not resurrect it after the spot breaches the wall.
        # Legacy standalone fixtures omit the current spot context.
        minute_ns = 60 * NS
        if (current.timestamp_ns != now_ns // minute_ns * minute_ns - minute_ns
                or prior.timestamp_ns != current.timestamp_ns - minute_ns
                or not same_ist_session(prior.timestamp_ns, now_ns)):
            return StrategyEvaluation(AlertState.WATCH, reasons=("WALL_REJECTION_BAR_NOT_CURRENT",))
        if (not _positive(current_spot) or type(current_spot_timestamp_ns) is not int
                or not current.timestamp_ns + minute_ns <= current_spot_timestamp_ns <= now_ns):
            return StrategyEvaluation(AlertState.WATCH, reasons=("WALL_REJECTION_SPOT_NOT_CAUSAL",))
        if ((direction == "BULLISH" and current_spot <= wall)
                or (direction == "BEARISH" and current_spot >= wall)):
            return StrategyEvaluation(AlertState.WATCH, reasons=("WALL_ALREADY_BREACHED",))
    if direction == "BEARISH":
        # Probe the CE resistance, reject it and close back below the wall.
        near_wall = current.high >= wall and current.high-wall <= wall_tolerance_points
        rejection = current.close < current.open and current.close < prior.close and current.close < wall
        reason = "CE OI resistance rejected; PE early entry"
    else:
        # Probe the PE support, reject it and close back above the wall.
        near_wall = current.low <= wall and wall-current.low <= wall_tolerance_points
        rejection = current.close > current.open and current.close > prior.close and current.close > wall
        reason = "PE OI support defended; CE early entry"
    if not near_wall:
        return StrategyEvaluation(AlertState.WATCH, reasons=("SPOT_NOT_AT_WALL",))
    if not rejection:
        return StrategyEvaluation(AlertState.WATCH, reasons=("INITIAL_REJECTION_NOT_VISIBLE",))
    candidate = AlertCandidate(
        "OI_WALL_REJECTION", underlying.upper(), expiry, wall, direction,
        "CE" if direction == "BULLISH" else "PE", AlertState.EARLY_ENTRY,
        now_ns, current.close, entry_quote.ask, iv_change, None, reason,
        {
            "wall_oi": latest.oi, "wall_strike": wall, "wall_option_type": option_type,
            "entry_quote": {"token": entry_quote.token, "option_type": entry_quote.option_type,
                            "bid": entry_quote.bid, "ask": entry_quote.ask,
                            "source_timestamp_ns": entry_quote.source_timestamp_ns},
            "checks": {
                "persistent_wall": {"required_observations": 3, "actual": len(wall_rows), "strike_history": [row.strike for row in wall_rows], "passed": len(wall_rows) == 3 and len({row.strike for row in wall_rows}) == 1},
                "wall_oi_rising": {"values": oi_values, "passed": True,
                                   "net_change": oi_values[-1] - oi_values[0],
                                   "relative_change_pct": (100.0 * (oi_values[-1] - oi_values[0]) / oi_values[0]
                                                           if oi_values[0] > 0 else None),
                                   "timestamp_provenance": "QUOTE_CARRIED_NOT_EXCHANGE_OI_CLOCK",
                                   "magnitude_authorization": "OBSERVATION_ONLY"},
                "wall_iv_cooling": {"threshold_max_change_points": -0.10, "actual_change_points": iv_change, "previous_iv": prior_iv.iv, "live_iv": latest.iv,
                                    "previous_iv_timestamp_ns": prior_iv.iv_timestamp_ns,
                                    "live_iv_timestamp_ns": latest.iv_timestamp_ns, "passed": iv_change <= -0.10},
                "spot_distance_to_wall": {"threshold_max_points": wall_tolerance_points, "actual_points": (wall-current.low) if direction == "BULLISH" else (current.high-wall), "wall_strike": wall, "passed": near_wall},
                "initial_rejection_candle": {"open": current.open, "high": current.high, "low": current.low, "close": current.close, "previous_close": prior.close, "passed": rejection},
                "change_timestamps_ns": {"wall_source": latest.source_timestamp_ns, "wall_oi": latest.oi_timestamp_ns, "wall_spot": latest.spot_timestamp_ns, "entry_quote": entry_quote.source_timestamp_ns, "entry_spot": entry_quote.spot_timestamp_ns, "entry_oi": entry_quote.oi_timestamp_ns, "rejection_candle": current.timestamp_ns},
                "wall_history_timestamps_ns": [{"quote": row.source_timestamp_ns, "oi": row.oi_timestamp_ns, "spot": row.spot_timestamp_ns} for row in wall_rows],
                "same_expiry_contract": {"expiry": expiry, "strike": wall, "option_type": option_type, "passed": True},
                "spot_sync": {"threshold_max_points": spot_sync_tolerance_points, "actual_points": abs(entry_quote.spot_price-latest.spot_price), "passed": abs(entry_quote.spot_price-latest.spot_price) <= spot_sync_tolerance_points},
            },
            "evaluated_at_ns": now_ns,
        },
    )
    return StrategyEvaluation(AlertState.EARLY_ENTRY, candidate)

