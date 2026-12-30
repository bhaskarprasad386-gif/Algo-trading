"""Resource-isolated VPT-X live scanner; journal recovery is read-only, non-actionable."""
from __future__ import annotations

from collections import deque
from datetime import datetime
from math import isfinite
import logging
from hashlib import sha256
from uuid import uuid4
from pathlib import Path
import os
import socket
import time
from zoneinfo import ZoneInfo

from app.core.live_exchange_calendar import nfo_scanner_is_open
from app.scanner.vpt_x_reversal_engine import _metrics, _flow, _ratio, _clamp, MIN_TICKS
from app.scanner.vptx_incremental_tape import IncrementalTape, FullRebuildTape
from app.scanner.vptx_early_entry import early_candidates
from app.scanner.vptx_cross_market_entry import aligned_entry_context, directional_entry_context
from app.scanner.vptx_live_mailbox import FEED_PATH, RESULT_PATH, SOURCE, fresh, write_snapshot
from app.scanner.vptx_feed_reader import FeedSnapshotReader
from app.scanner.vptx_daily_context import DailyContextReader
from app.scanner.vptx_daily_rejection import DailyRejection
from app.scanner.vptx_arrival_recovery import ArrivalRecovery, invalid_symbols
from app.scanner.vptx_live_advanced import AdvancedEntry, source_day
from app.scanner.vptx_futures_intelligence import ReversalPressure, apply_reversal_pressure
from app.scanner.common_futures_projection import pressure_projection
from app.scanner.vptx_option_filter import OptionOIFilter
from app.scanner import vptx_candle_checkpoint as candle_checkpoint

SYMBOLS = ("NIFTY", "BANKNIFTY")
IST = ZoneInfo("Asia/Kolkata")
MAX_SPREAD_BPS = 10
MAX_PAIRS = 180
MAX_RECENT_ALERTS = 24
MAX_NOTIFICATION_EVENTS = 128
logger = logging.getLogger(__name__)


def warning_delivery_reason(anchor, previous, opposing_active):
    if opposing_active:
        return "OPPOSING_STRUCTURE_ACTIVE"
    if previous is not None:
        lo, hi = sorted((anchor["invalidation_price"], anchor["entry_limit"]))
        old_lo, old_hi = sorted((previous["invalidation_price"], previous["entry_limit"]))
        # One observed noise unit is the overlap tolerance, not a timer.
        gap = max(lo, old_lo) - min(hi, old_hi)
        if gap <= max(anchor["unit"], previous["unit"]):
            return "OVERLAPPING_STRUCTURAL_EPISODE"
    return "NEW_STRUCTURAL_EPISODE"


def market_open(now_ms: int) -> bool:
    dt = datetime.fromtimestamp(now_ms / 1000, IST)
    return nfo_scanner_is_open(dt)


def number(value):
    try:
        return value if type(value) in (int, float) and isfinite(value) else None
    except OverflowError:
        return None


def timestamp(row):
    value = row.get("timestamp_ns")
    return value // 1_000_000 if type(value) is int and value > 0 else None


def observation_key(row):
    """Canonical admitted identity, not rounded exchange milliseconds."""
    stamp = row.get("canonical_ns") or row.get("timestamp_ns")
    return (stamp, row.get("received_ns") or 0, row.get("sequence") or 0)


def valid_latest(row, now_ms=None):
    # Timestamp/receipt age is diagnostic only. Non-numeric prices cannot
    # supply price evidence, but missing optional quote data never drops LTP.
    price = number(row.get("price"))
    return bool(timestamp(row) is not None and price is not None and price > 0 and row.get("key"))


def quote_valid(row):
    price, bid, ask, bq, aq, vol = (number(row.get(k)) for k in
                                    ("price", "bid", "ask", "bid_qty", "ask_qty", "volume"))
    return (all(v is not None for v in (price, bid, ask, bq, aq, vol))
            and price > 0 and 0 < bid <= ask and bq > 0 and aq > 0 and vol >= 0
            and (ask - bid) / price * 10_000 <= MAX_SPREAD_BPS)


def same_epoch_suffix(rows, now_ms=None, *, quote=False):
    """All calculable observations of the current contract/session.

    Never truncate by wall age, exchange gap, volume reset, missing depth, or
    millisecond collision. Canonical source order is independent of arrival.
    The count cap is the existing bounded Shared Runner mailbox capacity.
    """
    if not rows:
        return []
    latest = next((row for row in reversed(rows) if valid_latest(row)), None)
    if latest is None:
        return []
    epoch = (latest.get("key"), latest.get("session"), source_day(timestamp(latest)))
    unique = {}
    for row in rows[-MAX_PAIRS:]:
        if valid_latest(row) and (row.get("key"), row.get("session"), source_day(timestamp(row))) == epoch:
            unique[observation_key(row)] = row
    return [unique[key] for key in sorted(unique)]


def classify_interval(prev, row):
    pv, rv = number(prev.get("volume")), number(row.get("volume"))
    volume_known = pv is not None and rv is not None and 0 <= pv <= rv
    delta = rv - pv if volume_known else 0
    price = row["price"]
    buy = sell = 0
    bid, ask = number(prev.get("bid")), number(prev.get("ask"))
    # A wide/crossed/missing prior quote is not reliable trade-side
    # evidence. Keep the price and unclassified volume in the tape.
    trade_quote_valid = (bid is not None and ask is not None and 0 < bid <= ask
                         and (ask - bid) / prev["price"] * 10_000 <= MAX_SPREAD_BPS)
    if trade_quote_valid:
        midpoint = (bid + ask) / 2
        buy = delta if price >= ask and price > midpoint else 0
        sell = delta if price <= bid and price < midpoint else 0
        if not buy and not sell:
            buy = delta if price > prev["price"] and price > midpoint else 0
            sell = delta if price < prev["price"] and price < midpoint else 0
    return {"timestamp_ms": timestamp(row), "price": price,
            **{k: max(0, number(row.get(k)) or 0) for k in ("bid", "ask", "bid_qty", "ask_qty")},
            "buy_volume": buy, "sell_volume": sell,
            "volume_delta": delta, "volume_known": volume_known,
            "trade_quote_valid": trade_quote_valid,
            "price_change": price - prev["price"]}


def classified_ticks(rows):
    """Full-rebuild reference and independent historical recovery."""
    ticks = []
    total = classified = 0
    for prev, row in zip(rows, rows[1:]):
        tick = classify_interval(prev, row)
        total += tick["volume_delta"]
        classified += tick["buy_volume"] + tick["sell_volume"]
        ticks.append(tick)
    return ticks, classified / total if total > 0 else 0.0


def live_flow_metrics(ticks):
    """Exact subset of manual-engine metrics actually consumed by live layers.

    Reuse the two flow sums, not the manual engine's repeated full geometry
    scans. Both values and operation order for impacts/decay are preserved.
    """
    n = max(8, len(ticks) // 3)
    old, new = ticks[:-n], ticks[-n:]
    old_delta, _, old_buy, old_sell = _flow(old)
    new_delta, _, new_buy, new_sell = _flow(new)

    def impact(rows, volume, side):
        if len(rows) < 2:
            return 0.0
        signed = rows[-1]["price"] - rows[0]["price"]
        return _ratio(max(0.0, signed if side == "BUY" else -signed), volume)

    def decay(old_volume, new_volume, side):
        a, b = impact(old, old_volume, side), impact(new, new_volume, side)
        return _clamp((a - b) / a) if a > 1e-12 else 0.0

    return {"flow_delta": new_delta,
            "buy_flip": new_delta > max(0.08, old_delta + 0.05),
            "sell_flip": new_delta < min(-0.08, old_delta - 0.05),
            "buy_impact_decay": decay(old_buy, new_buy, "BUY"),
            "sell_impact_decay": decay(old_sell, new_sell, "SELL")}


def layers(rows, spot, ticks, metrics, coverage):
    last, first = rows[-1], rows[0]
    recent = rows[-min(len(rows), 8):]
    def depth(row):
        return (number(row.get("bid_qty")) or 0) + (number(row.get("ask_qty")) or 0)
    depths = [depth(row) for row in recent if depth(row) > 0]
    min_depth = min(depths) if depths else None
    oi0, oi1 = number(first.get("oi")), number(last.get("oi"))
    basis = last["price"] - spot[-1]["price"] if spot else None
    prev_basis = first["price"] - spot[0]["price"] if spot else None
    bid, ask = number(last.get("bid")), number(last.get("ask"))
    spread = (ask - bid) / last["price"] * 10000 if bid is not None and ask is not None and 0 < bid <= ask else None
    return {
        "liquidity_vacuum": {"quality": "QUOTE_PROXY" if depths else "UNAVAILABLE", "depth_depletion": round(1 - min_depth / max(depths), 4) if depths else None},
        "book_resiliency": {"quality": "QUOTE_PROXY" if depths else "UNAVAILABLE", "depth_refill_ratio": round(depth(last) / min_depth, 4) if min_depth else None},
        "persistence": {"quality": "INFERRED_FLOW", "buy_bursts": sum(t["buy_volume"] > 0 for t in ticks[-8:]),
                        "sell_bursts": sum(t["sell_volume"] > 0 for t in ticks[-8:])},
        "flow_toxicity": {"quality": "PROXY_ONLY" if coverage >= .6 else "PARTIAL_FLOW", "spread_bps": round(spread, 3) if spread is not None else None,
                          "classified_volume_ratio": round(coverage, 4), "flow_delta": metrics["flow_delta"]},
        "positioning": {"quality": "FUTURES_ONLY", "oi_change": oi1 - oi0 if oi0 is not None and oi1 is not None else None,
                        "basis": round(basis, 3) if basis is not None else None, "basis_change": round(basis - prev_basis, 3) if basis is not None else None},
        "cross_market": {"quality": "SPOT_FUTURES_ONLY" if spot else "SPOT_UNAVAILABLE", "spot_change": round(spot[-1]["price"] - spot[0]["price"], 3) if spot else None,
                         "futures_change": round(last["price"] - first["price"], 3)},
        "control_transfer": {"quality": "INFERRED_FLOW", "buy_flip": metrics["buy_flip"], "sell_flip": metrics["sell_flip"],
                             "buy_impact_decay": metrics["buy_impact_decay"], "sell_impact_decay": metrics["sell_impact_decay"]},
    }


class LiveScanner:
    def __init__(self, *, reference=False, eager_projection=False, advanced_entry=False, futures_intelligence=False, spot_confirmation=False, retest_confirmation=False, option_filter=False, option_path=None, follow_through_filter=False):
        self.advanced_entry=advanced_entry
        self.futures_intelligence = futures_intelligence
        self.spot_confirmation = spot_confirmation
        self.retest_confirmation = retest_confirmation
        self.follow_through_filter = follow_through_filter
        self.option_oi = (OptionOIFilter(option_path) if option_path is not None else OptionOIFilter()) if option_filter else None
        self.futures_pressure = {}
        self.advanced_context={}
        self.advanced_daily={}
        self.advanced_checkpoint_seeds={}
        self.advanced_reconnect_seeds={}
        self.advanced_reset_reason={}
        self.prior_arrival_cursors={}
        # Reference mode is for offline differential replay only. Production
        # always uses incremental storage and the exact live metric subset.
        self.tape_type = FullRebuildTape if reference else IncrementalTape
        self.flow_metrics = _metrics if reference else live_flow_metrics
        # Display-only layers do not participate in any entry gate. Keep the
        # eager path as an offline parity oracle.
        self.defer_projection = not (reference or eager_projection)
        self.epoch = {}
        self.recovery = ArrivalRecovery()
        self.arrival_events = {}
        self.late_outside_window = {symbol: 0 for symbol in SYMBOLS}
        self.last_late_evidence = {}
        self.spot_only = {}
        self.seen = {}
        self.observations = {symbol: 0 for symbol in SYMBOLS}
        self.revisions = {symbol: 0 for symbol in SYMBOLS}
        self.buffer_gaps = {symbol: 0 for symbol in SYMBOLS}
        self.previous = {}
        self.states = {}
        self.recent_alerts = {}
        self.warning_episodes = {}
        self.evaluations = {symbol: 0 for symbol in SYMBOLS}
        self.notification_stream_id = uuid4().hex
        self.notification_sequence = 0
        self.notification_events = deque(maxlen=MAX_NOTIFICATION_EVENTS)
        self.last_view = {}
        self.input_faults = 0
        self.symbol_faults = {symbol: 0 for symbol in SYMBOLS}
        self.publication_failures = 0
        self.input_status = "AWAITING_FRAME"
        self.last_step_idle = False
        self._entry_frame_authorized = False

    def reset(self, symbol, reason="SYMBOL_RESET"):
        self.futures_pressure.pop(symbol, None)
        if self.advanced_entry:
            self.advanced_reset_reason[symbol] = reason
        self.advanced_reconnect_seeds.pop(symbol,None)
        self.advanced_context.pop(symbol,None)
        self.advanced_daily.pop(symbol,None)
        self.epoch.pop(symbol, None)
        self.seen.pop(symbol, None)
        self.previous.pop(symbol, None)
        self.states.pop(symbol, None)
        self.recent_alerts.pop(symbol, None)
        self.warning_episodes.pop(symbol, None)
        self.last_view.pop(symbol, None)

    def _reconnect_seed(self, symbol, generation):
        # Called only at a boundary, not on the per-tick calculation path.
        # Snapshot the previous accepted cursor before ArrivalRecovery fences it.
        saved = self.advanced_reconnect_seeds.get(symbol)
        if saved is not None:
            return saved if saved["generation"] == generation else None
        old = self.epoch.get(symbol)
        tapes = self.seen.get(symbol)
        prior = self.prior_arrival_cursors.get((symbol,"future"))
        if not old or old[0] != generation or not tapes or not tapes[0].rows or not prior:
            return None
        return candle_checkpoint.capture(self.advanced_context.get(symbol), generation,
                                         prior[1], tapes[0].rows[-1])

    def held(self, symbol, now_ms, reason):
        # Hide active candidates while transport integrity is unknown, but
        # do not reset the causal state, arrival cursor or last price.
        last = self.last_view.get(symbol, {})
        view = {k: last[k] for k in ("futures_price", "spot_price", "futures_contract",
                                    "futures_expiry", "tick_count") if k in last}
        tapes = self.seen.get(symbol)
        if tapes:
            for tape, field in zip(tapes, ("quote_age_ms", "spot_age_ms")):
                if tape and tape.rows:
                    view[field] = now_ms - timestamp(tape.rows[-1])
        return {**view, "underlying": symbol, "status": "DEGRADED", "reason": reason,
                "feed_connected": False, "candidates": [], "recent_alerts": [],
                "observations": self.observations[symbol], "evaluations": self.evaluations[symbol],
                "history_revisions": self.revisions[symbol], "possible_buffer_gaps": self.buffer_gaps[symbol],
                "arrival_recovery": self.recovery.snapshot(symbol)}

    def waiting(self, symbol, status, reason, *, tick_count=0, quote_age_ms=None, feed_connected=False):
        self.reset(symbol, reason)
        return {"underlying": symbol, "status": status, "reason": reason, "tick_count": tick_count,
                "quote_age_ms": quote_age_ms, "feed_connected": feed_connected, "candidates": [], "recent_alerts": [],
                "evaluations": self.evaluations[symbol]}

    def _distinct_rearm(self, candidate, retired):
        return bool(retired and
            abs(candidate["extreme_price"]-retired["extreme_price"]) >= max(candidate["unit"],retired["unit"]) and
            abs(candidate["micro_pivot"]-retired["micro_pivot"]) >= max(candidate["unit"],retired["unit"]))

    def _armed_entry_reason(self, candidate, anchor, current, side):
        if (candidate["control_shift"] and
                current > side * anchor["micro_pivot"] + anchor.get("pivot_margin", .25 * anchor["unit"])):
            return "BASELINE_ARMED"
        if (self.futures_intelligence and candidate.get("common_control_shift") is True
                and current > side * anchor["micro_pivot"] + anchor.get("pivot_margin", .25 * anchor["unit"])):
            return "COMMON_FUTURES_CONTROL_SHIFT"
        return None

    def _lifecycle(self, symbol, candidate, now_ms, stamp, *, event_key=None, transition=True, entry_evidence=True, notify=True):
        side = 1 if candidate["direction"] == "BUY" else -1
        key = (candidate["pattern"], candidate["direction"])
        store = self.states.setdefault(symbol, {})
        prior = store.get(key)
        state = "WATCH"
        anchor = None
        entry_at = None
        entry_price = None
        current = side * candidate["price"]
        event_key = event_key if event_key is not None else stamp
        terminal = {"INVALIDATED", "EXPIRED", "MISSED"}
        retired = (prior.get("retired_anchor") or prior.get("anchor")) if prior else None
        fresh_structure = self._distinct_rearm(candidate, retired)
        lifecycle_reason = None
        direct = candidate.get("advanced_anchor") if self.advanced_entry else None
        direct_distinct = (not retired or (direct is not None and
            abs(direct["extreme_price"]-retired["extreme_price"]) >= max(direct["unit"],retired["unit"]) and
            abs(direct["micro_pivot"]-retired["micro_pivot"]) >= max(direct["unit"],retired["unit"])))
        retest_state = None
        if prior and prior["status"] in {"ARMED", "TRIGGERED", "EXPANSION"}:
            anchor = prior["anchor"]
            entry_at, entry_price = prior.get("entry_at_ms"), prior.get("entry_price")
            breached = current <= side * anchor["invalidation_price"]
            late = current > side * anchor["entry_limit"]
            retest_required = self.retest_confirmation and candidate["pattern"] in {"COMPRESSION_REVERSAL", "V_REVERSAL"}
            retest_ok = True
            fast_sweep_reclaim = False
            if prior["status"] == "ARMED" and retest_required:
                retest_state = dict(prior.get("armed_retest") or {"peak_favorable": 0.0, "pullback_seen": False})
                if transition and event_key != anchor["armed_event_key"]:
                    favorable = current - side * anchor["extreme_price"]
                    peak = max(retest_state["peak_favorable"], favorable)
                    pullback_seen = retest_state["pullback_seen"] or (
                        peak >= anchor["unit"] and favorable <= peak - 0.35 * anchor["unit"] and favorable > 0
                    )
                    retest_state = {"peak_favorable": peak, "pullback_seen": pullback_seen}
                p_metrics = candidate.get("pressure") or {}
                fast_sweep_reclaim = (
                    candidate["pattern"] == "V_REVERSAL"
                    and candidate.get("sweep_reclaim") is True
                    and candidate.get("book_imbalance", 0.0) >= 0.20
                    and candidate.get("ofi_mean", 0.0) > 0
                    and p_metrics.get("micro_volume_surge") is True
                )
                retest_ok = retest_state["pullback_seen"] or fast_sweep_reclaim
            follow_through_ok = True
            if self.follow_through_filter:
                p = candidate.get("pressure") or {}
                follow_through_ok = (
                    p.get("micro_favorable_bursts", 0) >= 2
                    and p.get("micro_volume_surge") is True
                    and candidate.get("book_imbalance", 0.0) >= -0.20
                )
            if breached and transition:
                state = "INVALIDATED"
                lifecycle_reason = "STRUCTURAL_INVALIDATION"
            elif prior["status"] in {"TRIGGERED", "EXPANSION"}:
                if (late and transition) or prior["status"] == "EXPANSION":
                    state = "EXPANSION"
                else:
                    state = "TRIGGERED"
            elif late and transition:
                state = "MISSED"
                lifecycle_reason = "NO_CHASE_BOUNDARY"
            elif (retest_ok and follow_through_ok and entry_evidence and transition and event_key != anchor["armed_event_key"]
                  and (entry_reason := self._armed_entry_reason(candidate, anchor, current, side)) is not None):
                state = "TRIGGERED"
                entry_at, entry_price = stamp, candidate["price"]
                if fast_sweep_reclaim and not retest_state["pullback_seen"]:
                    lifecycle_reason = "SWEEP_RECLAIM_FAST_ENTRY"
                elif entry_reason != "BASELINE_ARMED":
                    lifecycle_reason = entry_reason
            else:
                state = "ARMED"
        elif direct is not None and direct_distinct and transition and entry_evidence:
            # Direct path is only annotated on an actual new forward event,
            # never on bootstrap or historical revisions. Preserve the existing
            # armed/active path above, and freeze the pattern-specific boundary.
            state = "TRIGGERED"
            anchor = dict(direct)
            entry_at, entry_price = stamp, candidate["price"]
            lifecycle_reason = "ADVANCED_DIRECT_ENTRY"
        elif prior and prior["status"] in terminal and (
                not transition or ((candidate["setup_ready"] or candidate["control_shift"]) and
                                   not (fresh_structure and candidate["setup_ready"] and entry_evidence))):
            state = prior["status"]
            anchor = prior.get("anchor")
            entry_at, entry_price = prior.get("entry_at_ms"), prior.get("entry_price")
        elif prior and prior.get("retired_anchor") and candidate["setup_ready"] and transition and entry_evidence and not self._distinct_rearm(candidate, prior["retired_anchor"]):
            # A transient loss of qualification is not a new price structure.
            state = "WATCH"
            lifecycle_reason = "STRUCTURAL_RESET_PENDING"
        elif candidate["setup_ready"] and transition and entry_evidence:
            # A setup first observed only after opposing flow already took
            # control is not an observed PRE-ARM. Never fabricate a prior alert.
            if candidate["control_shift"]:
                state = "MISSED"
                lifecycle_reason = "NO_OBSERVED_PRE_ARM"
            else:
                state = "ARMED"
                anchor = {k: candidate[k] for k in ("micro_pivot", "entry_limit",
                          "extreme_price", "invalidation_price", "unit")}
                anchor["pivot_margin"] = candidate.get("pivot_margin", .25 * candidate["unit"])
                anchor["calibration"] = candidate.get("calibration")
                anchor["armed_at_ms"] = stamp
                anchor["armed_event_key"] = event_key
                anchor["armed_pressure"] = candidate.get("pressure")
        # Shadow-only causal revalidation of the frozen pre-arm geometry.
        # Track observed forward price, not rolling extrema that may include
        # pre-arm observations or historical revisions. Freeze at entry.
        revalidation = None
        if prior and prior["status"] == "ARMED" and anchor is not None:
            previous = prior.get("armed_revalidation") or {}
            extension = previous.get("adverse_extension", 0.0)
            if transition and event_key != anchor["armed_event_key"]:
                extension = max(extension, side * (anchor["extreme_price"] - candidate["price"]))
            revalidation = {
                "adverse_extension": extension,
                "extension_units": extension / anchor["unit"],
                "extreme_extended": extension > 0,
                "material_retest": extension >= anchor["unit"],
            }
            if state == "TRIGGERED":
                components = candidate.get("components", {})
                pivot = candidate.get("direct_pivot")
                revalidation.update({
                    "pattern_geometry_at_entry": bool(components["pattern_geometry"]) if "pattern_geometry" in components else None,
                    "adverse_impulse_at_entry": bool(components["adverse_impulse"]) if "adverse_impulse" in components else None,
                    "current_prior_pivot_reclaimed": current > side * pivot if pivot is not None else None,
                })
        elif state == "ARMED":
            revalidation = {"adverse_extension": 0.0, "extension_units": 0.0,
                            "extreme_extended": False, "material_retest": False}
        elif prior and prior["status"] in {"TRIGGERED", "EXPANSION"}:
            revalidation = prior.get("armed_revalidation")
        started = prior["started_ms"] if prior and prior["status"] == state else now_ms
        signal_id = prior["signal_id"] if prior and prior["status"] == state else f"{symbol}:{key[0]}:{key[1]}:{event_key}:{state}"
        # Keep the exact warning identity on the frozen anchor so the
        # independent delivery worker can identify an unsent retired warning.
        if state == "ARMED" and anchor is not None and "arm_signal_id" not in anchor:
            anchor = {**anchor, "arm_signal_id": signal_id}
        entry_pressure = prior.get("entry_pressure") if prior and entry_at is not None else None
        if state == "TRIGGERED" and (lifecycle_reason=="ADVANCED_DIRECT_ENTRY" or not prior or prior["entry_at_ms"] is None):
            entry_pressure = candidate.get("pressure")
        retired_anchor = prior.get("retired_anchor") if prior else None
        if state in {"INVALIDATED", "MISSED", "EXPIRED"} and anchor is not None:
            retired_anchor = anchor
        elif state in {"ARMED","TRIGGERED"} and lifecycle_reason=="ADVANCED_DIRECT_ENTRY":
            retired_anchor = None
        elif state == "ARMED":
            retired_anchor = None
        if lifecycle_reason is None and prior and prior["status"] == state:
            lifecycle_reason = prior.get("lifecycle_reason")
        mfe_points = None
        mae_points = None
        if entry_price is not None:
            fav_exc = max(0.0, side * (candidate["price"] - entry_price))
            adv_exc = max(0.0, side * (entry_price - candidate["price"]))
            previous_entry = prior if lifecycle_reason != "ADVANCED_DIRECT_ENTRY" else None
            mfe_points = round(max((previous_entry.get("mfe_points") if previous_entry else None) or 0.0, fav_exc), 4)
            mae_points = round(max((previous_entry.get("mae_points") if previous_entry else None) or 0.0, adv_exc), 4)
        item = {**candidate, "lifecycle_reason": lifecycle_reason, "retired_anchor": retired_anchor, "entry_pressure": entry_pressure, "status": state, "trigger_ready": state == "TRIGGERED",
                "underlying": symbol, "anchor": anchor, "entry_at_ms": entry_at,
                "entry_price": entry_price, "mfe_points": mfe_points, "mae_points": mae_points,
                "armed_at_ms": anchor["armed_at_ms"] if anchor else None,
                "stage": {"ARMED": "PRE_ARM", "TRIGGERED": "EARLY_ENTRY", "MISSED": "EXPANSION"}.get(state, state),
                "signal_id": signal_id, "last_price": candidate["price"],
                "invalidation_price": anchor["invalidation_price"] if anchor else candidate["invalidation_price"],
                "micro_pivot": anchor["micro_pivot"] if anchor else candidate["micro_pivot"],
                "entry_limit": anchor["entry_limit"] if anchor else candidate["entry_limit"],
                "pivot_margin": anchor.get("pivot_margin", .25 * anchor["unit"]) if anchor else candidate.get("pivot_margin"),
                "started_ms": started,
                "updated_at": datetime.fromtimestamp(stamp / 1000, IST).isoformat(),
                "source": SOURCE, "flow_quality": "INFERRED_TRADE_VOLUME"}
        if revalidation is not None:
            item["armed_revalidation"] = revalidation
        # Preserve the last actual failed entry decision independently of
        # today's rolling WATCH evidence. Keep one bounded record per detector
        # and direction, scoped to the existing contract/session lifecycle.
        last_missed = prior.get("last_missed_entry") if prior else None
        if (transition and state in {"MISSED", "INVALIDATED"} and entry_at is None
                and (not prior or prior["status"] != state)):
            geometry = anchor if anchor is not None else candidate
            pressure = candidate.get("pressure") or {}
            last_missed = {
                "status": state, "reason": lifecycle_reason,
                "source_at_ms": stamp, "observed_at_ms": now_ms,
                "event_key": str(event_key), "reference_price": candidate["price"],
                "micro_pivot": geometry["micro_pivot"], "entry_limit": geometry["entry_limit"],
                "invalidation_price": geometry["invalidation_price"], "unit": geometry["unit"],
                "pivot_margin": geometry.get("pivot_margin", .25 * geometry["unit"]),
                "control_transfer": bool(candidate["control_shift"]),
                "quote_evidence": bool(entry_evidence),
                "slow_flow_coverage": pressure.get("slow_flow_coverage"),
                "micro_flow_coverage": pressure.get("micro_flow_coverage"),
                "latest_favorable_volume": pressure.get("latest_favorable_volume"),
                "advanced_entry_blocker": candidate.get("advanced_entry_blocker"),
            }
        if last_missed is not None:
            item["last_missed_entry"] = last_missed
        if state == "ARMED":
            if retest_state is None and self.retest_confirmation and candidate["pattern"] in {"COMPRESSION_REVERSAL", "V_REVERSAL"}:
                retest_state = {"peak_favorable": 0.0, "pullback_seen": False}
            if retest_state is not None:
                item["armed_retest"] = retest_state
            item["entry_blockers"] = [reason for reason, passed in (
                ("CONTROL_TRANSFER", candidate["control_shift"]),
                ("QUOTE_EVIDENCE", entry_evidence),
                ("FORWARD_OBSERVATION", transition and event_key != anchor["armed_event_key"]),
                ("PIVOT_BREAK", current > side * anchor["micro_pivot"] + anchor["pivot_margin"]),
                ("HIGHER_LOW_RETEST", True if retest_state is None else retest_state["pullback_seen"]),
                ("FOLLOW_THROUGH_FUEL", follow_through_ok if prior and prior["status"] == "ARMED" else True),
            ) if not passed]
        if state in {"ARMED", "TRIGGERED"} and (not prior or prior["status"] != state):
            # Keep only actual causal transitions. Snapshots/heartbeats never
            # emit a new alert for the same state. History is deliberately
            # cleared on tape/session/generation reset and is never an entry.
            history = self.recent_alerts.setdefault(symbol, deque(maxlen=MAX_RECENT_ALERTS))
            if not any(event["signal_id"] == signal_id for event in history):
                alert = {"signal_id": signal_id, "underlying": symbol,
                                "pattern": item["pattern"], "direction": item["direction"],
                                "status": state, "source_at_ms": stamp, "observed_at_ms": now_ms,
                                "reference_price": item["price"], "micro_pivot": item["micro_pivot"],
                                "entry_limit": item["entry_limit"],
                                "pressure": candidate.get("pressure"),
                                "invalidation_price": item["invalidation_price"]}
                if revalidation is not None:
                    alert["armed_revalidation"] = dict(revalidation)
                history.append(alert)
                if notify and transition:
                    self._publish_notification(symbol, alert, event_key)
        if prior and prior["status"] in {"TRIGGERED", "EXPANSION"} and "entry_cross_market" in prior:
            item["entry_cross_market"] = prior["entry_cross_market"]
        if prior and prior["status"] in {"TRIGGERED", "EXPANSION"} and "option_oi_context" in prior:
            item["option_oi_context"] = prior["option_oi_context"]
        store[key] = item
        return item

    def _publish_notification(self, symbol, alert, event_key):
        identity = repr((symbol, alert["direction"], alert["status"],
                         self.epoch.get(symbol, ())[1:], event_key))
        self.notification_sequence += 1
        self.notification_events.append({**{k: v for k, v in alert.items() if k != "pressure"},
                                         "ordinal": self.notification_sequence,
                                         "group_id": sha256(identity.encode()).hexdigest()})

    def _arbitrate_entries(self, symbol, candidates, prior_states):
        """Prevent contradictory live entries without a wall-clock cooldown."""
        prior_ids = {c["signal_id"] for c in prior_states.values()}
        new = [c for c in candidates if c["status"] == "TRIGGERED"
               and c["signal_id"] not in prior_ids]
        active = {c["direction"] for c in candidates
                  if c["status"] in {"TRIGGERED", "EXPANSION"} and c["signal_id"] in prior_ids}
        # EXPANSION gets a new lifecycle ID, but is still the existing episode.
        active.update(c["direction"] for c in candidates if c["status"] == "EXPANSION")
        directions = {c["direction"] for c in new}
        for c in new:
            opposite = "SELL" if c["direction"] == "BUY" else "BUY"
            if opposite not in active and opposite not in directions:
                continue
            suppressed_id = c["signal_id"]
            key = (c["pattern"], c["direction"])
            prior = prior_states.get(key)
            if prior is not None and prior["status"] == "ARMED":
                # The frozen anchor has not invalidated in _lifecycle.
                c.update({k: prior[k] for k in ("status", "stage", "signal_id", "anchor",
                          "entry_at_ms", "entry_price", "entry_pressure", "started_ms", "armed_at_ms")})
                if "armed_retest" in prior:
                    c["armed_retest"] = prior["armed_retest"]
            else:
                c.update(status="WATCH", stage="WATCH", anchor=None, armed_at_ms=None,
                         entry_at_ms=None, entry_price=None, entry_pressure=None,
                         signal_id=suppressed_id + ":CONFLICT")
            c.update(trigger_ready=False, lifecycle_reason="OPPOSING_ENTRY_STRUCTURE_ACTIVE",
                     mfe_points=None, mae_points=None,
                     entry_blockers=["OPPOSING_ENTRY_STRUCTURE_ACTIVE"])
            self.states[symbol][key] = c
            history = self.recent_alerts.get(symbol)
            if history is not None:
                self.recent_alerts[symbol] = deque((e for e in history if e["signal_id"] != suppressed_id),
                                                   maxlen=MAX_RECENT_ALERTS)

    def _notify_transitions(self, symbol, candidates, prior_ids, now_ms, stamp, event_key):
        """Arbitrate only outgoing warnings; never change causal entry state.

        One bounded episode per direction. Overlapping frozen price corridors
        are the same warning episode; a favorable budget exit or an opposite
        actual entry releases it. No clock, cooldown or observation rejection.
        All same-event patterns remain grouped by the existing canonical ID.
        """
        episodes = self.warning_episodes.setdefault(symbol, {})
        if not candidates:
            return
        price = candidates[0]["price"]
        for direction, anchor in tuple(episodes.items()):
            side = 1 if direction == "BUY" else -1
            if side * price > side * anchor["entry_limit"]:
                episodes.pop(direction)
        active = {c["direction"] for c in candidates if c["status"] in {"ARMED", "TRIGGERED"}}
        new = [c for c in candidates if c["status"] in {"ARMED", "TRIGGERED"} and
               c["signal_id"] not in prior_ids]
        for c in new:
            if c["status"] == "TRIGGERED":
                episodes.pop("SELL" if c["direction"] == "BUY" else "BUY", None)
        # Compare to the episode at the start of this event so simultaneous
        # patterns are grouped, not accidentally suppressed by one another.
        baseline = dict(episodes)
        for c in new:
            direction = c["direction"]
            if c["status"] == "ARMED":
                other = "SELL" if direction == "BUY" else "BUY"
                anchor = c["anchor"]
                previous = baseline.get(direction)
                reason = warning_delivery_reason(anchor, previous, other in active)
                c["warning_delivery_reason"] = reason
                if reason != "NEW_STRUCTURAL_EPISODE":
                    history = self.recent_alerts.get(symbol)
                    if history is not None:
                        self.recent_alerts[symbol] = deque((e for e in history if e["signal_id"] != c["signal_id"]),
                                                           maxlen=MAX_RECENT_ALERTS)
                    continue
                # First pattern in canonical evaluator order represents the
                # episode; all qualified same-event warnings still publish.
                if episodes.get(direction) is previous:
                    episodes[direction] = dict(anchor)
            alert = {"signal_id": c["signal_id"], "underlying": symbol,
                     "pattern": c["pattern"], "direction": direction,
                     "status": c["status"], "source_at_ms": stamp, "observed_at_ms": now_ms,
                     "reference_price": c["price"], "micro_pivot": c["micro_pivot"],
                     "entry_limit": c["entry_limit"], "invalidation_price": c["invalidation_price"]}
            if c.get("market_intelligence") is not None:
                alert["market_intelligence"] = c["market_intelligence"]
            if getattr(self,"market_intelligence_mode","off") != "enforce" or c["status"] == "TRIGGERED":
                self._publish_notification(symbol, alert, event_key)

    def evaluate_symbol(self, symbol, bundle, frame, now_ms):
        raw_fut, raw_spot = bundle.get("future", []), bundle.get("index", [])
        fut, spot = same_epoch_suffix(raw_fut), same_epoch_suffix(raw_spot)
        if not fut:
            seed = self._reconnect_seed(symbol, frame["generation"]) if self.advanced_entry else None
            # Spot is independently observable even before the first future.
            # Retain its price/context, without manufacturing reversal signals.
            if spot:
                previous = self.spot_only.get(symbol, {})
                additions = self.arrival_events.get((symbol, "index"))
                if additions is None:
                    additions = [r for r in spot if observation_key(r) not in previous]
                additions = [r for r in additions if valid_latest(r)]
                self.observations[symbol] += len(additions)
                self.evaluations[symbol] += len(additions)
                self.spot_only[symbol] = {observation_key(r): r for r in spot}
                self.reset(symbol, "FUTURES_NOT_AVAILABLE")
                if seed is not None:
                    self.advanced_reconnect_seeds[symbol] = seed
                return {"underlying": symbol, "status": "WARMING_UP", "reason": "FUTURES_NOT_AVAILABLE",
                        "feed_connected": True, "spot_price": spot[-1]["price"],
                        "spot_age_ms": now_ms - timestamp(spot[-1]), "candidates": [], "recent_alerts": [],
                        "observations": self.observations[symbol], "evaluations": self.evaluations[symbol],
                        "arrival_recovery": self.recovery.snapshot(symbol), "tick_count": 0}
            result = self.waiting(symbol, "NO_LIVE_TICKS", "NO_CALCULABLE_FUTURES_PRICE")
            if seed is not None:
                self.advanced_reconnect_seeds[symbol] = seed
            return result
        # Only identity/rollover boundaries reset setup; spot is contextual
        # evidence, not a clock-alignment gate on futures calculations.
        epoch = (frame["generation"], fut[-1].get("key"), fut[-1].get("session"), source_day(timestamp(fut[-1])))
        bridge_seed = None
        if self.epoch.get(symbol) != epoch:
            old = self.epoch.get(symbol)
            if self.advanced_entry:
                bridge_seed = self._reconnect_seed(symbol, frame["generation"])
            self.reset(symbol, "FUTURES_IDENTITY_CHANGED" if old or bridge_seed else
                       self.advanced_reset_reason.get(symbol, "INITIAL_BOOTSTRAP"))
            self.epoch[symbol] = epoch
        current = {observation_key(r): r for r in fut}
        spot_current = {observation_key(r): r for r in spot}
        previous_tapes = self.seen.get(symbol)
        initial = previous_tapes is None
        old_fut, old_spot = previous_tapes or (None, None)
        old_fut_map = old_fut.mapping if old_fut else {}
        old_spot_map = old_spot.mapping if old_spot else {}
        # A spot rollover is independent of the futures pattern lifecycle.
        if spot and old_spot_map:
            old_row = old_spot.rows[-1]
            if (old_row.get("key"), old_row.get("session"), source_day(timestamp(old_row))) != (spot[-1].get("key"), spot[-1].get("session"), source_day(timestamp(spot[-1]))):
                old_spot = None
                old_spot_map = {}
        added_fut = [r for k, r in current.items() if k not in old_fut_map or old_fut_map[k] != r]
        added_spot = [r for k, r in spot_current.items() if k not in old_spot_map or old_spot_map[k] != r]
        # Exact accepted ordinal delivery supersedes source-window diffing.
        # The latter remains bootstrap/context and legacy-reader fallback.
        for kind, target in (("future", added_fut), ("index", added_spot)):
            arrivals = self.arrival_events.get((symbol, kind))
            if arrivals is not None and not initial:
                # A late prior-day arrival is retained upstream, not allowed
                # to bridge today's reversal lifecycle.
                reference = fut[-1] if kind == "future" else (spot[-1] if spot else None)
                target[:] = [r for r in arrivals if reference is not None and valid_latest(r)
                             and (r.get("key"), r.get("session"), source_day(timestamp(r))) ==
                             (reference.get("key"), reference.get("session"), source_day(timestamp(reference)))]
        self.observations[symbol] += len(added_fut) + len(added_spot)
        if self.advanced_entry:
            spot_arrivals = self.arrival_events.get((symbol,"index"))
            if ((symbol,"index") in self.recovery.gap_lanes or
                not frame.get("arrivals",{}).get(symbol,{}).get("index") or
                any(not valid_latest(r) for r in spot_arrivals or ())):
                self.advanced_daily.pop(symbol,None)
        if (symbol, "future") in self.recovery.gap_lanes:
            # Actual missing events may conceal a structural invalidation.
            # Reset only the affected setup, not observations or calculations.
            # A clock gap alone never resets any setup.
            self.states.pop(symbol, None)
            self.warning_episodes.pop(symbol, None)
            self.futures_pressure.pop(symbol, None)
            self.advanced_context.pop(symbol,None)
            self.advanced_daily.pop(symbol,None)
            self.advanced_reset_reason[symbol] = "ACCEPTED_FUTURES_GAP"
            bridge_seed = None

        def make_tape(rows, future=False):
            return self.tape_type(rows, key=observation_key, classifier=classify_interval if future else None,
                                  capacity=MAX_PAIRS)

        changed = initial
        if initial:
            # Bootstrap from all available context; only the latest observation
            # can arm a new live setup, never backdate alerts from old prefixes.
            working_fut, working_spot = make_tape(fut, True), make_tape(spot)
            seed = self.advanced_checkpoint_seeds.pop(symbol, None)
            if bridge_seed is not None:
                restored = candle_checkpoint.restore(bridge_seed, frame["generation"],
                    frame.get("arrivals", {}).get(symbol, {}).get("future", []), fut[-1],
                    allow_session_change=True)
                if restored is not None:
                    self.advanced_context[symbol] = restored
                    self.advanced_reset_reason[symbol] = restored.recovery_status
                else:
                    self.advanced_reset_reason[symbol] = "RECONNECT_CONTINUITY_UNPROVEN"
            if self.advanced_entry and seed is not None and symbol not in self.advanced_context:
                restored = candle_checkpoint.restore(seed, frame["generation"],
                    frame.get("arrivals", {}).get(symbol, {}).get("future", []), fut[-1])
                if restored is not None:
                    self.advanced_context[symbol] = restored
            result = self._calculate(symbol, working_fut, working_spot, now_ms, transition=True, notify=False)
        else:
            working_fut, working_spot = old_fut, old_spot or make_tape(())
            # The existing mailbox is intentionally best effort. A full frame
            # with no overlap may indicate unseen observations were evicted
            # upstream. Record the condition, continue calculating, never wait
            # for or slow down the shared feed.
            if ((len(current) == MAX_PAIRS and old_fut_map and not current.keys() & old_fut_map.keys())
                or (len(spot_current) == MAX_PAIRS and old_spot_map and not spot_current.keys() & old_spot_map.keys())):
                self.buffer_gaps[symbol] += 1
            # Each lane is ordered by its accepted arrival ordinal; merge
            # the two heads by receipt metadata without reordering either
            # lane when the wall clock moves backwards.
            futures = deque(added_fut)
            spots = deque(added_spot)
            def receipt(r):
                return r.get("received_ns") or observation_key(r)[0]
            events = []
            while futures or spots:
                if not spots or (futures and receipt(futures[0]) <= receipt(spots[0])):
                    events.append((futures.popleft(), "future"))
                else:
                    events.append((spots.popleft(), "spot"))
            result = self.previous[symbol]
            changed = bool(events)
            for row, kind in events:
                if kind == "future":
                    forward, retained = working_fut.insert(row)
                    if not forward:
                        self.revisions[symbol] += 1
                    if not retained:
                        self.late_outside_window[symbol] += 1
                        self.last_late_evidence[symbol] = self._historical_evidence("future", [row])
                else:
                    forward = False
                    _, retained = working_spot.insert(row)
                    if not retained:
                        self.late_outside_window[symbol] += 1
                        self.last_late_evidence[symbol] = self._historical_evidence("index", [row])
                # Every newly visible forward, delayed or spot observation is
                # calculated. Delayed changes revise evidence but cannot
                # manufacture a retroactively timed entry at an old price.
                if kind == "spot":
                    # Only cross-market/basis features depend on spot. Reuse the
                    # last futures computation instead of rescoring six patterns.
                    result = self._spot_update(symbol, result, working_fut.rows, working_spot.rows)
                else:
                    result = self._calculate(symbol, working_fut, working_spot,
                                             now_ms, transition=forward)
        if changed and self.defer_projection:
            result = self._project(result, working_fut, working_spot)
        self.seen[symbol] = (working_fut, working_spot)
        self.previous[symbol] = result
        fut, spot = working_fut.rows, working_spot.rows
        context = self.advanced_context.get(symbol)
        diagnostics = {"advanced_context": {**context.snapshot(),
                       "last_reset_reason": self.advanced_reset_reason.get(symbol)}} if context is not None else {}
        return {**result, **diagnostics, "quote_age_ms": now_ms - timestamp(fut[-1]),
                "spot_age_ms": now_ms - timestamp(spot[-1]) if spot else None,
                "observations": self.observations[symbol], "history_revisions": self.revisions[symbol],
                "possible_buffer_gaps": self.buffer_gaps[symbol],
                "arrival_recovery": self.recovery.snapshot(symbol),
                "late_outside_window": self.late_outside_window[symbol],
                "last_late_evidence": self.last_late_evidence.get(symbol),
                "recent_alerts": list(self.recent_alerts.get(symbol, ()))}

    def _spot_update(self, symbol, result, fut, spot):
        if self.defer_projection:
            # The insertion is applied to the private source-ordered spot tape
            # immediately. Basis/layers are a projection of the final tape.
            self.evaluations[symbol] += 1
            return {**result, "spot_price": spot[-1]["price"], "evaluations": self.evaluations[symbol]}
        first, last = fut[0], fut[-1]
        basis = last["price"] - spot[-1]["price"]
        prev_basis = first["price"] - spot[0]["price"]
        features = dict(result["layers"])
        if features:
            quality = ("SPOT_FUTURES_ONLY" if str(last.get("session") or "").rsplit(":", 3)[0]
                       == str(spot[-1].get("session") or "").rsplit(":", 3)[0] else "PROVIDER_EPOCH_MISMATCH")
            features["positioning"] = {**features["positioning"], "basis": round(basis, 3),
                                       "basis_change": round(basis - prev_basis, 3)}
            features["cross_market"] = {"quality": quality, "spot_change": round(spot[-1]["price"] - spot[0]["price"], 3),
                                        "futures_change": round(last["price"] - first["price"], 3)}
        self.evaluations[symbol] += 1
        return {**result, "spot_price": spot[-1]["price"], "layers": features, "evaluations": self.evaluations[symbol]}

    def _features(self, fut, spot, ticks, coverage):
        features = layers(fut, spot, ticks, self.flow_metrics(ticks), coverage)
        if spot and str(fut[-1].get("session") or "").rsplit(":", 3)[0] != str(spot[-1].get("session") or "").rsplit(":", 3)[0]:
            features["cross_market"]["quality"] = "PROVIDER_EPOCH_MISMATCH"
        return features

    def _project(self, result, fut_tape, spot_tape):
        if result["status"] != "LIVE":
            return result
        ticks, coverage = fut_tape.classified()
        return {**result,
                "reason": "PARTIAL_QUOTE_EVIDENCE" if result["quote_quality"] == "PARTIAL" else
                          "PARTIAL_HISTORICAL_FLOW" if coverage < .6 else None,
                "layers": self._features(fut_tape.rows, spot_tape.rows, ticks, coverage)}

    # Default live evaluator is unchanged. Detached replay subclasses may
    # substitute a causal research policy without a runtime switch.
    def _entry_candidates(self, ticks):
        if self.follow_through_filter:
            return early_candidates(ticks, min_impulse_bps=3.5)
        return early_candidates(ticks)

    def _calculate(self, symbol, fut_tape, spot_tape, now_ms, *, transition, notify=True):
        fut, spot = fut_tape.rows, spot_tape.rows
        ticks, coverage = (fut_tape.intervals, 1.0) if self.defer_projection else fut_tape.classified()
        last = fut[-1]
        stamp = timestamp(last)
        # All received price changes contribute to calculations. Entry can
        # require evidence without rejecting any price/volume observation.
        # Whole-tape classified volume is diagnostic only. Directional setup
        # and entry gates use the actual local slow/fast/micro evidence.
        evidence = quote_valid(last)
        entry_authorized = (self._entry_frame_authorized and stamp <= now_ms
                            and source_day(stamp) == source_day(now_ms)
                            and market_open(stamp))
        candidates = []
        features = {}
        advanced = None
        pressure = None
        if self.futures_intelligence and transition:
            lane = self.futures_pressure.get(symbol)
            if lane is None:
                lane = self.futures_pressure[symbol] = ReversalPressure()
            # Bootstrap seeds only the latest point. A historical revision never
            # advances the live pressure lane or generates an alternate entry.
            pressure = lane.observe(symbol, self.epoch[symbol][0], last, spot[-1] if spot else None)
        if self.advanced_entry and transition:
            advanced = self.advanced_context.get(symbol)
            if advanced is None:
                advanced = self.advanced_context[symbol] = AdvancedEntry()
                if not notify:
                    advanced.bootstrap([(r["price"],timestamp(r)) for r in fut])
                else:
                    advanced.observe(last["price"],stamp)
            elif notify:
                advanced.observe(last["price"],stamp)
        if len(ticks) >= MIN_TICKS:
            if not self.defer_projection:
                features = self._features(fut, spot, ticks, coverage)
            event_key = str(observation_key(last))
            prior_states = dict(self.states.get(symbol, {}))
            prior_ids = {c["signal_id"] for c in prior_states.values()}
            raw_candidates = self._entry_candidates(ticks)
            if advanced is not None and notify and evidence:
                daily = self.advanced_daily.get(symbol)
                daily_view = daily[1] if daily and daily[0]<=stamp and source_day(daily[0])==source_day(stamp) else None
                advanced.annotate(raw_candidates,fut,ticks,daily_view)
            elif self.advanced_entry:
                blocker = ("BOOTSTRAP_NON_ACTIONABLE" if not notify else
                           "NON_FORWARD_OBSERVATION" if not transition else "QUOTE_EVIDENCE_UNAVAILABLE")
                for c in raw_candidates:
                    c["advanced_entry_blocker"] = blocker
            projection = pressure_projection(pressure) if pressure is not None else None
            for c in raw_candidates:
                pressure_ok = (apply_reversal_pressure(c, pressure, projection=projection)
                               if self.futures_intelligence and notify and transition else True)
                context = None
                intelligence_ok = True
                mi_mode = getattr(self,"market_intelligence_mode","off")
                if mi_mode != "off" and notify and transition:
                    from app.market_data.market_intelligence_admission import assess_context,publication_allowed
                    instance = getattr(self,"market_intelligence_instance",None)
                    generation = getattr(self,"market_intelligence_generation",None)
                    context = assess_context(getattr(self,"market_intelligence_frames",()) if instance and
                        getattr(self,"market_intelligence_roster_revision",None) is not None else (),
                        scanner="VPT_X",underlying=symbol,direction=c.get("direction"),
                        now_ns=now_ms*1_000_000,source_ns=last.get("timestamp_ns"),
                        future_key=last.get("key"),future_expiry=last.get("expiry"),
                        generation=generation,instance=instance,require_directional=True,
                        roster_revision=getattr(self,"market_intelligence_roster_revision",None))
                    intelligence_ok = publication_allowed(mi_mode,context)
                item = self._lifecycle(symbol, c, now_ms, stamp, event_key=event_key, transition=transition,
                                  entry_evidence=evidence and pressure_ok and intelligence_ok and (entry_authorized or not notify), notify=False)
                if context is not None:
                    item["market_intelligence"] = context
                candidates.append(item)
            if transition:
                self._arbitrate_entries(symbol, candidates, prior_states)
            if notify and transition and entry_authorized:
                # Cross-market evidence is captured only at actual new entry,
                # never retroactively from subsequent spot arrivals.
                entries = [c for c in candidates if c["status"] == "TRIGGERED"
                           and c["signal_id"] not in prior_ids]
                if entries:
                    context = aligned_entry_context(fut, spot)
                    history = self.recent_alerts.get(symbol)
                    for c in entries:
                        audit = directional_entry_context(context, c["direction"], c["anchor"]["unit"])
                        oi_ok, oi_audit = (self.option_oi.decision(symbol, c["direction"])
                                           if self.option_oi is not None else (True, None))
                        veto_reason = None
                        if self.spot_confirmation and audit.get("classification") == "DIRECTIONAL_CONFLICT":
                            veto_reason = "SPOT_DIRECTIONAL_CONFLICT"
                        elif not oi_ok:
                            veto_reason = "OPTION_OI_CONFLICT"
                        if veto_reason is not None:
                            suppressed_id = c["signal_id"]
                            key = (c["pattern"], c["direction"])
                            prior = prior_states.get(key)
                            if prior is not None and prior["status"] == "ARMED":
                                c.update({k: prior[k] for k in ("status", "stage", "signal_id", "anchor",
                                          "entry_at_ms", "entry_price", "entry_pressure", "started_ms", "armed_at_ms")})
                                if "armed_retest" in prior:
                                    c["armed_retest"] = prior["armed_retest"]
                            else:
                                suffix = ":SPOT_CONFLICT" if veto_reason == "SPOT_DIRECTIONAL_CONFLICT" else ":OPTION_CONFLICT"
                                c.update(status="WATCH", stage="WATCH", anchor=None, armed_at_ms=None,
                                         entry_at_ms=None, entry_price=None, entry_pressure=None,
                                         signal_id=suppressed_id + suffix)
                            c.update(trigger_ready=False, lifecycle_reason=veto_reason,
                                     mfe_points=None, mae_points=None,
                                     entry_blockers=[veto_reason], entry_cross_market=audit)
                            if oi_audit is not None:
                                c["option_oi_context"] = oi_audit
                            self.states[symbol][key] = c
                            if history is not None:
                                self.recent_alerts[symbol] = deque(
                                    (e for e in history if e["signal_id"] != suppressed_id),
                                    maxlen=MAX_RECENT_ALERTS)
                                history = self.recent_alerts[symbol]
                            continue
                        c["entry_cross_market"] = audit
                        if oi_audit is not None:
                            c["option_oi_context"] = oi_audit
                        for event in reversed(history or ()):
                            if event["signal_id"] == c["signal_id"]:
                                event["entry_cross_market"] = dict(audit)
                                if oi_audit is not None:
                                    event["option_oi_context"] = dict(oi_audit)
                                break
                self._notify_transitions(symbol, candidates, prior_ids, now_ms, stamp, event_key)
            candidates.sort(key=lambda c: ({"TRIGGERED": 0, "ARMED": 1}.get(c["status"], 2), -c["score"]))
        self.evaluations[symbol] += 1
        return {"underlying": symbol, "status": "LIVE" if candidates else "WARMING_UP",
                "reason": ("INSUFFICIENT_OBSERVATIONS" if not candidates else
                           "PARTIAL_QUOTE_EVIDENCE" if not evidence else
                           "PARTIAL_HISTORICAL_FLOW" if coverage < .6 else None),
                "tick_count": len(ticks), "feed_connected": True, "evaluations": self.evaluations[symbol],
                "futures_contract": last["key"], "futures_expiry": last.get("expiry"),
                "spot_price": spot[-1]["price"] if spot else None, "futures_price": last["price"],
                "layers": features, "candidates": candidates, "quote_quality": "AVAILABLE" if evidence else "PARTIAL"}

    @staticmethod
    def _historical_evidence(kind, rows):
        """Calculate recovered data without generating a retrospective entry."""
        if not rows:
            return {}
        latest = rows[-1]
        out = {"kind": kind, "price": latest["price"], "source_at_ms": timestamp(latest),
               "price_change": latest["price"] - rows[0]["price"],
               "oi": number(latest.get("oi")), "volume": number(latest.get("volume")),
               "observations_in_context": len(rows)}
        if kind == "future":
            ticks, coverage = classified_ticks(rows)
            out["classified_flow_coverage"] = round(coverage, 4)
            if len(ticks) >= MIN_TICKS:
                out["flow_delta"] = _metrics(ticks)["flow_delta"]
                out["max_pattern_score"] = max((c["score"] for c in early_candidates(ticks)), default=0)
        return out

    def _calculate_recovery(self, job, row):
        # Journal rows are historical, never live signal lifecycle input.
        # Maintain a rolling context separate from current market state.
        if not valid_latest(row):
            return {"kind": job.lane[1], "quality": "PARTIAL_PRICE", "source_at_ms": timestamp(row)}
        rows = {observation_key(r): r for r in job.context if valid_latest(r)}
        rows[observation_key(row)] = row
        # A delayed source timestamp outside the retained window still has
        # standalone price/volume evidence, never a fictitious live price.
        keys = sorted(rows)[-MAX_PAIRS:]
        job.context = [rows[k] for k in keys]
        return self._historical_evidence(job.lane[1], job.context if observation_key(row) in keys else [row])

    def work_recovery(self, frame):
        # Recovery happens after live publication. A sequence/count match is
        # evidence of coverage, not proof that admission == live acceptance.
        # Do not inject pre-live journal data into live signal state.
        self.recovery.work_one(frame, self._calculate_recovery, lambda _job: None)

    def _idle_views(self, now_ms):
        # Input bytes and metadata are unchanged, and both symbols were
        # successfully evaluated. Refresh transport-time diagnostics and
        # asynchronous recovery progress, not the causal signal state.
        self.recovery.gap_lanes.clear()
        views = []
        for symbol in SYMBOLS:
            fut, spot = self.seen[symbol]
            item = {**self.last_view[symbol],
                    "quote_age_ms": now_ms - timestamp(fut.rows[-1]),
                    "spot_age_ms": now_ms - timestamp(spot.rows[-1]) if spot.rows else None,
                    "arrival_recovery": self.recovery.snapshot(symbol)}
            self.last_view[symbol] = item
            views.append(item)
        return views

    def step(self, frame, now_ms, *, unchanged_input=False):
        started = time.monotonic()
        self.last_step_idle = False
        self.arrival_events = {}
        source_stamp = None
        generation = self.recovery.generation
        trusted = (isinstance(frame, dict) and type(frame.get("version")) is int
                   and frame["version"] == 1 and frame.get("source") == SOURCE
                   and isinstance(frame.get("generation"), str) and bool(frame["generation"])
                   and type(frame.get("enabled")) is bool)
        self._entry_frame_authorized = bool(trusted and frame["enabled"] and fresh(frame, now_ms) and market_open(now_ms))
        if not trusted:
            self.input_faults += 1
            self.input_status = "READ_FAILED" if frame is None else "INVALID_FRAME"
            if frame is None or (isinstance(frame, dict) and frame.get("source") == SOURCE):
                states = [self.held(s, now_ms, "SHARED_MAILBOX_UNAVAILABLE") for s in SYMBOLS]
            else:
                # Foreign frames cannot replace or expose the private setup.
                states = [{"underlying": s, "status": "NO_LIVE_TICKS", "reason": "SHARED_RUNNER_UNAVAILABLE",
                           "feed_connected": False, "candidates": [], "recent_alerts": [],
                           "evaluations": self.evaluations[s]} for s in SYMBOLS]
        else:
            generation = frame["generation"]
            source_stamp = frame.get("published_at_ms")
            can_idle = (unchanged_input and frame["enabled"]
                        and generation == self.recovery.generation
                        and self.input_status == "OK"
                        and all(s in self.seen and self.last_view.get(s, {}).get("status") == "LIVE"
                                for s in SYMBOLS))
            if generation != self.recovery.generation or not frame["enabled"]:
                for symbol in SYMBOLS:
                    self.reset(symbol, "PRODUCER_GENERATION_CHANGED" if frame["enabled"] else "SOURCE_DISABLED")
                self.spot_only.clear()
                self.recovery.fence(generation)
            if not frame["enabled"]:
                self.input_status = "DISABLED"
                states = [self.waiting(s, "NO_LIVE_TICKS", "SHARED_RUNNER_UNAVAILABLE") for s in SYMBOLS]
            elif can_idle:
                self.last_step_idle = True
                states = self._idle_views(now_ms)
            else:
                if self.option_oi is not None:
                    self.option_oi.observe_frame(generation, now_ns=now_ms * 1_000_000)
                invalid = invalid_symbols(frame)
                self.input_status = "PARTIAL_FRAME" if invalid else "OK"
                self.prior_arrival_cursors = dict(self.recovery.cursors) if self.advanced_entry else {}
                self.arrival_events = self.recovery.observe(frame, invalid=invalid)
                states = []
                for symbol in SYMBOLS:
                    if symbol in invalid:
                        self.symbol_faults[symbol] += 1
                        states.append(self.held(symbol, now_ms, "INVALID_SHARED_TAPE"))
                        continue
                    # Only a complete successful symbol evaluation may publish
                    # its transitions. A failed calculation must not leak a
                    # half-evaluated Telegram event or break stream ordinals.
                    sequence = self.notification_sequence
                    ring = tuple(self.notification_events)
                    warning_episodes = dict(self.warning_episodes.get(symbol, {}))
                    try:
                        item = self.evaluate_symbol(symbol, frame.get("tapes", {}).get(symbol, {}), frame, now_ms)
                        self.last_view[symbol] = item
                        states.append(item)
                    except (TypeError, ValueError, KeyError, AttributeError, OverflowError, ZeroDivisionError, OSError, RecursionError):
                        self.notification_sequence = sequence
                        self.notification_events.clear()
                        self.notification_events.extend(ring)
                        self.warning_episodes[symbol] = warning_episodes
                        self.symbol_faults[symbol] += 1
                        self.input_status = "PARTIAL_FRAME"
                        self.recovery.calculation_failed(symbol, self.arrival_events)
                        states.append(self.waiting(symbol, "DEGRADED", "INVALID_SHARED_TAPE"))
        return {"version": 1, "source": SOURCE, "generation": generation,
                "published_at_ms": now_ms, "market_open": market_open(now_ms),
                "source_heartbeat_ok": trusted and fresh(frame, now_ms),
                "source_published_at_ms": source_stamp if type(source_stamp) is int else None,
                "processing_ms": round((time.monotonic() - started) * 1000, 3),
                "runtime_health": {"input_status": self.input_status, "input_faults": self.input_faults,
                                   "symbol_faults": dict(self.symbol_faults),
                                   "publication_failures": self.publication_failures},
                "symbols": states,
                "notification_stream": {"id": self.notification_stream_id, "last_ordinal": self.notification_sequence,
                                        "events": list(self.notification_events)},
                "scanner_only": True, "order_routing_enabled": False,
                "advanced_entry_enabled": self.advanced_entry,
                "futures_intelligence_enabled": self.futures_intelligence,
                "owns_broker_websocket": False, "subscription_enabled": False}


def notify_systemd(message: str):
    address = os.environ.get("NOTIFY_SOCKET")
    if not address:
        return
    if address.startswith("@"):
        address = "\0" + address[1:]
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
            sock.settimeout(.2)
            sock.sendto(message.encode(), address)
    except OSError:
        # systemd evaluates its own watchdog independently.
        pass


class WorkerRuntime:
    """One bounded process cycle, injectable for fault and restart tests."""
    def __init__(self, feed_path=FEED_PATH, result_path=RESULT_PATH, *, daily_context=None, advanced_entry=False, checkpoint_path=None, futures_intelligence=False, spot_confirmation=False, retest_confirmation=False, option_filter=False, option_path=None, follow_through_filter=False):
        self.scanner = LiveScanner(advanced_entry=advanced_entry, futures_intelligence=futures_intelligence, spot_confirmation=spot_confirmation, retest_confirmation=retest_confirmation, option_filter=option_filter, option_path=option_path, follow_through_filter=follow_through_filter)
        from app.market_data.market_intelligence_live import configured_mode
        self.scanner.market_intelligence_mode = configured_mode()
        self.scanner.market_intelligence_frames = ()
        self.scanner.market_intelligence_instance = None
        self.scanner.market_intelligence_generation = None
        self.scanner.market_intelligence_roster_revision = None
        self.checkpoint_path = checkpoint_path if advanced_entry else None
        self.checkpoint_next = 0.0
        self.checkpoint_saved = None
        self.checkpoint_failures = 0
        if self.checkpoint_path is not None:
            self.scanner.advanced_checkpoint_seeds = candle_checkpoint.load(self.checkpoint_path)
        self.daily_context = daily_context
        self.daily_rejection = DailyRejection() if daily_context is not None else None
        self.feed_path, self.result_path = feed_path, result_path
        self.first = True
        self.last_error_log = -60.0
        self.reader = FeedSnapshotReader()
        self.performance = {"cycles": 0, "full_frames": 0, "reused_frames": 0,
                            "idle_calculations": 0, "over_target_cycles": 0,
                            "previous_cycle_ms": 0.0, "previous_cycle_cpu_ms": 0.0,
                            "max_cycle_ms": 0.0}

    def cycle(self, now_ms=None):
        started, cpu = time.monotonic(), time.process_time()
        try:
            return self._cycle(now_ms)
        finally:
            elapsed = (time.monotonic() - started) * 1000
            self.performance["previous_cycle_ms"] = round(elapsed, 3)
            self.performance["previous_cycle_cpu_ms"] = round((time.process_time() - cpu) * 1000, 3)
            self.performance["max_cycle_ms"] = max(self.performance["max_cycle_ms"], round(elapsed, 3))
            self.performance["over_target_cycles"] += int(elapsed > 500)

    def _save_candle_checkpoint(self, result):
        # Only after successful live publication. Bounded private I/O, no
        # shared mailbox writer, no recovery on every tick.
        if self.checkpoint_path is None or time.monotonic() < self.checkpoint_next:
            return
        self.checkpoint_next = time.monotonic() + 5
        try:
            entries = {}
            for item in result["symbols"]:
                symbol = item["underlying"]
                if (item.get("status") not in {"LIVE", "WARMING_UP"} or
                        self.scanner.input_status != "OK" or
                        not item.get("feed_connected")):
                    continue
                lane = (symbol, "future")
                tapes = self.scanner.seen.get(symbol)
                cursor = self.scanner.recovery.cursors.get(lane)
                if not tapes or not tapes[0].rows or not cursor:
                    continue
                entry = candle_checkpoint.capture(self.scanner.advanced_context.get(symbol),
                    result["generation"], cursor[1], tapes[0].rows[-1])
                if entry is not None:
                    entries[symbol] = entry
            if entries != self.checkpoint_saved:
                candle_checkpoint.save(self.checkpoint_path, entries)
                self.checkpoint_saved = entries
        except (OSError, ValueError, TypeError, KeyError, OverflowError, RecursionError):
            self.checkpoint_failures += 1

    def _cycle(self, now_ms):
        self.performance["cycles"] += 1
        started = time.monotonic()
        unchanged = False
        self.reader.bytes_read = 0
        try:
            frame, unchanged = self.reader.read(self.feed_path)
        except (OSError, ValueError, RecursionError):
            frame = None
        read_ms = round((time.monotonic() - started) * 1000, 3)
        if frame is not None:
            self.performance["reused_frames" if unchanged else "full_frames"] += 1
        now_ms = time.time_ns() // 1_000_000 if now_ms is None else now_ms
        spot_partial = ({s: self.scanner.recovery.stats[(s,"index")]["partial_price"]
                         for s in SYMBOLS} if self.daily_context is not None else {})
        if self.scanner.market_intelligence_mode != "off":
            from app.market_data.market_intelligence_admission import read_mailbox
            self.scanner.market_intelligence_frames = read_mailbox()
            self.scanner.market_intelligence_instance = (frame or {}).get("market_intelligence_instance")
            self.scanner.market_intelligence_generation = (frame or {}).get("market_intelligence_generation")
            self.scanner.market_intelligence_roster_revision = (frame or {}).get("market_intelligence_roster_revision")
        result = self.scanner.step(frame, now_ms, unchanged_input=unchanged)
        # Prior completed frame only. Rebuild optional daily evidence below.
        self.scanner.advanced_daily.clear()
        # Optional output context only; no change to candidates, feed
        # admission, notification transitions or the per-tick engine.
        if self.daily_context is not None:
            for item in result["symbols"]:
                symbol = item.get("underlying")
                try:
                    tapes = self.scanner.seen.get(symbol)
                    spot = tapes[1].rows[-1] if tapes and tapes[1] and tapes[1].rows else None
                    continuous = (item.get("feed_connected")
                                  and item.get("status") in {"LIVE", "WARMING_UP"}
                                  and self.scanner.input_status == "OK"
                                  and (symbol, "index") not in self.scanner.recovery.gap_lanes
                                  and self.scanner.recovery.stats[(symbol,"index")]["partial_price"] == spot_partial[symbol]
                                  and bool((frame or {}).get("arrivals",{}).get(symbol,{}).get("index")))
                    view = self.daily_context.view(now_ms, symbol, spot if continuous else None)
                    item["daily_context"] = {**view, "rejection": self.daily_rejection.observe(
                        symbol, view, spot, generation=result.get("generation"), continuous=continuous)}
                    from app.scanner.common_daily_evidence import reversal_evidence
                    item["daily_context"]["strategy_evidence"] = reversal_evidence(item["daily_context"])
                    if self.scanner.advanced_entry and continuous and spot is not None:
                        self.scanner.advanced_daily[symbol]=(timestamp(spot),item["daily_context"])
                except Exception:
                    # Advisory-only component failure must never prevent result
                    # publication or watchdog notification of the live scanner.
                    self.daily_rejection.reset(symbol)
                    item["daily_context"] = {"quality":"UNAVAILABLE"}
        self.performance["idle_calculations"] += int(self.scanner.last_step_idle)
        result["runtime_health"]["performance"] = {**self.performance, "input_read_ms": read_ms,
            "input_bytes": self.reader.bytes_read, "pending_recovery_jobs": len(self.scanner.recovery.pending)}
        if self.checkpoint_path is not None:
            result["runtime_health"]["candle_checkpoint_failures"] = self.checkpoint_failures
        try:
            write_snapshot(self.result_path, result)
        except (OSError, ValueError, TypeError, OverflowError):
            self.scanner.publication_failures += 1
            now = time.monotonic()
            if now - self.last_error_log >= 60:
                logger.warning("VPT-X result publication failed; retaining bounded scanner state")
                self.last_error_log = now
            # Do not signal healthy publication to systemd; a prolonged
            # failure is handled by its existing startup/watchdog deadline.
            return False
        notify_systemd("READY=1\nWATCHDOG=1" if self.first else "WATCHDOG=1")
        self.first = False
        self._save_candle_checkpoint(result)
        if self.scanner.input_status in {"OK", "PARTIAL_FRAME"}:
            self.scanner.work_recovery(frame)
        return True


def run(feed_path: Path = FEED_PATH, result_path: Path = RESULT_PATH):
    runtime = WorkerRuntime(feed_path, result_path,
                            daily_context=DailyContextReader() if (os.environ.get("VPTX_DAILY_CONTEXT") == "1" or os.environ.get("INDEX_DAILY_CONTEXT") == "1") else None,
                            advanced_entry=os.environ.get("VPTX_ADVANCED_ENTRY") == "1",
                            futures_intelligence=os.environ.get("VPTX_FUTURES_INTELLIGENCE") == "1",
                            spot_confirmation=os.environ.get("VPTX_SPOT_CONFIRMATION") == "1",
                            retest_confirmation=os.environ.get("VPTX_RETEST_CONFIRMATION") == "1",
                            option_filter=os.environ.get("VPTX_OPTION_FILTER") == "1",
                            follow_through_filter=os.environ.get("VPTX_FOLLOW_THROUGH_FILTER") == "1",
                            checkpoint_path=candle_checkpoint.PATH)
    while True:
        started = time.monotonic()
        runtime.cycle()
        # Fixed upper cadence; no accumulating work/backlog when overloaded.
        time.sleep(max(.1, .5 - (time.monotonic() - started)))


if __name__ == "__main__":
    run()


