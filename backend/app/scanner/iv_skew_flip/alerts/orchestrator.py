"""Alert-only orchestration for isolated NIFTY Weekly and BANKNIFTY Monthly samplers."""
from __future__ import annotations

from datetime import datetime
from typing import Any
from .aggregation import SourceMinuteAggregator
from .data_adapter import option_observation
from .conditions import evaluate_strategy_a, evaluate_strategy_b, even_strikes


class IVEarlyEntryAlertEngine:
    """Consumes existing sampler data; never creates feeds or sends orders."""

    def __init__(self, store: Any, *, retention_minutes: int = 390) -> None:
        self.store = store
        self.aggregators = {
            "NIFTY": SourceMinuteAggregator(retention_minutes=retention_minutes),
            "BANKNIFTY": SourceMinuteAggregator(retention_minutes=retention_minutes),
        }
        self._last_results: dict[str, dict[str, Any]] = {}
        # Restore durable history once per underlying for the first authoritative
        # WebSocket snapshot after a process restart, even before a new signal.
        self._history_loaded: set[str] = set()
        # Rebuild each in-memory aggregator once from the sampler's durable window.
        self._sampler_history_loaded: set[str] = set()
        self._history_retry_after: dict[str, float] = {}
        # Expiry/session cleanup is maintenance work, not a per-tick operation.
        # Run it at most once per minute per underlying; a backward clock jump
        # triggers an immediate sweep rather than postponing cleanup indefinitely.
        # The store sweep is global (it expires rows across both indices), so
        # one process-wide watermark prevents duplicate NIFTY/BANKNIFTY scans.
        self._last_expiry_sweep_ns: int | None = None
        self._expiry_sweep_interval_ns = 60_000_000_000
        # Per-index bounded diagnostics: never mix NIFTY and BANKNIFTY counters.
        self._evaluation_diagnostics: dict[str, dict[str, Any]] = {
            symbol: {"underlying": symbol, "evaluation_count": 0,
                     "accepted_count": 0, "suppressed_count": 0,
                     "last_evaluation": None, "last_alert_attempts": []}
            for symbol in self.aggregators
        }

    def _watch(self, underlying: str, reason: str, now_ns: int, **details: Any) -> dict[str, Any]:
        """Publish an observable WATCH result without changing strategy eligibility."""
        diagnostic = self._evaluation_diagnostics[underlying]
        diagnostic["evaluation_count"] += 1
        diagnostic["last_evaluation"] = {
            "at_ns": int(now_ns), "state": "WATCH", "reason": str(reason),
            "details": details,
        }
        diagnostic["last_alert_attempts"] = []
        return {
            "state": "WATCH", "underlying": underlying, "reason": reason,
            "signals_allowed": False,
            "evaluation_diagnostics": dict(diagnostic),
        }

    def evaluate(
        self, *, sampler: Any, spot: Any, expiry: str, now: datetime, now_ns: int,
        underlying: str = "NIFTY", strike_step: float = 50.0,
        max_consolidation_points: float = 55.0, wall_tolerance_points: float = 15.0,
        spot_sync_tolerance_points: float = 5.0,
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
        expired_count = 0
        if should_sweep_expiry:
            expired_count = self.store.expire_session_alerts(now=now)
            # Advance only after a successful store operation so failures are retried.
            self._last_expiry_sweep_ns = now_ns
        live_spot_stamp = int(getattr(spot, "timestamp_ns", 0) or 0)
        live_spot_price = float(getattr(spot, "price", 0) or 0)
        invalidated_count = 0
        # Lifecycle invalidation is driven only by a genuinely live spot
        # tick. A stale cached price must never invalidate an otherwise active
        # wall alert merely because it sits beyond the recorded strike.
        if (0 < live_spot_stamp <= now_ns
                and now_ns - live_spot_stamp <= 5_000_000_000
                and live_spot_price > 0):
            invalidated_count = self.store.invalidate_breached_oi_walls(
                spot=live_spot_price, observed_at_ns=live_spot_stamp,
                underlying=underlying,
            )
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
            return self._watch(underlying, "WAITING_FOR_EXPIRY", now_ns)
        snapshot = sampler.snapshot()
        if snapshot.get("status") != "LIVE":
            return self._watch(underlying, "SAMPLER_NOT_LIVE", now_ns,
                               sampler_status=snapshot.get("status"))
        # Never use display samples here: snapshot()["samples"] deliberately
        # carries forward last-good IV for UI continuity when current IV is None.
        # Only raw current-cycle samples may authorize an alert.
        samples = tuple(snapshot.get("live_samples", ()))
        if not samples:
            return self._watch(underlying, "NO_LIVE_OPTION_SAMPLES", now_ns,
                               sampler_status=snapshot.get("status"))
        current = {str(row.token): row for row in samples}
        if underlying not in self._sampler_history_loaded:
            aggregator.restore_sampler_history(
                sampler, tuple(current.keys()), now_ns=now_ns,
            )
            self._sampler_history_loaded.add(underlying)
        aggregator.ingest(samples, spot, now_ns=now_ns)
        bars = aggregator.spot_bars(now_ns=now_ns)
        token_rows = {
            token: aggregator.option_history(token, now_ns=now_ns)
            for token in aggregator.option_tokens()
        }
        # The same current broker sample is also present in the retained event
        # history. Exclude that exact source observation from the baseline so
        # the evaluator compares prior changes against the current live change.
        for token, live in current.items():
            token_rows[token] = tuple(
                row for row in token_rows.get(token, ())
                if (row.source_timestamp_ns, int(row.oi_timestamp_ns or 0))
                < (int(getattr(live, "source_timestamp_ns", 0) or 0),
                   int(getattr(live, "oi_timestamp_ns", 0) or 0))
            )
        by_strike: dict[float, dict[str, str]] = {}
        for token, row in current.items():
            if row.underlying.upper() != underlying or row.expiry != expiry:
                continue
            if row.option_type in {"CE", "PE"} and row.strike in even_strikes([row.strike], strike_step):
                by_strike.setdefault(float(row.strike), {})[row.option_type] = token

        candidates: list[Any] = []
        reasons: list[str] = []
        for strike, pair in by_strike.items():
            if "CE" not in pair or "PE" not in pair:
                continue
            ce = token_rows.get(pair["CE"], ())
            pe = token_rows.get(pair["PE"], ())
            for direction, target_type in (("BULLISH", "CE"), ("BEARISH", "PE")):
                live_ce = option_observation(current[pair["CE"]])
                live_pe = option_observation(current[pair["PE"]])
                live_target = option_observation(current[pair[target_type]])
                result = evaluate_strategy_a(
                    now_ns=now_ns, expiry=expiry, bars=bars, ce=ce, pe=pe,
                    target=token_rows.get(pair[target_type], ()), direction=direction,
                    underlying=underlying, max_consolidation_points=max_consolidation_points,
                    spot_sync_tolerance_points=spot_sync_tolerance_points,
                    live_ce=live_ce, live_pe=live_pe, live_target=live_target,
                )
                if result.candidate is not None:
                    candidates.append(result.candidate)
                elif result.reasons:
                    reasons.extend(result.reasons)

        # Select a persistent OI wall from three distinct source observations.
        # Observations may arrive at irregular intervals; timestamps are kept
        # for ordering/audit and are not forced into consecutive minute buckets.
        def wall_history(option_type: str):
            eligible: list[tuple[int, tuple[Any, ...]]] = []
            for token, history in token_rows.items():
                rows = tuple(row for row in history if row.expiry == expiry
                             and row.option_type == option_type
                             and row.strike in even_strikes([row.strike], strike_step)
                             and row.oi is not None)
                if len(rows) >= 3:
                    recent = rows[-3:]
                    if len({row.strike for row in recent}) == 1:
                        eligible.append((int(recent[-1].oi or 0), recent))
            if not eligible:
                return ()
            return max(eligible, key=lambda item: item[0])[1]
        ce_wall, pe_wall = wall_history("CE"), wall_history("PE")
        for direction in ("BULLISH", "BEARISH"):
            wall_rows = pe_wall if direction == "BULLISH" else ce_wall
            wall_strike = wall_rows[-1].strike if wall_rows else None
            entry_type = "CE" if direction == "BULLISH" else "PE"
            entry_token = by_strike.get(float(wall_strike), {}).get(entry_type) if wall_strike is not None else None
            entry_quote = option_observation(current[entry_token]) if entry_token else None
            if entry_quote is None:
                reasons.append("WAITING_FOR_FRESH_ENTRY_LEG_QUOTE")
                continue
            result = evaluate_strategy_b(
                now_ns=now_ns, expiry=expiry, spot_bars=bars,
                ce_wall_history=ce_wall, pe_wall_history=pe_wall,
                entry_quote=entry_quote, direction=direction,
                underlying=underlying, wall_tolerance_points=wall_tolerance_points,
                spot_sync_tolerance_points=spot_sync_tolerance_points,
            )
            if result.candidate is not None:
                candidates.append(result.candidate)
            elif result.reasons:
                reasons.extend(result.reasons)
        # Persist only valid EARLY_ENTRY transitions; store enforces durable cooldown.
        persisted = []
        conflicts = []
        conflict_records = []
        alert_attempts: list[dict[str, Any]] = []
        directions = {candidate.direction for candidate in candidates}
        if len(directions) > 1:
            conflicts = candidates
            for candidate in conflicts:
                outcome = self.store.record_conflict(candidate)
                conflict_records.append(outcome)
                alert_attempts.append({
                    "strategy": candidate.strategy, "strike": candidate.strike,
                    "direction": candidate.direction, "status": "CONFLICT",
                    "accepted": bool(outcome.get("accepted")),
                    "event_id": outcome.get("event_id"),
                })
        else:
            for candidate in candidates:
                outcome = self.store.record(candidate)
                persisted.append(outcome)
                alert_attempts.append({
                    "strategy": candidate.strategy, "strike": candidate.strike,
                    "direction": candidate.direction,
                    "status": "ACCEPTED" if outcome.get("accepted") else "SUPPRESSED",
                    "accepted": bool(outcome.get("accepted")),
                    "reason": outcome.get("reason"),
                    "event_id": outcome.get("event_id"),
                    "setup_fingerprint": outcome.get("setup_fingerprint"),
                })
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
        diagnostic = self._evaluation_diagnostics[underlying]
        diagnostic["evaluation_count"] += 1
        accepted_count = sum(1 for item in alert_attempts if item.get("accepted"))
        suppressed_count = sum(1 for item in alert_attempts if item.get("status") == "SUPPRESSED")
        diagnostic["accepted_count"] += accepted_count
        diagnostic["suppressed_count"] += suppressed_count
        diagnostic["last_alert_attempts"] = alert_attempts[-20:]
        diagnostic["last_evaluation"] = {
            "at_ns": int(now_ns), "state": state,
            "candidate_count": len(candidates), "accepted_count": accepted_count,
            "suppressed_count": suppressed_count,
            "watch_reasons": sorted(set(reasons))[-20:],
        }
        result = {
            "state": state, "underlying": underlying, "expiry": expiry,
            "calibration_status": "PILOT" if underlying == "BANKNIFTY" else "ESTABLISHED_NIFTY_RULESET",
            "signals_allowed": state == "EARLY_ENTRY",
            "accepted_alerts": persisted,
            "alerts": latest_alerts,
            "conflict_records": conflict_records,
            "conflicts": [
                {"strategy": item.strategy, "strike": item.strike, "direction": item.direction,
                 "option_type": item.option_type, "reason": item.reason}
                for item in conflicts
            ],
            "reasons": sorted(set(reasons))[-20:],
            "completed_spot_bars": len(bars),
            "completed_option_contracts": len(token_rows),
            "evaluated_at_ns": now_ns,
            "evaluation_diagnostics": dict(diagnostic),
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
        result["evaluation_diagnostics"] = dict(self._evaluation_diagnostics[symbol])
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
