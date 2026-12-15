"""Streaming, receive-order Early Impulse strategy replay; no live feed or orders.

One invocation is one explicitly selected contract/owner segment. Historical
records must be exported in durable arrival sequence (not exchange-time sort).
Recorded callback clocks are used; live hub queue/admission latency is not
reconstructed. No future observation is passed into the signal runner.
"""
from __future__ import annotations

from collections import Counter, deque
from dataclasses import dataclass
from math import isfinite
from typing import Iterable

from app.backtesting.historical_catalog import HistoricalRecord
from app.backtesting.market_data_replay import MarketDataReplay
from app.market_data.contracts import InstrumentType, MarketDataRecord
from app.scanner.early_impulse_clock import exchange_status, receive_status, valid_clock
from app.scanner.early_impulse_option_record import option_row
from app.scanner.early_impulse_provider_session import ProviderSessionFence, SessionDecision
from app.scanner.early_impulse_signal_runner import EarlyImpulseLiveRunner
from app.scanner.early_impulse_lifecycle import POLICY
from app.scanner.early_impulse_time_windows import HORIZONS, NS


@dataclass
class _Outcome:
    horizon: int
    start_ns: int
    entry: float
    direction: str


def replay_early_impulse(
    rows: Iterable[HistoricalRecord], *, roles: dict[str, str], underlying: str,
    option_pair: dict | None = None, minimum_move_bps: float = 0.0,
    dataset_kind: str, impulse_lifecycle: bool = True, futures_intelligence: bool = False,
    measure_warnings: bool = False, confirmation_only: bool = False,
    structure_context: dict | None = None,
    audit_move_points: float | None = None, audit_horizon_seconds: float = 180,
    research_option_roster: list | None = None,
) -> dict:
    """Score admitted scanner signals against first observed spot quote at/after horizon.

    A contiguous sequence is required for evidence across time. Sequence gaps,
    provider/contract boundaries, missing arrival provenance and end-of-stream
    censor unresolved outcomes rather than count them as wins or losses.
    The input must be an unfiltered single-owner, single-contract-segment journal
    export; run separate segments for rollover/restart. This is not P&L.
    """
    if dataset_kind not in {"synthetic", "recorded"}:
        raise ValueError("dataset_kind must explicitly be synthetic or recorded")
    if (not isinstance(minimum_move_bps, (int, float)) or isinstance(minimum_move_bps, bool)
            or not isfinite(minimum_move_bps) or minimum_move_bps < 0):
        raise ValueError("minimum_move_bps must be finite and nonnegative")
    if underlying not in {"NIFTY", "BANKNIFTY"}:
        raise ValueError("underlying must be NIFTY or BANKNIFTY")
    if len(roles) != 3 or set(roles.values()) != {"spot", "future", "cross"}:
        raise ValueError("exactly three canonical roles required")
    spot_key = next(key for key, role in roles.items() if role == "spot")
    pair_keys = set()
    if option_pair is not None:
        if option_pair.get("underlying") != underlying:
            raise ValueError("option pair underlying mismatch")
        pair_keys = {option_pair.get("ce_key"), option_pair.get("pe_key")}
        if len(pair_keys) != 2 or None in pair_keys or pair_keys & set(roles):
            raise ValueError("distinct option identities required")
    mono, wall = 0, 0
    epoch = generation = 1
    runner = EarlyImpulseLiveRunner(
        elapsed_time_windows=True, latest_available=True, impulse_lifecycle=impulse_lifecycle,
        futures_intelligence=futures_intelligence, confirmation_only=confirmation_only,
        monotonic_clock=lambda: mono, wall_clock=lambda: wall,
    )
    if confirmation_only:
        if structure_context is None:
            raise ValueError("confirmation replay requires pinned prior-session structure")
        runner.set_confirmation_structure(structure_context)
    runner.configure_roles(roles)
    runner.set_option_underlying(underlying)
    runner.set_option_pair_selection(option_pair)
    if option_pair is not None and runner._option_pair_selection is None:
        raise ValueError("invalid exact option pair")
    runner.on_session("LIVE", epoch, True, True)
    runner.set_consumer_generation(generation)
    runner.enable()
    counters = Counter()
    research=None
    if research_option_roster is not None:
        if not confirmation_only:
            raise ValueError("unified research requires confirmation replay")
        from app.backtesting.early_impulse_unified_research import UnifiedResearch
        research=UnifiedResearch(research_option_roster,underlying,option_pair,roles)
    audit=None
    if audit_move_points is not None:
        from app.backtesting.early_impulse_quality import QualityAudit
        audit=QualityAudit(audit_move_points,audit_horizon_seconds)
    audit_source=None
    warning = None
    stats = {h: Counter() for h in HORIZONS}
    pending: dict[int, deque[_Outcome]] = {h: deque() for h in HORIZONS}
    last_sequence, last_spot_receive = None, None
    identities: dict[str, tuple] = {}
    session_fence = ProviderSessionFence(set(roles) | pair_keys)
    last_source = None

    def censor() -> None:
        nonlocal warning, audit_source
        if audit is not None:
            audit.boundary()
            audit_source=None
        if warning is not None:
            counters["warnings_censored"] += 1
            warning = None
        for h, queue in pending.items():
            stats[h]["censored"] += len(queue)
            queue.clear()

    def reset(*, source_boundary: bool = True) -> None:
        nonlocal epoch, generation, last_spot_receive
        censor()
        # Unknown journal/source discontinuities require a conservative owner
        # boundary. A known provider-session transition is only a local
        # consumer generation, as in the live hub. Retain owner cooldown.
        if source_boundary:
            epoch += 1
            runner.on_session("LIVE", epoch, True, True)
        generation += 1
        runner.set_consumer_generation(generation)
        if research is not None:
            research.reset(epoch,generation,mono)
        last_spot_receive = None

    for row in rows:
        counters["records"] += 1
        seq = row.sequence
        if not isinstance(seq, int) or isinstance(seq, bool) or seq <= 0 or (last_sequence is not None and seq <= last_sequence):
            raise ValueError("replay requires strictly increasing durable arrival sequences")
        if last_source is not None and (row.source, row.timeframe) != last_source:
            raise ValueError("replay requires a single journal stream")
        last_source = (row.source, row.timeframe)
        if last_sequence is not None and seq != last_sequence + 1:
            counters["sequence_gaps"] += 1
            reset()
        last_sequence = seq
        r = MarketDataReplay.to_market_record(row)
        key = r.instrument.value
        if row.instrument != key:
            raise ValueError("journal row and canonical payload identity disagree")
        selected_role = roles.get(key) or ("option" if key in pair_keys else None)
        if selected_role:
            counters[f"role_{selected_role}_records"] += 1
        receive, exchange, received_wall = r.received_at_monotonic_ns, r.exchange_timestamp_ns, r.received_at_wall_ns
        if not valid_clock(receive):
            counters["missing_clocks"] += 1
            if selected_role:
                counters[f"role_{selected_role}_missing_clocks"] += 1
                counters[f"role_{selected_role}_missing_receive_clocks"] += 1
            reset()
            continue
        if not valid_clock(received_wall):
            counters["missing_receive_wall"] += 1
        # Preserve durable order even if concurrent broker callbacks arrive
        # slightly out of receive order. Never rewind the simulated clock.
        if mono and receive > mono and (receive - mono > runner.max_age_ns
                or (valid_clock(received_wall) and valid_clock(wall) and abs((received_wall - wall) - (receive - mono)) > NS)):
            counters["clock_or_feed_gaps"] += 1
            # Time gaps are observed, not a scanner reset.
        if receive >= mono:
            mono = receive
            if valid_clock(received_wall):
                wall = received_wall
        ingress_status = receive_status(receive, mono, runner.max_age_ns)
        source_status = exchange_status(exchange, wall, runner.max_age_ns)
        # These are clock-only diagnostics before session admission. Reason
        # counters may overlap (late arrival and late exchange timestamp).
        if selected_role:
            ingress_source = exchange_status(exchange, received_wall, runner.max_age_ns) if valid_clock(received_wall) else "exchange_missing"
            if ingress_source in ("exchange_lag", "exchange_future"):
                counters[f"role_{selected_role}_source_{ingress_source.removeprefix('exchange_')}_at_ingress"] += 1
            for status in (ingress_status, source_status):
                if status != "fresh":
                    counters[f"role_{selected_role}_{status}_records"] += 1
        missing_source = source_status == "exchange_missing"
        price_fresh = ingress_status == source_status == "fresh"
        if missing_source:
            counters["missing_clocks"] += 1
            if selected_role:
                counters[f"role_{selected_role}_missing_clocks"] += 1
        elif not price_fresh:
            counters["stale_records"] += 1
            if selected_role:
                counters[f"role_{selected_role}_stale_records"] += 1
        elif selected_role:
            counters[f"role_{selected_role}_fresh_records"] += 1
        if selected_role is None:
            if research is not None and not session_fence.exhausted:
                research.observe(r,None)
            continue
        role = roles.get(key)
        if role:
            expected = underlying if role != "cross" else ("BANKNIFTY" if underlying == "NIFTY" else "NIFTY")
            if r.underlying != expected or r.instrument_type is not (InstrumentType.FUTURE if role == "future" else InstrumentType.INDEX):
                raise ValueError("role contract does not match canonical index/future identity")
        else:
            side = "CE" if key == option_pair["ce_key"] else "PE"
            if (r.instrument_type is not InstrumentType.OPTION or r.option_type is None
                    or r.option_type.value != side or r.underlying != underlying
                    or r.expiry != option_pair["expiry"] or r.expiry_type != option_pair["expiry_type"]
                    or r.strike != option_pair["strike"]):
                raise ValueError("option rollover/identity mismatch; replay a separate segment")
        identity = (r.symbol, r.instrument_type, r.underlying, r.expiry, r.expiry_type, r.strike, r.option_type)
        if key in identities and identities[key] != identity:
            raise ValueError("contract rollover detected; replay a separate segment")
        identities[key] = identity
        decision = session_fence.observe(key, r.provider_session_id, receive)
        if decision is SessionDecision.EXHAUSTED:
            # Live would retire its lane and require a fresh registration
            # floor; no offline owner recovery can be inferred here.
            if not counters["provider_session_history_exhausted"]:
                counters["provider_session_history_exhausted"] = 1
                censor()
                runner.disable()
            counters["provider_session_rejections"] += 1
            counters[f"role_{selected_role}_provider_session_rejections"] += 1
            continue
        if decision is SessionDecision.REJECT:
            counters["provider_session_rejections"] += 1
            counters[f"role_{selected_role}_provider_session_rejections"] += 1
            continue
        if decision is SessionDecision.CHANGED:
            counters["provider_session_changes"] += 1
            counters[f"role_{selected_role}_provider_session_changes"] += 1
            if source_status != "fresh":
                counters[f"role_{selected_role}_session_changes_on_invalid_source"] += 1
            reset(source_boundary=False)
        if research is not None:
            research.observe(r,role)
        # A valid selected record reaches calculation regardless of its source age.
        if role is None:
            previous = runner.accepted_option_quotes().get(key, {})
            accepted = runner.on_option_quote(option_row(r, previous, epoch=epoch, generation=generation), epoch)
            counters[f"selected_{side.lower()}_records"] += 1
            result = runner.evaluate_latest_option(epoch, receive, publish=False) if accepted else None
        elif key == spot_key and r.ltp is not None and r.ltp > 0:
            # Outcome measurement uses arrival order, not exchange freshness.
            if last_spot_receive is None or receive > last_spot_receive:
                last_spot_receive = receive
                if audit is not None:
                    if not valid_clock(exchange) or (audit_source is not None and exchange<audit_source):
                        audit.boundary()
                    else:
                        audit.spot(receive,r.ltp)
                        audit_source=exchange
                if warning is not None and not min(warning[2:]) < r.ltp < max(warning[2:]):
                    counters["warnings_corridor_exited"] += 1
                    warning = None
                for h, queue in pending.items():
                    while queue and receive >= queue[0].start_ns + h * NS:
                        outcome = queue.popleft()
                        # Measurement tolerance only: never gate scanner admission.
                        if receive - outcome.start_ns - h * NS > 2 * NS:
                            stats[h]["censored"] += 1
                            continue
                        move = (r.ltp / outcome.entry - 1) * 10_000 * (1 if outcome.direction == "BUY" else -1)
                        stats[h]["evaluated"] += 1
                        stats[h]["directional_hits"] += int(move > minimum_move_bps)
                        stats[h]["signed_move_bps_sum"] += move
        if role is not None:
            result = runner.on_tick(r, epoch, True, receive, generation, publish=False)
        if result is not None:
            counters["evaluations"] += 1
            if audit is not None:
                audit.evaluate(result)
            if result.get("eligible"):
                counters["eligible_candidates"] += 1
                if research is not None:
                    research.assess(result,wall)
                if runner.commit_candidate(result):
                    counters["admitted_signals"] += 1
                    if research is not None:
                        research.assess(result,wall,admitted=True)
                    if audit is not None:
                        audit.admit(result,result["received_at_ns"])
                    if warning is not None:
                        if warning[0] == result["direction"] and warning[1] < receive:
                            counters["warnings_matched_entry"] += 1
                            counters["warning_lead_receive_ns_sum"] += receive-warning[1]
                        else:
                            counters["warnings_censored"] += 1
                        warning = None
                    if result.get("option_pair_evaluation_usable") is True:
                        counters["admitted_signals_with_usable_option_pair"] += 1
                    for h, queue in pending.items():
                        queue.append(_Outcome(h, result["received_at_ns"], result["entry"], result["direction"]))
                elif measure_warnings and runner.commit_warning(result):
                    if warning is not None:
                        counters["warnings_censored"] += 1
                    warning = (result["direction"], receive, result["invalidation"], result["target_1"])
                    counters["warnings_admitted"] += 1
    censor()
    for name in ("evaluations", "eligible_candidates", "admitted_signals", "provider_session_changes",
                 "provider_session_rejections", "provider_session_history_exhausted"):
        counters.setdefault(name, 0)
    for role_name in ("spot", "future", "cross", "option"):
        for suffix in ("records", "fresh_records", "stale_records", "missing_clocks",
                       "provider_session_changes", "provider_session_rejections",
                       "missing_receive_clocks", "receive_outside_records", "exchange_missing_records",
                       "exchange_lag_records", "exchange_future_records", "session_changes_on_invalid_source",
                       "source_lag_at_ingress", "source_future_at_ingress"):
            counters.setdefault(f"role_{role_name}_{suffix}", 0)
    report = {}
    for h, counts in stats.items():
        n = counts["evaluated"]
        report[str(h)] = {
            "evaluated": n, "censored": counts["censored"],
            "directional_hits": counts["directional_hits"],
            "directional_hit_rate": counts["directional_hits"] / n if n else None,
            "mean_signed_move_bps": counts["signed_move_bps_sum"] / n if n else None,
        }
    return {
        "dataset_kind": dataset_kind, "live_accuracy_verified": False,
        "futures_intelligence": futures_intelligence or confirmation_only,
        "confirmation_only": confirmation_only,
        "structure_context": structure_context if confirmation_only else None,
        "quality_audit": audit.report() if audit is not None else None,
        **({"unified_research":research.report(wall)} if research is not None else {}),
        "warning_replay": {"enabled": measure_warnings,
            "admitted": counters["warnings_admitted"], "matched_entry": counters["warnings_matched_entry"],
            "corridor_exited": counters["warnings_corridor_exited"], "censored": counters["warnings_censored"],
            "mean_matched_receive_lead_ms": counters["warning_lead_receive_ns_sum"]/1e6/counters["warnings_matched_entry"] if counters["warnings_matched_entry"] else None,
            "definition": "same-direction later admitted entry before observed warning corridor exit; not delivery latency or independent move recall"},
        "age_policy": "INFORMATION_ONLY", "calculation_window_kind": "OBSERVATION_COUNT",
        "underlying": underlying, "fixed_option_pair": option_pair,
        "publication_policy": "CONFIRMATION_ONLY_V1" if confirmation_only else POLICY if impulse_lifecycle else "LEGACY_COOLDOWN",
        "impulse_lifecycle": runner.snapshot().get("impulse_lifecycle"),
        "minimum_move_bps": minimum_move_bps, "counts": dict(counters),
        "horizons": report, "scanner_only": True, "order_routing_enabled": False,
        "method": "receive-order fixed contract segment; first observed spot after horizon (2s outcome-measurement tolerance); no fills/costs",
    }


def main() -> None:
    """Read a copied journal shard without creating or modifying its database."""
    import argparse
    import json
    import sqlite3
    from pathlib import Path

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--journal", required=True, help="read-only copied SQLite journal shard")
    parser.add_argument("--start-sequence", type=int, required=True)
    parser.add_argument("--end-sequence", type=int, required=True)
    parser.add_argument("--roles", required=True, help="JSON canonical key -> role object")
    parser.add_argument("--underlying", choices=("NIFTY", "BANKNIFTY"), required=True)
    parser.add_argument("--option-pair", help="JSON exact pair identity, if recorded")
    parser.add_argument("--dataset-kind", choices=("synthetic", "recorded"), required=True)
    parser.add_argument("--minimum-move-bps", type=float, default=0.0)
    parser.add_argument("--compare-futures-intelligence", action="store_true")
    parser.add_argument("--compare-confirmation-only", action="store_true")
    parser.add_argument("--structure-context", help="Pinned prior-session structure JSON; no live-file fallback")
    parser.add_argument("--audit-move-points", type=float, help="Predeclared independent excursion size in index points")
    parser.add_argument("--audit-horizon-seconds", type=float, default=180)
    args = parser.parse_args()
    if args.compare_confirmation_only and args.compare_futures_intelligence:
        parser.error("choose one comparison")
    structure_context=None
    if args.compare_confirmation_only:
        if not args.structure_context or args.audit_move_points is None:
            parser.error("confirmation comparison requires --structure-context and --audit-move-points")
        from app.scanner.early_impulse_structure import validate_structure
        with Path(args.structure_context).open("rb") as stream:
            raw=stream.read(4097)
        if len(raw)>4096:
            parser.error("oversized structure context")
        structure_context=validate_structure(json.loads(raw))
    if not 0 < args.start_sequence <= args.end_sequence:
        parser.error("invalid sequence range")
    path = Path(args.journal).resolve(strict=True)
    with sqlite3.connect(path.as_uri() + "?mode=ro", uri=True) as connection:
        connection.execute("PRAGMA query_only=ON")
        connection.execute("BEGIN")  # same read snapshot for both modes
        def evaluate(enabled, confirmation=False):
            cursor = connection.execute(
                "SELECT source,instrument,timeframe,timestamp_ns,payload_json,sequence FROM data_catalog "
                "WHERE source=? AND timeframe=? AND sequence BETWEEN ? AND ? ORDER BY sequence",
                ("shared-index-runner", "tick", args.start_sequence, args.end_sequence),
            )
            rows = (HistoricalRecord(r[0], r[1], r[2], r[3], json.loads(r[4]), r[5]) for r in cursor)
            return replay_early_impulse(rows, roles=json.loads(args.roles), underlying=args.underlying,
                option_pair=json.loads(args.option_pair) if args.option_pair else None,
                dataset_kind=args.dataset_kind, minimum_move_bps=args.minimum_move_bps,
                futures_intelligence=enabled, measure_warnings=args.compare_futures_intelligence,
                confirmation_only=confirmation, structure_context=structure_context if confirmation else None,
                audit_move_points=args.audit_move_points,audit_horizon_seconds=args.audit_horizon_seconds)
        baseline = evaluate(False)
        report = baseline
        if args.compare_confirmation_only:
            candidate = evaluate(True, True)
            if baseline["counts"].get("records",0) != candidate["counts"].get("records",0):
                raise ValueError("paired corpus accounting mismatch")
            if baseline["quality_audit"]["counts"]["opportunities"] != candidate["quality_audit"]["counts"]["opportunities"]:
                raise ValueError("paired independent opportunity accounting mismatch")
            report = {"comparison":"LEGACY_VS_CONFIRMATION_ONLY", "baseline":baseline, "candidate":candidate,
                      "production_accuracy_certified":False, "external_notifications_sent":False}
        if args.compare_futures_intelligence:
            enabled = evaluate(True)
            if baseline["counts"].get("records",0) != enabled["counts"].get("records",0):
                raise ValueError("paired corpus accounting mismatch")
            report = {"comparison":"FUTURES_INTELLIGENCE_OFF_VS_ON", "baseline":baseline, "enabled":enabled,
                      "production_accuracy_certified":False, "external_notifications_sent":False}
        report["requested_sequence_range"] = [args.start_sequence, args.end_sequence]
    print(json.dumps(report, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
