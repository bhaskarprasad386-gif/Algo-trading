"""Offline IV alert-decision replay, independent of live feed and notification I/O.

Input: actual ordered evaluator frames, NOT display rows or reconstructed
broker ticks. Exact runtime roster/sampler parity requires separate evidence.
"""
from __future__ import annotations

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter
from datetime import date, datetime
import json
from math import isfinite, ceil
from pathlib import Path
from statistics import median
from time import perf_counter_ns, process_time_ns
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker

from app.core.database import Base
from app.models.iv_early_entry_alert import IVEarlyEntryAlertEvent, IVEarlyEntryCooldown
from app.models.iv_early_entry_notification import IVEarlyEntryNotificationOutbox

from .models import OptionObservation
from .orchestrator import IVEarlyEntryAlertEngine
from .session_notice import session_window
from .store import AlertCooldownStore
from .research_features import captured_futures_context, accepted_signal_features
from .research_dataset import QualifiedSetupResearch
from .research_chart import ChartHistory, load_chart_history
from .research_labels import load_label_policy
from .move_audit import observed_move_audit, validate_move_bps

IST = ZoneInfo("Asia/Kolkata")
NS = 1_000_000_000
POLICY = {"NIFTY": (50.0, 55.0, 15.0, 5.0),
          "BANKNIFTY": (100.0, 110.0, 30.0, 10.0)}
MAX_FRAME_BYTES = 256 * 1024
MAX_FRAMES = 50_000
HORIZONS = (5, 15, 30)
ELAPSED_HORIZONS_SECONDS = (10, 30, 60)
# Offline coverage rule only, never an alert admission/age gate.
ELAPSED_ENDPOINT_MAX_DELAY_NS = 2 * NS


def _stamp(value, ceiling):
    return type(value) is int and 0 < value <= ceiling


def _positive(value):
    return type(value) in (int, float) and isfinite(value) and value > 0


def _datetime(ns):
    return datetime.fromtimestamp(ns // NS, IST).replace(microsecond=(ns % NS)//1000)


def _decode(frame):
    if not isinstance(frame, dict):
        raise ValueError("frame must be an object")
    symbol, expiry, now_ns = frame["underlying"], frame["expiry"], frame["now_ns"]
    if symbol not in POLICY or not _stamp(now_ns, 2**63-1):
        raise ValueError("invalid underlying or evaluation timestamp")
    if date.fromisoformat(expiry).isoformat() != expiry:
        raise ValueError("invalid expiry")
    if "evaluation_policy" in frame:
        keys = ("strike_step", "max_consolidation_points", "wall_tolerance_points",
                "spot_sync_tolerance_points")
        expected = dict(zip(keys, POLICY[symbol]))
        captured = frame["evaluation_policy"]
        if (not isinstance(captured, dict) or set(captured) != set(expected)
                or any(type(captured[k]) not in (int,float) or captured[k] != v
                       for k,v in expected.items())):
            raise ValueError("captured evaluation policy differs from replay policy")
    status = frame["status"]
    if not isinstance(status, str) or not status:
        raise ValueError("invalid sampler status")
    raw_spot = frame["spot"]
    spot = None
    if raw_spot is not None:
        if not _positive(raw_spot["price"]) or not _stamp(raw_spot["timestamp_ns"], now_ns):
            raise ValueError("invalid spot evidence")
        spot = SimpleNamespace(price=raw_spot["price"], timestamp_ns=raw_spot["timestamp_ns"])
    raw_rows = frame["live_samples"]
    if not isinstance(raw_rows, list) or len(raw_rows) > (26 if symbol == "NIFTY" else 22):
        raise ValueError("invalid live frame size")
    if status not in {"LIVE", "LAST_KNOWN"} and raw_rows:
        raise ValueError("non-live frame contains live samples")
    rows, tokens, legs = [], set(), set()
    for raw in raw_rows:
        row = OptionObservation(**raw)
        leg = (row.strike, row.option_type)
        if (not isinstance(row.token, str) or not row.token or row.token in tokens
                or leg in legs or row.underlying != symbol or row.expiry != expiry
                or row.option_type not in {"CE","PE"} or not _positive(row.strike)
                or not _stamp(row.source_timestamp_ns, now_ns)
                or not _stamp(row.sampled_at_ns, now_ns)
                or not _stamp(row.spot_timestamp_ns, now_ns)
                or max(row.source_timestamp_ns,row.spot_timestamp_ns) > row.sampled_at_ns
                or not _positive(row.spot_price)):
            raise ValueError("invalid or ambiguous option frame identity")
        if row.iv_input is not None and row.iv_input != "BROKER_NATIVE":
            raise ValueError("replay requires broker-native IV, not display/model/legacy IV")
        if row.iv_timestamp_ns is not None and not _stamp(row.iv_timestamp_ns,row.sampled_at_ns):
            raise ValueError("future or invalid IV capture")
        if row.oi_timestamp_ns is not None and not _stamp(row.oi_timestamp_ns,row.sampled_at_ns):
            raise ValueError("future or invalid OI capture")
        tokens.add(row.token)
        legs.add(leg)
        rows.append(row)
    return symbol, expiry, now_ns, status, spot, tuple(rows)


def _update_outcomes(active, spot):
    """Count only distinct later source observations; never forward-fill a price."""
    for event in active[:]:
        if spot.timestamp_ns <= event["last_source_ns"]:
            continue
        event["last_source_ns"] = spot.timestamp_ns
        event["observations"] += 1
        move = (spot.price-event["spot"])*(1 if event["direction"]=="BULLISH" else -1)
        event["mfe_points"] = max(event["mfe_points"], move)
        event["mae_points"] = max(event["mae_points"], -move)
        count = event["observations"]
        if count in HORIZONS:
            event["outcomes"][str(count)] = {
                "directional_move_points": round(move, 6),
                "mfe_points": round(event["mfe_points"], 6),
                "mae_points": round(event["mae_points"], 6),
                "elapsed_seconds": (spot.timestamp_ns-event["observed_at_ns"])/NS,
            }
        if count == HORIZONS[-1]:
            active.remove(event)


def _elapsed_outcome_report(references, spot_tapes):
    """Measure observed wall-clock outcomes from the actual evaluation instant.

    An endpoint must be an observed later source tick at/after the horizon,
    no more than two seconds beyond it. No interpolation or forward fill.
    Excursions are observed samples through that endpoint, not tick-complete
    extrema. An uncovered horizon remains censored, never a negative label.
    """
    indexed = {symbol: ([stamp for stamp, _ in tape], [price for _, price in tape])
               for symbol, tape in spot_tapes.items()}
    rows = []
    summary = {symbol: {str(h): {"complete": 0, "censored": 0, "positive": 0,
                                "negative": 0, "flat": 0}
                        for h in ELAPSED_HORIZONS_SECONDS} for symbol in POLICY}
    for ref in references:
        symbol = ref["underlying"]
        stamps, prices = indexed[symbol]
        decision = ref["decision_ns"]
        reference = ref["reference_spot"]
        start = bisect_right(stamps, decision)
        side = 1 if ref["direction"] == "BULLISH" else -1
        outcomes = {}
        for h in ELAPSED_HORIZONS_SECONDS:
            target = decision + h * NS
            end = bisect_left(stamps, target, lo=start)
            counts = summary[symbol][str(h)]
            reason = None
            if reference is None:
                reason = "REFERENCE_UNAVAILABLE"
            elif end >= len(stamps):
                reason = "NO_OBSERVED_ENDPOINT"
            elif stamps[end] - target > ELAPSED_ENDPOINT_MAX_DELAY_NS:
                reason = "ENDPOINT_GAP"
            if reason:
                outcomes[str(h)] = {"status": "CENSORED", "reason": reason}
                counts["censored"] += 1
                continue
            move = side * (prices[end] - reference)
            observed = prices[start:end+1]
            low, high = min(observed), max(observed)
            mfe = max(0., high-reference if side == 1 else reference-low)
            mae = max(0., reference-low if side == 1 else high-reference)
            outcomes[str(h)] = {
                "status": "OBSERVED", "endpoint_source_ns": stamps[end],
                "elapsed_seconds": (stamps[end]-decision)/NS,
                "endpoint_delay_seconds": (stamps[end]-target)/NS,
                "observed_updates": len(observed),
                "directional_move_points": round(move, 6),
                "directional_move_bps": round(move*10000/reference, 8),
                "observed_mfe_points": round(mfe, 6), "observed_mae_points": round(mae, 6),
            }
            counts["complete"] += 1
            counts["positive" if move > 0 else "negative" if move < 0 else "flat"] += 1
        rows.append({**ref, "outcomes": outcomes})
    return {
        "contract": "iv-accepted-elapsed-outcomes-v1",
        "population": "ACCEPTED_REPLAY_ALERTS_ONLY",
        "reference": "EVALUATION_SPOT_NOT_CANDIDATE_OR_TELEGRAM_DELIVERY",
        "horizons_seconds": ELAPSED_HORIZONS_SECONDS,
        "endpoint_max_delay_seconds": ELAPSED_ENDPOINT_MAX_DELAY_NS / NS,
        "coverage": "SUPPLIED_DISTINCT_SOURCE_SPOT_OBSERVATIONS_ONLY",
        "path_complete": False, "missed_market_moves_measured": False,
        "live_accuracy_certified": False, "indices": summary, "events": rows,
    }


def replay_frames(frames, *, max_frames=MAX_FRAMES, research_candidates=False, chart_history=None,
                  label_policy=None, move_audit_bps=None, decision_observer=None):
    """Run the real alert engine + real persistence in a private transient DB.

    One session, complete arrival-order frame input, no sampler/runtime gate
    reconstruction. Outcome horizons count observed spot updates, not seconds.
    No Telegram worker is instantiated and no production database is opened.
    """
    if type(max_frames) is not int or not 1 <= max_frames <= MAX_FRAMES:
        raise ValueError("invalid frame limit")
    if chart_history is not None and not research_candidates:
        raise ValueError("chart history requires qualified candidate research")
    if label_policy is not None and not research_candidates:
        raise ValueError("label policy requires qualified candidate research")
    if move_audit_bps is not None:
        move_audit_bps = validate_move_bps(move_audit_bps)
    chart = None
    db = create_engine("sqlite:///:memory:")
    try:
        Base.metadata.create_all(db, tables=[IVEarlyEntryAlertEvent.__table__,
            IVEarlyEntryCooldown.__table__, IVEarlyEntryNotificationOutbox.__table__])
        store = AlertCooldownStore(sessionmaker(bind=db,expire_on_commit=False))
        research = QualifiedSetupResearch(label_policy=label_policy) if research_candidates else None
        engine = IVEarlyEntryAlertEngine(store, research_observer=research.observe if research else None)
        stats = {s: {"frames":0,"states":Counter(),"reasons":Counter(),
                     "store_rejections":Counter(),"accepted":Counter(),"warnings":Counter(),
                     "distinct_outcome_spots":0,"native_pair_coverage_frames":Counter()} for s in POLICY}
        active = {s: [] for s in POLICY}
        samplers = {s: SimpleNamespace() for s in POLICY}
        last_frame = {s:0 for s in POLICY}
        last_spot = {s:0 for s in POLICY}
        events, latencies = [], []
        elapsed_references = []
        spot_tapes = {s: [] for s in POLICY}
        session_day, last_now, count = None, 0, 0
        cpu_start = process_time_ns()
        for frame in frames:
            count += 1
            if count > max_frames:
                raise ValueError("frame limit exceeded; replay a bounded session")
            symbol,expiry,now_ns,status,spot,rows = _decode(frame)
            now = _datetime(now_ns)
            day = now.date().isoformat()
            context = captured_futures_context(frame.get("futures_context"),
                                               underlying=symbol, now_ns=now_ns, day=day)
            if session_day is None:
                session_day = day
                if chart_history is not None:
                    chart = ChartHistory(chart_history, session_date=day, first_frame_ns=now_ns)
            if day != session_day or now_ns < last_now or now_ns <= last_frame[symbol]:
                raise ValueError("mixed session or evaluation order regression")
            last_now, last_frame[symbol] = now_ns, now_ns
            row_stats = stats[symbol]
            row_stats["frames"] += 1
            window = session_window(now)
            if (spot is not None and window is not None
                    and window[1] <= spot.timestamp_ns <= now_ns < window[2]
                    and spot.timestamp_ns > last_spot[symbol]):
                _update_outcomes(active[symbol],spot)
                if research is not None:
                    research.advance(symbol, spot)
                last_spot[symbol] = spot.timestamp_ns
                spot_tapes[symbol].append((spot.timestamp_ns, spot.price))
                row_stats["distinct_outcome_spots"] += 1
            strike_step,limit,wall,sync = POLICY[symbol]
            started = perf_counter_ns()
            result = engine.evaluate(sampler=samplers[symbol],spot=spot,expiry=expiry,
                now=now,now_ns=now_ns,underlying=symbol,strike_step=strike_step,
                max_consolidation_points=limit,wall_tolerance_points=wall,
                spot_sync_tolerance_points=sync,
                sampler_snapshot={"status":status,"live_samples":rows},
                futures_context=context)
            latencies.append((perf_counter_ns()-started)/1_000_000)
            row_stats["states"][result["state"]] += 1
            for strategy, reasons in result.get("reason_counts",{}).items():
                row_stats["reasons"].update({strategy+":"+k:v for k,v in reasons.items()})
            if result.get("reason"):
                row_stats["reasons"]["ENGINE:"+result["reason"]] += 1
            diagnostics = result.get("evaluation_diagnostics",{})
            pairs = diagnostics.get("native_pair_coverage")
            if pairs is not None:
                complete = pairs["complete_native_pairs"]
                incomplete = pairs["incomplete_native_pairs"] + pairs["missing_quote_leg_pairs"]
                label = ("PARTIAL_NATIVE_PAIR_COVERAGE" if complete and incomplete else
                         "COMPLETE_OBSERVED_NATIVE_PAIRS" if complete else "NO_COMPLETE_NATIVE_PAIR")
                row_stats["native_pair_coverage_frames"][label] += 1
            row_stats["store_rejections"].update(diagnostics.get("store_rejections",{}))
            warning = result.get("pressure_warning")
            if warning:
                row_stats["warnings"][warning["state"]+":"+warning["reason"]] += 1
            accepted = {r["event_id"] for r in result.get("accepted_alerts",[]) if r.get("accepted")}
            for saved in result.get("alerts",[]):
                if saved["id"] not in accepted:
                    continue
                row_stats["accepted"][saved["strategy"]+":"+saved["direction"]] += 1
                event = {k:saved[k] for k in ("id","strategy","underlying","expiry",
                       "strike","direction","observed_at_ns","spot")}
                event["research_features"] = accepted_signal_features(saved)
                event.update(last_source_ns=event["observed_at_ns"], observations=0,
                             mfe_points=0.0,mae_points=0.0,outcomes={})
                events.append(event)
                active[symbol].append(event)
                # Use the actual evaluation instant, not the older source
                # timestamp of a candidate or a hypothetical delivery time.
                valid_reference = (spot is not None and window is not None
                                   and window[1] <= spot.timestamp_ns <= now_ns < window[2])
                elapsed_references.append({
                    "event_id": saved["id"], "underlying": symbol,
                    "strategy": saved["strategy"], "direction": saved["direction"],
                    "decision_ns": now_ns,
                    "reference_spot": spot.price if valid_reference else None,
                    "reference_source_ns": spot.timestamp_ns if valid_reference else None,
                })
                accepted.remove(saved["id"])
            if accepted:
                raise RuntimeError("accepted replay event missing from store snapshot")
            # Offline-only diagnostics, strictly after evaluator/store decisions.
            # Never install an observer in the live engine or its queue path.
            if decision_observer is not None:
                decision_observer(underlying=symbol,expiry=expiry,now_ns=now_ns,
                                  sampler_status=status,spot=spot,result=result)
        if not count:
            raise ValueError("empty replay")
        cpu_ms = (process_time_ns()-cpu_start)/1_000_000
        ordered = sorted(latencies)
        for symbol in POLICY:
            own = [event for event in events if event["underlying"]==symbol]
            stats[symbol]["outcome_summary"] = {}
            for horizon in HORIZONS:
                known = [event["outcomes"][str(horizon)] for event in own
                         if str(horizon) in event["outcomes"]]
                stats[symbol]["outcome_summary"][str(horizon)] = {
                    "complete":len(known),"incomplete":len(own)-len(known),
                    "positive":sum(x["directional_move_points"]>0 for x in known),
                    "negative":sum(x["directional_move_points"]<0 for x in known),
                    "flat":sum(x["directional_move_points"]==0 for x in known),
                    "median_directional_move_points":median([x["directional_move_points"] for x in known]) if known else None,
                }
        with store.session_factory() as session:
            outbox_count = session.query(IVEarlyEntryNotificationOutbox).count()
        if outbox_count != len(events):
            raise RuntimeError("replay notification/event count mismatch")
        for event in events:
            event.pop("last_source_ns")
            event.pop("mfe_points")
            event.pop("mae_points")
        report = {"contract":"iv-alert-decision-replay-v1","session_date":session_day,
                "coverage":"SUPPLIED_EVALUATOR_FRAMES_ONLY","runtime_roster_parity":False,
                "live_accuracy_certified":False,"telegram_sent":0,"private_outbox_rows":outbox_count,
                "research_feature_contract":"iv-accepted-signal-features-v1",
                "research_population":"ACCEPTED_ALERTS_ONLY",
                "outcome_horizons_distinct_spot_updates":HORIZONS,"indices":stats,"events":events,
                "performance":{"frames":count,"evaluation_wall_ms_p50":median(ordered),
                    "evaluation_wall_ms_p95":ordered[ceil(.95*len(ordered))-1],
                    "evaluation_wall_ms_max":ordered[-1],"replay_process_cpu_ms":cpu_ms}}
        report["elapsed_outcome_audit"] = _elapsed_outcome_report(elapsed_references, spot_tapes)
        if move_audit_bps is not None:
            report["observed_move_audit"] = observed_move_audit(
                spot_tapes, elapsed_references, barrier_bps=move_audit_bps)
        if research is not None:
            report["qualified_setup_research"] = research.report()
            if report["qualified_setup_research"]["decisions"].get("ACCEPTED",0) != len(events):
                raise RuntimeError("qualified research accepted count differs from replay events")
            if chart is not None:
                qualified_report = report["qualified_setup_research"]
                qualified_report["chart_feature_contract"] = "iv-daily-weekly-chart-features-v1"
                qualified_report["chart_coverage"] = chart.coverage
                qualified_report["chart_as_of_ns"] = chart.cutoff
                for row in qualified_report["rows"]:
                    row["chart_features"] = chart.features(row["underlying"],row["reference_spot"],
                                                           decision_ns=row["decision_ns"])
        return report
    finally:
        db.dispose()


def read_jsonl(path):
    def reject_constant(value):
        raise ValueError("nonfinite JSON constant: "+value)
    with Path(path).open("rb") as source:
        while True:
            line = source.readline(MAX_FRAME_BYTES+1)
            if not line:
                break
            if len(line)>MAX_FRAME_BYTES:
                raise ValueError("replay frame exceeds byte limit")
            if line.strip():
                yield json.loads(line,parse_constant=reject_constant)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("frames",help="one-session ordered evaluator frames JSONL")
    parser.add_argument("--max-frames",type=int,default=MAX_FRAMES)
    parser.add_argument("--verify-isolated-tape",action="store_true",
                        help="require matching lossless isolated recorder seal before replay")
    parser.add_argument("--research-candidates",action="store_true",
                        help="include bounded qualified setup features and later observed outcomes")
    parser.add_argument("--chart-history",help="optional pre-session EOD chart manifest JSON")
    parser.add_argument("--label-policy",help="explicit offline directional barrier policy JSON")
    parser.add_argument("--move-audit-bps", type=float,
                        help="explicit offline price displacement barrier in basis points")
    args = parser.parse_args()
    chart = load_chart_history(args.chart_history) if args.chart_history else None
    labels = load_label_policy(args.label_policy) if args.label_policy else None
    if args.verify_isolated_tape:
        from .tape_verification import verified_tape
        with verified_tape(args.frames,_decode) as (frames,evidence):
            report = replay_frames(frames,max_frames=args.max_frames,
                                   research_candidates=args.research_candidates,chart_history=chart,
                                   label_policy=labels,move_audit_bps=args.move_audit_bps)
            report["tape_verification"]=evidence
    else:
        report = replay_frames(read_jsonl(args.frames),max_frames=args.max_frames,
                               research_candidates=args.research_candidates,chart_history=chart,
                               label_policy=labels,move_audit_bps=args.move_audit_bps)
    print(json.dumps(report,sort_keys=True,allow_nan=False))


if __name__ == "__main__":
    main()

