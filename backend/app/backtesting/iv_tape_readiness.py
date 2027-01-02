"""Deep, date-free sealed offered-frame audit. No evaluator or live imports."""
from datetime import date, datetime
from hashlib import sha256
import json

from app.backtesting import iv_full_day as full
from app.backtesting.iv_replay_coverage import MinuteEvidence
from app.backtesting.iv_tape_codec import decode_frame
from app.backtesting.iv_tape_context import captured_futures_context
from app.backtesting.iv_tape_verification import verified_tape


def validate_flow(context, now, day):
    """Check captured flow clocks without re-evaluating directional strategy.

    Missing OI/volume/book and warming history are legitimate evidence gaps.
    They are not invented, nor used to add a new live signal gate.
    """
    if context is None:
        return None
    flow=context.get("market_flow")
    if flow is None:
        return None
    if not isinstance(flow,dict):
        raise ValueError("invalid captured market flow")
    def clock(value):
        return full.valid_clock(value,now) and datetime.fromtimestamp(value//full.NS,full.IST).date().isoformat()==day
    stamp=flow.get("source_timestamp_ns")
    if stamp is not None and not clock(stamp):
        raise ValueError("invalid or future captured flow clock")
    previous=flow.get("previous_source_timestamp_ns")
    if previous is not None and (not clock(previous) or stamp is None or previous>=stamp):
        raise ValueError("invalid captured flow previous clock")
    if flow.get("status")!="OBSERVED":
        if flow.get("decision_points"):
            raise ValueError("non-observed flow contains decision points")
        return None
    points=flow.get("decision_points")
    if not isinstance(points,list) or not 1<=len(points)<=4:
        raise ValueError("invalid captured flow point count")
    last_source=last_observed=0
    for point in points:
        if not isinstance(point,dict):
            raise ValueError("invalid captured flow point")
        ts=point.get("source_timestamp_ns")
        observed=point.get("observed_at_ns")
        spot=point.get("spot_timestamp_ns")
        if (not clock(ts) or not clock(observed) or not last_source<ts<=observed
                or observed<last_observed or not full.positive(point.get("price"))
                or (spot is not None and (not clock(spot) or spot>observed))
                or (spot is None)!=(point.get("spot_price") is None)
                or (spot is not None and not full.positive(point.get("spot_price")))):
            raise ValueError("invalid or future captured flow point")
        last_source,last_observed=ts,observed
    if last_source!=stamp:
        raise ValueError("captured flow latest clock mismatch")
    return points[-1]


def offered_context(frame):
    """Return sanitized replay context and causal observed-flow point/stamp."""
    now=frame["now_ns"]
    day=datetime.fromtimestamp(now//full.NS,full.IST).date().isoformat()
    context=captured_futures_context(frame.get("futures_context"),underlying=frame["underlying"],now_ns=now,day=day)
    point=validate_flow(context,now,day)
    latest=context.get("latest") if context is not None else None
    future=latest["future_timestamp_ns"] if latest is not None else point["source_timestamp_ns"] if point is not None else None
    return point,future


def native_rows_for_coverage(frame):
    # Coverage only, not a modification to the evaluator input or a freshness rule.
    return [r if r.get("iv_input")!="BROKER_NATIVE" or
            (full.positive(r.get("iv")) and full.valid_clock(r.get("iv_timestamp_ns"),frame["now_ns"]))
            else {**r,"iv_input":None} for r in frame["live_samples"]]


def decode_tape_frame(frame):
    """Shared deep preflight decoder, before any evaluator is instantiated."""
    decoded=decode_frame(frame)
    offered_context(frame)
    return decoded


class TapeCausalDiagnostics:
    """Common pre-evaluator coverage safety checks for planner and worker."""
    def __init__(self, symbols, start, day):
        self.start = start
        self.day = day
        self.last_spot = {}
        self.rows = {s:{"native_pair_with_causal_spot_frames":0,
                        "expiry_before_session_frames":0,"regressed_spot_frames":0,
                        "conflicting_latest_spot_frames":0} for s in symbols}

    def observe(self, frame, rows):
        symbol,now,status=frame["underlying"],frame["now_ns"],frame["status"]
        diag=self.rows[symbol]
        diag["expiry_before_session_frames"]+=frame["expiry"]<self.day
        spot=frame["spot"]
        stamp=spot["timestamp_ns"] if spot else None
        if not full.valid_clock(stamp,now) or stamp<self.start:
            return
        prior=self.last_spot.get(symbol)
        if prior is not None:
            diag["regressed_spot_frames"]+=stamp<prior[0]
            diag["conflicting_latest_spot_frames"]+=stamp==prior[0] and spot["price"]!=prior[1]
        if prior is None or stamp>prior[0]:
            self.last_spot[symbol]=(stamp,spot["price"])
        if status=="LIVE":
            paired={}
            for row in rows:
                if row.get("iv_input")=="BROKER_NATIVE" and full.positive(row.get("iv")):
                    paired.setdefault(row["strike"],set()).add(row["option_type"])
            diag["native_pair_with_causal_spot_frames"]+=any(v=={"CE","PE"} for v in paired.values())


def audit_tape(path, *, budget):
    """Validate the same sealed bytes twice; report only after complete consumption."""
    def decode(frame):
        budget.check()
        return decode_tape_frame(frame)

    with verified_tape(path,decode) as (stream,evidence):
        day=date.fromisoformat(evidence["session_date"])
        start,end=full.bounds(day)
        details={s:MinuteEvidence(start,full.LIMITS[s],scope="OFFERED_EVALUATOR_FRAMES_NOT_RAW_RECEIVE_JOURNAL") for s in full.SYMBOLS}
        diagnostics={s:{"statuses":{},"flow_observed_frames":0,"flow_causal_frames":0,
                        "flow_latest_oi_frames":0,"flow_latest_volume_frames":0,"flow_latest_book_frames":0}
                     for s in full.SYMBOLS}
        causal=TapeCausalDiagnostics(full.SYMBOLS,start,day.isoformat())
        prefix=sha256()
        for frame in stream:
            budget.check()
            # Hash canonical offered evaluator input, not output/strategy state.
            prefix.update(json.dumps(frame,sort_keys=True,separators=(",",":"),allow_nan=False).encode("utf-8")+b"\n")
            symbol,now,status=frame["underlying"],frame["now_ns"],frame["status"]
            if not start<=now<end:
                continue
            d=details[symbol]; diag=diagnostics[symbol]
            # Bound attacker-controlled diagnostic labels; preserve actual known states.
            status_key=status if status in ("LIVE","LAST_KNOWN","WARMING","UNAVAILABLE","STALE") else "OTHER"
            diag["statuses"][status_key]=diag["statuses"].get(status_key,0)+1
            spot=frame["spot"]
            spot_stamp=spot["timestamp_ns"] if spot else None
            if spot and start<=spot_stamp<=now:
                d.source("spot",spot_stamp,None)
            point,future=offered_context(frame)
            if point is not None:
                diag["flow_observed_frames"]+=1
                flow_stamp=point["source_timestamp_ns"]
                if start<=flow_stamp<=now:
                    diag["flow_causal_frames"]+=1
                    oi,volume=point.get("oi"),point.get("volume")
                    diag["flow_latest_oi_frames"]+=type(oi) is int and oi>0
                    diag["flow_latest_volume_frames"]+=type(volume) is int and volume>=0
                    bid,ask=point.get("bid"),point.get("ask")
                    diag["flow_latest_book_frames"]+=full.positive(bid) and full.positive(ask) and ask>=bid
            if full.valid_clock(future,now) and future>=start:
                d.source("future",future,None)
            for row in frame["live_samples"]:
                native=(row.get("iv_input")=="BROKER_NATIVE" and full.positive(row.get("iv"))
                        and full.valid_clock(row.get("iv_timestamp_ns"),now))
                # Tape cannot provide content-addressed native receipts.
                # Count validated native values only; do not change raw input.
                d.option_row(row,native=native)
            rows=native_rows_for_coverage(frame)
            causal.observe(frame,rows)
            d.frame(now,rows,spot_stamp,future,status=status)
        indices={}
        for s,d in details.items():
            quality=d.report()
            gaps=[flag for flag in ("sample","same_minute_native_pair","same_minute_spot","same_minute_future","joint_same_minute")
                  if quality["covered_minutes"][flag]!=375]
            diag={**diagnostics[s],**causal.rows[s]}
            inconsistencies=any(diag[k] for k in ("expiry_before_session_frames","regressed_spot_frames","conflicting_latest_spot_frames"))
            indices[s]={"status":"OBSERVED_FULL_MINUTE_OFFERED_COVERAGE" if not gaps and not inconsistencies else
                        "PARTIAL_OR_INCONSISTENT_OFFERED_COVERAGE",
                        "missing_full_coverage_flags":gaps,"data_quality":quality,"diagnostics":diag}
    return {"contract":"iv-deep-sealed-tape-readiness-v1","status":"VERIFIED_OFFERED_PREFIX_ONLY",
            "seal_evidence":evidence,"canonical_offered_frame_sha256":prefix.hexdigest(),
            "indices":indices,"runtime_parity":False,"source_authenticity_verified":False,
            "calendar_verified":False,"native_receipt_contents_verified":False,
            "pre_evaluator_gates_verified":False,"restored_history_verified":False,
            "complete_session_certified":False,"signals_generated":False,"replay_executed":False}
