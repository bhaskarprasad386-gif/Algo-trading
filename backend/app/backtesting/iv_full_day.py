"""Manual-only, offline IV session reconstruction from detached recorded samples.

Never models missing IV or original evaluator boundaries. The sampled SQLite
path is explicitly reconstructed research, not original runtime parity.
Only this module's standard-library preflight is imported at startup.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager, closing
from datetime import date, datetime, time
from hashlib import sha256
from itertools import groupby
import csv
import json
from math import isfinite
import os
from pathlib import Path
import re
import sqlite3
import stat
from types import SimpleNamespace
from zoneinfo import ZoneInfo

from app.backtesting.iv_replay_coverage import MinuteEvidence

NS = 10**9
IST = ZoneInfo("Asia/Kolkata")
SYMBOLS = ("NIFTY", "BANKNIFTY")
LIMITS = {"NIFTY": 26, "BANKNIFTY": 22}
MAX_ROWS = 10_000_000
MAX_FRAMES = 50_000
MAX_BYTES = 32 * 1024**3
MAX_OUTCOME_SPOTS = 500_000
HORIZONS = (60, 180, 300, 600, 900)
OPTION_COLUMNS = (
    "token", "underlying", "expiry", "strike", "option_type",
    "source_timestamp_ns", "sampled_at_ns", "spot_timestamp_ns", "spot_price",
    "iv", "iv_source", "iv_timestamp_ns", "bid", "ask", "ltp",
    "oi", "oi_timestamp_ns", "volume", "observation_kind",
)
def bounds(day):
    return tuple(int(datetime.combine(day, t, IST).timestamp()) * NS
                 for t in (time(9, 15), time(15, 30)))


def positive(v):
    return type(v) in (float, int) and isfinite(v) and v > 0


def valid_clock(v, ceiling):
    return type(v) is int and 0 < v <= ceiling


def identity(path):
    s = path.stat()
    return s.st_dev, s.st_ino, s.st_size, s.st_mtime_ns, s.st_ctime_ns


def safe_path(root, name):
    if not isinstance(name, str) or Path(name).name != name or name in ("", ".", ".."):
        raise ValueError("input must be a single file name in the detached input root")
    path = root / name
    s = path.lstat()
    if not stat.S_ISREG(s.st_mode) or s.st_nlink != 1 or not 0 < s.st_size <= MAX_BYTES:
        raise ValueError("input must be a bounded, independently copied regular file")
    if any(Path(str(path) + suffix).exists() for suffix in ("-wal", "-shm", "-journal")):
        raise ValueError("input has SQLite sidecars: restore/checkpoint a detached copy first")
    return path


def detached_root(raw):
    path = Path(raw)
    if not path.is_absolute() or path.resolve(strict=True) != path or not path.is_dir():
        raise ValueError("absolute, non-symlink detached directory required")
    if any(path.is_relative_to(Path(p)) for p in ("/opt", "/run", "/var/lib/algo-trading", "/home")):
        raise ValueError("input directory must be outside production paths (use /srv or /research)")
    return path


def fingerprint(path, expected):
    if not re.fullmatch(r"[0-9a-f]{64}", expected or ""):
        raise ValueError("explicit expected SHA256 required")
    before = identity(path)
    digest = sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    if identity(path) != before or digest.hexdigest() != expected:
        raise ValueError("input changed or SHA256 mismatch")
    return before


@contextmanager
def database(path):
    before = identity(path)
    with closing(sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA cache_size=-4096")
        db.execute("PRAGMA temp_store=FILE")
        yield db
    if identity(path) != before:
        raise ValueError("detached input changed during replay")


def require_columns(db, table, columns):
    if not set(columns) <= {r[1] for r in db.execute("PRAGMA table_info(" + table + ")")}:
        raise ValueError("missing required historical schema: " + table)


def source_rows(db, day, symbols, audit, *, limit=MAX_ROWS, receipt_verifier=None, frame_receipts=None):
    """Preserve recorded sample times. No fabricated cycles or carried quotes."""
    start, end = bounds(day)
    initialize_evidence(audit,day)
    require_columns(db, "iv_option_observations", OPTION_COLUMNS)
    require_columns(db, "iv_spot_observations",
                    ("underlying", "source_timestamp_ns", "received_at_ns", "price"))
    marks = ",".join("?" for _ in symbols)
    columns={r[1] for r in db.execute("PRAGMA table_info(iv_option_observations)")}
    receipt_column="native_iv_capture_digest" in columns
    for stats in audit["indices"].values():
        stats["minute_evidence"].receipt_column=receipt_column
        stats["minute_evidence"].receipt_bundle_supplied=receipt_verifier is not None
    receipt_select=",native_iv_capture_digest" if receipt_column else ""
    query = ("SELECT " + ",".join(OPTION_COLUMNS) + receipt_select + " FROM iv_option_observations "
             "WHERE sampled_at_ns>=? AND sampled_at_ns<? AND underlying IN ("+marks+") "
             "ORDER BY sampled_at_ns,underlying,token,source_timestamp_ns")
    cursor = db.execute(query, (start,end,*symbols))
    for (sampled, symbol), group in groupby(cursor, key=lambda r:(r["sampled_at_ns"],r["underlying"])):
        rows = {}
        receipts={}
        evidence=audit["indices"][symbol]["minute_evidence"]
        for row in group:
            audit["rows"] += 1
            if audit["rows"] > limit:
                raise ValueError("option row limit exceeded")
            if row["observation_kind"] != "WS_QUOTE":
                audit["excluded_non_ws"] += 1
                evidence.excluded("non_ws")
                continue
            if not (valid_clock(row["source_timestamp_ns"], sampled) and
                    valid_clock(row["spot_timestamp_ns"], sampled) and
                    row["source_timestamp_ns"] >= start and row["spot_timestamp_ns"] >= start and
                    positive(row["spot_price"]) and positive(row["strike"]) and
                    row["option_type"] in ("CE","PE") and isinstance(row["token"],str) and row["token"]):
                audit["excluded_invalid"] += 1
                evidence.excluded("invalid")
                continue
            expiry = date.fromisoformat(row["expiry"])
            if expiry.isoformat() != row["expiry"] or expiry < day:
                raise ValueError("invalid historical expiry")
            # Persisted history may contain several source ticks in one sampler
            # cycle. The newest observed quote per token is a reconstruction,
            # not proof that the actual runtime admitted that exact quote.
            d = dict(row)
            d.pop("observation_kind")
            receipt=d.pop("native_iv_capture_digest",None)
            if (d["iv_source"] == "ANGEL_ONE" and positive(d["iv"]) and d["iv"] <= 500
                    and valid_clock(d["iv_timestamp_ns"],sampled)):
                d["iv_input"] = "BROKER_NATIVE"
            else:
                d.update(iv=None,iv_input=None,iv_source=None,iv_timestamp_ns=None)
                audit["rows_without_native_iv"] += 1
            if not (type(d["oi"]) is int and d["oi"] >= 0 and valid_clock(d["oi_timestamp_ns"], sampled)):
                d.update(oi=None,oi_timestamp_ns=None)
            for key in ("bid","ask","ltp"):
                if not positive(d[key]):
                    d[key] = None
            if type(d["volume"]) is not int or d["volume"] < 0:
                d["volume"] = None
            native=d["iv_input"]=="BROKER_NATIVE"
            evidence.option_row(d,receipt,native=native)
            status="NOT_NATIVE"
            if native:
                status=receipt_verifier.verify(d,receipt) if receipt_verifier is not None else "NOT_REQUESTED"
                evidence.receipt_result(d,status)
            prior = rows.get(d["token"])
            if prior is not None and prior["source_timestamp_ns"] == d["source_timestamp_ns"] and (
                    prior != d or receipts[d["token"]]!=(receipt,status)):
                raise ValueError("ambiguous persisted source observation or native receipt reference")
            rows[d["token"]] = d
            receipts[d["token"]]=(receipt,status)
            if len(rows) > LIMITS[symbol]:
                raise ValueError("more contracts than the production window; historical roster ambiguous")
        if not rows:
            continue
        expiries = {r["expiry"] for r in rows.values()}
        if len(expiries) != 1:
            raise ValueError("ambiguous historical expiry within sample cycle")
        expiry = expiries.pop()
        legs = {(r["strike"],r["option_type"]) for r in rows.values()}
        if len(legs) != len(rows):
            raise ValueError("ambiguous historical strike/side identities")
        native_legs={}
        for r in rows.values():
            if r["iv_input"]=="BROKER_NATIVE":
                native_legs.setdefault(r["strike"],set()).add(r["option_type"])
        pairs=sum(sides=={"CE","PE"} for sides in native_legs.values())
        native_count=sum(r["iv_input"]=="BROKER_NATIVE" for r in rows.values())
        verified_count=sum(status=="VERIFIED_EXACT_RECEIPT" for _,status in receipts.values())
        evidence.receipt_frame(sampled,native_count,verified_count)
        if frame_receipts is not None:
            frame_receipts[(symbol,sampled)]={"present_native_rows":native_count,"verified_native_rows":verified_count,
                "missing_reference_rows":sum(status=="MISSING_REFERENCE" for _,status in receipts.values()),
                "missing_bundle_entry_rows":sum(status=="MISSING_BUNDLE_ENTRY" for _,status in receipts.values()),
                "scope":"PRESENT_CURRENT_FRAME_NATIVE_ROWS_NOT_DECISION_HISTORY"}
        yield sampled, symbol, expiry, list(rows.values()), pairs


def spot_rows(db, day, symbols, *, limit=MAX_ROWS, audit=None):
    start,end=bounds(day)
    marks=",".join("?" for _ in symbols)
    for n,r in enumerate(db.execute(
        "SELECT underlying,source_timestamp_ns,received_at_ns,price FROM iv_spot_observations "
        "WHERE received_at_ns>=? AND received_at_ns<? AND underlying IN ("+marks+") "
        "ORDER BY received_at_ns,underlying,source_timestamp_ns",(start,end,*symbols)),1):
        if n>limit:
            raise ValueError("spot row limit exceeded")
        valid=(valid_clock(r["source_timestamp_ns"],r["received_at_ns"]) and r["source_timestamp_ns"]>=start and positive(r["price"]))
        if audit is not None:
            audit["indices"][r["underlying"]]["minute_evidence"].source(
                "spot",r["source_timestamp_ns"],r["received_at_ns"],valid=valid)
        if valid:
            yield dict(r)


def futures_rows(db, day, symbols, audit, *, limit=MAX_ROWS):
    """Read only recorded futures, source hash and receive clock, never current contracts."""
    start,end=bounds(day)
    initialize_evidence(audit,day)
    require_columns(db,"data_catalog",("source","timeframe","sequence","timestamp_ns","instrument","payload_json","payload_hash"))
    marks=",".join("?" for _ in symbols)
    sql = """SELECT sequence,instrument,timestamp_ns,payload_json,payload_hash
        FROM data_catalog WHERE source='shared-index-runner' AND timeframe='tick'
        AND json_extract(payload_json,'$.instrument_type')='future'
        AND json_extract(payload_json,'$.underlying') IN ("""+marks+""")
        AND timestamp_ns>=? AND timestamp_ns<?
        ORDER BY json_extract(payload_json,'$.received_at_wall_ns'),sequence"""
    identities={}
    for seq,key,stamp,raw,digest in db.execute(sql,(*symbols,start,end)):
        audit["futures_rows"]+=1
        if audit["futures_rows"]>limit:
            raise ValueError("futures row limit exceeded")
        if not isinstance(raw,str) or len(raw.encode())>128*1024 or sha256(raw.encode()).hexdigest()!=digest:
            raise ValueError("invalid futures journal payload digest")
        p=json.loads(raw)
        symbol=p["underlying"]
        expiry=p.get("expiry")
        token=p.get("token")
        received=p.get("received_at_wall_ns")
        if (type(seq) is not int or seq<=0 or type(received) is not int or not valid_clock(stamp,received)
                or not start<=received<end or p.get("timestamp_ns")!=stamp
                or not isinstance(expiry,str) or date.fromisoformat(expiry)<day
                or not isinstance(token,str) or not token
                or ":".join(str(p.get(k)) for k in ("exchange","segment","token"))!=key
                or not positive(p.get("ltp"))):
            raise ValueError("invalid futures identity/receive provenance")
        ident=(key,expiry)
        if symbol in identities and identities[symbol]!=ident:
            raise ValueError("multiple recorded futures contracts; explicit historical roster required")
        identities[symbol]=ident
        evidence=audit["indices"][symbol]["minute_evidence"]
        evidence.source("future",stamp,received)
        for name in ("oi","volume"):
            if type(p.get(name)) is int and p[name]>=0:
                evidence.counts["future_rows_with_"+name]+=1
        if positive(p.get("bid")) and positive(p.get("ask")) and p["ask"]>=p["bid"]:
            evidence.counts["future_rows_with_valid_book"]+=1
        yield received,seq,symbol,token,expiry,dict(underlying=symbol,expiry=expiry,
              timestamp_ns=stamp,price=p["ltp"],oi=p.get("oi"),volume=p.get("volume"),
              bid=p.get("bid"),ask=p.get("ask"),bid_qty=p.get("bid_qty"),ask_qty=p.get("ask_qty"))


def frames(db, day, symbols, audit, future_stream=(), context=None, *, receipt_verifier=None, frame_receipts=None):
    """Stream causal observed samples; only inputs available at sample time."""
    initialize_evidence(audit,day)
    start,_=bounds(day)
    spots=iter(spot_rows(db,day,symbols,audit=audit))
    futures=iter(future_stream)
    next_spot,next_future=next(spots,None),next(futures,None)
    latest_spot,latest_future={},{}
    for now,symbol,expiry,rows,pairs in source_rows(db,day,symbols,audit,receipt_verifier=receipt_verifier,frame_receipts=frame_receipts):
        while next_spot is not None and next_spot["received_at_ns"]<=now:
            r=next_spot
            old=latest_spot.get(r["underlying"])
            if old is None or r["source_timestamp_ns"]>old["source_timestamp_ns"]:
                latest_spot[r["underlying"]]=r
            elif r["source_timestamp_ns"]==old["source_timestamp_ns"] and r["price"]!=old["price"]:
                raise ValueError("conflicting same-source spot observations")
            next_spot=next(spots,None)
        while next_future is not None and next_future[0]<=now:
            _,_,s,token,exp,q=next_future
            old=latest_future.get(s)
            if old is None or q["timestamp_ns"]>old[2]["timestamp_ns"]:
                latest_future[s]=(token,exp,q)
            elif q["timestamp_ns"]==old[2]["timestamp_ns"] and q!=old[2]:
                raise ValueError("conflicting same-source futures observations")
            next_future=next(futures,None)
        stats=audit["indices"][symbol]
        if stats["expiry"] not in (None,expiry):
            raise ValueError("multiple historical option expiries without recorded roster transition")
        stats["expiry"]=expiry
        stats["frames"]+=1
        minute=(now-start)//(60*NS)
        stats["minutes"].add(minute)
        stats["native_pair_frames"]+=bool(pairs)
        stats["complete_roster_size_frames"]+=len(rows)==LIMITS[symbol]
        if sum(x["frames"] for x in audit["indices"].values())>MAX_FRAMES:
            raise ValueError("full-day frame limit exceeded")
        spot=latest_spot.get(symbol)
        spot=None if spot is None else {"timestamp_ns":spot["source_timestamp_ns"],"price":spot["price"]}
        stats["spot_frames"]+=spot is not None
        if spot is not None and pairs:
            stats["joint_minutes"].add(minute)
        frame=dict(underlying=symbol,expiry=expiry,now_ns=now,status="LIVE",spot=spot,live_samples=rows)
        if context is not None and symbol in latest_future:
            token,exp,q=latest_future[symbol]
            frame["futures_context"]=context.update(underlying=symbol,token=token,expiry=exp,
                quote=q,spot=SimpleNamespace(**spot) if spot else None,now_ns=now)
            stats["futures_frames"]+=1
            stats["futures_minutes"].add(minute)
        stats["minute_evidence"].frame(now,rows,spot["timestamp_ns"] if spot else None,
            latest_future[symbol][2]["timestamp_ns"] if symbol in latest_future else None)
        yield frame
    # Exhaust source to detect invalid tails, bounds and identities before publication.
    # next_spot/next_future are already counted at prefetch; exhausting their
    # iterators counts remaining rows even when no option cycle can consume them.
    for _ in spots:
        pass
    for _ in futures:
        pass


def new_audit(symbols):
    return {"rows":0,"excluded_non_ws":0,"excluded_invalid":0,"rows_without_native_iv":0,"futures_rows":0,
            "indices":{s:{"expiry":None,"frames":0,"minutes":set(),"native_pair_frames":0,
                           "complete_roster_size_frames":0,"spot_frames":0,"futures_frames":0,"joint_minutes":set(),"futures_minutes":set()}
                       for s in symbols}}


def initialize_evidence(audit,day):
    start,_=bounds(day)
    for symbol,stats in audit["indices"].items():
        if "minute_evidence" not in stats:
            stats["minute_evidence"]=MinuteEvidence(start,LIMITS[symbol])


def coverage(audit):
    indices={}
    for symbol,r in audit["indices"].items():
        item={k:v for k,v in r.items() if k!="minute_evidence"}
        item.update(minutes=len(r["minutes"]),joint_minutes=len(r["joint_minutes"]),
                    futures_minutes=len(r["futures_minutes"]))
        if "minute_evidence" in r:
            item["data_quality"]=r["minute_evidence"].report()
        indices[symbol]=item
    return {**audit,"indices":indices}


def coverage_errors(audit, *, require_futures):
    errors=[]
    for symbol,r in audit["indices"].items():
        if len(r["minutes"])!=375:
            errors.append(symbol+": not all 375 regular-session minutes observed")
        if len(r["joint_minutes"]) != 375:
            errors.append(symbol+": incomplete minute coverage of causal spot plus native IV pairs")
        if not r["spot_frames"]:
            errors.append(symbol+": no causal spot evidence")
        if require_futures and len(r["futures_minutes"])!=375:
            errors.append(symbol+": incomplete minute coverage of causal futures evidence")
        if "minute_evidence" in r:
            detail=r["minute_evidence"].report()["covered_minutes"]
            # This is a full-session coverage statement, never an alert
            # eligibility rule. Explicit partial research remains supported.
            for flag,label in (("spot_source","recorded spot source"),("same_minute_native_pair","same-minute native CE/PE capture and quote")):
                if detail[flag]!=375: errors.append(symbol+": incomplete "+label+" minute coverage")
            if require_futures:
                for flag,label in (("future_source","recorded futures source"),("joint_same_minute","joint same-minute option/spot/futures evidence")):
                    if detail[flag]!=375: errors.append(symbol+": incomplete "+label+" minute coverage")
            q=r["minute_evidence"].report()
            if q["receipt_bundle_supplied"] and not q["native_receipt_contents_verified"]:
                errors.append(symbol+": incomplete exact native receipt verification")
    return errors


def index_spots(spots):
    """Canonical source-time index shared by independent outcome audits."""
    tape={s:{} for s in SYMBOLS}
    for r in spots:
        s,t,p=r["underlying"],r["source_timestamp_ns"],r["price"]
        if t in tape[s] and tape[s][t]!=p:
            raise ValueError("conflicting outcome spot source")
        if len(tape[s])>=MAX_OUTCOME_SPOTS and t not in tape[s]:
            raise ValueError("outcome spot bound exceeded")
        tape[s][t]=p
    return {s:sorted(tape[s].items()) for s in SYMBOLS}


def elapsed_outcomes(events, spots=(), *, max_gap_seconds=5, indexed=None):
    """Independent post-decision observed spot outcomes; never feed them to scanner."""
    from bisect import bisect_left,bisect_right
    indexed=index_spots(spots) if indexed is None else indexed
    stamps={s:[t for t,_ in indexed[s]] for s in SYMBOLS}
    result=[]
    for event in events:
        s=event["underlying"]; now=event["decision_ns"]; ref=event["reference_spot"]
        side=1 if event["direction"]=="BULLISH" else -1
        ts=stamps[s]; first=bisect_right(ts,now)
        horizons={}
        for h in HORIZONS:
            target=now+h*NS; end=bisect_left(ts,target,lo=first)
            if not positive(ref) or end>=len(ts) or ts[end]-target>max_gap_seconds*NS:
                horizons[str(h)]={"status":"CENSORED","reason":"MISSING_REFERENCE_OR_ENDPOINT"}
                continue
            segment=indexed[s][first:end+1]
            if not segment or max(b-a for a,b in zip([now]+ts[first:end],ts[first:end+1]))>max_gap_seconds*NS:
                horizons[str(h)]={"status":"CENSORED","reason":"OBSERVATION_GAP"}
                continue
            moves=[side*(p-ref) for _,p in segment]
            horizons[str(h)]={"status":"OBSERVED","move_points":moves[-1],"mfe_points":max(0,*moves),
                              "mae_points":max(0,*(-v for v in moves)), "endpoint_ns":ts[end]}
        result.append({**event,"horizons_seconds":horizons})
    return result


def add_session_analysis(report, args, spots, symbols, *, timeline=None):
    from app.backtesting.iv_session_analysis import move_inventory, performance_summary
    indexed=index_spots(spots)
    events=report["evaluation"]["elapsed_outcome_audit"]["events"]
    report["elapsed_outcomes"]=elapsed_outcomes(events,indexed=indexed)
    report["strategy_performance"]=performance_summary(report["elapsed_outcomes"])
    if args.move_bps is not None:
        start,end=bounds(args.session)
        report["independent_session_moves"]=move_inventory(indexed,events,start=start,end=end,
            symbols=symbols,barrier_bps=args.move_bps)
        report["independent_session_moves"]["spot_scope"]=(
            "RECORDED_IV_SPOT_OBSERVATIONS" if report["input_mode"]=="RECONSTRUCTED_SAMPLER_ROWS"
            else "SUPPLIED_EVALUATOR_SPOT_OBSERVATIONS_ONLY")
    if timeline is not None:
        from app.backtesting.iv_signal_intelligence import build_intelligence
        start,end=bounds(args.session)
        report["signal_intelligence"]=build_intelligence(timeline,report["evaluation"],indexed,
            report.get("independent_session_moves"),start=start,end=end,symbols=symbols,barrier_bps=args.move_bps)


def receipt_summary(coverage_report,symbols,*,bundle_supplied,required):
    details={s:coverage_report["indices"][s]["data_quality"] for s in symbols}
    verified=all(d["native_receipt_contents_verified"] for d in details.values())
    return {"contract":"iv-native-receipt-research-v1",
            "status":("ALL_PRESENT_NATIVE_ROWS_VERIFIED" if verified else
                      "PARTIAL_RECEIPT_EVIDENCE" if bundle_supplied else "UNVERIFIED_NO_BUNDLE"),
            "bundle_supplied":bundle_supplied,"required":required,"requirements_met":verified,
            "scope":"PERSISTED_NATIVE_OPTION_ROWS_NOT_RUNTIME_DECISION_HISTORY",
            "broker_authenticity_proven":False,"ws_arrival_sequence_proven":False,
            "runtime_parity":False,"authorizes_signals":False,
            "indices":{s:{"native_rows":d["counts"].get("native_rows",0),
                         "verified_rows":d["counts"].get("native_receipt_verified_exact_receipt",0),
                         "missing_reference_rows":d["counts"].get("native_without_receipt_reference",0),
                         "invalid_reference_rows":d["counts"].get("native_invalid_receipt_reference",0),
                         "missing_bundle_entry_rows":d["counts"].get("native_receipt_missing_bundle_entry",0),
                         "verification_not_requested_rows":d["counts"].get("native_receipt_not_requested",0)}
                       for s,d in details.items()}}


def run_saved(args, path, future_path, symbols, *, job=None, check_inputs=None, receipt_path=None):
    from app.backtesting.iv_replay_receipts import ReceiptVerifier
    required=getattr(args,"require_native_receipts",False)
    if required and receipt_path is None: raise ValueError("required native receipt verification needs a pinned bundle")
    # Preflight never imports the production strategy modules.
    report=job.cached_preflight() if job is not None else None
    fresh_preflight=report is None
    if fresh_preflight:
        audit=new_audit(symbols)
        with database(path) as db, (database(future_path) if future_path else null_db()) as fdb, \
                (database(receipt_path) if receipt_path else null_db()) as rdb:
            stream=futures_rows(fdb,args.session,symbols,audit) if fdb else ()
            verifier=ReceiptVerifier(rdb) if rdb is not None else None
            class Presence:
                def update(self,**kwargs): return None
            for _ in frames(db,args.session,symbols,audit,stream,Presence() if fdb else None,receipt_verifier=verifier):
                pass
        errors=coverage_errors(audit,require_futures=True)
        observed=coverage(audit)
        report={"session_date":args.session.isoformat(),"input_mode":"RECONSTRUCTED_SAMPLER_ROWS",
                "coverage":observed,"coverage_errors":errors,"runtime_parity":False,
                "native_receipt_verification":receipt_summary(observed,symbols,bundle_supplied=receipt_path is not None,required=required),
                "original_alert_delivery_reproduced":False,"status":"PREFLIGHT_ONLY","signals":[]}
    from app.backtesting.iv_replay_admission import enforce
    enforce(args,report,symbols)
    if not args.execute:
        return report
    if check_inputs is not None:
        check_inputs()
    if fresh_preflight and job is not None:
        job.checkpoint_preflight(report)
    from app.scanner.iv_skew_flip.alerts.replay import replay_frames
    from app.scanner.iv_skew_flip.futures_context import FuturesPositioningContext
    from app.backtesting.iv_signal_intelligence import DecisionTimeline
    timeline=DecisionTimeline()
    second=new_audit(symbols)
    frame_receipts={} if receipt_path is not None else None
    with database(path) as db:
        with (database(future_path) if future_path else null_db()) as fdb, \
                (database(receipt_path) if receipt_path else null_db()) as rdb:
            verifier=ReceiptVerifier(rdb) if rdb is not None else None
            stream=frames(db,args.session,symbols,second,
                futures_rows(fdb,args.session,symbols,second) if fdb else (),
                FuturesPositioningContext() if fdb else None,receipt_verifier=verifier,frame_receipts=frame_receipts)
            report["evaluation"]=replay_frames(job.track(stream) if job is not None else stream,
                research_candidates=True,move_audit_bps=args.move_bps,decision_observer=timeline.observe)
        add_session_analysis(report,args,spot_rows(db,args.session,symbols),symbols,timeline=timeline)
    if coverage(second)!=report["coverage"]:
        raise ValueError("replay coverage differs from preflight")
    report["status"]="PARTIAL_REPLAY"
    report["limitations"]=["Sample cycles reconstructed from durable rows, not original evaluator frames",
                          "Original roster, restored history, no-signal/blocked cycles and exact scheduling unproven",
                          "Missing futures/native IV never fabricated; results are research only"]
    report["signals"]=report["evaluation"]["events"]
    decision_times={r["event_id"]:r["decision_ns"] for r in report["evaluation"]["elapsed_outcome_audit"]["events"]}
    for signal in report["signals"]:
        if frame_receipts is None:
            signal["native_receipt_frame_evidence"]={"status":"UNVERIFIED_NO_BUNDLE","scope":"CURRENT_FRAME_NOT_DECISION_HISTORY",
                                                       "authorizes_signals":False,"whole_decision_history_verified":False}
        else:
            evidence=frame_receipts.get((signal["underlying"],decision_times[signal["id"]]))
            if evidence is None: raise ValueError("accepted signal missing receipt frame evidence")
            complete=bool(evidence["present_native_rows"] and evidence["present_native_rows"]==evidence["verified_native_rows"])
            signal["native_receipt_frame_evidence"]={**evidence,"status":"ALL_PRESENT_NATIVE_ROWS_VERIFIED" if complete else "PARTIAL_RECEIPT_EVIDENCE",
                                                    "authorizes_signals":False,"whole_decision_history_verified":False}
    return report


@contextmanager
def null_db():
    yield None


def attach_decision_times(report):
    intelligence=report.get("signal_intelligence")
    contexts={r["event_id"]:r for r in intelligence["accepted_signal_context"]} if intelligence is not None else {}
    matches={}
    for windows in report.get("independent_session_moves",{}).get("indices",{}).values():
        for window in windows.values():
            for move in window["moves"]:
                event_id=move["matched_event_id"]
                if event_id is not None:
                    matches.setdefault(event_id,[]).append(move["lead_seconds_to_crossing"])
    evidence={r["event_id"]:r for r in report.get("evaluation",{}).get("elapsed_outcome_audit",{}).get("events",[])}
    for row in report["signals"]:
        ref=evidence.get(row["id"])
        if ref is None:
            raise ValueError("accepted signal missing decision-time evidence")
        row["decision_ns"]=ref["decision_ns"]
        row["decision_time_ist"]=datetime.fromtimestamp(ref["decision_ns"]/NS,IST).isoformat()
        row["iv_change_points"]=row.get("research_features",{}).get("iv_change_points")
        row["volume_ratio"]=row.get("research_features",{}).get("volume_ratio")
        row["futures_alignment"]=row.get("research_features",{}).get("futures_alignment")
        if intelligence is not None:
            context=contexts.get(row["id"])
            if context is None:
                raise ValueError("accepted alert missing intelligence context")
            row["candidate_id"]=context["candidate_id"]
            row["prior_same_contract_lead_seconds"]=context["prior_same_contract_lead_seconds"]
            for minutes,h in ((5,"300"),(10,"600")):
                outcome=context["horizons_seconds"][h]
                row[f"candidate_{minutes}m_status"]=outcome["status"]
                row[f"candidate_{minutes}m_directional_bps"]=outcome.get("directional_bps")
                row[f"candidate_{minutes}m_retrace_proxy"]=outcome.get("favorable_barrier_retraced_to_nonpositive_endpoint")
            if "independent_session_moves" in report:
                leads=matches.get(row["id"],[])
                row["matched_crossing_windows"]=len(leads)
                row["max_observed_crossing_lead_seconds"]=max(leads,default=None)


def write_result_files(report,p):
    with (p/"report.json").open("x") as stream:
        json.dump(report,stream,sort_keys=True,allow_nan=False)
        stream.flush(); os.fsync(stream.fileno())
    with (p/"signals.csv").open("x",newline="") as stream:
        keys=("underlying","strategy","direction","expiry","strike","observed_at_ns","decision_ns","spot","decision_time_ist","signal_time_ist","iv_change_points","volume_ratio","futures_alignment",
            "native_receipt_status","native_present_rows","native_verified_rows",
              "candidate_id","prior_same_contract_lead_seconds",
              "candidate_5m_status","candidate_5m_directional_bps","candidate_5m_retrace_proxy",
              "candidate_10m_status","candidate_10m_directional_bps","candidate_10m_retrace_proxy",
              "matched_crossing_windows","max_observed_crossing_lead_seconds")
        writer=csv.DictWriter(stream,fieldnames=keys); writer.writeheader()
        for row in report["signals"]:
            out={k:row.get(k) for k in keys}
            out["signal_time_ist"]=datetime.fromtimestamp(row["observed_at_ns"]/NS,IST).isoformat()
            receipt=row.get("native_receipt_frame_evidence",{})
            out.update(native_receipt_status=receipt.get("status"),native_present_rows=receipt.get("present_native_rows"),
                       native_verified_rows=receipt.get("verified_native_rows"))
            writer.writerow(out)
        stream.flush(); os.fsync(stream.fileno())
    fd=os.open(p,os.O_DIRECTORY)
    try: os.fsync(fd)
    finally: os.close(fd)


def publish(report, output):
    """Preflight-only publication, staged privately; execution uses job journal."""
    import tempfile
    root=Path(output)
    if not root.is_absolute() or root.resolve(strict=True)!=root or not root.is_dir():
        raise ValueError("preexisting absolute output directory required")
    with tempfile.TemporaryDirectory(dir=root,prefix=".iv-replay-") as tmp:
        p=Path(tmp)
        write_result_files(report,p)
        final=root/("iv-"+report["session_date"]+"-"+os.urandom(8).hex())
        os.rename(p,final)
        fd=os.open(root,os.O_DIRECTORY)
        try: os.fsync(fd)
        finally: os.close(fd)
    return final


def run_tape(args, path, symbols, *, job=None, check_inputs=None):
    """Verified evaluator-prefix input, with independent minute coverage pass."""
    from app.backtesting.iv_tape_readiness import decode_tape_frame, offered_context, native_rows_for_coverage, TapeCausalDiagnostics
    from app.backtesting.iv_replay_admission import enforce
    from app.backtesting.iv_tape_verification import verified_tape
    start,end=bounds(args.session)

    def selected_with_audit(stream,details,causal,captured_spots=None):
        for frame in stream:
            symbol=frame["underlying"]
            if symbol not in symbols: continue
            now=frame["now_ns"]
            if start<=now<end:
                detail=details[symbol]
                spot=frame["spot"]
                stamp=spot["timestamp_ns"] if spot is not None else None
                _,future=offered_context(frame)
                if valid_clock(stamp,now) and stamp>=start:
                    # Actual receipt time is not part of the evaluator tape.
                    detail.source("spot",stamp,None)
                    if captured_spots is not None:
                        captured_spots.append({"underlying":symbol,"source_timestamp_ns":stamp,"price":spot["price"]})
                if valid_clock(future,now) and future>=start:
                    detail.source("future",future,None)
                rows=native_rows_for_coverage(frame)
                causal.observe(frame,rows)
                detail.frame(now,rows,stamp,future,status=frame["status"])
            yield frame

    def new_details():
        return {s:MinuteEvidence(start,LIMITS[s],scope="OFFERED_EVALUATOR_FRAMES_NOT_RAW_RECEIVE_JOURNAL") for s in symbols}

    with verified_tape(path,decode_tape_frame) as (stream,evidence):
        if evidence["session_date"]!=args.session.isoformat():
            raise ValueError("original tape session does not match requested date")
        details=new_details()
        causal=TapeCausalDiagnostics(symbols,start,args.session.isoformat())
        for _ in selected_with_audit(stream,details,causal): pass
    detailed={s:d.report() for s,d in details.items()}
    errors=[s+": incomplete regular minute coverage" for s in symbols
            if evidence["indices"][s]["regular_minute_buckets"]!=375
            or evidence["indices"][s]["live_minute_buckets"]!=375]
    for symbol,d in detailed.items():
        for flag in ("same_minute_native_pair","same_minute_spot","same_minute_future","joint_same_minute"):
            if d["covered_minutes"][flag]!=375:
                errors.append(symbol+": incomplete offered tape "+flag+" coverage")
    report={"session_date":args.session.isoformat(),"input_mode":"VERIFIED_EVALUATOR_TAPE",
            "coverage":{**evidence,"data_quality":detailed,"diagnostics":causal.rows},"coverage_errors":errors,"runtime_parity":False,
            "native_receipt_verification":{"status":"UNAVAILABLE_IN_TAPE_CONTRACT","authorizes_signals":False,"requirements_met":False},
            "status":"PREFLIGHT_ONLY","signals":[]}
    enforce(args,report,symbols)
    if not args.execute: return report
    if check_inputs is not None:
        check_inputs()
    # Reopen and reverify the exact sealed offered prefix; consume only after
    # preflight has passed or explicit partial-research authorization.
    from app.scanner.iv_skew_flip.alerts.replay import replay_frames
    from app.backtesting.iv_signal_intelligence import DecisionTimeline
    timeline=DecisionTimeline()
    captured_spots=[]
    second=new_details()
    second_causal=TapeCausalDiagnostics(symbols,start,args.session.isoformat())
    with verified_tape(path,decode_tape_frame) as (stream,second_evidence):
        if second_evidence!=evidence:
            raise ValueError("verified tape evidence changed after preflight")
        selected=selected_with_audit(stream,second,second_causal,captured_spots)
        report["evaluation"]=replay_frames(job.track(selected) if job is not None else selected,
            research_candidates=True,move_audit_bps=args.move_bps,decision_observer=timeline.observe)
    if {s:d.report() for s,d in second.items()}!=detailed or second_causal.rows!=causal.rows:
        raise ValueError("tape minute evidence differs from preflight")
    report["signals"]=report["evaluation"]["events"]
    for signal in report["signals"]:
        signal["native_receipt_frame_evidence"]={"status":"UNAVAILABLE_IN_TAPE_CONTRACT","authorizes_signals":False}
    report["status"]="PARTIAL_REPLAY" if errors else "VERIFIED_EVALUATOR_INPUT_REPLAY"
    add_session_analysis(report,args,captured_spots,symbols,timeline=timeline)
    report["limitations"]=["Seal verifies offered prefix, not exact runtime roster or complete session",
                           "Original pre-evaluator gates and restored history not proven"]
    return report


def main(argv=None):
    import sys
    actual=list(sys.argv[1:] if argv is None else argv)
    if "--qualify-isolation" in actual:
        # Deliberately separate command contract: cannot include a date,
        # historical DB, execution, resume, or other trading options.
        p=argparse.ArgumentParser(description="Manual isolated worker qualification; no market data")
        p.add_argument("--qualify-isolation",action="store_true",required=True)
        p.add_argument("--synthetic-load",action="store_true",help="run bounded synthetic reader plus date-free real evaluator startup qualification")
        p.add_argument("--input-root",required=True)
        p.add_argument("--output",required=True)
        q=p.parse_args(actual)
        root=detached_root(q.input_root); out=detached_root(q.output)
        from app.backtesting.iv_replay_isolation import verify_worker
        from app.backtesting.iv_replay_qualification import run_qualification
        isolation=verify_worker(input_root=root,output_root=out)
        path,pin=run_qualification(root,out,isolation,synthetic_load=q.synthetic_load)
        print(json.dumps({"qualification_record":str(path),"sha256":pin}))
        return
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--session",required=True,type=date.fromisoformat)
    parser.add_argument("--input-root",required=True)
    source=parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--iv-db")
    source.add_argument("--tape")
    parser.add_argument("--iv-sha256")
    parser.add_argument("--tape-sha256")
    parser.add_argument("--seal-sha256")
    parser.add_argument("--futures-db")
    parser.add_argument("--futures-sha256")
    parser.add_argument("--qualification-report",help="detached pinned same-boot worker qualification JSON")
    parser.add_argument("--qualification-sha256")
    parser.add_argument("--native-receipts-db",help="detached SQLite bundle of exact receipt bytes")
    parser.add_argument("--native-receipts-sha256")
    parser.add_argument("--require-native-receipts",action="store_true",help="refuse execution unless all present native rows verify")
    parser.add_argument("--index",choices=(*SYMBOLS,"BOTH"),default="BOTH")
    parser.add_argument("--output",required=True)
    parser.add_argument("--move-bps",type=float,default=None,help="explicit research move barrier")
    parser.add_argument("--allow-partial",action="store_true")
    parser.add_argument("--preflight-proof",help="detached prior matching worker preflight report.json")
    parser.add_argument("--preflight-proof-sha256",help="explicit SHA256 of reviewed preflight report")
    parser.add_argument("--execute",action="store_true",help="explicitly execute production evaluator offline")
    parser.add_argument("--resume",action="store_true",help="explicitly recover the exact same execution job")
    parser.add_argument("--job-label",default="",help="optional distinct run label for reproducibility research")
    args=parser.parse_args(argv)
    if args.resume and not args.execute:
        parser.error("--resume requires --execute")
    if args.execute and not (args.preflight_proof and args.preflight_proof_sha256):
        parser.error("--execute requires reviewed --preflight-proof and --preflight-proof-sha256")
    if not args.execute and (args.preflight_proof or args.preflight_proof_sha256):
        parser.error("preflight proof arguments require --execute")
    if args.job_label and not re.fullmatch(r"[a-z0-9-]{1,32}",args.job_label):
        parser.error("invalid job label")
    root=detached_root(args.input_root)
    out=detached_root(args.output)
    if out==root or out.is_relative_to(root) or root.is_relative_to(out):
        raise ValueError("input and output directories must be disjoint")
    # Even preflight scans and SHA checks may be expensive. All CLI modes need
    # actual kernel-enforced bounds, not just a caller-supplied environment flag.
    from app.backtesting.iv_replay_isolation import verify_worker, guard_output, worker_sample, worker_measurement
    isolation=verify_worker(input_root=root,output_root=out)
    resource_before=worker_sample(isolation)
    if not args.qualification_report or not args.qualification_sha256:
        raise ValueError("run manual --qualify-isolation --synthetic-load and supply detached report and SHA256 first")
    from app.backtesting.iv_replay_qualification import verify_qualification,MAX_RECORD
    qualification=safe_path(root,args.qualification_report)
    if qualification.stat().st_size>MAX_RECORD: raise ValueError("worker qualification record too large")
    qual_identity=fingerprint(qualification,args.qualification_sha256)
    isolation.update(verify_qualification(qualification,args.qualification_sha256,isolation,require_load=True))
    if args.move_bps is not None and (not isfinite(args.move_bps) or not 0<args.move_bps<=1000):
        raise ValueError("invalid research move barrier")
    if bool(args.futures_db)!=bool(args.futures_sha256):
        raise ValueError("futures file and pin required together")
    if bool(args.native_receipts_db)!=bool(args.native_receipts_sha256):
        raise ValueError("native receipt bundle and pin required together")
    if args.require_native_receipts and not args.native_receipts_db:
        raise ValueError("strict native receipt mode requires bundle")
    symbols=SYMBOLS if args.index=="BOTH" else (args.index,)
    if args.tape:
        if args.iv_sha256 or args.futures_db or args.native_receipts_db or args.require_native_receipts or not args.tape_sha256 or not args.seal_sha256:
            raise ValueError("original tape mode requires tape and seal pins only")
        path=safe_path(root,args.tape)
        seal=safe_path(root,args.tape+".seal.json")
        inputs=[(path,args.tape_sha256),(seal,args.seal_sha256)]
        mode="VERIFIED_EVALUATOR_TAPE"
        def evaluate(job=None):
            return run_tape(args,path,symbols,job=job,check_inputs=check_identity)
    else:
        if not args.iv_sha256 or args.tape_sha256 or args.seal_sha256:
            raise ValueError("saved SQLite mode requires IV database pin")
        path=safe_path(root,args.iv_db)
        future=safe_path(root,args.futures_db) if args.futures_db else None
        if future and future==path:
            raise ValueError("separate detached futures journal required")
        receipts=safe_path(root,args.native_receipts_db) if args.native_receipts_db else None
        if receipts is not None:
            from app.backtesting.iv_replay_receipts import MAX_BUNDLE_BYTES
            if receipts in (path,future) or receipts.stat().st_size>MAX_BUNDLE_BYTES:
                raise ValueError("receipt bundle must be a distinct bounded detached SQLite file")
        inputs=[(path,args.iv_sha256)]+([(future,args.futures_sha256)] if future else [])+([(receipts,args.native_receipts_sha256)] if receipts else [])
        mode="RECONSTRUCTED_SAMPLER_ROWS"
        def evaluate(job=None):
            return run_saved(args,path,future,symbols,job=job,check_inputs=check_identity,receipt_path=receipts)
    if qualification in {p for p,_ in inputs}:
        raise ValueError("worker qualification report cannot be a market-data input")
    before={p:fingerprint(p,pin) for p,pin in inputs}
    proof=None
    proof_identity=None
    if args.execute:
        proof=safe_path(root,args.preflight_proof)
        if proof==qualification or proof in before:
            raise ValueError("preflight proof must be distinct from qualification and market-data inputs")
        proof_identity=identity(proof)
    def check_identity():
        if (identity(qualification)!=qual_identity or any(identity(p)!=before[p] for p,_ in inputs)
                or (proof is not None and (safe_path(root,args.preflight_proof)!=proof or identity(proof)!=proof_identity))):
            raise ValueError("input or preflight proof changed after fingerprint verification")
    def check_pins():
        check_identity()
        if proof is not None and fingerprint(proof,args.preflight_proof_sha256)!=proof_identity:
            raise ValueError("preflight proof changed during run")
        if fingerprint(qualification,args.qualification_sha256)!=qual_identity:
            raise ValueError("worker qualification report changed during run")
        for p,pin in inputs:
            if fingerprint(p,pin)!=before[p]:
                raise ValueError("input changed during run")
    pins={p.name:pin for p,pin in inputs}
    def prepare(report):
        check_pins()
        report.update(isolation=isolation,inputs=pins,live_accuracy_certified=False,
                      telegram_sent=0,live_orders=0,automatic_execution=False,
                      code_sha=os.environ.get("IV_REPLAY_CODE_SHA"))
        attach_decision_times(report)
        report["worker_resource_measurement"]=worker_measurement(resource_before,worker_sample(isolation))
        guard_output(out)
        return report
    from app.backtesting.iv_replay_job import ReplayJob, CONTRACT, runtime_signature, semantic_signature, digest
    plan={"contract":CONTRACT,"code_sha":os.environ["IV_REPLAY_CODE_SHA"],"runtime":runtime_signature(),
          "session_date":args.session.isoformat(),"input_mode":mode,"inputs":pins,
          "ordered_input_names":[p.name for p,_ in inputs],"symbols":list(symbols),
          "allow_partial":args.allow_partial,"move_bps":args.move_bps,"job_label":args.job_label,
          "require_native_receipts":args.require_native_receipts}
    if not args.execute:
        report=prepare(evaluate())
        report.update(run_id=os.urandom(16).hex(),preflight_execution_plan=plan,
                      preflight_job_id=digest(plan),preflight_qualification_sha256=args.qualification_sha256,
                      authorizes_execution=False)
        print(publish(report,out))
        return
    from app.backtesting.iv_replay_admission import verify_proof, bind_job
    args.approved_coverage_sha256=verify_proof(proof,args.preflight_proof_sha256,plan=plan,
                                               qualification_sha256=args.qualification_sha256)
    check_identity()
    with ReplayJob(out,plan,resume=args.resume).acquired() as job:
        bind_job(job,args.approved_coverage_sha256)
        final=job.recover_result()
        if final is not None:
            check_identity()
            print(final)
            return
        job.begin_attempt()
        report=prepare(evaluate(job))
        gate=report.get("execution_readiness",{})
        if (gate.get("coverage_sha256")!=args.approved_coverage_sha256
                or gate.get("status")!="ELIGIBLE_FOR_EXPLICIT_MANUAL_EXECUTION"):
            raise ValueError("replay result missing matching worker admission evidence")
        report["run_id"]=job.id
        report["manual_preflight_evidence"]={"proof_sha256":args.preflight_proof_sha256,
            "coverage_sha256":args.approved_coverage_sha256,"qualification_sha256":args.qualification_sha256,
            "authorizes_live_orders_or_deployment":False}
        report["replay_job"]={"job_id":job.id,"attempt":job.state["attempt"],
                              "evaluated_input_prefix":job.state["prefix"],
                              "resume_mode":"FULL_CAUSAL_REBUILD_OR_VERIFIED_RESULT_RECOVERY",
                              "scanner_state_restored":False}
        report["reproducibility"]=semantic_signature(report)
        print(job.publish(report,write_result_files))


if __name__=="__main__":
    main()
