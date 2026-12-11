"""Bounded offline chronological IV model dataset assembly.

No model training, live imports, broker, database, or network access.
Source manifests are checked for internal consistency, not authenticated.
"""
from collections import Counter
from datetime import date, datetime
from math import isfinite
from pathlib import Path
from zoneinfo import ZoneInfo
import argparse
import json
import re

from .research_chart import FEATURE_NAMES
from .research_labels import DirectionalLabelPolicy

IST = ZoneInfo("Asia/Kolkata")
NS = 10**9
SYMBOLS = ("NIFTY", "BANKNIFTY")
MAX_SESSIONS = 250
MAX_ROWS = 100_000
MAX_REPORT_BYTES = 64*1024*1024
NUMERIC = ("iv_change_points","volume_ratio","strike_distance_bps","option_oi_change_pct",
           "regime_efficiency","support_distance_bps","resistance_distance_bps",
           "basis_change_bps","futures_price_change_bps","futures_oi_change")
CATEGORICAL = {
    "strategy":{"IV_VOLUME_MOMENTUM","OI_WALL_REJECTION"},
    "direction":{"BULLISH","BEARISH"},
    "regime":{"TREND_UP","TREND_DOWN","BALANCED_OR_MIXED"},
    "futures_positioning":{"LONG_BUILD_UP","SHORT_COVERING","SHORT_BUILD_UP","LONG_UNWINDING","PRICE_FLAT"},
    "futures_alignment":{"ALIGNED","OPPOSED","MIXED","UNAVAILABLE"},
}
TARGETS = ("early_adverse_target","strong_move_target")
DECISIONS = {"ACCEPTED","STORE_REJECTED","RANKED_OUT","CONFLICT","PUBLICATION_BLOCKED"}


def _day(raw):
    value=date.fromisoformat(raw)
    if value.isoformat()!=raw:
        raise ValueError("noncanonical training session")
    return value


def _session_stamp(stamp, session):
    return (type(stamp) is int and 0<stamp<2**63
            and datetime.fromtimestamp(stamp//NS,IST).date()==session)


def _number(value):
    return type(value) in (int,float) and isfinite(value)


def read_report(path):
    def reject(value):
        raise ValueError("nonfinite report JSON: "+value)
    with Path(path).open("rb") as stream:
        raw=stream.read(MAX_REPORT_BYTES+1)
    if len(raw)>MAX_REPORT_BYTES:
        raise ValueError("research report byte limit")
    return json.loads(raw,parse_constant=reject)


def _features(row):
    base,chart=row.get("features"),row.get("chart_features")
    if (not isinstance(base,dict) or set(base)!=set(NUMERIC)|set(CATEGORICAL)|{"futures_evidence_status"}
            or not isinstance(chart,dict) or set(chart)!=set(FEATURE_NAMES)):
        raise ValueError("unexpected model feature schema")
    if base["strategy"]!=row["strategy"] or base["direction"]!=row["direction"]:
        raise ValueError("candidate feature identity mismatch")
    out={}
    for key in (*NUMERIC,*FEATURE_NAMES):
        value=(base if key in NUMERIC else chart)[key]
        if value is not None and not _number(value):
            raise ValueError("invalid numeric model feature")
        out[key]=value
    for key,choices in CATEGORICAL.items():
        value=base[key]
        if value is not None and (not isinstance(value,str) or value not in choices):
            raise ValueError("invalid categorical model feature")
        if key in ("strategy","direction") and value is None:
            raise ValueError("missing candidate identity feature")
        out[key]=value
    # Arbitrary diagnostic strings, IDs, acceptance, reasons and outcomes
    # are deliberately not model inputs.
    return out


def _complete_row(row, session, policy, cutoff):
    symbol=row["underlying"]
    if symbol not in SYMBOLS or row["decision"] not in DECISIONS:
        raise ValueError("invalid candidate scope or decision")
    decision=row["decision_ns"]
    if not _session_stamp(decision,session) or decision<cutoff:
        raise ValueError("candidate decision precedes context or wrong session")
    features=_features(row)
    labels=row["directional_labels"]
    spec=policy.indices[symbol]
    observations=row["observations"]
    if type(observations) is not int or not 0<=observations<=30:
        raise ValueError("invalid candidate observation count")
    for prefix,target,horizon in (("early","early_adverse_target",spec["early_horizon"]),
                                  ("strong","strong_move_target",spec["strong_horizon"])):
        complete=labels[prefix+"_horizon_complete"]
        if type(complete) is not bool or complete!=(observations>=horizon):
            raise ValueError("label horizon completeness mismatch")
        value=labels[target]
        if value is not None and type(value) is not bool:
            raise ValueError("invalid target label")
        if complete and value is None:
            raise ValueError("complete label is missing")
    # Use the same complete cohort for both targets; an observed positive
    # in an incomplete tail is not mixed with complete negatives.
    if not labels["strong_horizon_complete"] or not labels["early_horizon_complete"]:
        return None
    spot,source=row["reference_spot"],row["reference_source_ns"]
    if (not _number(spot) or spot<=0 or not _session_stamp(source,session) or source>decision):
        raise ValueError("invalid labeled reference spot")
    outcomes=row["outcomes"]
    early=outcomes[str(spec["early_horizon"])]
    strong=outcomes[str(spec["strong_horizon"])]
    for value in (early,strong):
        stamp=value["source_ns"]
        if not _session_stamp(stamp,session) or stamp<=decision:
            raise ValueError("outcome crosses session or precedes decision")
        if any(not _number(value[k]) or value[k]<0 for k in ("mae_bps","mfe_bps")):
            raise ValueError("invalid excursion")
    if early["source_ns"]>=strong["source_ns"]:
        raise ValueError("outcome source order regression")
    for target,observed,threshold in ((TARGETS[0],early["mae_bps"],spec["adverse_bps"]),
                                      (TARGETS[1],strong["mfe_bps"],spec["strong_bps"])):
        # Excursions in replay reports are rounded to 8 decimal places.
        if abs(observed-threshold)>1e-8 and labels[target]!=(observed>=threshold):
            raise ValueError("target disagrees with observed excursion")
    return {"session":session.isoformat(),"underlying":symbol,
            "candidate_id":row["candidate_id"],"decision_ns":decision,
            "outcome_end_ns":strong["source_ns"],"baseline_decision":row["decision"],
            "features":features,"targets":{k:labels[k] for k in TARGETS}}


def _group(rows):
    """Connected overlapping decision-to-outcome intervals, per index/session.

    Preserve every row, but give each connected group total weight one.
    Group membership is research metadata, never a predictor. Opposite
    directions and multiple strikes on the same spot path share a group.
    """
    buckets={}
    for row in rows:
        buckets.setdefault((row["session"],row["underlying"]),[]).append(row)
    for (session,symbol),items in buckets.items():
        groups=[]
        end=0
        for row in sorted(items,key=lambda x:(x["decision_ns"],x["candidate_id"])):
            if not groups or row["decision_ns"]>end:
                groups.append([])
                end=0
            groups[-1].append(row)
            end=max(end,row["outcome_end_ns"])
        for i,group in enumerate(groups,1):
            for row in group:
                row["correlation_group"]=f"{session}|{symbol}|{i}"
                row["sample_weight"]=1/len(group)


def _verified_prefix(report, session):
    """Strict research provenance admission, not exchange authentication.

    Require the offline replay's verified tape evidence and observed coverage
    of every ordinary session minute on both indices. This does not establish
    every evaluator call, roster history, or prospective production parity.
    """
    proof=report.get("tape_verification")
    if (not isinstance(proof,dict) or proof.get("contract")!="iv-verified-tape-prefix-v1"
            or proof.get("session_date")!=session.isoformat()
            or proof.get("lossless_offered_prefix") is not True
            or proof.get("training_ready") is not False
            or proof.get("source_authenticity_verified") is not False
            or proof.get("runtime_parity") is not False
            or proof.get("complete_session_certified") is not False
            or not isinstance(proof.get("sha256"),str)
            or not re.fullmatch(r"[0-9a-f]{64}",proof["sha256"])
            or not isinstance(proof.get("generation"),str)
            or not re.fullmatch(r"[0-9a-f]{32}",proof["generation"])):
        raise ValueError("missing or incompatible verified tape evidence")
    frames=proof.get("frames")
    size=proof.get("bytes")
    if (type(frames) is not int or not 1<=frames<=50_000
            or type(size) is not int or not 1<=size<=64*1024*1024
            or report.get("performance",{}).get("frames")!=frames):
        raise ValueError("verified tape/replay count mismatch")
    indices=proof.get("indices")
    if not isinstance(indices,dict) or set(indices)!=set(SYMBOLS):
        raise ValueError("missing verified index coverage")
    total=0
    for symbol in SYMBOLS:
        row=indices[symbol]
        n=row.get("frames")
        regular=row.get("regular_frames")
        live=row.get("regular_live_frames")
        buckets=row.get("regular_minute_buckets")
        live_buckets=row.get("live_minute_buckets")
        spot=row.get("distinct_regular_spot_updates")
        if (any(type(x) is not int for x in (n,regular,live,buckets,live_buckets,spot))
                or not 375<=regular<=n or buckets!=375 or not 0<=live_buckets<=min(live,375)
                or not 0<live<=regular or not 0<spot<=regular
                or report.get("indices",{}).get(symbol,{}).get("frames")!=n):
            raise ValueError("incomplete verified regular-minute coverage: "+symbol)
        total+=n
    if total!=frames:
        raise ValueError("verified tape index count mismatch")
    return {"session":session.isoformat(),"sha256":proof["sha256"],
            "generation":proof["generation"],"frames":frames,
            "regular_minute_coverage_both_indices":375}


def assemble(reports, *, train_end, calibration_end, embargo_sessions=1,
             require_verified_tapes=False):
    train_cut,cal_cut=_day(train_end),_day(calibration_end)
    if train_cut>=cal_cut or type(embargo_sessions) is not int or not 1<=embargo_sessions<=10:
        raise ValueError("invalid chronological split policy")
    sessions={}
    policy=None
    total=0
    tape_evidence=[]
    seen_tapes=set()
    for report in reports:
        if len(sessions)>=MAX_SESSIONS:
            raise ValueError("session limit exceeded")
        if report.get("contract")!="iv-alert-decision-replay-v1":
            raise ValueError("invalid replay contract")
        session=_day(report["session_date"])
        if session in sessions:
            raise ValueError("duplicate replay session")
        if require_verified_tapes:
            proof=_verified_prefix(report,session)
            if proof["sha256"] in seen_tapes:
                raise ValueError("duplicate verified tape digest")
            seen_tapes.add(proof["sha256"])
            tape_evidence.append(proof)
        research=report["qualified_setup_research"]
        if (research.get("contract")!="iv-qualified-setup-research-v1"
                or research.get("feature_contract")!="iv-accepted-signal-features-v1"
                or research.get("chart_feature_contract")!="iv-daily-weekly-chart-features-v1"
                or research.get("directional_label_contract")!="iv-directional-outcome-labels-v1"
                or research.get("population")!="QUALIFIED_CANDIDATES_BEFORE_PUBLICATION"):
            raise ValueError("incompatible research contract")
        candidate_policy=DirectionalLabelPolicy(research["directional_label_policy"])
        if policy is None:
            policy=candidate_policy
        elif policy.manifest()!=candidate_policy.manifest():
            raise ValueError("mixed directional label policies")
        cutoff=research["chart_as_of_ns"]
        if not _session_stamp(cutoff,session) and not (type(cutoff) is int and 0<cutoff<2**63
                and datetime.fromtimestamp(cutoff//NS,IST).date()<session):
            raise ValueError("invalid chart availability")
        raw=research["rows"]
        if not isinstance(raw,list) or len(raw)>20_000:
            raise ValueError("invalid candidate row count")
        total+=len(raw)
        if total>MAX_ROWS:
            raise ValueError("training row limit exceeded")
        ids=set()
        rows=[]
        counts=Counter()
        for row in raw:
            ident=row["candidate_id"]
            if type(ident) is not int or ident<=0 or ident in ids:
                raise ValueError("duplicate or invalid candidate identity")
            ids.add(ident)
            value=_complete_row(row,session,policy,cutoff)
            counts[(row["underlying"],"complete" if value else "censored")]+=1
            if value:
                rows.append(value)
        sessions[session]=(rows,counts)
    if not sessions:
        raise ValueError("empty research reports")
    ordered=sorted(sessions)
    dates={"train":[x for x in ordered if x<=train_cut],
           "calibration":[x for x in ordered if train_cut<x<=cal_cut],
           "test":[x for x in ordered if x>cal_cut]}
    embargo=dates["calibration"][:embargo_sessions]+dates["test"][:embargo_sessions]
    for split in ("calibration","test"):
        dates[split]=dates[split][embargo_sessions:]
    if any(len(values)<2 for values in dates.values()):
        raise ValueError("need at least two supplied sessions per split after embargo")
    splits={}
    blockers=[]
    for split,values in dates.items():
        rows=[row for session in values for row in sessions[session][0]]
        _group(rows)
        summaries={}
        for symbol in SYMBOLS:
            own=[r for r in rows if r["underlying"]==symbol]
            summary={"rows":len(own),"groups":len({r["correlation_group"] for r in own}),
                     "accepted_rows":sum(r["baseline_decision"]=="ACCEPTED" for r in own),
                     "censored_rows":sum(sessions[x][1][(symbol,"censored")] for x in values),
                     "chart_rows_with_daily_weekly":sum(
                         r["features"]["daily_high_distance_bps"] is not None and
                         r["features"]["weekly_high_distance_bps"] is not None for r in own)}
            for target in TARGETS:
                positives=sum(r["targets"][target] for r in own)
                summary[target]={"positive":positives,"negative":len(own)-positives}
                if positives==0 or positives==len(own):
                    blockers.append(f"{split}:{symbol}:{target}:MISSING_CLASS")
            if summary["chart_rows_with_daily_weekly"]==0:
                blockers.append(f"{split}:{symbol}:NO_DAILY_WEEKLY_COVERAGE")
            if split!="train" and summary["accepted_rows"]==0:
                blockers.append(f"{split}:{symbol}:NO_ACCEPTED_BASELINE")
            summaries[symbol]=summary
        splits[split]={"sessions":[x.isoformat() for x in values],"rows":rows,"summary":summaries}
    return {"contract":"iv-chronological-training-dataset-v1","label_policy":policy.manifest(),
            "split_policy":{"train_end":train_end,"calibration_end":calibration_end,
                            "embargo_supplied_sessions":embargo_sessions},
            "excluded_embargo_sessions":[x.isoformat() for x in embargo],
            "feature_names":sorted((*NUMERIC,*FEATURE_NAMES,*CATEGORICAL)),
            "splits":splits,"minimum_coverage_blockers":blockers,
            "verified_tape_evidence_required":bool(require_verified_tapes),
            "verified_tape_evidence":sorted(tape_evidence,key=lambda row:row["session"]),
            "minimum_coverage_pass":not blockers,"training_ready":False,
            "source_authenticity_certified":False,"live_accuracy_certified":False,
            "missed_market_moves_measured":False}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reports",nargs="+",help="one replay JSON report per session")
    parser.add_argument("--train-end",required=True)
    parser.add_argument("--calibration-end",required=True)
    parser.add_argument("--embargo-sessions",type=int,default=1)
    parser.add_argument("--require-verified-tapes",action="store_true",
                        help="require verified lossless replay and both-index ordinary minute coverage")
    args=parser.parse_args()
    result=assemble((read_report(path) for path in args.reports),train_end=args.train_end,
                    calibration_end=args.calibration_end,embargo_sessions=args.embargo_sessions,
                    require_verified_tapes=args.require_verified_tapes)
    print(json.dumps(result,sort_keys=True,allow_nan=False))


if __name__=="__main__":
    main()
