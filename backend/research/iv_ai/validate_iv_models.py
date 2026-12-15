"""Offline calibration and frozen holdout evaluation of IV research models.

No live authority. Calibration fit and operating-point selection use separate
chronological subpartitions; test only evaluates an already frozen artifact.
The baseline is accepted alerts, not every qualified candidate.
"""
import argparse
from collections import defaultdict
import hashlib
from math import isfinite
from pathlib import Path
import json

from train_iv_models import (canonical, read_dataset, validate_train, encode,
                             SYMBOLS, TARGETS, FEATURE_NAMES, ENCODED_NAMES, _day)

import numpy as np
import lightgbm as lgb
from sklearn.linear_model import LogisticRegression
from iv_accuracy_statistics import uncertainty

MIN_CAL_SESSIONS=5  # each calibration subpartition
MIN_TEST_SESSIONS=10
MIN_GROUPS=30
MIN_CLASS_GROUPS=10
MIN_BASELINE=30
MIN_SAFE_RETAIN=.85
MIN_STRONG_SAFE_RETAIN=.85
MIN_ALERT_RETAIN=.50
MIN_RISK_REDUCTION=.02
GRID=tuple(i/20 for i in range(1,20))
METHODS=("logistic","lightgbm")
MAX_ARTIFACT_BYTES=16*1024*1024
EPS=1e-6


def digest(value):
    return hashlib.sha256(canonical(value).encode()).hexdigest()


def load_artifact(path):
    with Path(path).open("rb") as stream:
        raw=stream.read(MAX_ARTIFACT_BYTES+1)
    if len(raw)>MAX_ARTIFACT_BYTES:
        raise ValueError("research artifact byte limit")
    def reject(value):
        raise ValueError("nonfinite artifact: "+value)
    return json.loads(raw,parse_constant=reject)


def _save(path,result):
    with Path(path).open("x",encoding="utf-8") as stream:
        stream.write(canonical(result)+"\n")


def _binding(dataset,models):
    validate_train(dataset)
    train=dataset["splits"]["train"]
    if (models.get("contract")!="iv-ai-research-models-v1"
            or models.get("activation_allowed") is not False
            or models.get("feature_names")!=FEATURE_NAMES
            or models.get("encoded_names")!=list(ENCODED_NAMES)
            or models.get("label_policy")!=dataset["label_policy"]
            or models.get("training_sessions")!=train["sessions"]
            or models.get("training_sha256")!=digest({"sessions":train["sessions"],
                "rows":train["rows"],"label_policy":dataset["label_policy"]})):
        raise ValueError("model/dataset training binding mismatch")


def _partition(dataset,name):
    split=dataset["splits"][name]
    sessions=split["sessions"]
    rows=split["rows"]
    if not isinstance(rows,list) or not 1<=len(rows)<=100_000:
        raise ValueError("invalid held-out row count")
    ids=set()
    weights=defaultdict(float)
    for row in rows:
        symbol,day=row["underlying"],_day(row["session"])
        group=row["correlation_group"]
        ident=row["candidate_id"]
        weight=row["sample_weight"]
        if (symbol not in SYMBOLS or day not in sessions or type(ident) is not int or ident<=0
                or (day,ident) in ids or not isinstance(group,str)
                or not group.startswith(f"{day}|{symbol}|")
                or type(weight) not in (int,float) or not isfinite(weight) or not 0<weight<=1
                or row["baseline_decision"] not in {"ACCEPTED","STORE_REJECTED","RANKED_OUT","CONFLICT","PUBLICATION_BLOCKED"}
                or set(row["targets"])!=set(TARGETS)
                or any(type(v) is not bool for v in row["targets"].values())):
            raise ValueError("invalid held-out row identity or target")
        ids.add((day,ident))
        weights[group]+=weight
        encode(row["features"])
    if any(abs(v-1)>1e-8 for v in weights.values()):
        raise ValueError("invalid held-out group weights")
    return rows


def _coverage(rows,target,min_sessions):
    groups={r["correlation_group"] for r in rows}
    positive={r["correlation_group"] for r in rows if r["targets"][target]}
    negative={r["correlation_group"] for r in rows if not r["targets"][target]}
    return (len({r["session"] for r in rows})>=min_sessions
            and len(groups)>=MIN_GROUPS and min(len(positive),len(negative))>=MIN_CLASS_GROUPS)


def _raw(model,method,rows):
    x=np.asarray([encode(row["features"]) for row in rows],dtype=np.float64)
    if method=="logistic":
        spec=model["logistic"]
        arrays=[np.asarray(spec[k],dtype=float) for k in ("impute","mean","scale","coef")]
        if any(a.shape!=(len(ENCODED_NAMES),) or not np.isfinite(a).all() for a in arrays):
            raise ValueError("invalid logistic dimensions")
        impute,mean,scale,coef=arrays
        if np.any(scale<=0) or not isfinite(spec["intercept"]):
            raise ValueError("invalid logistic scale")
        z=((np.where(np.isnan(x),impute,x)-mean)/scale)@coef+spec["intercept"]
        p=1/(1+np.exp(-np.clip(z,-40,40)))
    elif method=="lightgbm":
        spec=model["lightgbm"]
        text=spec["model_text"]
        if hashlib.sha256(text.encode()).hexdigest()!=spec["sha256"]:
            raise ValueError("LightGBM model hash mismatch")
        booster=lgb.Booster(model_str=text)
        if booster.feature_name()!=list(ENCODED_NAMES) or booster.num_trees()!=spec["trees"]:
            raise ValueError("LightGBM feature/tree mismatch")
        p=booster.predict(x,num_threads=1)
    else:
        raise ValueError("unknown method")
    if p.shape!=(len(rows),) or not np.isfinite(p).all() or np.any((p<0)|(p>1)):
        raise ValueError("invalid raw probability")
    return p


def _logit(p):
    p=np.clip(p,EPS,1-EPS)
    return np.log(p/(1-p))


def _fit_calibrator(p,rows,target):
    y=np.asarray([int(r["targets"][target]) for r in rows])
    w=np.asarray([r["sample_weight"] for r in rows])
    model=LogisticRegression(C=1.0,solver="lbfgs",max_iter=500)
    model.fit(_logit(p).reshape(-1,1),y,sample_weight=w)
    slope=float(model.coef_[0,0])
    if slope<=0 or int(model.n_iter_[0])>=500:
        return None  # do not promote inverted/nonconvergent calibration
    return {"slope":slope,"intercept":float(model.intercept_[0])}


def _apply(p,calibrator):
    a,b=calibrator["slope"],calibrator["intercept"]
    if not isfinite(a) or not isfinite(b) or a<=0:
        raise ValueError("invalid calibrator")
    return 1/(1+np.exp(-np.clip(a*_logit(p)+b,-40,40)))


def _metrics(p,rows,target):
    y=np.asarray([int(r["targets"][target]) for r in rows])
    w=np.asarray([r["sample_weight"] for r in rows])
    clipped=np.clip(p,EPS,1-EPS)
    return {"brier":float(np.average((p-y)**2,weights=w)),
            "log_loss":float(np.average(-y*np.log(clipped)-(1-y)*np.log(1-clipped),weights=w)),
            "weighted_observed_rate":float(np.average(y,weights=w)),
            "weighted_predicted_rate":float(np.average(p,weights=w))}


def compare_alerts(rows,risks,threshold):
    """Counterfactual suppression only; no promotion of rejected setups."""
    base=[(r,float(p)) for r,p in zip(rows,risks) if r["baseline_decision"]=="ACCEPTED"]
    keep=[r for r,p in base if p<=threshold]
    all_rows=[r for r,_ in base]
    def counts(items):
        adverse=sum(r["targets"][TARGETS[0]] for r in items)
        strong_safe=sum(r["targets"][TARGETS[1]] and not r["targets"][TARGETS[0]] for r in items)
        return {"alerts":len(items),"adverse":adverse,"safe":len(items)-adverse,
                "strong_safe":strong_safe,"adverse_rate":adverse/len(items) if items else None}
    b,k=counts(all_rows),counts(keep)
    def ratio(key):
        return k[key]/b[key] if b[key] else None
    reduction=(b["adverse_rate"]-k["adverse_rate"]
               if b["adverse_rate"] is not None and k["adverse_rate"] is not None else None)
    ok=(b["alerts"]>=MIN_BASELINE and b["adverse"]>0 and b["safe"]>0 and b["strong_safe"]>0
        and ratio("alerts") is not None and ratio("alerts")>=MIN_ALERT_RETAIN
        and ratio("safe")>=MIN_SAFE_RETAIN and ratio("strong_safe")>=MIN_STRONG_SAFE_RETAIN
        and reduction is not None and reduction>=MIN_RISK_REDUCTION)
    return {"baseline":b,"retained":k,"alert_retention":ratio("alerts"),
            "safe_retention":ratio("safe"),"strong_safe_retention":ratio("strong_safe"),
            "adverse_rate_reduction":reduction,"point_estimate_gate_pass":bool(ok)}


def calibrate(dataset,models):
    _binding(dataset,models)
    # Never access test rows here.
    dates=dataset["splits"]["calibration"]["sessions"]
    mid=len(dates)//2
    fit_dates,select_dates=dates[:mid],dates[mid+1:]  # one supplied-session embargo
    if min(len(fit_dates),len(select_dates))<MIN_CAL_SESSIONS:
        raise ValueError("insufficient calibration subpartition sessions")
    rows=_partition(dataset,"calibration")
    selected={}
    for symbol in SYMBOLS:
        fit_rows=[r for r in rows if r["underlying"]==symbol and r["session"] in fit_dates]
        select_rows=[r for r in rows if r["underlying"]==symbol and r["session"] in select_dates]
        selected[symbol]={}
        for target in TARGETS:
            if not all(_coverage(x,target,MIN_CAL_SESSIONS) for x in (fit_rows,select_rows)):
                raise ValueError(f"{symbol}:{target}: insufficient calibration class/session coverage")
            choices=[]
            diagnostics={}
            for method in METHODS:
                model=models["models"][symbol][target]
                cal=_fit_calibrator(_raw(model,method,fit_rows),fit_rows,target)
                if cal is None:
                    diagnostics[method]={"status":"CALIBRATION_REJECTED"}
                    continue
                raw=_raw(model,method,select_rows)
                probabilities=_apply(raw,cal)
                metrics=_metrics(probabilities,select_rows,target)
                diagnostics[method]={"raw":_metrics(raw,select_rows,target),"calibrated":metrics}
                entry={"method":method,"calibrator":cal,"selection_metrics":metrics}
                if target==TARGETS[0]:
                    viable=[]
                    for threshold in GRID:
                        stats=compare_alerts(select_rows,probabilities,threshold)
                        if stats["point_estimate_gate_pass"]:
                            viable.append((threshold,stats))
                    if not viable:
                        continue
                    threshold,stats=min(viable,key=lambda x:(x[1]["retained"]["adverse_rate"],
                         -x[1]["safe_retention"],-x[1]["strong_safe_retention"],-x[0]))
                    entry.update(threshold=threshold,selection_alert_comparison=stats)
                    rank=(stats["retained"]["adverse_rate"],-stats["safe_retention"],metrics["brier"])
                else:
                    rank=(metrics["brier"],metrics["log_loss"])
                choices.append((rank,method,entry))
            selected[symbol][target]={"selected":min(choices,key=lambda x:(x[0],x[1]))[2] if choices else None,
                                      "challengers":diagnostics}
    return {"contract":"iv-ai-calibrated-research-v1","activation_allowed":False,
            "accuracy_certified":False,"models_sha256":digest(models),
            "calibration_sha256":digest(dataset["splits"]["calibration"]),
            "calibration_fit_sessions":fit_dates,"selection_sessions":select_dates,
            "embargo_session":dates[mid],"selected":selected,"test_rows_used":0}


def evaluate(dataset,models,frozen):
    _binding(dataset,models)
    if (frozen.get("contract")!="iv-ai-calibrated-research-v1"
            or frozen.get("activation_allowed") is not False or frozen.get("models_sha256")!=digest(models)
            or frozen.get("calibration_sha256")!=digest(dataset["splits"]["calibration"])):
        raise ValueError("frozen calibration binding mismatch")
    rows=_partition(dataset,"test")
    results={}
    for symbol in SYMBOLS:
        own=[r for r in rows if r["underlying"]==symbol]
        results[symbol]={}
        for target in TARGETS:
            entry=frozen["selected"][symbol][target]["selected"]
            if entry is None or not _coverage(own,target,MIN_TEST_SESSIONS):
                results[symbol][target]={"status":"INSUFFICIENT_COVERAGE_OR_NO_SELECTED_MODEL"}
                continue
            p=_apply(_raw(models["models"][symbol][target],entry["method"],own),entry["calibrator"])
            result={"status":"EVALUATED","method":entry["method"],"metrics":_metrics(p,own,target)}
            if target==TARGETS[0]:
                if entry["threshold"] not in GRID:
                    raise ValueError("invalid frozen threshold")
                result["threshold"]=entry["threshold"]
                result["alert_comparison"]=compare_alerts(own,p,entry["threshold"])
                result["statistical_evidence"]=uncertainty(own,p,entry["threshold"],
                    dataset["splits"]["test"]["sessions"])
                result["subgroups"]={}
                for key in ("direction","strategy"):
                    for value in sorted({r["features"][key] for r in own}):
                        pairs=[(r,score) for r,score in zip(own,p) if r["features"][key]==value]
                        result["subgroups"][key+":"+value]=compare_alerts(
                            [r for r,_ in pairs],[score for _,score in pairs],entry["threshold"])
                result["research_accuracy_gate_pass"]=(
                    result["alert_comparison"]["point_estimate_gate_pass"]
                    and result["statistical_evidence"]["statistical_gate_pass"])
            results[symbol][target]=result
    return {"contract":"iv-ai-heldout-evaluation-v1","activation_allowed":False,
            "accuracy_certified":False,"frozen_sha256":digest(frozen),
            "test_sessions":dataset["splits"]["test"]["sessions"],
            "test_sha256":digest(dataset["splits"]["test"]),"results":results,
            "limitations":["Complete-horizon qualified candidate cohort only",
                "No full missed-move coverage or counterfactual lifecycle replay",
                "Paired supplied-session block intervals are research diagnostics; live shadow evidence required"]}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode",choices=("calibrate","evaluate"))
    parser.add_argument("dataset")
    parser.add_argument("models")
    parser.add_argument("--frozen")
    parser.add_argument("--output",required=True)
    args=parser.parse_args()
    dataset,models=read_dataset(args.dataset),load_artifact(args.models)
    if args.mode=="calibrate":
        if args.frozen:
            parser.error("calibrate does not accept frozen selection")
        result=calibrate(dataset,models)
    else:
        if not args.frozen:
            parser.error("evaluate requires --frozen")
        result=evaluate(dataset,models,load_artifact(args.frozen))
    _save(args.output,result)


if __name__=="__main__":
    main()
