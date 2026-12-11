"""Standalone IV model research training. Never imported by the application.

Fit only the chronological train partition. Calibration and test are reserved
for a separate evaluation command. Outputs are unsigned research candidates,
not deployable models. No pickle, broker access, production DB, or network I/O.
"""
import argparse
from collections import defaultdict
from datetime import date
import hashlib
import json
from math import isfinite
import os
from pathlib import Path

# Native numerical libraries must see the thread limit before importing them.
for key in ("OMP_NUM_THREADS","OPENBLAS_NUM_THREADS","MKL_NUM_THREADS","NUMEXPR_NUM_THREADS"):
    os.environ[key]="1"

NUMERIC = (
    "iv_change_points","volume_ratio","strike_distance_bps","option_oi_change_pct",
    "regime_efficiency","support_distance_bps","resistance_distance_bps",
    "basis_change_bps","futures_price_change_bps","futures_oi_change",
    "daily_high_distance_bps","daily_low_distance_bps","daily_close_distance_bps",
    "daily_range_position","daily_5_session_return_bps","weekly_high_distance_bps",
    "weekly_low_distance_bps","weekly_close_distance_bps","weekly_range_position",
    "weekly_close_return_bps","swing_high_distance_bps","swing_low_distance_bps",
    "nearest_support_distance_bps","nearest_resistance_distance_bps",
)
CATEGORICAL = {
    "strategy":("IV_VOLUME_MOMENTUM","OI_WALL_REJECTION"),
    "direction":("BULLISH","BEARISH"),
    "regime":("TREND_UP","TREND_DOWN","BALANCED_OR_MIXED"),
    "futures_positioning":("LONG_BUILD_UP","SHORT_COVERING","SHORT_BUILD_UP","LONG_UNWINDING","PRICE_FLAT"),
    "futures_alignment":("ALIGNED","OPPOSED","MIXED","UNAVAILABLE"),
}
SYMBOLS=("NIFTY","BANKNIFTY")
TARGETS=("early_adverse_target","strong_move_target")
FEATURE_NAMES=sorted((*NUMERIC,*CATEGORICAL))
MAX_BYTES=256*1024*1024
MAX_ROWS=100_000
MIN_SESSIONS=30
MIN_GROUPS=100
MIN_CLASS_GROUPS=20
SEED=41
ENCODED_NAMES=(*NUMERIC,*(key+"__missing" for key in NUMERIC),
               *(key+"__"+choice for key,choices in CATEGORICAL.items() for choice in (*choices,"MISSING")))


def canonical(value):
    return json.dumps(value,sort_keys=True,separators=(",",":"),allow_nan=False)


def read_dataset(path):
    def reject(value):
        raise ValueError("nonfinite dataset JSON: "+value)
    with Path(path).open("rb") as stream:
        raw=stream.read(MAX_BYTES+1)
    if len(raw)>MAX_BYTES:
        raise ValueError("training dataset byte limit")
    return json.loads(raw,parse_constant=reject)


def _day(value):
    if not isinstance(value,str) or date.fromisoformat(value).isoformat()!=value:
        raise ValueError("invalid session identity")
    return value


def encode(features):
    if not isinstance(features,dict) or set(features)!=set(FEATURE_NAMES):
        raise ValueError("invalid model feature contract")
    numbers=[]
    missing=[]
    for key in NUMERIC:
        value=features[key]
        if value is not None and (type(value) not in (int,float) or not isfinite(value)):
            raise ValueError("invalid numeric feature")
        numbers.append(float("nan") if value is None else float(value))
        missing.append(float(value is None))
    categories=[]
    for key,choices in CATEGORICAL.items():
        value=features[key]
        if value is not None and value not in choices:
            raise ValueError("invalid categorical feature")
        if key in ("strategy","direction") and value is None:
            raise ValueError("missing candidate identity feature")
        categories.extend(float(value==choice) for choice in choices)
        categories.append(float(value is None))
    return numbers+missing+categories


def validate_train(dataset):
    if (dataset.get("contract")!="iv-chronological-training-dataset-v1"
            or dataset.get("feature_names")!=FEATURE_NAMES):
        raise ValueError("incompatible training dataset")
    splits=dataset["splits"]
    if set(splits)!={"train","calibration","test"}:
        raise ValueError("invalid partition contract")
    partition_dates={}
    for name in ("train","calibration","test"):
        dates=[_day(d) for d in splits[name]["sessions"]]
        if len(dates)<2 or dates!=sorted(set(dates)):
            raise ValueError("invalid partition sessions")
        partition_dates[name]=dates
    if not (partition_dates["train"][-1]<partition_dates["calibration"][0]
            and partition_dates["calibration"][-1]<partition_dates["test"][0]):
        raise ValueError("chronological partition overlap")
    # Do not access reserved calibration/test rows or their target values.
    rows=splits["train"]["rows"]
    if not isinstance(rows,list) or not 1<=len(rows)<=MAX_ROWS:
        raise ValueError("invalid training row count")
    own=defaultdict(list)
    ids=set()
    groups=defaultdict(float)
    for row in rows:
        symbol,session=row["underlying"],row["session"]
        if symbol not in SYMBOLS or session not in partition_dates["train"]:
            raise ValueError("row outside training partition")
        ident=row["candidate_id"]
        key=(session,ident)
        if type(ident) is not int or ident<=0 or key in ids:
            raise ValueError("invalid duplicate training identity")
        ids.add(key)
        group=row["correlation_group"]
        prefix=f"{session}|{symbol}|"
        if not isinstance(group,str) or not group.startswith(prefix) or not group[len(prefix):].isdigit():
            raise ValueError("invalid correlation group")
        weight=row["sample_weight"]
        if type(weight) not in (int,float) or not isfinite(weight) or not 0<weight<=1:
            raise ValueError("invalid sample weight")
        groups[group]+=weight
        if set(row["targets"])!=set(TARGETS) or any(type(v) is not bool for v in row["targets"].values()):
            raise ValueError("missing or invalid complete-horizon target")
        encode(row["features"])
        own[symbol].append(row)
    if any(abs(w-1)>1e-8 for w in groups.values()):
        raise ValueError("correlation weights must sum to one")
    coverage={}
    for symbol in SYMBOLS:
        items=own[symbol]
        sessions={r["session"] for r in items}
        group_ids={r["correlation_group"] for r in items}
        if len(sessions)<MIN_SESSIONS or len(group_ids)<MIN_GROUPS:
            raise ValueError(f"{symbol}: insufficient independent training coverage")
        if not any(r["features"]["daily_high_distance_bps"] is not None
                   and r["features"]["weekly_high_distance_bps"] is not None for r in items):
            raise ValueError(f"{symbol}: missing daily/weekly coverage")
        coverage[symbol]={"rows":len(items),"sessions":len(sessions),"groups":len(group_ids)}
        for target in TARGETS:
            positive={r["correlation_group"] for r in items if r["targets"][target]}
            negative={r["correlation_group"] for r in items if not r["targets"][target]}
            if min(len(positive),len(negative))<MIN_CLASS_GROUPS:
                raise ValueError(f"{symbol}:{target}: insufficient class groups")
            coverage[symbol][target]={"positive_groups":len(positive),"negative_groups":len(negative)}
    return own,coverage


def fit(dataset):
    own,coverage=validate_train(dataset)
    # Dependency isolation: no application imports, no ML dependency at
    # module import time, and no access to reserved partition rows.
    import numpy as np
    import lightgbm as lgb
    import sklearn
    from sklearn.linear_model import LogisticRegression
    from sklearn.preprocessing import StandardScaler

    models={}
    for symbol in SYMBOLS:
        items=sorted(own[symbol],key=lambda r:(r["session"],r["candidate_id"]))
        matrix=np.asarray([encode(r["features"]) for r in items],dtype=np.float64)
        weights=np.asarray([r["sample_weight"] for r in items],dtype=np.float64)
        # Fixed schema, train-only median imputation; explicit missing flags
        # remain in both models. All-missing numeric columns use zero.
        medians=np.array([np.median(col[np.isfinite(col)]) if np.isfinite(col).any() else 0.0
                          for col in matrix.T])
        dense=np.where(np.isnan(matrix),medians,matrix)
        scaler=StandardScaler().fit(dense,sample_weight=weights)
        scaled=scaler.transform(dense)
        models[symbol]={}
        for target in TARGETS:
            y=np.asarray([int(r["targets"][target]) for r in items],dtype=np.int32)
            baseline=LogisticRegression(C=1.0,max_iter=500,solver="lbfgs",random_state=SEED)
            baseline.fit(scaled,y,sample_weight=weights)
            if int(baseline.n_iter_[0])>=500:
                raise RuntimeError("logistic baseline did not converge")
            booster=lgb.train({"objective":"binary","metric":"binary_logloss","verbosity":-1,
                               "num_threads":1,"seed":SEED,"deterministic":True,"force_col_wise":True,
                               "learning_rate":0.05,"num_leaves":15,"max_depth":4,
                               "min_data_in_leaf":10,"feature_fraction":1.0,"bagging_fraction":1.0},
                              lgb.Dataset(matrix,label=y,weight=weights,feature_name=list(ENCODED_NAMES)),
                              num_boost_round=100)
            if booster.num_trees()<1:
                raise RuntimeError("empty LightGBM booster")
            text=booster.model_to_string()
            models[symbol][target]={
                "logistic":{"impute":medians.tolist(),"mean":scaler.mean_.tolist(),
                            "scale":scaler.scale_.tolist(),"coef":baseline.coef_[0].tolist(),
                            "intercept":float(baseline.intercept_[0])},
                "lightgbm":{"model_text":text,"sha256":hashlib.sha256(text.encode()).hexdigest(),
                            "trees":booster.num_trees()}}
    training_slice={"sessions":dataset["splits"]["train"]["sessions"],
                    "rows":dataset["splits"]["train"]["rows"],
                    "label_policy":dataset["label_policy"]}
    return {"contract":"iv-ai-research-models-v1","mode":"OFFLINE_RESEARCH_ONLY",
            "activation_allowed":False,"calibrated":False,"accuracy_certified":False,
            "feature_names":FEATURE_NAMES,"encoded_names":list(ENCODED_NAMES),
            "label_policy":dataset["label_policy"],"seed":SEED,
            "versions":{"numpy":np.__version__,"lightgbm":lgb.__version__,"sklearn":sklearn.__version__},
            "training_sha256":hashlib.sha256(canonical(training_slice).encode()).hexdigest(),
            "training_sessions":training_slice["sessions"],"training_coverage":coverage,
            "models":models,"calibration_rows_used":0,"test_rows_used":0}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset")
    parser.add_argument("--output",required=True,help="new research artifact, never overwrites")
    args=parser.parse_args()
    result=fit(read_dataset(args.dataset))
    # Exclusive create; never overwrite an existing model artifact. No live
    # registry or loader recognizes this unsigned research contract.
    payload=canonical(result)+"\n"
    with Path(args.output).open("x",encoding="utf-8") as stream:
        stream.write(payload)
    print(canonical({"contract":result["contract"],"training_coverage":result["training_coverage"],
                     "activation_allowed":False,"output":args.output}))


if __name__=="__main__":
    main()
