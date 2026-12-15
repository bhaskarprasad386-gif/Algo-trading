"""Paired moving-session-block uncertainty, offline research only.

Resample identical contiguous supplied-session blocks for baseline and filtered
alerts. Preserve within-session dependence, including zero-alert sessions.
Intervals are empirical diagnostics, not guarantees or independent trade CIs.
"""
from math import isfinite
import numpy as np

MIN_SESSIONS=20
BLOCK_LENGTH=3
DRAWS=2000
SEED=619
# Simultaneous four-metric diagnostic: Bonferroni-adjusted two-sided bounds
# within an index. Cross-index/multiple-fold selection is not certified.
TAIL=.05/(2*4)


def _counts(rows,risks,threshold,sessions):
    table={day:np.zeros(6,dtype=np.int64) for day in sessions}
    for row,p in zip(rows,risks):
        if row["baseline_decision"]!="ACCEPTED":
            continue
        adverse=row["targets"]["early_adverse_target"]
        strong_safe=row["targets"]["strong_move_target"] and not adverse
        counts=table[row["session"]]
        counts[:3]+=(1,int(adverse),int(strong_safe))
        if p<=threshold:
            counts[3:]+=(1,int(adverse),int(strong_safe))
    return table


def _values(counts):
    n,a,s,k,b,t=map(int,counts)
    if not n or not k or n==a or not s:
        return None
    return [a/n-b/k,k/n,(k-b)/(n-a),t/s]


def uncertainty(rows,risks,threshold,sessions):
    if (len(rows)!=len(risks) or not sessions or sessions!=sorted(set(sessions))
            or any(r["session"] not in sessions for r in rows)
            or not isfinite(threshold) or not 0<=threshold<=1
            or any(not isfinite(float(p)) or not 0<=float(p)<=1 for p in risks)):
        raise ValueError("invalid paired statistical input")
    table=_counts(rows,risks,threshold,sessions)
    daily=[]
    for day,counts in table.items():
        n,a,s,k,b,t=map(int,counts)
        daily.append({"session":day,"baseline_alerts":n,"baseline_adverse":a,
                      "retained_alerts":k,"retained_adverse":b,
                      "baseline_safe_strong":s,"retained_safe_strong":t,
                      "adverse_rate_reduction":a/n-b/k if n and k else None})
    names=("adverse_rate_reduction","alert_retention","safe_retention","strong_safe_retention")
    report={"method":"PAIRED_MOVING_SUPPLIED_SESSION_BLOCK_BOOTSTRAP",
            "sessions":len(sessions),"sessions_with_baseline_alerts":sum(d["baseline_alerts"]>0 for d in daily),
            "block_length":BLOCK_LENGTH,"draws":DRAWS,"daily":daily,
            "within_index_nominal_family_confidence":.95,
            "cross_index_family_confidence_certified":False,
            "intervals":None,"statistical_gate_pass":False}
    matrix=np.array(list(table.values()))
    if len(sessions)<MIN_SESSIONS or report["sessions_with_baseline_alerts"]<MIN_SESSIONS:
        return {**report,"status":"INSUFFICIENT_BASELINE_SESSION_COVERAGE"}
    if _values(matrix.sum(axis=0)) is None:
        return {**report,"status":"UNDEFINED_BASELINE_OR_RETENTION"}
    rng=np.random.default_rng(SEED)
    n=len(sessions)
    results=[]
    for _ in range(DRAWS):
        starts=rng.integers(0,n-BLOCK_LENGTH+1,size=(n+BLOCK_LENGTH-1)//BLOCK_LENGTH)
        indices=(starts[:,None]+np.arange(BLOCK_LENGTH)).ravel()[:n]
        value=_values(matrix[indices].sum(axis=0))
        if value is not None:
            results.append(value)
    report["valid_draws"]=len(results)
    # Undefined resamples cannot be silently discarded to manufacture a pass.
    if len(results)!=DRAWS:
        return {**report,"status":"UNDEFINED_BOOTSTRAP_REPLICATES"}
    bounds=np.quantile(np.asarray(results),[TAIL,1-TAIL],axis=0)
    report["intervals"]={name:{"lower":float(bounds[0,i]),"upper":float(bounds[1,i])}
                         for i,name in enumerate(names)}
    lower={k:v["lower"] for k,v in report["intervals"].items()}
    report["statistical_gate_pass"]=(lower["adverse_rate_reduction"]>=.02
        and lower["alert_retention"]>=.50 and lower["safe_retention"]>=.85
        and lower["strong_safe_retention"]>=.85)
    report["status"]="EVALUATED"
    return report
