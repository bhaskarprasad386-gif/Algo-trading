"""Offline, conservative IV AI shadow policy review.

Join predictions to exact accepted replay events, not the latest signal.
Missing predictions use native fallback. This is a post-admission
counterfactual audit, NOT a live veto, publication gate or lifecycle replay.
"""
import argparse
from math import isfinite

from train_iv_models import SYMBOLS,TARGETS,encode,read_dataset
from validate_iv_models import digest,load_artifact,_save,compare_alerts,GRID

MAX_EVENTS=20_000
MAX_SNAPSHOTS=128


def _number(value):
    return type(value) in (float,int) and isfinite(value)


def _identity(row):
    return {"underlying":row["underlying"],"expiry":row["expiry"],
            "session_date":row["session_date"],"source_ns":row["reference_source_ns"],
            "decision_ns":row["decision_ns"]}


def _features(row):
    base=dict(row["features"])
    if "futures_evidence_status" not in base:
        raise ValueError("missing base feature contract")
    base.pop("futures_evidence_status")
    chart=row["chart_features"]
    if set(base)&set(chart):
        raise ValueError("overlapping chart feature schema")
    base.update(chart)
    encode(base)
    return base


def _labels(row,spec):
    labels=row["directional_labels"]
    count=row["observations"]
    if type(count) is not int or not 0<=count<=30:
        raise ValueError("invalid outcome count")
    for prefix,horizon,target in (("early",spec["early_horizon"],TARGETS[0]),
                                  ("strong",spec["strong_horizon"],TARGETS[1])):
        complete=labels[prefix+"_horizon_complete"]
        if type(complete) is not bool or complete!=(count>=horizon):
            raise ValueError("inconsistent outcome completeness")
        value=labels[target]
        if value is not None and type(value) is not bool:
            raise ValueError("invalid target")
        if complete and value is None:
            raise ValueError("missing complete target")
    if not (labels["early_horizon_complete"] and labels["strong_horizon_complete"]):
        return None
    early=row["outcomes"][str(spec["early_horizon"])]
    strong=row["outcomes"][str(spec["strong_horizon"])]
    if not row["decision_ns"]<early["source_ns"]<strong["source_ns"]:
        raise ValueError("invalid outcome chronology")
    for target,value,barrier in ((TARGETS[0],early["mae_bps"],spec["adverse_bps"]),
                                 (TARGETS[1],strong["mfe_bps"],spec["strong_bps"])):
        if not _number(value) or value<0:
            raise ValueError("invalid excursion")
        if abs(value-barrier)>1e-8 and labels[target]!=(value>=barrier):
            raise ValueError("outcome target mismatch")
    return {key:labels[key] for key in TARGETS}


def _prediction(row,evidence,model_id,threshold):
    value=evidence["prediction"]
    identity=_identity(row)
    features=_features(row)
    setup=digest({**identity,"event_id":row["accepted_event_id"],"strategy":row["strategy"],
                  "direction":row["direction"],"strike":row["strike"]})
    if (evidence.get("baseline_decision")!="ACCEPTED"
            or evidence.get("publication_phase")!="AFTER_DURABLE_ADMISSION"
            or evidence.get("features")!=features
            or value.get("contract")!="iv-ai-shadow-result-v1"
            or value.get("mode")!="SHADOW_ONLY"
            or value.get("signals_allowed") is not False or value.get("activation_allowed") is not False
            or value.get("model_id")!=model_id or value.get("setup_id")!=setup
            or value.get("features_sha256")!=digest(features)
            or any(value.get(k)!=v for k,v in identity.items())
            or value.get("risk_threshold")!=threshold):
        raise ValueError("shadow prediction identity/feature/policy mismatch")
    probs=value.get("probabilities")
    if not isinstance(probs,dict) or set(probs)!=set(TARGETS):
        raise ValueError("invalid prediction probabilities")
    risk,strong=probs[TARGETS[0]],probs[TARGETS[1]]
    if (not _number(risk) or not 0<=risk<=1
            or (strong is not None and (not _number(strong) or not 0<=strong<=1))
            or type(value.get("hypothetical_risk_veto")) is not bool
            or value["hypothetical_risk_veto"]!=(risk>threshold)):
        raise ValueError("invalid prediction decision")
    queued,elapsed=evidence.get("queue_delay_ns"),evidence.get("bridge_elapsed_ns")
    if type(queued) is not int or type(elapsed) is not int or not 0<=queued<=elapsed:
        raise ValueError("invalid bridge timing evidence")
    return risk,strong,elapsed


def review(report,snapshots,models,frozen):
    if (models.get("contract")!="iv-ai-research-models-v1" or models.get("activation_allowed") is not False
            or frozen.get("contract")!="iv-ai-calibrated-research-v1"
            or frozen.get("activation_allowed") is not False or frozen.get("models_sha256")!=digest(models)):
        raise ValueError("model binding mismatch")
    research=report["qualified_setup_research"]
    if (report.get("contract")!="iv-alert-decision-replay-v1"
            or research.get("contract")!="iv-qualified-setup-research-v1"
            or research.get("feature_contract")!="iv-accepted-signal-features-v1"
            or research.get("chart_feature_contract")!="iv-daily-weekly-chart-features-v1"
            or research.get("directional_label_contract")!="iv-directional-outcome-labels-v1"
            or research.get("directional_label_policy")!=models.get("label_policy")):
        raise ValueError("incompatible outcome report or label policy")
    day=report["session_date"]
    model_id=digest(frozen)
    accepted={}
    for row in research["rows"]:
        if row["decision"]!="ACCEPTED":
            continue
        eid=row["accepted_event_id"]
        if type(eid) is not int or eid<=0 or eid in accepted or row["underlying"] not in SYMBOLS:
            raise ValueError("ambiguous accepted event")
        accepted[eid]={**row,"session_date":day}
    if len(accepted)>MAX_EVENTS:
        raise ValueError("accepted event limit")
    baseline={}
    for event in report["events"]:
        eid=event["id"]
        if eid in baseline or eid not in accepted:
            raise ValueError("baseline event identity mismatch")
        row=accepted[eid]
        if (event["observed_at_ns"]!=row["decision_ns"] or
                any(event[k]!=row[k] for k in ("underlying","expiry","strategy","direction","strike"))):
            raise ValueError("baseline event identity mismatch")
        baseline[eid]=event
    if set(baseline)!=set(accepted) or report["private_outbox_rows"]!=len(accepted):
        raise ValueError("accepted baseline count mismatch")
    evidence={}
    for i,snapshot in enumerate(snapshots):
        if i>=MAX_SNAPSHOTS:
            raise ValueError("shadow snapshot limit")
        if (snapshot.get("mode")!="SHADOW_ONLY" or snapshot.get("signals_allowed") is not False
                or snapshot.get("activation_allowed") is not False or snapshot.get("model_id")!=model_id
                or not isinstance(snapshot.get("recent_results"),list) or len(snapshot["recent_results"])>32):
            raise ValueError("invalid shadow snapshot")
        for item in snapshot["recent_results"]:
            eid=item["event_id"]
            # Never join a production DB event to replay using a bare ID.
            # The subsequent exact feature/setup/decision hash check is mandatory.
            if eid not in accepted:
                raise ValueError("shadow evidence outside baseline")
            if eid in evidence and evidence[eid]!=item:
                raise ValueError("conflicting duplicate shadow evidence")
            evidence[eid]=item
    results={}
    audit=[]
    for symbol in SYMBOLS:
        entry=frozen["selected"][symbol][TARGETS[0]]["selected"]
        threshold=entry["threshold"] if entry is not None else None
        if threshold is not None and threshold not in GRID:
            raise ValueError("invalid frozen threshold")
        rows=[]
        risks=[]
        own=[row for row in accepted.values() if row["underlying"]==symbol]
        matched=0
        censored=0
        vetoes=0
        for row in own:
            eid=row["accepted_event_id"]
            item=evidence.get(eid)
            risk=strong=elapsed=None
            if item is not None:
                if threshold is None:
                    raise ValueError("prediction without selected model")
                risk,strong,elapsed=_prediction(row,item,model_id,threshold)
                matched+=1
            # No usable prediction => native alert remains; strong move score
            # never overrides the directional risk objective.
            veto=risk is not None and risk>threshold
            vetoes+=int(veto)
            action="HYPOTHETICAL_SUPPRESS" if veto else "KEEP_NATIVE" if risk is not None else "NATIVE_FALLBACK"
            targets=_labels(row,models["label_policy"]["indices"][symbol])
            audit.append({"event_id":eid,"underlying":symbol,"actual_action":"NATIVE_ALREADY_ADMITTED",
                          "hypothetical_action":action,"risk_probability":risk,
                          "strong_move_probability":strong,"bridge_elapsed_ns":elapsed,
                          "targets":targets})
            if targets is None:
                censored+=1
                continue
            rows.append({"baseline_decision":"ACCEPTED","targets":targets})
            risks.append(risk if risk is not None else 0.0)
        comparison=compare_alerts(rows,risks,threshold if threshold is not None else 1.0)
        results[symbol]={"baseline_alerts":len(own),"matched_predictions":matched,
                         "missing_predictions":len(own)-matched,"censored_outcomes":censored,
                         "hypothetical_vetoes":vetoes,
                         "prediction_coverage":matched/len(own) if own else None,
                         "complete_outcome_comparison":comparison,
                         "prepublication_timing_verified":False}
    return {"contract":"iv-ai-shadow-policy-review-v1","session_date":day,
            "model_id":model_id,"results":results,"events":audit,
            "mode":"POST_ADMISSION_COUNTERFACTUAL_ONLY","activation_allowed":False,
            "signals_allowed":False,"accuracy_certified":False,
            "live_veto_implemented":False,"orders_allowed":False,
            "limitations":["Exact matched replay evidence only; not authenticated prospective production outcomes",
                "Missing predictions retain native alerts; censored outcomes excluded from comparison",
                "Post-admission elapsed times cannot prove pre-publication feasibility",
                "No altered scanner lifecycle, rejected-candidate promotion or missed-move coverage"]}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("report")
    parser.add_argument("models")
    parser.add_argument("frozen")
    parser.add_argument("snapshots",nargs="+")
    parser.add_argument("--output",required=True)
    args=parser.parse_args()
    result=review(read_dataset(args.report),(load_artifact(p) for p in args.snapshots),
                  load_artifact(args.models),load_artifact(args.frozen))
    _save(args.output,result)


if __name__=="__main__":
    main()
