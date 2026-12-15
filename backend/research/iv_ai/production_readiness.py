"""Read-only IV AI readiness inventory. Never an activation certificate.

Binds supplied offline artifacts to the same dataset and frozen model.
Missing, mismatched or failed evidence is explicit. Even a passing offline
research gate cannot authorize production. No VPS, broker, or network I/O.
"""
import argparse
from train_iv_models import read_dataset,validate_train,SYMBOLS,TARGETS
from validate_iv_models import load_artifact,digest,_binding,_save
from walk_forward_iv_models import fold_plan

REQUIRED_LIVE_EVIDENCE=(
    "AUTHENTIC_COMPLETE_HISTORICAL_SESSIONS",
    "PROSPECTIVE_DURABLE_SHADOW_OUTCOMES",
    "MISSED_MOVE_AND_COUNTERFACTUAL_LIFECYCLE_REPLAY",
    "PREPUBLICATION_DECISION_FEASIBILITY",
    "VPS_CGROUP_MEMORY_CPU_AND_IPC_BENCHMARK",
    "MARKET_HOURS_FEED_AND_SCANNER_NONREGRESSION",
    "FAULT_RECOVERY_AND_ROLLBACK_PROOF",
    "EXACT_HEAD_CI_AND_OPERATOR_APPROVAL",
)


def readiness(dataset=None,models=None,frozen=None,heldout=None,walk=None):
    artifacts={"dataset":dataset,"models":models,"frozen":frozen,
               "heldout":heldout,"walk_forward":walk}
    checks={}
    def record(key,fn):
        try:
            ok=fn()
            checks[key]={"status":"PASS" if ok else "FAIL"}
        except (KeyError,ValueError,TypeError,AttributeError,IndexError,OverflowError) as exc:
            checks[key]={"status":"FAIL","reason":str(exc)[:200]}
    def missing(key):
        checks[key]={"status":"MISSING"}
    if dataset is None:
        missing("dataset_coverage")
    else:
        def data_ok():
            validate_train(dataset)
            return dataset.get("minimum_coverage_pass") is True
        record("dataset_coverage",data_ok)
    if dataset is None or models is None:
        missing("training_binding")
    else:
        def model_ok():
            _binding(dataset,models)
            return models.get("calibration_rows_used")==0 and models.get("test_rows_used")==0
        record("training_binding",model_ok)
    if dataset is None or models is None or frozen is None:
        missing("frozen_binding")
    else:
        def frozen_ok():
            return (frozen["contract"]=="iv-ai-calibrated-research-v1"
                and frozen["activation_allowed"] is False and frozen["test_rows_used"]==0
                and frozen["models_sha256"]==digest(models)
                and frozen["calibration_sha256"]==digest(dataset["splits"]["calibration"])
                and all(frozen["selected"][s][t]["selected"] is not None for s in SYMBOLS for t in TARGETS))
        record("frozen_binding",frozen_ok)
    if dataset is None or frozen is None or heldout is None:
        missing("heldout_accuracy")
    else:
        def holdout_ok():
            return (heldout["contract"]=="iv-ai-heldout-evaluation-v1"
                and heldout["activation_allowed"] is False
                and heldout["frozen_sha256"]==digest(frozen)
                and heldout["test_sha256"]==digest(dataset["splits"]["test"])
                and heldout["test_sessions"]==dataset["splits"]["test"]["sessions"]
                and all(heldout["results"][s][TARGETS[0]]["research_accuracy_gate_pass"] is True
                        and heldout["results"][s][TARGETS[1]]["status"]=="EVALUATED" for s in SYMBOLS))
        record("heldout_accuracy",holdout_ok)
    if dataset is None or walk is None:
        missing("walk_forward_accuracy")
    else:
        def walk_ok():
            splits=dataset["splits"]
            plan=fold_plan(splits["train"]["sessions"]+splits["calibration"]["sessions"])
            folds=walk["folds"]
            return (walk["contract"]=="iv-ai-development-walk-forward-v1"
                and walk["activation_allowed"] is False and walk["outer_test_rows_used"]==0
                and walk["development_sha256"]==digest({"train":splits["train"],
                    "calibration":splits["calibration"],"label_policy":dataset["label_policy"]})
                and len(plan)>=2 and len(folds)==len(plan)
                and all(f["plan"]==expected and f["status"]=="EVALUATED"
                    and all(f["results"][s][TARGETS[0]]["research_accuracy_gate_pass"] is True
                            for s in SYMBOLS) for f,expected in zip(folds,plan)))
        record("walk_forward_accuracy",walk_ok)
    return {"contract":"iv-ai-production-readiness-inventory-v1",
            "artifact_hashes":{k:digest(value) if value is not None else None for k,value in artifacts.items()},
            "offline_checks":checks,
            "offline_supplied_evidence_pass":all(v["status"]=="PASS" for v in checks.values()),
            "production_blockers":list(REQUIRED_LIVE_EVIDENCE),
            "source_authenticity_verified":False,"production_ready":False,
            "activation_allowed":False,"signals_allowed":False,"orders_allowed":False,
            "limitations":["Supplied artifacts are not independently authenticated",
                "Synthetic fixtures and offline gate results do not establish live accuracy",
                "Post-admission shadow predictions cannot veto existing alerts"]}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    for name in ("dataset","models","frozen","heldout","walk"):
        parser.add_argument("--"+name)
    parser.add_argument("--output",required=True)
    args=parser.parse_args()
    result=readiness(read_dataset(args.dataset) if args.dataset else None,
        *(load_artifact(getattr(args,k)) if getattr(args,k) else None
          for k in ("models","frozen","heldout","walk")))
    _save(args.output,result)


if __name__=="__main__":
    main()
