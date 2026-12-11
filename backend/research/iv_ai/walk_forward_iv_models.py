"""Fixed expanding-window offline walk-forward research, not activation.

Uses a supplied chronological dataset's development partitions only. Never
reads its final test rows. A fold is fitted and calibrated exclusively from
earlier supplied sessions, with fixed embargoes, then evaluated on a disjoint
later block. No adaptive retry/retuning from fold outcomes.
"""
import argparse
from train_iv_models import fit,read_dataset,validate_train,SYMBOLS,TARGETS
from validate_iv_models import calibrate,evaluate,_partition,_save,digest

TRAIN_MIN=30
CAL_SESSIONS=11
TEST_SESSIONS=20
EMBARGO=1
MAX_FOLDS=8


def fold_plan(sessions):
    if sessions!=sorted(set(sessions)):
        raise ValueError("nonchronological development sessions")
    first=TRAIN_MIN+EMBARGO+CAL_SESSIONS+EMBARGO
    folds=[]
    for start in range(first,len(sessions)-TEST_SESSIONS+1,TEST_SESSIONS):
        cal_end=start-EMBARGO
        cal_start=cal_end-CAL_SESSIONS
        train_end=cal_start-EMBARGO
        folds.append({"train":sessions[:train_end],"calibration":sessions[cal_start:cal_end],
                      "test":sessions[start:start+TEST_SESSIONS],
                      "embargo":[sessions[train_end],sessions[cal_end]]})
        if len(folds)==MAX_FOLDS:
            break
    return folds


def walk_forward(dataset):
    validate_train(dataset)
    # Development only: the outer held-out test remains untouched.
    splits=dataset["splits"]
    rows=[*_partition(dataset,"train"),*_partition(dataset,"calibration")]
    dates=splits["train"]["sessions"]+splits["calibration"]["sessions"]
    plan=fold_plan(dates)
    if len(plan)<2:
        raise ValueError("need at least two complete development walk-forward folds")
    by_day={d:[] for d in dates}
    for row in rows:
        by_day[row["session"]].append(row)
    results=[]
    for i,spec in enumerate(plan,1):
        fold={**dataset,"splits":{name:{"sessions":spec[name],
              "rows":[row for day in spec[name] for row in by_day[day]]}
              for name in ("train","calibration","test")}}
        try:
            models=fit(fold)
            frozen=calibrate(fold,models)
            report=evaluate(fold,models,frozen)
        except ValueError as exc:
            # Coverage gaps are recorded, never skipped or substituted.
            results.append({"fold":i,"plan":spec,"status":"BLOCKED","reason":str(exc)})
            continue
        results.append({"fold":i,"plan":spec,"status":"EVALUATED",
                        "results":report["results"],"model_hash":digest(models),
                        "frozen_hash":digest(frozen)})
    by_symbol={}
    for symbol in SYMBOLS:
        passed=sum(r["status"]=="EVALUATED" and
                   r["results"][symbol][TARGETS[0]].get("research_accuracy_gate_pass") is True
                   for r in results)
        by_symbol[symbol]={"folds_passed":passed,"folds_total":len(results),
                           "all_folds_pass":passed==len(results)}
    return {"contract":"iv-ai-development-walk-forward-v1","activation_allowed":False,
            "accuracy_certified":False,"outer_test_rows_used":0,
            "development_sha256":digest({"train":splits["train"],"calibration":splits["calibration"],
                                         "label_policy":dataset["label_policy"]}),
            "folds":results,"summary":by_symbol,
            "limitations":["Fixed folds of supplied development sessions, not exchange-calendar certification",
                "No reconstruction of altered alert lifecycle or unqualified missed moves",
                "Per-fold intervals are diagnostics, not simultaneous across folds"]}


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset")
    parser.add_argument("--output",required=True)
    args=parser.parse_args()
    _save(args.output,walk_forward(read_dataset(args.dataset)))


if __name__=="__main__":
    main()
