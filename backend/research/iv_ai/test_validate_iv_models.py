"""Synthetic mechanics, not market accuracy."""
from copy import deepcopy
from datetime import date,timedelta
import unittest
from train_iv_models import fit
from test_train_iv_models import dataset
from validate_iv_models import calibrate,evaluate,compare_alerts


def extended():
    data=dataset()
    start=date.fromisoformat(data["splits"]["train"]["sessions"][-1])
    for name,offset,count in (("calibration",2,11),("test",14,10)):
        dates=[(start+timedelta(days=offset+i)).isoformat() for i in range(count)]
        rows=[]
        for day in dates:
            for old in data["splits"]["train"]["rows"][:12]:
                row=deepcopy(old)
                row.update(session=day,candidate_id=len(rows)+1,baseline_decision="ACCEPTED")
                row["correlation_group"]=f"{day}|{row['underlying']}|{row['candidate_id']}"
                rows.append(row)
        data["splits"][name]={"sessions":dates,"rows":rows}
    return data


class ValidationTests(unittest.TestCase):
    def test_frozen_calibration_independent_of_test_and_holdout_evaluation(self):
        data=extended()
        models=fit(data)
        frozen=calibrate(data,models)
        altered=deepcopy(data)
        altered["splits"]["test"]["rows"]="not accessed"
        self.assertEqual(frozen,calibrate(altered,models))
        self.assertEqual(frozen["test_rows_used"],0)
        self.assertFalse(frozen["activation_allowed"])
        report=evaluate(data,models,frozen)
        self.assertFalse(report["accuracy_certified"])
        for symbol in ("NIFTY","BANKNIFTY"):
            risk=report["results"][symbol]["early_adverse_target"]
            self.assertEqual(risk["status"],"EVALUATED")
            self.assertTrue(risk["alert_comparison"]["point_estimate_gate_pass"])
        altered=deepcopy(data)
        altered["splits"]["calibration"]["rows"][0]["targets"]["early_adverse_target"]=False
        with self.assertRaisesRegex(ValueError,"binding"):
            evaluate(altered,models,frozen)

    def test_reject_all_and_rejected_candidate_promotion_not_rewarded(self):
        rows=[]
        for i in range(40):
            rows.append({"baseline_decision":"ACCEPTED" if i<30 else "STORE_REJECTED",
                        "targets":{"early_adverse_target":i<10,"strong_move_target":i>=10}})
        result=compare_alerts(rows,[.9]*40,.1)
        self.assertFalse(result["point_estimate_gate_pass"])
        self.assertEqual(result["baseline"]["alerts"],30)
        self.assertEqual(result["retained"]["alerts"],0)
        result=compare_alerts(rows,[.9]*10+[.1]*30,.5)
        self.assertTrue(result["point_estimate_gate_pass"])
        self.assertEqual(result["retained"]["alerts"],20)


if __name__=="__main__":
    unittest.main()
