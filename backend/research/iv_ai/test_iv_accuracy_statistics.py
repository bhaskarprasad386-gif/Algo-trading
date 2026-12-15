"""Synthetic statistical and walk-forward mechanics, not real accuracy."""
from datetime import date,timedelta
import unittest
from iv_accuracy_statistics import uncertainty
from walk_forward_iv_models import fold_plan


def fixture(days=24):
    sessions=[(date(2026,1,1)+timedelta(days=i)).isoformat() for i in range(days)]
    rows=[]
    risks=[]
    for day in sessions:
        for i in range(6):
            rows.append({"session":day,"baseline_decision":"ACCEPTED",
                         "targets":{"early_adverse_target":i<2,"strong_move_target":i>=2}})
            risks.append(.9 if i<2 else .1)
    return rows,risks,sessions


class AccuracyTests(unittest.TestCase):
    def test_paired_consistent_reduction_and_reject_all(self):
        rows,risks,sessions=fixture()
        result=uncertainty(rows,risks,.5,sessions)
        self.assertTrue(result["statistical_gate_pass"])
        self.assertEqual(result["valid_draws"],2000)
        self.assertAlmostEqual(result["intervals"]["adverse_rate_reduction"]["lower"],1/3)
        self.assertFalse(uncertainty(rows,[.9]*len(rows),.5,sessions)["statistical_gate_pass"])
        self.assertFalse(uncertainty(rows,[.1]*len(rows),.5,sessions)["statistical_gate_pass"])

    def test_insufficient_sessions_and_concentrated_benefit(self):
        rows,risks,sessions=fixture(10)
        self.assertEqual(uncertainty(rows,risks,.5,sessions)["status"],
                         "INSUFFICIENT_BASELINE_SESSION_COVERAGE")
        rows,risks,sessions=fixture()
        risks=[p if i<6 else .1 for i,p in enumerate(risks)]
        self.assertFalse(uncertainty(rows,risks,.5,sessions)["statistical_gate_pass"])

    def test_walk_forward_fixed_nonoverlapping_test_and_embargo(self):
        days=[(date(2026,1,1)+timedelta(days=i)).isoformat() for i in range(103)]
        plan=fold_plan(days)
        self.assertEqual(len(plan),3)
        previous=set()
        for fold in plan:
            self.assertTrue(fold["train"][-1]<fold["embargo"][0]<fold["calibration"][0])
            self.assertTrue(fold["calibration"][-1]<fold["embargo"][1]<fold["test"][0])
            self.assertFalse(previous.intersection(fold["test"]))
            previous.update(fold["test"])
        self.assertEqual(len(plan[0]["train"]),30)
        self.assertEqual(len(plan[1]["train"]),50)


if __name__=="__main__":
    unittest.main()
