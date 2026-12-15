"""Synthetic readiness binding checks; no real readiness claim."""
import unittest
from copy import deepcopy
from train_iv_models import fit
from validate_iv_models import calibrate,evaluate
from test_validate_iv_models import extended
from production_readiness import readiness


class ReadinessTests(unittest.TestCase):
    def test_missing_evidence_never_authorizes(self):
        report=readiness()
        self.assertFalse(report["offline_supplied_evidence_pass"])
        self.assertFalse(report["production_ready"])
        self.assertFalse(report["activation_allowed"])
        self.assertTrue(all(v["status"]=="MISSING" for v in report["offline_checks"].values()))

    def test_binding_and_insufficient_statistical_coverage(self):
        data=extended()
        data["minimum_coverage_pass"]=True
        models=fit(data)
        frozen=calibrate(data,models)
        heldout=evaluate(data,models,frozen)
        report=readiness(data,models,frozen,heldout)
        self.assertEqual(report["offline_checks"]["training_binding"]["status"],"PASS")
        self.assertEqual(report["offline_checks"]["frozen_binding"]["status"],"PASS")
        self.assertEqual(report["offline_checks"]["heldout_accuracy"]["status"],"FAIL")
        self.assertFalse(report["activation_allowed"])
        bad=deepcopy(models)
        bad["training_sha256"]="0"*64
        self.assertEqual(readiness(data,bad,frozen)["offline_checks"]["training_binding"]["status"],"FAIL")
        self.assertEqual(readiness(data,bad,frozen)["offline_checks"]["frozen_binding"]["status"],"FAIL")


if __name__=="__main__":
    unittest.main()
