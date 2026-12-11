"""Synthetic resident inference parity and identity checks only."""
from copy import deepcopy
from datetime import datetime
from zoneinfo import ZoneInfo
import unittest
from unittest.mock import patch

from train_iv_models import fit,TARGETS
from validate_iv_models import calibrate,_raw,_apply
from test_validate_iv_models import extended
from shadow_iv_worker import ShadowPredictor,digest
from shadow_service import build_service


class ShadowTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.data=extended()
        cls.models=fit(cls.data)
        cls.frozen=calibrate(cls.data,cls.models)
        cls.worker=ShadowPredictor(cls.models,cls.frozen)

    def request(self,symbol):
        row=next(r for r in self.data["splits"]["test"]["rows"] if r["underlying"]==symbol)
        day=row["session"]
        stamp=int(datetime.fromisoformat(day+"T10:00:00").replace(tzinfo=ZoneInfo("Asia/Kolkata")).timestamp())*10**9
        return {"contract":"iv-ai-shadow-request-v1","underlying":symbol,"expiry":"2026-12-29",
                "session_date":day,"setup_id":"a"*64,"source_ns":stamp-10**9,
                "decision_ns":stamp,"features":row["features"],"features_sha256":digest(row["features"])}

    def test_resident_prediction_matches_offline_calibration_and_never_authorizes(self):
        for symbol in ("NIFTY","BANKNIFTY"):
            request=self.request(symbol)
            result=self.worker.predict(request)
            self.assertEqual(result,self.worker.predict(request))
            self.assertFalse(result["signals_allowed"])
            self.assertFalse(result["activation_allowed"])
            self.assertEqual(result["setup_id"],request["setup_id"])
            self.assertEqual(result["features_sha256"],request["features_sha256"])
            for target in TARGETS:
                spec=self.frozen["selected"][symbol][target]["selected"]
                expected=_apply(_raw(self.models["models"][symbol][target],spec["method"],[request]),
                                spec["calibrator"])[0]
                self.assertAlmostEqual(result["probabilities"][target],float(expected),places=12)

    def test_bad_identity_feature_digest_and_model_binding(self):
        request=self.request("NIFTY")
        for key,value in (("source_ns",request["decision_ns"]+1),("setup_id","bad"),
                          ("features_sha256","0"*64),("underlying","OTHER")):
            with self.assertRaises(ValueError):
                self.worker.predict({**request,key:value})
        bad=deepcopy(self.frozen)
        bad["models_sha256"]="0"*64
        with self.assertRaisesRegex(ValueError,"binding"):
            ShadowPredictor(self.models,bad)

    def test_service_disabled_by_default(self):
        with patch.dict("os.environ",{},clear=True):
            with self.assertRaisesRegex(ValueError,"disabled"):
                build_service()


if __name__=="__main__":
    unittest.main()
