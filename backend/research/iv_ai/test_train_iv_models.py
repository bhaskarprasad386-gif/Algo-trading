"""Synthetic mechanics only; never used as evidence of trading accuracy."""
import copy
import unittest
from datetime import date, timedelta
import numpy as np
import lightgbm as lgb
from train_iv_models import fit, validate_train, encode, NUMERIC, CATEGORICAL, FEATURE_NAMES


def dataset():
    dates=[(date(2026,1,1)+timedelta(days=i)).isoformat() for i in range(36)]
    rows=[]
    for day in dates[:30]:
        for symbol in ("NIFTY","BANKNIFTY"):
            for i in range(6):
                f=dict.fromkeys(NUMERIC)
                f.update(dict.fromkeys(CATEGORICAL))
                f.update(strategy="IV_VOLUME_MOMENTUM",direction="BULLISH",
                         iv_change_points=float(i),volume_ratio=1.0+i,
                         daily_high_distance_bps=5.0,weekly_high_distance_bps=10.0)
                rows.append({"underlying":symbol,"session":day,"candidate_id":len(rows)+1,
                    "correlation_group":f"{day}|{symbol}|{i+1}","sample_weight":1.0,
                    "features":f,"targets":{"early_adverse_target":i<3,"strong_move_target":i>=3}})
    return {"contract":"iv-chronological-training-dataset-v1","feature_names":FEATURE_NAMES,
            "label_policy":{"contract":"synthetic-test-only"},
            "splits":{"train":{"sessions":dates[:30],"rows":rows},
                      "calibration":{"sessions":dates[31:33],"rows":"must not access"},
                      "test":{"sessions":dates[34:],"rows":"must not access"}}}


class TrainingTests(unittest.TestCase):
    def test_real_training_and_serializable_predictions(self):
        data=dataset()
        first=fit(data)
        self.assertFalse(first["activation_allowed"])
        self.assertEqual(first["test_rows_used"],0)
        self.assertEqual(first["calibration_rows_used"],0)
        self.assertEqual(set(first["models"]),{"NIFTY","BANKNIFTY"})
        x=np.asarray([encode(data["splits"]["train"]["rows"][0]["features"])])
        for models in first["models"].values():
            for model in models.values():
                booster=lgb.Booster(model_str=model["lightgbm"]["model_text"])
                p=float(booster.predict(x,num_threads=1)[0])
                self.assertTrue(0<=p<=1)
                lr=model["logistic"]
                dense=np.where(np.isnan(x),lr["impute"],x)
                logit=((dense-lr["mean"])/lr["scale"])@np.asarray(lr["coef"])+lr["intercept"]
                self.assertTrue(np.isfinite(logit).all())
        data["splits"]["test"]["rows"]={"unseen":"changed"}
        data["splits"]["calibration"]["rows"]=None
        second=fit(data)
        self.assertEqual(first["training_sha256"],second["training_sha256"])
        self.assertEqual(first["models"],second["models"])

    def test_reject_leakage_and_insufficient_coverage(self):
        data=dataset()
        data["splits"]["train"]["rows"][0]["features"]["target"]=1
        with self.assertRaisesRegex(ValueError,"feature contract"):
            validate_train(data)
        data=dataset()
        data["splits"]["train"]["rows"][0]["sample_weight"]=0.5
        with self.assertRaisesRegex(ValueError,"weights"):
            validate_train(data)
        data=dataset()
        data["splits"]["train"]["rows"]=data["splits"]["train"]["rows"][:12]
        with self.assertRaisesRegex(ValueError,"coverage"):
            validate_train(data)
        data=dataset()
        data["splits"]["calibration"]["sessions"][0]=data["splits"]["train"]["sessions"][-1]
        with self.assertRaisesRegex(ValueError,"overlap"):
            validate_train(data)


if __name__=="__main__":
    unittest.main()
