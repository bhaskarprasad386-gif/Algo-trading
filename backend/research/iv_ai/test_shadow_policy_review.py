"""Synthetic shadow review policy/identity mechanics."""
from copy import deepcopy
import unittest
from train_iv_models import NUMERIC,CATEGORICAL,TARGETS
from validate_iv_models import digest
from shadow_policy_review import review

CHART=("daily_high_distance_bps","daily_low_distance_bps","daily_close_distance_bps",
    "daily_range_position","daily_5_session_return_bps","weekly_high_distance_bps",
    "weekly_low_distance_bps","weekly_close_distance_bps","weekly_range_position",
    "weekly_close_return_bps","swing_high_distance_bps","swing_low_distance_bps",
    "nearest_support_distance_bps","nearest_resistance_distance_bps")


def fixture():
    day="2026-12-11"
    policy={"indices":{s:{"early_horizon":5,"strong_horizon":15,"adverse_bps":2,"strong_bps":8}
                        for s in ("NIFTY","BANKNIFTY")}}
    models={"contract":"iv-ai-research-models-v1","activation_allowed":False,"label_policy":policy}
    frozen={"contract":"iv-ai-calibrated-research-v1","activation_allowed":False,"models_sha256":digest(models),
            "selected":{s:{TARGETS[0]:{"selected":{"threshold":.5}}} for s in policy["indices"]}}
    events=[]
    rows=[]
    evidence=[]
    for eid,risk in ((1,.9),(2,.1),(3,None)):
        stamp=1796963400000000000+eid*1000000000
        base=dict.fromkeys(key for key in NUMERIC if key not in CHART)
        base.update(dict.fromkeys(CATEGORICAL))
        base.update(strategy="IV_VOLUME_MOMENTUM",direction="BULLISH",futures_evidence_status="ignored")
        chart=dict.fromkeys(CHART)
        chart.update(daily_high_distance_bps=5,weekly_high_distance_bps=10)
        ident={"underlying":"NIFTY","expiry":"2026-12-15","session_date":day,
               "source_ns":stamp,"decision_ns":stamp}
        candidate={"strategy":"IV_VOLUME_MOMENTUM","direction":"BULLISH","strike":25900.0}
        adverse=eid==1
        row={**candidate,"underlying":"NIFTY","expiry":"2026-12-15","decision":"ACCEPTED",
             "accepted_event_id":eid,"decision_ns":stamp,"reference_source_ns":stamp,
             "features":base,"chart_features":chart,"observations":15,
             "directional_labels":{"early_horizon_complete":True,"strong_horizon_complete":True,
                                   TARGETS[0]:adverse,TARGETS[1]:not adverse},
             "outcomes":{"5":{"source_ns":stamp+5,"mae_bps":3 if adverse else 1},
                         "15":{"source_ns":stamp+15,"mfe_bps":3 if adverse else 9}}}
        rows.append(row)
        events.append({**candidate,"id":eid,"underlying":"NIFTY","expiry":"2026-12-15","observed_at_ns":stamp})
        if risk is None:
            continue
        features={k:v for k,v in base.items() if k!="futures_evidence_status"}
        features.update(chart)
        pred={**ident,"contract":"iv-ai-shadow-result-v1","mode":"SHADOW_ONLY","signals_allowed":False,
              "activation_allowed":False,"model_id":digest(frozen),
              "setup_id":digest({**ident,"event_id":eid,**candidate}),
              "features_sha256":digest(features),"risk_threshold":.5,
              "probabilities":{TARGETS[0]:risk,TARGETS[1]:.99},
              "hypothetical_risk_veto":risk>.5}
        evidence.append({"event_id":eid,"baseline_decision":"ACCEPTED","features":features,
                         "prediction":pred,"publication_phase":"AFTER_DURABLE_ADMISSION",
                         "queue_delay_ns":100,"bridge_elapsed_ns":200})
    report={"contract":"iv-alert-decision-replay-v1","session_date":day,"events":events,"private_outbox_rows":3,
            "qualified_setup_research":{"contract":"iv-qualified-setup-research-v1",
              "feature_contract":"iv-accepted-signal-features-v1",
              "chart_feature_contract":"iv-daily-weekly-chart-features-v1",
              "directional_label_contract":"iv-directional-outcome-labels-v1",
              "directional_label_policy":policy,"rows":rows}}
    snap={"mode":"SHADOW_ONLY","signals_allowed":False,"activation_allowed":False,
          "model_id":digest(frozen),"recent_results":evidence}
    return report,snap,models,frozen


class ReviewTests(unittest.TestCase):
    def test_fallback_and_strong_move_never_override_risk(self):
        report,snap,models,frozen=fixture()
        result=review(report,[snap,snap],models,frozen)
        self.assertFalse(result["activation_allowed"])
        self.assertEqual([r["hypothetical_action"] for r in result["events"]],
                         ["HYPOTHETICAL_SUPPRESS","KEEP_NATIVE","NATIVE_FALLBACK"])
        self.assertEqual(result["results"]["NIFTY"]["missing_predictions"],1)
        self.assertEqual(result["results"]["NIFTY"]["complete_outcome_comparison"]["retained"]["alerts"],2)
        self.assertFalse(result["results"]["NIFTY"]["prepublication_timing_verified"])

    def test_wrong_setup_and_frozen_threshold_rejected(self):
        report,snap,models,frozen=fixture()
        for field,value in (("setup_id","0"*64),("decision_ns",1),("risk_threshold",.9)):
            bad=deepcopy(snap)
            bad["recent_results"][0]["prediction"][field]=value
            with self.assertRaisesRegex(ValueError,"mismatch"):
                review(report,[bad],models,frozen)
        bad=deepcopy(snap)
        bad["recent_results"][0]["bridge_elapsed_ns"]=300
        with self.assertRaisesRegex(ValueError,"duplicate"):
            review(report,[snap,bad],models,frozen)

    def test_censored_outcomes_not_counted_as_safe(self):
        report,snap,models,frozen=fixture()
        row=report["qualified_setup_research"]["rows"][2]
        row["observations"]=3
        row["directional_labels"].update(early_horizon_complete=False,strong_horizon_complete=False,
                                         early_adverse_target=None,strong_move_target=None)
        result=review(report,[snap],models,frozen)
        self.assertEqual(result["results"]["NIFTY"]["censored_outcomes"],1)
        self.assertEqual(result["results"]["NIFTY"]["complete_outcome_comparison"]["baseline"]["alerts"],2)


if __name__=="__main__":
    unittest.main()
