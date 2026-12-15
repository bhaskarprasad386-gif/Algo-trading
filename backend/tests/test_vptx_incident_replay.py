"""Incident comparison remains detached and bounded."""
import pytest
from app.scanner.vptx_incident_replay import bounded_calibration, replay
from tests.test_vptx_live_worker import NOW, row

def test_spread_cap_matches_production_calibration_formula():
    slow=[{"price":64400+i*1.2,"bid":64400+i*1.2-12.7,"ask":64400+i*1.2+12.7} for i in range(30)]
    c=bounded_calibration(slow,64416.4)
    assert c["unit"]==pytest.approx(2.4)
    assert c["spread_geometry_capped"]
    assert c["typical_spread"]==pytest.approx(25.4)

def test_flat_tape_comparison_no_signal_and_exact_denominator():
    rows=[row(NOW+i*500,64400,symbol="BANKNIFTY") for i in range(45)]
    r=replay(rows,"BANKNIFTY",NOW*1000000,(NOW+30000)*1000000,("baseline","spread_cap"))
    a,b=(r["policies"][n]["counts"] for n in ("baseline","spread_cap"))
    assert a["SELL:evaluations"]==b["SELL:evaluations"]>0
    assert not a.get("SELL:TRIGGERED") and not b.get("SELL:TRIGGERED")
    assert r["orders_enabled"] is r["external_notifications_sent"] is r["accepted_arrival_parity"] is False
