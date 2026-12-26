from copy import deepcopy

import pytest

from app.scanner.vptx_adaptive_geometry import calibrate_geometry, recent_swing_reference
from app.scanner.vptx_live_worker import LiveScanner
from tests.test_vptx_early_entry import IMPULSE, replay_frame
from tests.test_vptx_live_worker import NOW, state


def tape(prices, spread=.1):
    return [{"price": p, "bid": p-spread/2, "ask": p+spread/2} for p in prices]


def test_quote_only_updates_do_not_shrink_noise_unit():
    prices = [25000+i*.5 for i in range(10)]
    ordinary = calibrate_geometry(tape(prices), prices[-1])
    repeated = calibrate_geometry(tape([p for p in prices for _ in range(3)]), prices[-1])
    assert ordinary["unit"] == repeated["unit"] == .5
    assert repeated["movement_intervals"] == ordinary["movement_intervals"] == 9
    assert repeated["reference_intervals"] > ordinary["reference_intervals"]


def test_robust_step_scale_and_regime_change_margin_not_data_acceptance():
    trending = calibrate_geometry(tape([25000+i*.5 for i in range(30)]), 25015)
    choppy = calibrate_geometry(tape([25000+(i%2)*.5 for i in range(30)]), 25000)
    assert trending["regime"] == "DIRECTIONAL"
    assert choppy["regime"] == "CHOPPY"
    assert choppy["unit"] == trending["unit"]
    assert choppy["pivot_margin"] > trending["pivot_margin"]
    big = calibrate_geometry(tape([60000+i*2 for i in range(30)]), 60058)
    assert big["unit"] == 2
    noisy = [25000+i*.5 for i in range(30)]
    noisy[15] += 100
    assert calibrate_geometry(tape(noisy), noisy[-1])["unit"] == .5


def test_swing_local_retest_not_old_global_low():
    # The ancient low at 90 must not hide the recent 100 trough and rebound.
    points = [90, 96, 104, 105, 103, 100, 102, 104, 103]
    assert recent_swing_reference(points, 100.1, 1) == 100
    assert recent_swing_reference([110,109,108,107,106], 106, 1) is None
    assert recent_swing_reference([104,103,100,100,100,104,103], 100.1, 1) == 100


@pytest.mark.parametrize("direction,sign", [("BUY", 1), ("SELL", -1)])
def test_geometry_frozen_at_arm_and_first_strong_shift(direction, sign):
    s=LiveScanner()
    prices=[p if sign==1 else 50000-p for p in IMPULSE]
    f, now=replay_frame(prices)
    def candidate(result):
        return next(c for c in state(result)["candidates"]
                    if c["pattern"]=="V_REVERSAL" and c["direction"]==direction)
    arm=candidate(s.step(f,now))
    assert arm["status"]=="ARMED"
    calibration=deepcopy(arm["anchor"]["calibration"])
    margin=arm["pivot_margin"]
    f,now=replay_frame(prices+[prices[-1]+sign*.6])
    rows=f["tapes"]["NIFTY"]["future"]
    rows[-1]["volume"]=rows[-2]["volume"]+200
    f["published_at_ms"] = now+180000
    entry=candidate(s.step(f,now+180000))
    assert entry["status"]=="TRIGGERED"
    assert entry["pivot_margin"]==margin
    assert entry["anchor"]["calibration"]==calibration
    assert entry["entry_limit"]==arm["entry_limit"]
