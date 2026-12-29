"""Entry-time cross-market diagnostics must not alter entry policy."""
import pytest

from app.scanner.vptx_cross_market_entry import aligned_entry_context, directional_entry_context
from app.scanner.vptx_live_worker import LiveScanner
from tests.test_vptx_early_entry import IMPULSE, replay_frame
from tests.test_vptx_live_worker import NOW, row, state


def tapes(side=1, spot_side=-1):
    fut = [row(NOW+i*500, 26000+side*i) for i in range(8)]
    spot = [row(NOW+i*500, 25900+spot_side*i, kind="index",
                session="provider:3:0:1") for i in range(8)]
    return fut, spot


@pytest.mark.parametrize("direction,side", [("BUY", 1), ("SELL", -1)])
@pytest.mark.parametrize("relative,expected", [(-1, "DIRECTIONAL_CONFLICT"),
    (1, "DIRECTIONAL_AGREEMENT"), (0, "SPOT_NEUTRAL")])
def test_cross_market_mirrored_direction(direction, side, relative, expected):
    fut, spot = tapes(side, side*relative)
    context = aligned_entry_context(fut, spot)
    assert context["quality"] == "CAUSAL_ASOF"
    assert directional_entry_context(context, direction, 1)["classification"] == expected
    assert context["basis_change"] == context["futures_change"] - context["spot_change"]


def test_future_source_spot_excluded_and_nonmonotone_source_order():
    fut, spot = tapes()
    future = row(NOW+5000, 27000, kind="index", session="provider:3:0:1")
    # Canonical receipt order need not follow source order.
    context = aligned_entry_context(fut, spot[:5]+[spot[6], spot[5], spot[7], future])
    assert context["spot_change"] == -7
    assert context["spot_end_ns"] == fut[-1]["timestamp_ns"]


def test_missing_window_not_conflict_and_epoch_mismatch():
    fut, spot = tapes()
    for sample, quality in (([], "SPOT_UNAVAILABLE"),
                            (spot[:1], "SPOT_WINDOW_UNAVAILABLE"),
                            (spot[1:], "SPOT_WINDOW_UNAVAILABLE")):
        audit = directional_entry_context(aligned_entry_context(fut, sample), "BUY", 1)
        assert audit["quality"] == quality
        assert audit["classification"] == "UNAVAILABLE"
    wrong = [{**r, "session": "other:3:0:1"} for r in spot]
    assert aligned_entry_context(fut, wrong)["quality"] == "PROVIDER_EPOCH_MISMATCH"


def test_entry_cross_market_snapshot_survives_spot_only_update():
    scanner = LiveScanner()
    f, now = replay_frame(IMPULSE)
    scanner.step(f, now)
    f, now = replay_frame(IMPULSE+[IMPULSE[-1]+i for i in (.4,.8,1.2)])
    result = state(scanner.step(f, now))
    c = next(c for c in result["candidates"]
             if c["pattern"] == "V_REVERSAL" and c["direction"] == "BUY")
    assert c["status"] == "TRIGGERED"
    audit = dict(c["entry_cross_market"])
    assert audit["quality"] == "CAUSAL_ASOF"
    event = next(e for e in result["recent_alerts"] if e["signal_id"] == c["signal_id"])
    assert event["entry_cross_market"] == audit
    f["tapes"]["NIFTY"]["index"].append(row(now+500, 26000, kind="index",
        session="provider:3:0:1"))
    later = state(scanner.step(f, now+500))
    again = next(x for x in later["candidates"] if x["signal_id"] == c["signal_id"])
    assert again["entry_cross_market"] == audit


def test_spot_confirmation_vetoes_triggered_entry_on_directional_conflict():
    scanner = LiveScanner(spot_confirmation=True)
    f, now = replay_frame(IMPULSE)
    scanner.step(f, now)

    # Futures bounces (+1.2 pts over last 3 ticks), but Spot keeps falling (-10 pts) -> DIRECTIONAL_CONFLICT.
    prices = IMPULSE + [IMPULSE[-1] + i for i in (.4, .8, 1.2)]
    f2, now2 = replay_frame(prices)
    spot_base = f2["tapes"]["NIFTY"]["index"][-8]["price"]
    for idx, r in enumerate(f2["tapes"]["NIFTY"]["index"][-7:]):
        r["price"] = spot_base - (idx + 1) * 1.5

    result = state(scanner.step(f2, now2))
    c = next(c for c in result["candidates"]
             if c["pattern"] == "V_REVERSAL" and c["direction"] == "BUY")
    assert c["status"] == "ARMED"
    assert c["trigger_ready"] is False
    assert c["lifecycle_reason"] == "SPOT_DIRECTIONAL_CONFLICT"
    assert c["entry_cross_market"]["classification"] == "DIRECTIONAL_CONFLICT"
    assert not any(e["status"] == "TRIGGERED" and e["pattern"] == "V_REVERSAL"
                   for e in result["recent_alerts"])
