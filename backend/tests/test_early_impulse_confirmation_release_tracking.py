"""Observed-order release timing tests; no trade or live qualification claim."""
from types import SimpleNamespace
from app.scanner.early_impulse_option_release_tracker import OptionReleaseTracker, NS
from impulse_test_support import SOURCE_NS

def future(t,price,source=None):
    return SimpleNamespace(received_at_monotonic_ns=t*NS,
        exchange_timestamp_ns=SOURCE_NS+(t if source is None else source)*NS,ltp=price)

def frame(start,end,buys=(),sells=(),neutral=()):
    return dict(state="DIRECTIONAL",direction="BUY" if buys else "SELL",
        common_source_interval=[SOURCE_NS+start*NS,SOURCE_NS+end*NS],
        buy_strikes=list(buys),sell_strikes=list(sells),neutral_strikes=list(neutral))

def test_comparable_strike_migration_requires_same_coverage_and_nonoverlap():
    tracker=OptionReleaseTracker("NIFTY")
    tracker.observe_breadth(frame(1,3,(24950,25000,25050),neutral=(25100,)),4*NS)
    tracker.observe_breadth(frame(3,5,(25000,25050,25100),neutral=(24950,)),6*NS)
    m=tracker.snapshot()["migration"]
    assert m["state"]=="COMPARABLE" and m["directional_shift_points"]==50
    tracker.observe_breadth(frame(3,5,(25000,25050,25100),neutral=(24950,)),7*NS)
    assert tracker.snapshot()["migration"]["state"]=="NO_NEW_SOURCE_FRAME"
    tracker.observe_breadth(frame(5,8,(25000,25050,25100)),9*NS)
    assert tracker.snapshot()["migration"]["state"]=="BASELINE"

def test_option_release_matches_only_later_futures_observation_and_not_duplicate_episode():
    tracker=OptionReleaseTracker("NIFTY")
    tracker.observe_future(future(2,25000))
    tracker.observe_breadth(frame(1,3,(24950,25000,25050)),4*NS)
    assert tracker.snapshot()["pending"]
    tracker.observe_future(future(5,25020,source=3)) # no future-source progress beyond options interval
    assert tracker.snapshot()["pending"]
    tracker.observe_future(future(6,25010))
    r=tracker.snapshot()
    assert r["options_to_futures"]["matched"]==1
    assert r["last_response"]["elapsed_seconds"]==2
    tracker.observe_breadth(frame(5,7,(24950,25000,25050)),8*NS)
    assert not tracker.snapshot()["pending"]

def test_mirrored_sell_and_opposite_response():
    tracker=OptionReleaseTracker("BANKNIFTY")
    tracker.observe_future(future(2,64000))
    tracker.observe_breadth(frame(1,3,sells=(63900,64000,64100)),4*NS)
    tracker.observe_future(future(5,64020))
    assert tracker.snapshot()["options_to_futures"]["opposite"]==1
    tracker.observe_breadth({"state":"MIXED"},6*NS)
    tracker.observe_future(future(7,64000))
    tracker.observe_breadth(frame(6,8,sells=(63900,64000,64100)),9*NS)
    tracker.observe_future(future(10,63980))
    assert tracker.snapshot()["options_to_futures"]["matched"]==1

def test_missing_contemporaneous_future_anchor_and_research_horizon():
    tracker=OptionReleaseTracker("NIFTY")
    tracker.observe_future(future(1,25000))
    tracker.observe_breadth(frame(2,3,(24950,25000,25050)),4*NS)
    assert not tracker.snapshot()["pending"]
    tracker.observe_future(future(5,25000))
    tracker.observe_breadth(frame(4,6,(24950,25000,25050)),7*NS)
    tracker.observe_future(future(188,25020))
    assert tracker.snapshot()["options_to_futures"]["unresolved"]==1
    tracker.reset()
    assert tracker.snapshot()["sampled_frames"]==0
    assert not tracker.snapshot()["pending"]
