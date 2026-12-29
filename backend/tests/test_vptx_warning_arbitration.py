"""Price-structure notification arbitration: independent raw entry state."""
import pytest

from app.scanner.vptx_live_worker import LiveScanner, warning_delivery_reason


def candidate(direction="BUY", pattern="V_REVERSAL", status="ARMED", *,
              identity="one", price=100, invalidation=98, limit=104):
    anchor = {"invalidation_price": invalidation, "entry_limit": limit, "unit": 1}
    return {"direction": direction, "pattern": pattern, "status": status,
            "signal_id": identity, "price": price, "anchor": anchor,
            "micro_pivot": price, "entry_limit": limit,
            "invalidation_price": invalidation}


@pytest.mark.parametrize("direction", ["BUY", "SELL"])
def test_price_corridor_overlap_and_genuine_separation(direction):
    flip = 1 if direction == "BUY" else -1
    old = candidate(direction, invalidation=flip*98, limit=flip*104)["anchor"]
    nearby = candidate(direction, invalidation=flip*103, limit=flip*108)["anchor"]
    far = candidate(direction, invalidation=flip*110, limit=flip*116)["anchor"]
    assert warning_delivery_reason(nearby, old, False) == "OVERLAPPING_STRUCTURAL_EPISODE"
    assert warning_delivery_reason(far, old, False) == "NEW_STRUCTURAL_EPISODE"
    assert warning_delivery_reason(far, old, True) == "OPPOSING_STRUCTURE_ACTIVE"


def test_same_observation_patterns_group_but_overlapping_rearm_is_not_sent():
    s = LiveScanner()
    a = candidate(identity="a")
    b = candidate(pattern="COMPRESSION_REVERSAL", identity="b")
    s._notify_transitions("NIFTY", [a, b], set(), 1, 1, "event1")
    assert len(s.notification_events) == 2
    assert len({e["group_id"] for e in s.notification_events}) == 1
    c = candidate(identity="c", price=97, invalidation=95, limit=100)
    s._notify_transitions("NIFTY", [c], {"a", "b"}, 9999999, 2, "event2")
    assert c["warning_delivery_reason"] == "OVERLAPPING_STRUCTURAL_EPISODE"
    assert c["status"] == "ARMED" and len(s.notification_events) == 2


def test_opposite_warning_does_not_override_live_setup_but_entry_never_suppressed():
    s = LiveScanner()
    a = candidate(identity="a")
    s._notify_transitions("NIFTY", [a], set(), 1, 1, "event1")
    b = candidate("SELL", identity="b", invalidation=102, limit=96)
    s._notify_transitions("NIFTY", [a, b], {"a"}, 2, 2, "event2")
    assert b["warning_delivery_reason"] == "OPPOSING_STRUCTURE_ACTIVE"
    assert len(s.notification_events) == 1
    triggered = {**b, "status": "TRIGGERED", "signal_id": "entry"}
    s._notify_transitions("NIFTY", [a, triggered], {"a", "b"}, 3, 3, "event3")
    assert s.notification_events[-1]["status"] == "TRIGGERED"
    assert s.notification_events[-1]["direction"] == "SELL"
    assert s.notification_sequence == 2
    assert "BUY" not in s.warning_episodes["NIFTY"]


def test_favorable_exit_resets_episode_and_symbol_isolation():
    s = LiveScanner()
    a = candidate(identity="a")
    s._notify_transitions("NIFTY", [a], set(), 1, 1, "event1")
    s._notify_transitions("BANKNIFTY", [a.copy()], set(), 1, 1, "event1")
    s._notify_transitions("NIFTY", [{**a, "status": "EXPANSION", "price": 105}], {"a"}, 2, 2, "event2")
    b = candidate(identity="b")
    s._notify_transitions("NIFTY", [b], set(), 3, 3, "event3")
    assert b["warning_delivery_reason"] == "NEW_STRUCTURAL_EPISODE"
    s.reset("NIFTY")
    assert "NIFTY" not in s.warning_episodes and "BANKNIFTY" in s.warning_episodes


def test_simultaneous_conflicting_warnings_are_neutral_not_entries():
    s = LiveScanner()
    a = candidate(identity="a")
    b = candidate("SELL", identity="b", invalidation=102, limit=96)
    s._notify_transitions("NIFTY", [a, b], set(), 1, 1, "event1")
    assert a["warning_delivery_reason"] == b["warning_delivery_reason"] == "OPPOSING_STRUCTURE_ACTIVE"
    assert not s.notification_events


def test_suppressed_warning_pruned_from_recent_alerts():
    from collections import deque
    s = LiveScanner()
    a = candidate(identity="a")
    s.recent_alerts["NIFTY"] = deque([{"signal_id": "a"}])
    s._notify_transitions("NIFTY", [a], set(), 1, 1, "event1")
    assert len(s.recent_alerts["NIFTY"]) == 1

    c = candidate(identity="c", price=97, invalidation=95, limit=100)
    s.recent_alerts["NIFTY"].append({"signal_id": "c"})
    s._notify_transitions("NIFTY", [c], {"a"}, 2, 2, "event2")
    assert c["warning_delivery_reason"] == "OVERLAPPING_STRUCTURAL_EPISODE"
    assert [e["signal_id"] for e in s.recent_alerts["NIFTY"]] == ["a"]
