from dataclasses import replace
from types import SimpleNamespace

import pytest

from app.market_data.shared_index_external_projection import ProjectionSnapshot
from app.market_data.shared_index_process_snapshot import FeedSnapshotUnavailable
from app.scanner import external_scanner_attachment as module
from app.scanner.external_spot_future_projection import CONTRACT
from tests.test_iv_external_feed_frame import frame


def setup(monkeypatch):
    first = replace(frame(), replay_manifest={"stream_id": "a"*32, "committed_sequence": 9})
    rows = {}
    for d in first.descriptors:
        if d.instrument_type in ("index", "future"):
            lane = f"{d.underlying}:{d.instrument_type}"
            rows[lane] = {"rows": [{"key": "retired", "expiry": d.expiry, "journal_sequence": 1},
                                    {"key": d.key.value, "expiry": d.expiry, "journal_sequence": 9,
                                     "canonical_ns": 1}]}
    data = SimpleNamespace(frame=first, projection=ProjectionSnapshot(
        CONTRACT, "a"*32, 9, 100, {"last_sequence": 9, "receipt_only": True, "lanes": rows}))
    monkeypatch.setattr(module, "read_feed_process_snapshot", lambda _: data.frame)
    monkeypatch.setattr(module, "read_projection_snapshot", lambda *a, **k: data.projection)
    return data, module.ScannerShadowAttachmentReader("/unused-feed", "/unused-db")


def test_shadow_attachment_filters_retired_contracts_without_age_rejection(monkeypatch):
    data, guard = setup(monkeypatch)
    ticket = guard.begin("NIFTY")
    assert all(len(rows) == 1 and rows[0]["canonical_ns"] == 1 for _, rows in ticket.rows)
    assert ticket.authorizes_signals is ticket.generation_membership_proven is False
    assert guard.complete(ticket)
    assert not guard.complete(ticket)


def test_contract_rotation_fences_affected_symbol_only(monkeypatch):
    data, guard = setup(monkeypatch)
    nifty, bank = guard.begin("NIFTY"), guard.begin("BANKNIFTY")
    descriptors = tuple(replace(d, expiry="2027-01-26") if d.underlying == "NIFTY"
                        and d.instrument_type == "future" else d for d in data.frame.descriptors)
    data.frame = replace(data.frame, descriptors=descriptors, sequence=11, capture_monotonic_ns=1100)
    assert not guard.complete(nifty)
    assert guard.complete(bank)
    assert "NIFTY:future" in guard.begin("NIFTY").missing_lanes


def test_owner_generation_and_unaligned_prefix_revoke(monkeypatch):
    data, guard = setup(monkeypatch)
    a = guard.begin("NIFTY")
    data.frame = replace(data.frame, run_generation=6, sequence=11, capture_monotonic_ns=1100)
    assert not guard.complete(a)
    a = guard.begin("NIFTY")
    data.projection = replace(data.projection, sequence=8)
    with pytest.raises(FeedSnapshotUnavailable, match="cursor"):
        guard.begin("BANKNIFTY")
    assert not guard.complete(a)
