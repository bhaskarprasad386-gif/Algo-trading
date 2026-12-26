"""Regression guards for isolated publication and per-arrival causal calculation."""
from copy import deepcopy
from types import SimpleNamespace

import pytest

from app.scanner import vptx_live_mailbox as mailbox
from app.scanner import vptx_live_worker as worker
from app.scanner.vptx_replay import semantic_result
from benchmarks.benchmark_vptx_publisher import frame, advance, baseline
from benchmarks.benchmark_vptx_incremental import make_frames
from tests.test_vptx_shadow import sequence
from tests.test_vptx_runtime_reliability import ring_frame

HEADER = {"version": 1, "source": mailbox.SOURCE, "enabled": True, "generation": "test:1",
          "published_at_ms": 1796619600000, "journal_path": None}


def test_publisher_incremental_wire_parity_and_bounded_reuse(monkeypatch):
    snapshot = frame()
    encoder = mailbox.TapeFrameEncoder()
    compact = mailbox._compact
    calls = []

    def count(record):
        calls.append(id(record))
        return compact(record)

    monkeypatch.setattr(mailbox, "_compact", count)
    def encode():
        return encoder.encode(snapshot, encoder.signature_for(snapshot), HEADER)

    fresh = encode()
    assert len(calls) == 2048
    assert len(encoder.records) == 2048
    monkeypatch.setattr(mailbox, "_compact", compact)
    assert fresh == baseline(snapshot, HEADER)
    monkeypatch.setattr(mailbox, "_compact", count)
    calls.clear()
    assert encode() == fresh
    assert calls == []
    advance(snapshot, 0)
    encoded = encode()
    assert len(calls) == 4
    assert len(encoder.records) == 2048
    # Same ordinal and source time can still carry a revised immutable record.
    lane = ("NIFTY", "future")
    n, old = snapshot["arrivals"][lane][-1]
    revised = SimpleNamespace(**{**vars(old), "ltp": 25003.5, "ask_qty": None})
    snapshot["arrivals"][lane][-1] = (n, revised)
    snapshot["tapes"][lane][-1] = revised
    calls.clear()
    revised_payload = encode()
    assert revised_payload != encoded and len(calls) == 1
    monkeypatch.setattr(mailbox, "_compact", compact)
    assert revised_payload == baseline(snapshot, HEADER)
    # Generation rollover releases obsolete references.
    snapshot.update(generation=2, tapes={}, arrivals={})
    assert encode() == baseline(snapshot, HEADER)
    assert not encoder.records


def test_failed_publication_can_retry_without_reencoding(tmp_path, monkeypatch):
    snapshot = frame()
    runner = SimpleNamespace(strategy_tape_snapshot=lambda: snapshot)
    publisher = mailbox.SharedTapePublisher(runner, tmp_path / "feed.json")
    original = mailbox.write_encoded_snapshot
    monkeypatch.setattr(mailbox, "write_encoded_snapshot",
                        lambda *args, **kwargs: (_ for _ in ()).throw(OSError("disk fault")))
    with pytest.raises(OSError):
        publisher.publish_once()
    assert publisher._last_signature is None
    monkeypatch.setattr(mailbox, "write_encoded_snapshot", original)
    monkeypatch.setattr(mailbox, "_compact",
                        lambda *args: pytest.fail("unchanged records re-encoded"))
    assert publisher.publish_once()
    assert mailbox.read_snapshot(publisher.path, max_bytes=mailbox.MAX_FEED_BYTES)["arrivals"]["NIFTY"]["future"][-1]["ordinal"] == 512


def test_projection_once_per_symbol_burst_without_skipping_arrivals(monkeypatch):
    warm, burst = make_frames()
    fast, old = worker.LiveScanner(), worker.LiveScanner(eager_projection=True)
    fast.step(warm, warm["published_at_ms"])
    old.step(warm, warm["published_at_ms"])
    previous = dict(fast.evaluations)
    calls = []
    original = fast._features
    def projection(*args):
        calls.append(1)
        return original(*args)
    monkeypatch.setattr(fast, "_features", projection)
    out = fast.step(burst, burst["published_at_ms"])
    assert semantic_result(out) == semantic_result(old.step(burst, burst["published_at_ms"]))
    assert len(calls) == 2
    assert all(fast.evaluations[s] - previous[s] == 1024 for s in previous)
    fast.step(burst, burst["published_at_ms"] + 600000)
    assert len(calls) == 2


@pytest.mark.parametrize("sign", [1, -1])
def test_eager_and_deferred_match_early_transitions_in_one_frame(sign):
    a, b = worker.LiveScanner(), worker.LiveScanner(eager_projection=True)
    prices = sequence(sign, (4, 6, 8))
    for p in (prices[0], prices[-1]):
        f, now = ring_frame(p)
        f["published_at_ms"] = now+600000
        out = a.step(deepcopy(f), now + 600000)
        old = b.step(deepcopy(f), now + 600000)
        assert semantic_result(out) == semantic_result(old)
    assert any(event["status"] == "TRIGGERED" for event in out["notification_stream"]["events"])
