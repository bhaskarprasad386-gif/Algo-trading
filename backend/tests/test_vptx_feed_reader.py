"""Exact-byte idle reuse: no age filtering or missed causal transitions."""
from copy import deepcopy
import json

import pytest

from app.scanner.vptx_feed_reader import FeedSnapshotReader
from app.scanner.vptx_live_mailbox import MAX_FEED_BYTES, read_snapshot
from app.scanner.vptx_live_worker import LiveScanner, WorkerRuntime
from app.scanner.vptx_replay import semantic_result
from benchmarks.benchmark_vptx_incremental import make_frames
from tests.test_vptx_early_entry import IMPULSE
from tests.test_vptx_runtime_reliability import ring_frame

def encode(frame):
    # Exact compact publisher layout, including journal path before payload.
    header = {k: frame.get(k) for k in (
        "version", "source", "enabled", "generation", "published_at_ms", "journal_path")}
    return json.dumps({**header, "tapes": frame["tapes"], "arrivals": frame["arrivals"]},
                      separators=(",", ":"), allow_nan=False).encode()


def test_heartbeat_reuses_only_exact_body_and_preserves_metadata():
    f, _ = make_frames()
    reader = FeedSnapshotReader()
    raw = encode(f)
    first, unchanged = reader.decode(raw)
    assert not unchanged and first == json.loads(raw)
    same, unchanged = reader.decode(raw)
    assert unchanged and same is first
    f["published_at_ms"] += 1000
    heartbeat, unchanged = reader.decode(encode(f))
    assert unchanged and heartbeat == json.loads(encode(f))
    assert heartbeat["tapes"] is first["tapes"]
    assert heartbeat["published_at_ms"] == f["published_at_ms"]
    # Same ordinal and timestamp, changed quote field: not an idle frame.
    f["tapes"]["NIFTY"]["future"][0]["bid"] = None
    modified, unchanged = reader.decode(encode(f))
    assert not unchanged and modified["tapes"]["NIFTY"]["future"][0]["bid"] is None
    for key, value in (("generation", "new:2"), ("enabled", False), ("journal_path", "/some/other")):
        f[key] = value
        assert reader.decode(encode(f)) == (json.loads(encode(f)), False)


def test_legacy_layout_and_duplicate_body_metadata_fall_back():
    f, _ = make_frames()
    reader = FeedSnapshotReader()
    # Legacy JSON order has journal_path outside the compact header.
    f["journal_path"] = None
    raw = json.dumps(f, separators=(",", ":")).encode()
    assert reader.decode(raw) == (f, False)
    assert reader.decode(raw) == (f, True)
    # A repeated top-level header field after the payload is never ignored.
    for stamp in (123, 456):
        raw = encode(f)[:-1] + b',"published_at_ms":' + str(stamp).encode() + b'}'
        frame, unchanged = reader.decode(raw)
        assert not unchanged and frame == json.loads(raw)
        assert frame["published_at_ms"] == stamp


def test_reader_faults_never_return_cached_data(tmp_path):
    f, _ = make_frames()
    reader = FeedSnapshotReader()
    path = tmp_path/"input"
    path.write_bytes(encode(f))
    assert reader.read(path)[1] is False
    for bad in (b"{broken", b"x" * (MAX_FEED_BYTES+1), b"[]"):
        path.write_bytes(bad)
        with pytest.raises(ValueError):
            reader.read(path)
        assert reader.frame is None and reader.body is None
        path.write_bytes(encode(f))
        assert reader.read(path)[1] is False
    path.unlink()
    with pytest.raises(OSError):
        reader.read(path)
    assert reader.frame is None


@pytest.mark.parametrize("direction", [1, -1])
def test_idle_alert_parity_delayed_ticks_and_generation_fence(direction):
    reader, fast, reference = FeedSnapshotReader(), LiveScanner(), LiveScanner()
    base = [p if direction == 1 else 50000-p for p in IMPULSE]
    first, now = ring_frame(base)
    def compare(f, stamp):
        frame, idle = reader.decode(encode(f))
        out = fast.step(frame, stamp, unchanged_input=idle)
        expected = reference.step(json.loads(encode(f)), stamp)
        assert semantic_result(out) == semantic_result(expected)
        return out
    compare(first, now)
    first["published_at_ms"] += 1000
    compare(first, now+180000)
    assert fast.last_step_idle
    # Recovery metrics can change between identical input frames.
    for scanner in (fast, reference):
        scanner.recovery.stats[("NIFTY", "future")]["replayed"] += 1
    compare(first, now+181000)
    assert fast.last_step_idle
    final, now = ring_frame(base + [base[-1]+direction*x for x in (.4,.8,1.2)])
    final["published_at_ms"] = now+600000
    out = compare(final, now+600000)
    assert not fast.last_step_idle
    assert any(e["status"] == "TRIGGERED" for e in out["notification_stream"]["events"])
    compare(final, now+601000)
    assert fast.last_step_idle
    broken = deepcopy(final)
    broken["arrivals"]["NIFTY"]["future"][-1] = None
    compare(broken, now+602000)
    assert not fast.last_step_idle
    compare(broken, now+603000)
    assert not fast.last_step_idle
    compare(final, now+604000)
    assert not fast.last_step_idle
    final["generation"] = "next:2"
    compare(final, now+605000)
    assert not fast.last_step_idle


def test_runtime_idle_metrics_and_full_burst_delivery(tmp_path):
    feed, result = tmp_path/"feed", tmp_path/"result"
    warm, burst = make_frames()
    runtime = WorkerRuntime(feed, result)
    feed.write_bytes(encode(warm))
    assert runtime.cycle(warm["published_at_ms"])
    warm["published_at_ms"] += 1000
    feed.write_bytes(encode(warm))
    assert runtime.cycle(warm["published_at_ms"])
    before = read_snapshot(result)
    perf = before["runtime_health"]["performance"]
    assert perf["cycles"] == 2 and perf["reused_frames"] == 1
    assert perf["idle_calculations"] == 1 and perf["input_bytes"] > 0
    assert perf["previous_cycle_ms"] >= 0 and perf["previous_cycle_cpu_ms"] >= 0
    feed.write_bytes(encode(burst))
    assert runtime.cycle(burst["published_at_ms"])
    after = read_snapshot(result)
    assert after["runtime_health"]["performance"]["full_frames"] == 2
    for symbol in after["symbols"]:
        assert all(r["delivered"] == 512 and not r["missed"] for r in symbol["arrival_recovery"].values())
