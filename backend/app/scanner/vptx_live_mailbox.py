"""One-way latest-only snapshot transport for the independent VPT-X service.

The backend copies bounded references from the already published Shared Runner
tape on a daemon thread; it never calls strategy code or awaits the consumer.
No feed callback or journal writer is modified.
"""
from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from threading import Event, Thread
import time
from uuid import uuid4

FEED_PATH = Path("/run/algo-vptx-feed/tape.json")
RESULT_PATH = Path("/run/algo-vptx/result.json")
MAX_BYTES = 512 * 1024
HEARTBEAT_MS = 4_000
SOURCE = "SHARED_INDEX_RUNNER"
logger = logging.getLogger(__name__)


def write_snapshot(path: Path, data: dict) -> None:
    encoded = json.dumps(data, separators=(",", ":"), allow_nan=False).encode()
    if len(encoded) > MAX_BYTES:
        raise ValueError("mailbox limit exceeded")
    # Single writer per mailbox. Atomic replace makes every reader see either
    # the complete old frame or complete new frame; no shared locks or queues.
    temp = path.with_suffix(".tmp")
    try:
        with temp.open("wb") as stream:
            stream.write(encoded)
        os.chmod(temp, 0o644)
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


def read_snapshot(path: Path) -> dict:
    with path.open("rb") as stream:
        data = stream.read(MAX_BYTES + 1)
    if len(data) > MAX_BYTES:
        raise ValueError("mailbox limit exceeded")
    value = json.loads(data)
    if not isinstance(value, dict):
        raise ValueError("invalid mailbox")
    return value


def fresh(frame: dict, now_ms: int) -> bool:
    stamp = frame.get("published_at_ms")
    return type(stamp) is int and 0 <= now_ms - stamp <= HEARTBEAT_MS


def _compact(record) -> dict:
    # Only normalized market fields, no raw broker payload or credentials.
    return {
        "key": record.instrument.value, "session": record.provider_session_id,
        "timestamp_ns": record.exchange_timestamp_ns or record.timestamp_ns,
        "canonical_ns": record.timestamp_ns,
        "sequence": record.provider_sequence_number,
        "received_ns": record.received_at_wall_ns,
        "price": record.ltp, "bid": record.bid, "ask": record.ask,
        "bid_qty": record.bid_qty, "ask_qty": record.ask_qty,
        "volume": record.volume, "oi": record.oi, "expiry": record.expiry,
    }


class SharedTapePublisher:
    def __init__(self, runner, path: Path = FEED_PATH):
        self.runner, self.path = runner, path
        self.stop_event = Event()
        self.instance = uuid4().hex
        self.generation: str | None = None
        self._last_signature = None
        self._last_write = 0.0
        self.thread = Thread(target=self._run, name="vptx-tape-publisher", daemon=True)

    def start(self) -> None:
        self.thread.start()

    def stop(self) -> None:
        # Do not join an I/O-stalled thread on the backend shutdown path.
        self.stop_event.set()
        self.generation = None

    def publish_once(self) -> bool:
        snapshot = self.runner.strategy_tape_snapshot()
        if snapshot is None or self.stop_event.is_set():
            return False
        # A 500 ms sampling target reduces alert latency. Unchanged tapes
        # (especially off-market) are rewritten only once per second for
        # heartbeat, so repeated polls do not serialize the same full tape.
        signature = (snapshot["enabled"], snapshot["generation"], tuple(
            (key, tuple((r.timestamp_ns, r.received_at_wall_ns, r.provider_sequence_number) for r in rows))
            for key, rows in sorted(snapshot["tapes"].items())
        ))
        now = time.monotonic()
        if signature == self._last_signature and now - self._last_write < 1.0:
            return False
        tapes = {
            symbol: {
                kind: [_compact(r) for r in snapshot["tapes"].get((symbol, kind), ())]
                for kind in ("index", "future")
            }
            for symbol in ("NIFTY", "BANKNIFTY")
        }
        frame = {
            "version": 1, "source": SOURCE, "enabled": snapshot["enabled"],
            "generation": f'{self.instance}:{snapshot["generation"]}',
            "published_at_ms": time.time_ns() // 1_000_000, "tapes": tapes,
        }
        if self.stop_event.is_set():
            return False
        # Fence old worker output before a new runner generation is published.
        self.generation = frame["generation"]
        write_snapshot(self.path, frame)
        self._last_signature = signature
        self._last_write = now
        return True

    def _run(self) -> None:
        last_error = -60.0
        while not self.stop_event.is_set():
            try:
                self.publish_once()
            except Exception:
                # Optional consumer failure must never enter feed recovery.
                now = time.monotonic()
                if now - last_error >= 60:
                    logger.warning("VPT-X tape publication failed", exc_info=True)
                    last_error = now
            self.stop_event.wait(.5)
