"""One-way latest-only snapshot transport for the independent VPT-X service.

The backend copies bounded references from the already published Shared Runner
tape on a daemon thread; it never calls strategy code or awaits the consumer.
The existing accepted-state boundary retains bounded record references only; no journal writer or synchronous scanner delivery is added.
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
MAX_FEED_BYTES = 2 * 1024 * 1024
HEARTBEAT_MS = 4_000
SOURCE = "SHARED_INDEX_RUNNER"
logger = logging.getLogger(__name__)


def write_snapshot(path: Path, data: dict, *, max_bytes: int = MAX_BYTES) -> None:
    encoded = json.dumps(data, separators=(",", ":"), allow_nan=False).encode()
    write_encoded_snapshot(path, encoded, max_bytes=max_bytes)


def write_encoded_snapshot(path: Path, encoded: bytes, *, max_bytes: int = MAX_BYTES) -> None:
    if len(encoded) > max_bytes:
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


def read_snapshot(path: Path, *, max_bytes: int = MAX_BYTES) -> dict:
    with path.open("rb") as stream:
        data = stream.read(max_bytes + 1)
    if len(data) > max_bytes:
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


class TapeFrameEncoder:
    """Reuse scalar JSON for immutable accepted records within the current frame.

    Owned by the publisher thread, never used in Shared Runner admission.
    Strong references prevent recycled object IDs from aliasing an old encoding.
    Only records still present in the bounded tape/arrival rings are retained.
    """
    def __init__(self):
        self.records = {}
        self.signature = None
        self.body = b""

    @staticmethod
    def signature_for(snapshot):
        return (snapshot["enabled"], snapshot["generation"],
                tuple((key, tuple(id(r) for r in rows))
                      for key, rows in sorted(snapshot["tapes"].items())),
                tuple((key, tuple((n, id(r)) for n, r in rows))
                      for key, rows in sorted(snapshot.get("arrivals", {}).items())))

    def encode(self, snapshot, signature, header):
        if signature != self.signature:
            records = {}

            def row_bytes(record):
                key = id(record)
                cached = records.get(key) or self.records.get(key)
                if cached is None or cached[0] is not record:
                    cached = (record, json.dumps(_compact(record), separators=(",", ":"),
                                                 allow_nan=False).encode())
                records[key] = cached
                return cached[1]

            def lane_bytes(lanes, arrival=False):
                groups = []
                for symbol in ("NIFTY", "BANKNIFTY"):
                    kinds = []
                    for kind in ("index", "future"):
                        rows = lanes.get((symbol, kind), ())
                        encoded = (b'{"ordinal":' + str(n).encode() + b',' + row_bytes(r)[1:]
                                   for n, r in rows) if arrival else (row_bytes(r) for r in rows)
                        kinds.append(b'"' + kind.encode() + b'":[' + b','.join(encoded) + b']')
                    groups.append(b'"' + symbol.encode() + b'":{' + b','.join(kinds) + b'}')
                return b'{' + b','.join(groups) + b'}'

            body = (b',"tapes":' + lane_bytes(snapshot["tapes"]) +
                    b',"arrivals":' + lane_bytes(snapshot.get("arrivals", {}), True) + b'}')
            self.records, self.body, self.signature = records, body, signature
        return json.dumps(header, separators=(",", ":"), allow_nan=False).encode()[:-1] + self.body


class SharedTapePublisher:
    def __init__(self, runner, path: Path = FEED_PATH, *, journal_path: str | None = None):
        self.runner, self.path = runner, path
        self.journal_path = str(Path(journal_path).resolve()) if journal_path else None
        self.stop_event = Event()
        self.instance = uuid4().hex
        self.generation: str | None = None
        self.encoder = TapeFrameEncoder()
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
        signature = self.encoder.signature_for(snapshot)
        now = time.monotonic()
        if signature == self._last_signature == self.encoder.signature and now - self._last_write < 1.0:
            return False
        frame = {
            "version": 1, "source": SOURCE, "enabled": snapshot["enabled"],
            "generation": f'{self.instance}:{snapshot["generation"]}',
            "published_at_ms": time.time_ns() // 1_000_000,
            "journal_path": None if getattr(self.runner,"primary_live_enabled",False) else self.journal_path,
        }
        health = getattr(self.runner,"market_intelligence_health",None)
        if callable(health):
            context = health()
            if context.get("mode") != "off":
                frame["market_intelligence_instance"] = context.get("instance")
                frame["market_intelligence_generation"] = snapshot["generation"]
                frame["market_intelligence_roster_revision"] = context.get("roster_revision")
        encoded = self.encoder.encode(snapshot, signature, frame)
        if self.stop_event.is_set():
            return False
        # Fence old worker output before a new runner generation is published.
        self.generation = frame["generation"]
        write_encoded_snapshot(self.path, encoded, max_bytes=MAX_FEED_BYTES)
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

