"""Fenced shadow attachment for the spot/futures durable projection.

Current roster selection is from a single owner publication. Historical rows
are only contract-matched evidence, not proof of current generation membership.
Never authorize a live strategy or alert from this interface.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from threading import Lock

from app.market_data.shared_index_process_snapshot import (
    FeedSnapshotUnavailable, read_feed_process_snapshot,
)
from app.market_data.shared_index_external_projection import read_projection_snapshot
from app.scanner.external_spot_future_projection import CONTRACT, WINDOW

SYMBOLS = ("NIFTY", "BANKNIFTY")


@dataclass(frozen=True)
class ShadowAttachment:
    symbol: str
    fence: tuple
    ticket: int
    committed_sequence: int
    rows: tuple
    missing_lanes: tuple
    receipt_only: bool
    authorizes_signals: bool = False
    generation_membership_proven: bool = False


class ScannerShadowAttachmentReader:
    def __init__(self, feed_path, projection_path):
        self.feed_path = Path(feed_path)
        self.projection_path = Path(projection_path)
        self._lock = Lock()
        self._mark = None
        self._ticket = 0
        self._pending = {}

    def _read(self):
        frame = read_feed_process_snapshot(self.feed_path)
        mark = (frame.owner_instance, frame.owner_pid, frame.sequence,
                frame.capture_monotonic_ns, frame.run_generation)
        previous = self._mark
        if previous is not None:
            same = mark[:2] == previous[:2]
            if (mark[3] < previous[3] or (not same and mark[3] <= previous[3])
                    or (same and (mark[2] < previous[2] or mark[4] < previous[4]))
                    or (same and mark[2] == previous[2] and mark != previous)
                    or (same and mark[2] > previous[2] and mark[3] <= previous[3])):
                raise FeedSnapshotUnavailable("scanner shadow publication regression")
        lanes = tuple((name, frame.lanes[name]["generation"], frame.lanes[name]["local_loss_events"])
                      for name in ("spot", "futures"))
        if previous is not None and mark[:2] == previous[:2]:
            for now, old in zip(lanes, self._lanes):
                if now[1] < old[1] or now[2] < old[2]:
                    raise FeedSnapshotUnavailable("scanner shadow lane watermark regression")
        self._mark, self._lanes = mark, lanes
        if (not frame.enabled or frame.durable_admission_failed
                or any(frame.lanes[name]["status"] != "RUNNING" for name in ("spot", "futures"))):
            raise FeedSnapshotUnavailable("scanner shadow processing not ready")
        manifest = frame.replay_manifest
        if not manifest:
            raise FeedSnapshotUnavailable("scanner shadow committed prefix unavailable")
        return frame, mark, lanes, manifest

    @staticmethod
    def _scope(frame, symbol):
        descriptors = []
        for kind in ("index", "future"):
            matches = [d for d in frame.descriptors if d.underlying == symbol and d.instrument_type == kind]
            if len(matches) != 1 or matches[0].preferred_socket_lane is None:
                raise FeedSnapshotUnavailable("scanner shadow roster incomplete or ambiguous")
            descriptors.append(matches[0])
        return tuple(descriptors)

    @staticmethod
    def _fence(mark, lanes, manifest, descriptors):
        return (mark[:2], mark[4], lanes, manifest["stream_id"],
                manifest["committed_sequence"], descriptors)

    def begin(self, symbol):
        if symbol not in SYMBOLS:
            raise ValueError("unsupported scanner shadow symbol")
        with self._lock:
            self._pending.pop(symbol, None)
            try:
                frame, mark, lanes, manifest = self._read()
                descriptors = self._scope(frame, symbol)
                projection = read_projection_snapshot(self.projection_path, reducer_contract=CONTRACT)
                if (projection is None or projection.stream_id != manifest["stream_id"]
                        or projection.sequence != manifest["committed_sequence"]
                        or projection.state.get("last_sequence") != projection.sequence):
                    raise FeedSnapshotUnavailable("scanner shadow cursor not aligned with committed prefix")
                rows, missing = [], []
                for descriptor in descriptors:
                    lane = f"{symbol}:{descriptor.instrument_type}"
                    candidates = projection.state["lanes"][lane]["rows"]
                    if not isinstance(candidates, list) or len(candidates) > WINDOW:
                        raise FeedSnapshotUnavailable("scanner shadow projection window invalid")
                    matched = tuple(dict(row) for row in candidates
                                    if row.get("key") == descriptor.key.value
                                    and row.get("expiry") == descriptor.expiry)
                    if not matched:
                        missing.append(lane)
                    rows.append((lane, matched))
                self._ticket += 1
                ticket = ShadowAttachment(symbol, self._fence(mark, lanes, manifest, descriptors),
                                          self._ticket, projection.sequence, tuple(rows),
                                          tuple(missing), projection.state.get("receipt_only") is True)
                self._pending[symbol] = ticket
                return ticket
            except Exception:
                # Any unavailable owner/stream/projection read revokes all
                # outstanding capabilities; no stale frame fallback.
                self._pending.clear()
                raise

    def complete(self, ticket):
        with self._lock:
            if self._pending.get(ticket.symbol) is not ticket:
                return False
            self._pending.pop(ticket.symbol, None)
            try:
                frame, mark, lanes, manifest = self._read()
                descriptors = self._scope(frame, ticket.symbol)
                if self._fence(mark, lanes, manifest, descriptors) != ticket.fence:
                    return False
                projection = read_projection_snapshot(self.projection_path, reducer_contract=CONTRACT)
                return (projection is not None and projection.stream_id == manifest["stream_id"]
                        and projection.sequence == ticket.committed_sequence
                        and projection.state.get("last_sequence") == projection.sequence)
            except Exception:
                self._pending.clear()
                return False
