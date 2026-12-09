"""Read-only shadow IV input adapter; never an ordered replay or live authority.

One validated mailbox publication yields a coherent pair of IV rosters and
canonical quotes. No broker, owner lifecycle, journal write or scanner
callback is involved. Production IV attachment still requires durable replay.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from pathlib import Path
from threading import Lock
from types import MappingProxyType

from app.market_data.contracts import InstrumentKey, MarketDataRecord
from app.market_data.registry import InstrumentDescriptor
from app.market_data.shared_index_process_snapshot import (
    FeedProcessFrame, FeedSnapshotUnavailable, read_feed_process_snapshot,
)
from .universe import ResolvedOptionUniverse, resolve_shared_option_universe

SCOPES = (("NIFTY", "WEEKLY", 13), ("BANKNIFTY", "MONTHLY", 11))


@dataclass(frozen=True)
class ExternalIVChainFrame:
    universe: ResolvedOptionUniverse
    spot: MarketDataRecord | None
    future: MarketDataRecord | None
    options: tuple[MarketDataRecord, ...]
    missing_keys: tuple[InstrumentKey, ...]
    descriptors: tuple[InstrumentDescriptor, ...] = ()


@dataclass(frozen=True)
class ExternalIVFrame:
    owner_instance: str
    owner_pid: int
    publication_sequence: int
    capture_monotonic_ns: int
    run_generation: int
    lane_generations: tuple[tuple[str, int, int], ...]
    chains: tuple[ExternalIVChainFrame, ...]
    # Explicit non-authority: the mailbox can skip accepted events and cannot
    # advance the sampler's durable cursor or prove broker connectivity.
    mode: str = "SHADOW_LATEST_STATE_ONLY"
    authorizes_signals: bool = False
    orders_enabled: bool = False
    durable_replay_ready: bool = False
    observed_stream_id: str | None = None
    observed_committed_sequence: int | None = None


def project_iv_frame(frame: FeedProcessFrame) -> ExternalIVFrame:
    if not frame.processing_ready:
        raise FeedSnapshotUnavailable("IV shadow feed processing not ready")
    # Only this single capture supplies the roster and all three quote roles.
    # Do not independently poll spot/option/future or reselect contracts by ATM.
    options = tuple(d for d in frame.descriptors if d.instrument_type == "option")
    records = {r.instrument: replace(r, payload=MappingProxyType({})) for r in frame.records}
    chains = []
    for underlying, kind, strike_count in SCOPES:
        try:
            universe = resolve_shared_option_universe(
                options, underlying=underlying, expiry_type=kind, strike_count=strike_count,
            )
        except (LookupError, ValueError, TypeError) as exc:
            raise FeedSnapshotUnavailable("IV shadow option roster incomplete") from exc
        spot = tuple(d for d in frame.descriptors
                     if d.underlying == underlying and d.instrument_type == "index")
        future = tuple(d for d in frame.descriptors
                       if d.underlying == underlying and d.instrument_type == "future")
        if len(spot) != 1 or len(future) != 1:
            raise FeedSnapshotUnavailable("IV shadow spot/future roster ambiguous")
        keys = tuple(InstrumentKey("NFO", "NFO", c.token) for c in universe.contracts)
        expected = (spot[0].key, future[0].key, *keys)
        # Missing ticks remain explicit, never synthesized. Preserve the actual
        # source time, OI, bid/ask and sequence; no quote-age cutoff.
        chains.append(ExternalIVChainFrame(
            universe, records.get(spot[0].key), records.get(future[0].key),
            tuple(records[k] for k in keys if k in records),
            tuple(k for k in expected if k not in records),
            tuple(sorted((d for d in frame.descriptors if d.key in expected), key=lambda d: d.key.value)),
        ))
    return ExternalIVFrame(
        frame.owner_instance, frame.owner_pid, frame.sequence,
        frame.capture_monotonic_ns, frame.run_generation,
        tuple(sorted((name, lane["generation"], lane["local_loss_events"])
                     for name, lane in frame.lanes.items())),
        tuple(chains),
        observed_stream_id=(frame.replay_manifest or {}).get("stream_id"),
        observed_committed_sequence=(frame.replay_manifest or {}).get("committed_sequence"),
    )


class ExternalIVFrameReader:
    """Per-reader bounded publication fence. No stale cache fallback.

    The underlying reader rechecks process identity and heartbeat on every
    read. These are owner-liveness checks, not exchange quote freshness gates.
    Serializing reads is local to this opt-in shadow consumer, never the owner.
    """
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._lock = Lock()
        self._watermark: tuple[str, int, int, int, int] | None = None

    def read(self) -> ExternalIVFrame:
        with self._lock:
            frame = read_feed_process_snapshot(self.path)
            mark = (frame.owner_instance, frame.owner_pid, frame.sequence,
                    frame.capture_monotonic_ns, frame.run_generation)
            previous = self._watermark
            if previous is not None:
                same_owner = mark[:2] == previous[:2]
                if (mark[3] < previous[3]
                        or (not same_owner and mark[3] <= previous[3])
                        or (same_owner and (mark[2] < previous[2] or mark[4] < previous[4]))
                        or (same_owner and mark[2] == previous[2] and mark != previous)
                        or (same_owner and mark[2] > previous[2] and mark[3] <= previous[3])):
                    raise FeedSnapshotUnavailable("IV shadow publication regression")
            # Record even a valid but unready publication, fencing older ready
            # frames across lifecycle transitions. No old view is returned.
            self._watermark = mark
            return project_iv_frame(frame)
