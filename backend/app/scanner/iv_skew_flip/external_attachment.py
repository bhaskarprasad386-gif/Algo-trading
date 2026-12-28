"""Shadow-only IV attachment and historical contract binding.

No live sampler publication, SQL ACK, alert or order authority. A lease covers
a current mailbox capture, not the attachment decisions of past journal rows.
"""
from __future__ import annotations

from app.market_data.shared_index_expiry import locked_option_expiry_type_allowed

from dataclasses import dataclass
from threading import Lock

from app.market_data.contracts import InstrumentType
from app.market_data.registry import InstrumentDescriptor
from app.market_data.admission_roster_dictionary import RosterDictionaryError
from app.market_data.shared_index_external_replay import ExternalReplayUnavailable, MAX_PAGE
from app.market_data.shared_index_process_snapshot import FeedSnapshotUnavailable
from .external_feed_frame import ExternalIVFrameReader, ExternalIVChainFrame

_SYMBOLS = ("NIFTY", "BANKNIFTY")


@dataclass(frozen=True)
class ShadowAttachmentTicket:
    underlying: str
    generation: int
    owner_instance: str
    owner_pid: int
    publication_sequence: int
    chain: ExternalIVChainFrame


class ExternalIVAttachmentFence:
    """At most one outstanding ticket per index; no history or result cache.

    Read and compare under a consumer-local lock. No owner lock, journal write
    or user callback. Re-read process liveness and attachment before accepting
    a completion. This is a single-use shadow completion gate, not an atomic
    transaction with the producer or a live alert authorization.
    """
    def __init__(self, reader: ExternalIVFrameReader, *, timeline=None):
        self._reader = reader
        self._lock = Lock()
        self._generation = dict.fromkeys(_SYMBOLS, 0)
        self._identity = dict.fromkeys(_SYMBOLS)
        self._active = dict.fromkeys(_SYMBOLS)
        self._lane_watermark = None
        self._timeline = timeline
        self._timeline_failed = False
        self._recorded_generation = dict.fromkeys(_SYMBOLS)

    def _invalidate(self, symbol):
        recorded = self._recorded_generation[symbol]
        self._generation[symbol] += 1
        self._identity[symbol] = None
        self._active[symbol] = None
        self._recorded_generation[symbol] = None
        if self._timeline is not None and recorded is not None and not self._timeline_failed:
            try:
                self._timeline.revoke(symbol, recorded)
            except Exception:
                self._timeline_failed = True
                for name in _SYMBOLS:
                    self._active[name] = None
                    self._identity[name] = None

    def _revoke_all(self):
        for symbol in _SYMBOLS:
            if self._identity[symbol] is not None or self._active[symbol] is not None:
                self._invalidate(symbol)

    def _refresh_locked(self):
        if self._timeline_failed:
            raise FeedSnapshotUnavailable("IV shadow timeline unavailable")
        try:
            frame = self._reader.read()
            owner = (frame.owner_instance, frame.owner_pid, frame.run_generation)
            lanes = frame.lane_generations
            if (len(lanes) != 3 or {lane[0] for lane in lanes} != {"spot", "options", "futures"}):
                raise FeedSnapshotUnavailable("IV attachment lane roster incomplete")
            prior = self._lane_watermark
            if prior is not None and prior[0] == owner:
                old = {name: (generation, loss) for name, generation, loss in prior[1]}
                if any(generation < old[name][0] or loss < old[name][1]
                       for name, generation, loss in lanes):
                    raise FeedSnapshotUnavailable("IV attachment lane watermark regression")
            self._lane_watermark = (owner, lanes)
            chains = {chain.universe.underlying: chain for chain in frame.chains}
            if len(frame.chains) != 2 or set(chains) != set(_SYMBOLS):
                raise FeedSnapshotUnavailable("IV attachment chain roster incomplete")
            for symbol, chain in chains.items():
                if len(chain.descriptors) != len(chain.universe.contracts) + 2:
                    raise FeedSnapshotUnavailable("IV attachment descriptor roster incomplete")
                # Exact descriptors include futures expiry, token, lot/tick
                # size and option ladder. No current ATM reselection.
                identity = (owner, lanes, chain.universe, chain.descriptors)
                if self._identity[symbol] != identity:
                    self._invalidate(symbol)
                    self._identity[symbol] = identity
            if self._timeline_failed:
                raise FeedSnapshotUnavailable("IV shadow timeline unavailable")
            return frame, chains
        except FeedSnapshotUnavailable:
            self._revoke_all()
            raise

    def begin(self, symbol: str) -> ShadowAttachmentTicket:
        if symbol not in _SYMBOLS:
            raise ValueError("unsupported IV attachment")
        with self._lock:
            frame, chains = self._refresh_locked()
            # A newer request supersedes an older calculation on this index,
            # even without a roster rotation.
            ticket = ShadowAttachmentTicket(symbol, self._generation[symbol],
                frame.owner_instance, frame.owner_pid, frame.publication_sequence, chains[symbol])
            if self._timeline is not None and self._recorded_generation[symbol] != ticket.generation:
                try:
                    self._timeline.attach(ticket, frame)
                except Exception as exc:
                    self._timeline_failed = True
                    self._revoke_all()
                    raise FeedSnapshotUnavailable("IV shadow timeline unavailable") from exc
                self._recorded_generation[symbol] = ticket.generation
            self._active[symbol] = ticket
            return ticket

    def complete(self, ticket: ShadowAttachmentTicket) -> bool:
        if not isinstance(ticket, ShadowAttachmentTicket) or ticket.underlying not in _SYMBOLS:
            return False
        with self._lock:
            symbol = ticket.underlying
            if self._active[symbol] is not ticket:
                return False
            try:
                self._refresh_locked()
            except FeedSnapshotUnavailable:
                return False
            if self._active[symbol] is not ticket or self._generation[symbol] != ticket.generation:
                return False
            self._active[symbol] = None
            return True

    def detach(self, symbol: str):
        if symbol not in _SYMBOLS:
            raise ValueError("unsupported IV attachment")
        with self._lock:
            self._invalidate(symbol)


@dataclass(frozen=True)
class HistoricalIVBinding:
    sequence: int
    descriptor: InstrumentDescriptor
    roster_epoch: str
    roster_revision: int
    descriptor_sha256: str


def bind_historical_iv_page(page, dictionary) -> tuple[HistoricalIVBinding, ...]:
    """Resolve option membership from each observation's original dictionary.

    Bounded page-local cache only. All option observations in the locked
    universe must have exact evidence; never silently filter a missing stamp.
    This proves preflight contract metadata, NOT past sampler attachment,
    historical IV capture, or spot pairing. No checkpoint advance here.
    """
    if len(page.observations) > MAX_PAGE:
        raise ExternalReplayUnavailable("historical IV binding page exceeds bound")
    cache = {}
    bindings = []
    last = page.after_sequence
    for observation in page.observations:
        if type(observation.sequence) is not int or not last < observation.sequence <= page.committed_sequence:
            raise ExternalReplayUnavailable("historical IV binding sequence regression")
        last = observation.sequence
        record = observation.record
        if record.instrument_type is not InstrumentType.OPTION or record.underlying not in _SYMBOLS:
            continue
        stamp = observation.preflight_roster
        if stamp is None or stamp.descriptor_sha256 is None:
            raise ExternalReplayUnavailable("historical IV descriptor reference absent")
        # Include membership stamp in cache key: a different key hash/count
        # claiming the same digest must still be independently verified.
        key = (stamp.descriptor_sha256, stamp.keys_sha256, stamp.key_count)
        try:
            if key not in cache:
                cache[key] = {item.key: item for item in dictionary.resolve(stamp)}
            descriptor = cache[key].get(record.instrument)
        except RosterDictionaryError as exc:
            raise ExternalReplayUnavailable("historical IV descriptor resolution failed") from exc
        if (descriptor is None or descriptor.instrument_type != record.instrument_type.value
                or descriptor.underlying != record.underlying or descriptor.expiry != record.expiry
                or descriptor.strike != record.strike or descriptor.option_type != record.option_type.value
                or descriptor.symbol != record.symbol or descriptor.lot_size != record.lot_size
                or descriptor.tick_size != record.tick_size
                or not locked_option_expiry_type_allowed(record.underlying, descriptor.expiry_type)
                or (record.expiry_type is not None and record.expiry_type != descriptor.expiry_type)):
            raise ExternalReplayUnavailable("historical IV contract metadata mismatch")
        bindings.append(HistoricalIVBinding(observation.sequence, descriptor, stamp.epoch,
                                           stamp.revision, stamp.descriptor_sha256))
    return tuple(bindings)

