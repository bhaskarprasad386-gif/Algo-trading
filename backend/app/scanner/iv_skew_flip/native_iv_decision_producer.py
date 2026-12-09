"""Opt-in native IV shadow decision producer and durable replay provider.

The producer samples an existing cache at its actual local decision time.
It never claims that a past live scanner used the same IV. No broker request
or socket ownership, no default runtime wiring, no signal/order authority.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import asdict
from hashlib import sha256
import json
from math import isfinite
from pathlib import Path
import re
from time import monotonic, time_ns

from app.market_data.contracts import InstrumentType
from app.market_data.shared_index_external_replay import (
    ExternalConsumerCheckpoint, ExternalReplayUnavailable, _readonly,
)
from app.market_data.shared_index_external_projection import _encode_state
from app.market_data.shared_index_projection_lineage import projection_prefix
from .engine import OptionQuote
from .sampler import OptionMetricSample, SpotSnapshot
from .iv_provenance import valid_native_iv
from .external_sampler_transaction import ExplicitNativeDecision, observation_digest, _bind_native

MAX_ROWS = 1_000_000
MAX_BYTES = 8192
MAX_PREFIX = 256
STREAMS = {"NIFTY": "NIFTY_WEEKLY", "BANKNIFTY": "BANKNIFTY_MONTHLY"}


def _selected(observation):
    r = observation.record
    return r.instrument_type is InstrumentType.OPTION and r.underlying in STREAMS


def _encode_decision(stream, observation, sample):
    return _encode_state({
        "observation_sha256": observation_digest(stream, observation),
        "sample": asdict(sample) if sample is not None else None,
        "scope": "SHADOW_DECISION_AT_SAMPLE_TIME_NOT_HISTORICAL_LIVE_USE",
    })


def _decode_decision(stream, observation, encoded, digest):
    if (not isinstance(encoded, str) or len(encoded) > MAX_BYTES
            or sha256(encoded.encode("ascii")).hexdigest() != digest):
        raise ExternalReplayUnavailable("native producer decision checksum mismatch")
    raw = json.loads(encoded)
    if (raw.get("scope") != "SHADOW_DECISION_AT_SAMPLE_TIME_NOT_HISTORICAL_LIVE_USE"
            or raw.get("observation_sha256") != observation_digest(stream, observation)):
        raise ExternalReplayUnavailable("native producer observation fingerprint mismatch")
    sample = raw.get("sample")
    if sample is None:
        return None
    return ExplicitNativeDecision(stream, observation.sequence, raw["observation_sha256"],
                                  OptionMetricSample(**sample))


class NativeDecisionProducerStore(ExternalConsumerCheckpoint):
    """One private writer, independent of the source journal cursor."""
    APPLICATION_ID = 0x49564E44  # IVND

    def _initialize_schema(self, db):
        db.execute("CREATE TABLE coverage(singleton INTEGER PRIMARY KEY CHECK(singleton=1),"
                   "stream_id TEXT NOT NULL, sequence INTEGER NOT NULL, count INTEGER NOT NULL)")
        db.execute("CREATE TABLE decisions(sequence INTEGER PRIMARY KEY,"
                   "evidence_json TEXT NOT NULL,evidence_sha256 TEXT NOT NULL)")

    def _validate_schema(self, db):
        db.execute("SELECT stream_id,sequence,count FROM coverage LIMIT 0")
        db.execute("SELECT sequence,evidence_json,evidence_sha256 FROM decisions LIMIT 0")

    def load(self):
        raise ExternalReplayUnavailable("native producer store is not a replay checkpoint")

    def commit(self, page):
        raise ExternalReplayUnavailable("native producer requires a sequenced prefix")

    def coverage(self):
        row = self._connection().execute(
            "SELECT stream_id,sequence,count FROM coverage WHERE singleton=1").fetchone()
        if row is None:
            return None, 0, 0
        if (not isinstance(row[0], str) or not re.fullmatch(r"[0-9a-f]{32}", row[0])
                or type(row[1]) is not int or type(row[2]) is not int
                or not 0 <= row[2] <= min(row[1], MAX_ROWS) or row[1] >= 2**63):
            raise ExternalReplayUnavailable("invalid native producer coverage")
        return row

    def publish_prefix(self, prefix, sample, *, guard=lambda: None, cancelled=lambda: False):
        prefix = projection_prefix({"stream_id":prefix.stream_id,
                                    "committed_sequence":prefix.committed_sequence},
                                   prefix.after_sequence,prefix.next_sequence,prefix.observations)
        if len(prefix.observations) > MAX_PREFIX:
            raise ExternalReplayUnavailable("native producer prefix exceeds bound")
        stream, cursor, count = self.coverage()
        if ((stream is not None and stream != prefix.stream_id)
                or prefix.after_sequence > cursor):
            raise ExternalReplayUnavailable("native producer stream or prefix gap")
        db = self._connection()
        rows = []
        guard()
        for observation in prefix.observations:
            if cancelled():
                raise ExternalReplayUnavailable("native producer cancelled")
            if not _selected(observation):
                continue
            if observation.sequence <= cursor:
                old = db.execute("SELECT evidence_json,evidence_sha256 FROM decisions WHERE sequence=?",
                                 (observation.sequence,)).fetchone()
                if old is None:
                    raise ExternalReplayUnavailable("native producer prior decision missing")
                _decode_decision(prefix.stream_id, observation, *old)
                continue  # no new sampling on replay of an already committed decision
            encoded = _encode_decision(prefix.stream_id, observation, sample(prefix.stream_id, observation))
            if len(encoded)>MAX_BYTES:
                raise ExternalReplayUnavailable("native producer decision exceeds bound")
            rows.append((observation.sequence, encoded, sha256(encoded.encode("ascii")).hexdigest()))
        guard()
        if cancelled():
            raise ExternalReplayUnavailable("native producer cancelled")
        if prefix.next_sequence <= cursor:
            return
        if count+len(rows)>MAX_ROWS:
            raise ExternalReplayUnavailable("native producer qualification capacity reached")
        with db:
            db.executemany("INSERT INTO decisions VALUES(?,?,?)", rows)
            db.execute("INSERT INTO coverage VALUES(1,?,?,?) ON CONFLICT(singleton) DO UPDATE SET "
                       "stream_id=excluded.stream_id,sequence=excluded.sequence,count=excluded.count",
                       (prefix.stream_id,prefix.next_sequence,count+len(rows)))


class NativeShadowDecisionProducer:
    """A callback for the opt-in sequenced projection lane, not the live sampler."""
    def __init__(self, store, cache, dictionary, capture_store, spot_provider, guard, *, clock_ns=time_ns):
        self.store,self.cache,self.dictionary,self.capture_store = store,cache,dictionary,capture_store
        self.spot_provider,self.guard,self.clock_ns = spot_provider,guard,clock_ns

    def _sample(self, stream, observation, *, roster_cache=None, receipt_store=None):
        record = observation.record
        stamp = observation.preflight_roster
        if stamp is None or stamp.descriptor_sha256 is None:
            return None
        if roster_cache is None:
            descriptors = {d.key:d for d in self.dictionary.resolve(stamp)}
        else:
            # Exact stamp, not merely the digest, so membership validation
            # is never bypassed by a conflicting stamp in the same prefix.
            if stamp not in roster_cache:
                roster_cache[stamp] = {d.key:d for d in self.dictionary.resolve(stamp)}
            descriptors = roster_cache[stamp]
        descriptor = descriptors.get(record.instrument)
        if (descriptor is None or descriptor.instrument_type != "option"
                or descriptor.underlying != record.underlying or descriptor.expiry != record.expiry
                or descriptor.strike != record.strike or descriptor.option_type != record.option_type.value
                or descriptor.symbol != record.symbol or descriptor.lot_size != record.lot_size
                or descriptor.tick_size != record.tick_size):
            raise ExternalReplayUnavailable("native producer historical contract mismatch")
        now = self.clock_ns()
        if record.timestamp_ns <= 0 or now < record.timestamp_ns:
            return None
        spot = self.spot_provider(record.underlying)
        if (not isinstance(spot, SpotSnapshot) or type(spot.timestamp_ns) is not int
                or not 0 < spot.timestamp_ns <= now or type(spot.price) not in (int,float)
                or not isfinite(spot.price) or spot.price <= 0):
            return None
        quote = OptionQuote(underlying=record.underlying,expiry=record.expiry,strike=record.strike,
            option_type=record.option_type.value,timestamp_ns=record.timestamp_ns,
            token=record.instrument.token,ltp=record.ltp,bid=record.bid,ask=record.ask,
            oi=record.oi,volume=record.volume)
        enriched = self.cache.enrich_available(STREAMS[record.underlying],(quote,),now_ns=now)
        if len(enriched)!=1:
            raise ExternalReplayUnavailable("native producer enrichment cardinality mismatch")
        value = enriched[0]
        if (value.native_iv_capture_digest is None or not valid_native_iv(
                value.broker_iv,value.iv_source,value.iv_timestamp_ns,now,maximum=5.0)):
            return None
        sample = OptionMetricSample(token=quote.token,underlying=quote.underlying,expiry=quote.expiry,
            strike=quote.strike,option_type=quote.option_type,sampled_at_ns=now,
            source_timestamp_ns=quote.timestamp_ns,spot_timestamp_ns=spot.timestamp_ns,
            spot_price=spot.price,oi=quote.oi,mark=quote.mark,ltp=quote.ltp,
            iv=round(value.broker_iv*100.,4),iv_input="BROKER_NATIVE",bid=quote.bid,ask=quote.ask,
            volume=quote.volume,iv_source=value.iv_source,iv_timestamp_ns=value.iv_timestamp_ns,
            native_iv_capture_digest=value.native_iv_capture_digest)
        decision = ExplicitNativeDecision(stream,observation.sequence,observation_digest(stream,observation),sample)
        # Verify the exact receipt and normalized values before durable publication.
        from types import SimpleNamespace
        _bind_native(SimpleNamespace(stream_id=stream),observation,decision,
                     receipt_store if receipt_store is not None else self.capture_store)
        return sample

    def __call__(self,prefix,cancelled):
        rosters = {}
        receipts = {}
        underlying_store = self.capture_store
        class PrefixReceipts:
            def read(self,digest):
                if digest not in receipts:
                    receipts[digest] = underlying_store.read(digest)
                return receipts[digest]
        store = PrefixReceipts()
        self.store.publish_prefix(prefix,lambda stream,observation:self._sample(
            stream,observation,roster_cache=rosters,receipt_store=store),
            guard=self.guard,cancelled=cancelled)


class NativeDecisionReplayProvider:
    """Read-only page lookup; do not advance beyond the producer's coverage."""
    def __init__(self, path):
        self.path=Path(path).absolute()

    def __call__(self,page):
        if len(page.observations)>64:
            raise ExternalReplayUnavailable("native decision replay page exceeds bound")
        with _readonly(self.path,monotonic()+.5) as db:
            if db.execute("PRAGMA application_id").fetchone()[0]!=NativeDecisionProducerStore.APPLICATION_ID:
                raise ExternalReplayUnavailable("not a native decision producer database")
            row=db.execute("SELECT stream_id,sequence FROM coverage WHERE singleton=1").fetchone()
            if row is None or row[0]!=page.stream_id or type(row[1]) is not int or row[1]<page.next_sequence:
                raise ExternalReplayUnavailable("native decision producer coverage pending")
            result={}
            for observation in page.observations:
                if not _selected(observation):
                    continue
                entry=db.execute("SELECT CASE WHEN length(CAST(evidence_json AS BLOB))<=? "
                                 "THEN evidence_json END,evidence_sha256 FROM decisions WHERE sequence=?",
                                 (MAX_BYTES,observation.sequence)).fetchone()
                # Filtered producer prefixes do not prove an explicit sample
                # for excluded rows. Those remain unknown, not invented.
                if entry is not None:
                    decision=_decode_decision(page.stream_id,observation,*entry)
                    if decision is not None:
                        result[observation.sequence]=decision
            return result


def register_native_shadow_producer(runner, journal, *, directory, name, cache, dictionary,
                                    capture_store, spot_provider, guard, page_size=32,
                                    clock_ns=time_ns):
    """Explicit registration; caller owns attachment guard and unregister.

    Never starts or stops the runner/cache. The hub opens/closes the private
    connection on its own worker thread, also after explicit recovery.
    Use a dedicated consumer name and a fully stamped qualification journal.
    """
    directory = Path(directory).resolve(strict=True)
    if not directory.is_dir() or not callable(guard) or not callable(spot_provider):
        raise ValueError("native producer requires private directory and attachment guard")
    if not re.fullmatch(r"iv-native-shadow-[A-Za-z0-9_-]{1,50}", name):
        raise ValueError("dedicated native shadow consumer name required")
    if type(page_size) is not int or not 1 <= page_size <= 64:
        raise ValueError("native producer page size outside 1..64")

    @contextmanager
    def context():
        with NativeDecisionProducerStore(directory,name) as store:
            yield NativeShadowDecisionProducer(store,cache,dictionary,capture_store,
                                               spot_provider,guard,clock_ns=clock_ns)

    def context_required(*_args):
        raise RuntimeError("native producer worker context required")

    runner.register_sequenced_projection_consumer(
        name,context_required,journal,page_size=page_size,projection_guard=guard,
        worker_context=context,
    )
    return directory/(name+".sqlite3")
