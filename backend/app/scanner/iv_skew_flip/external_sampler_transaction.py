"""Private sequence-keyed shadow sampler decisions and replay ACK.

An explicitly supplied sample can bind a verified native REST receipt to an
exact journal event fingerprint. No inference from token/timestamp alone.
The live producer of those decisions is not wired by this module.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from hashlib import sha256
import json

from app.market_data.contracts import InstrumentType
from app.market_data.shared_index_external_projection import (
    ExternalProjectionCheckpoint, ExternalProjectionConsumer, _encode_state,
)
from app.market_data.shared_index_external_replay import ExternalReplayUnavailable
from .external_replay_audit import STREAMS
from .external_sampler_projection import ShadowIVSamplerReducer, WINDOW
from .native_iv_capture import NativeIVCaptureError, verify_native_sample_receipt
from .sampler import OptionMetricSample

CONTRACT = "iv-shadow-sampler-decisions-v1"
MAX_DECISIONS = 1_000_000
MAX_DECISION_BYTES = 8192


def observation_digest(stream_id, observation):
    canonical = observation.record.as_dict()
    canonical.pop("payload", None)
    stamp = observation.preflight_roster
    value = [stream_id, observation.sequence, canonical, asdict(stamp) if stamp else None]
    return sha256(json.dumps(value, sort_keys=True, separators=(",", ":"),
                             ensure_ascii=True, allow_nan=False).encode("ascii")).hexdigest()


@dataclass(frozen=True)
class ExplicitNativeDecision:
    stream_id: str
    sequence: int
    observation_sha256: str
    sample: OptionMetricSample


def _option_events(page):
    return tuple(o for o in page.observations
                 if o.record.instrument_type is InstrumentType.OPTION and o.record.underlying in STREAMS)


def _bind_native(page, observation, decision, store):
    record, sample = observation.record, decision.sample
    if (not isinstance(sample, OptionMetricSample)
            or decision.stream_id != page.stream_id
            or type(decision.sequence) is not int or decision.sequence != observation.sequence
            or decision.observation_sha256 != observation_digest(page.stream_id, observation)
            or (sample.underlying, sample.token, sample.expiry, sample.strike, sample.option_type,
                sample.source_timestamp_ns, sample.ltp, sample.bid, sample.ask, sample.oi, sample.volume)
            != (record.underlying, record.instrument.token, record.expiry, record.strike,
                record.option_type.value, record.timestamp_ns, record.ltp, record.bid,
                record.ask, record.oi, record.volume)
            or type(sample.sampled_at_ns) is not int or sample.sampled_at_ns < record.timestamp_ns
            or sample.iv_input != "BROKER_NATIVE"):
        raise ExternalReplayUnavailable("native decision does not bind exact observation")
    try:
        receipt = verify_native_sample_receipt(sample, store)
    except (NativeIVCaptureError, TypeError, ValueError, KeyError) as exc:
        raise ExternalReplayUnavailable("native decision receipt verification failed") from exc
    return {"status": "EXPLICIT_RECEIPT_VERIFIED", "iv_percent": sample.iv,
            "sampled_at_ns": sample.sampled_at_ns,
            "sample_spot_timestamp_ns": sample.spot_timestamp_ns,
            "sample_spot_price": sample.spot_price, "receipt": receipt}


class ShadowIVDecisionReducer:
    def __init__(self, dictionary, capture_store=None, decision_provider=None):
        if decision_provider is not None and capture_store is None:
            raise ValueError("explicit native decisions require a capture store")
        self.sampler = ShadowIVSamplerReducer(dictionary)
        self.capture_store = capture_store
        self.decision_provider = decision_provider

    def __call__(self, page, prior):
        # A page fits entirely within one index window, even if every event
        # is for the same index. No option decision can silently be evicted.
        if len(page.observations) > WINDOW:
            raise ExternalReplayUnavailable("decision page exceeds sampler window")
        state = self.sampler(page, prior)
        options = _option_events(page)
        explicit = {} if self.decision_provider is None else self.decision_provider(page)
        expected = {o.sequence for o in options}
        if (type(explicit) is not dict or len(explicit) > WINDOW
                or any(type(k) is not int or k not in expected
                       or not isinstance(v, ExplicitNativeDecision) for k,v in explicit.items())):
            raise ExternalReplayUnavailable("invalid explicit native decision page")
        recent = {row["sequence"]: row for rows in state["recent"].values()
                  for row in rows if row["sequence"] > page.after_sequence}
        if set(recent) != expected:
            raise ExternalReplayUnavailable("incomplete sampler decision page")
        decisions = []
        for observation in options:
            seq = observation.sequence
            row = recent[seq]
            native = ({"status": "NO_EXPLICIT_NATIVE_DECISION"} if seq not in explicit
                      else _bind_native(page, observation, explicit[seq], self.capture_store))
            decisions.append({
                "sequence": seq, "underlying": row["underlying"], "token": row["token"],
                "observation_sha256": observation_digest(page.stream_id, observation),
                "roster": row["roster"], "spot": row["spot"], "spot_status": row["spot_status"],
                "native": native, "authorizes_signals": False, "orders_enabled": False,
            })
        return state, tuple(decisions)


class ShadowIVDecisionCheckpoint(ExternalProjectionCheckpoint):
    """Distinct private database; decisions/state/cursor share one SQL commit."""
    APPLICATION_ID = 0x49564443  # IVDC

    def __init__(self, directory, name, *, require_native_provider=False):
        super().__init__(directory, name, reducer_contract=(
            "iv-shadow-sampler-required-native-v1" if require_native_provider else CONTRACT))

    def _initialize_schema(self, db):
        super()._initialize_schema(db)
        db.execute("""CREATE TABLE sample_decision (
            stream_id TEXT NOT NULL, sequence INTEGER NOT NULL CHECK(sequence>0),
            evidence_json TEXT NOT NULL, evidence_sha256 TEXT NOT NULL,
            PRIMARY KEY(stream_id,sequence)
        ) WITHOUT ROWID""")

    def _validate_schema(self, db):
        super()._validate_schema(db)
        db.execute("SELECT stream_id,sequence,evidence_json,evidence_sha256 FROM sample_decision LIMIT 0")

    @staticmethod
    def _write_decisions(db, rows):
        db.executemany("INSERT INTO sample_decision VALUES(?,?,?,?)", rows)

    def commit_projection(self, page, materialized):
        state, decisions = materialized
        encoded = _encode_state(state)
        _stream, _cursor, _shards, prior = self.load_projection()
        values = self._checkpoint_values(page)
        stream, seq, _, updated = values
        options = _option_events(page)
        if (len(page.observations) > WINDOW or len(decisions) != len(options)
                or state["stream_id"] != stream or state["audit"]["cursor"] != seq):
            raise ExternalReplayUnavailable("incomplete atomic sampler materialization")
        old_count = sum(x["count"] for x in prior.get("audit", {}).get("chains", {}).values())
        new_count = sum(x["count"] for x in state["audit"]["chains"].values())
        if new_count != old_count + len(options) or new_count > MAX_DECISIONS:
            raise ExternalReplayUnavailable("sampler decision capacity or count mismatch")
        rows = []
        for observation, decision in zip(options, decisions):
            if (decision["sequence"] != observation.sequence
                    or decision["observation_sha256"] != observation_digest(stream, observation)
                    or decision["authorizes_signals"] is not False
                    or decision["orders_enabled"] is not False):
                raise ExternalReplayUnavailable("sampler decision sequence mismatch")
            evidence = _encode_state(decision)
            if len(evidence) > MAX_DECISION_BYTES:
                raise ExternalReplayUnavailable("sampler decision exceeds byte bound")
            rows.append((stream, observation.sequence, evidence,
                         sha256(evidence.encode("ascii")).hexdigest()))
        db = self._connection()
        with db:
            self._write_checkpoint(db, values)
            self._write_projection(db, (stream, seq, updated, sha256(encoded.encode("ascii")).hexdigest(), encoded))
            self._write_decisions(db, rows)

    def read_decision(self, stream, sequence):
        row = self._connection().execute(
            "SELECT CASE WHEN length(CAST(evidence_json AS BLOB))<=? THEN evidence_json END,"
            "evidence_sha256 FROM sample_decision WHERE stream_id=? AND sequence=?",
            (MAX_DECISION_BYTES, stream, sequence)).fetchone()
        if row is None:
            return None
        encoded, digest = row
        if (not isinstance(encoded,str) or sha256(encoded.encode("ascii")).hexdigest() != digest):
            raise ExternalReplayUnavailable("sampler decision checksum mismatch")
        return json.loads(encoded)


class ShadowIVDecisionConsumer(ExternalProjectionConsumer):
    CHECKPOINT_APPLICATION_ID = ShadowIVDecisionCheckpoint.APPLICATION_ID


def open_shadow_iv_decision_sampler(reader, directory, dictionary, *, capture_store=None,
                                    decision_provider=None, name="iv-shadow-decisions", page_size=64,
                                    require_native_provider=False):
    if type(page_size) is not int or not 1 <= page_size <= WINDOW:
        raise ValueError("decision page size outside sampler window")
    reducer = ShadowIVDecisionReducer(dictionary, capture_store, decision_provider)
    if require_native_provider and decision_provider is None:
        raise ValueError("required native provider missing")
    checkpoint = ShadowIVDecisionCheckpoint(directory, name, require_native_provider=require_native_provider)
    try:
        consumer = ShadowIVDecisionConsumer(reader, checkpoint, page_size=page_size)
    except BaseException:
        checkpoint.close()
        raise
    return consumer, checkpoint, reducer
