"""Private durable shadow attachment transitions, not exchange-time intervals.

Reuses the exclusive checkpoint file lease and FULL-sync SQLite publication.
Only the shadow consumer's own thread may operate this ledger. No producer
lock or journal cursor is advanced. A new process/session never restores an
old calculation ticket. The observed committed watermark is diagnostic only:
it is NOT the effective arrival sequence of a roster or attachment change.
"""
from __future__ import annotations

from dataclasses import asdict
from hashlib import sha256
import json
import re
from time import time_ns
from uuid import uuid4

from app.market_data.shared_index_external_replay import (
    ExternalConsumerCheckpoint, ExternalReplayUnavailable,
)

MAX_TRANSITIONS = 100_000
MAX_EVENT_BYTES = 64 * 1024
_SYMBOLS = ("NIFTY", "BANKNIFTY")


class ShadowAttachmentTimeline(ExternalConsumerCheckpoint):
    APPLICATION_ID = 0x4956544C  # IVTL, never a replay cursor database

    def __init__(self, directory, name="iv-shadow-attachment-timeline"):
        super().__init__(directory, name)
        self.session = uuid4().hex
        self._active = {}
        self._failed = False

    def _initialize_schema(self, db):
        db.execute("""CREATE TABLE transitions (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            session TEXT NOT NULL, underlying TEXT NOT NULL,
            generation INTEGER NOT NULL CHECK(generation>0),
            kind TEXT NOT NULL CHECK(kind IN ('ATTACH_OBSERVED','REVOKED')),
            observed_at_ns INTEGER NOT NULL, evidence_json TEXT NOT NULL,
            evidence_sha256 TEXT NOT NULL,
            UNIQUE(session,underlying,generation,kind)
        )""")

    def _validate_schema(self, db):
        db.execute("SELECT id,session,underlying,generation,kind,observed_at_ns,"
                   "evidence_json,evidence_sha256 FROM transitions LIMIT 0")

    def load(self):
        raise ExternalReplayUnavailable("attachment timeline is not a replay cursor")

    def commit(self, page):
        raise ExternalReplayUnavailable("attachment timeline cannot acknowledge replay")

    def _append(self, symbol, generation, kind, evidence):
        if self._failed:
            raise ExternalReplayUnavailable("shadow attachment timeline fenced")
        if symbol not in _SYMBOLS or type(generation) is not int or not 0 < generation < 2**63:
            raise ExternalReplayUnavailable("invalid shadow attachment identity")
        try:
            encoded = json.dumps(evidence, sort_keys=True, separators=(",", ":"),
                                 ensure_ascii=True, allow_nan=False)
            if len(encoded) > MAX_EVENT_BYTES:
                raise ExternalReplayUnavailable("attachment evidence exceeds bound")
            db = self._connection()
            with db:
                # No unbounded scan or eviction of history. Capacity requires
                # explicit operator archive/rotation, never silent deletion.
                if db.execute("SELECT COALESCE(MAX(id),0) FROM transitions").fetchone()[0] >= MAX_TRANSITIONS:
                    raise ExternalReplayUnavailable("attachment timeline capacity exceeded")
                db.execute("INSERT INTO transitions(session,underlying,generation,kind,observed_at_ns,"
                           "evidence_json,evidence_sha256) VALUES(?,?,?,?,?,?,?)",
                           (self.session,symbol,generation,kind,time_ns(),encoded,
                            sha256(encoded.encode("ascii")).hexdigest()))
        except Exception:
            self._failed = True
            raise

    def attach(self, ticket, frame):
        symbol = ticket.underlying
        if symbol in self._active:
            raise ExternalReplayUnavailable("prior shadow attachment not revoked")
        if (ticket.owner_instance != frame.owner_instance or ticket.owner_pid != frame.owner_pid
                or ticket.publication_sequence != frame.publication_sequence
                or ticket.chain.universe.underlying != symbol):
            raise ExternalReplayUnavailable("shadow attachment frame mismatch")
        stream, cursor = frame.observed_stream_id, frame.observed_committed_sequence
        if ((stream is None) != (cursor is None)
                or (stream is not None and (not isinstance(stream,str)
                    or not re.fullmatch(r"[0-9a-f]{32}",stream)
                    or type(cursor) is not int or not 0 <= cursor < 2**63))):
            raise ExternalReplayUnavailable("invalid observed replay watermark")
        evidence = {
            "scope": "SHADOW_OBSERVED_ATTACHMENT_NOT_EFFECTIVE_SEQUENCE",
            "owner_instance": frame.owner_instance, "owner_pid": frame.owner_pid,
            "run_generation": frame.run_generation,
            "publication_sequence": frame.publication_sequence,
            "capture_monotonic_ns": frame.capture_monotonic_ns,
            "lanes": frame.lane_generations, "observed_stream_id": stream,
            "observed_committed_sequence": cursor,
            "descriptors": [asdict(d) for d in ticket.chain.descriptors],
            "authorizes_signals": False, "orders_enabled": False,
        }
        self._append(symbol,ticket.generation,"ATTACH_OBSERVED",evidence)
        self._active[symbol] = ticket.generation

    def revoke(self, symbol, generation):
        if self._active.get(symbol) != generation:
            raise ExternalReplayUnavailable("shadow attachment revoke mismatch")
        self._append(symbol,generation,"REVOKED",{
            "scope": "SHADOW_OBSERVED_REVOCATION",
            "authorizes_signals": False, "orders_enabled": False,
        })
        del self._active[symbol]

    def recent(self, *, limit=20):
        """Bounded diagnostic read; verify evidence bytes before returning."""
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("transition limit must be 1..100")
        rows = self._connection().execute(
            "SELECT id,session,underlying,generation,kind,observed_at_ns,"
            "CASE WHEN length(CAST(evidence_json AS BLOB))<=? THEN evidence_json END,"
            "evidence_sha256 FROM transitions ORDER BY id DESC LIMIT ?",
            (MAX_EVENT_BYTES,limit)).fetchall()
        result = []
        for ident,session,symbol,generation,kind,observed,encoded,digest in rows:
            if (not isinstance(encoded,str) or sha256(encoded.encode("ascii")).hexdigest() != digest):
                raise ExternalReplayUnavailable("attachment evidence checksum mismatch")
            result.append({"id":ident,"session":session,"underlying":symbol,
                           "generation":generation,"kind":kind,"observed_at_ns":observed,
                           "evidence":json.loads(encoded)})
        return tuple(result)
