"""Sequence-keyed shadow sampler: atomic private sample state and replay ACK.

Never writes the legacy IVOptionObservation table. Spot evidence is a bounded
prior-arrival anchor, not proof of the live sampler's historical spot pairing.
No broker-native IV exists in the canonical tick journal: leave it unavailable.
No signal or order authority and no production wiring.
"""
from __future__ import annotations

from collections import deque
from dataclasses import asdict
from math import isfinite

from app.market_data.contracts import InstrumentType
from app.market_data.admission_roster_dictionary import RosterDictionaryError
from app.market_data.shared_index_external_projection import (
    ExternalProjectionCheckpoint, ExternalProjectionConsumer,
)
from app.market_data.shared_index_external_replay import ExternalReplayUnavailable, MAX_PAGE
from app.market_data.shared_admission_roster import AdmissionRosterStamp
from .external_attachment import bind_historical_iv_page
from .external_replay_audit import STREAMS, reduce_iv_replay

CONTRACT = "iv-shadow-sampler-v1"
WINDOW = 64


def _roster(stamp):
    return asdict(stamp)


def _anchor_valid(anchor, cursor):
    if anchor is None:
        return
    if (type(anchor) is not dict
            or set(anchor) != {"sequence", "token", "timestamp_ns", "exchange_timestamp_ns", "price", "roster"}
            or type(anchor["sequence"]) is not int or not 0 < anchor["sequence"] <= cursor
            or type(anchor["timestamp_ns"]) is not int or anchor["timestamp_ns"] <= 0
            or type(anchor["price"]) not in (int, float) or not isfinite(anchor["price"])
            or anchor["price"] <= 0 or not isinstance(anchor["token"], str)):
        raise ExternalReplayUnavailable("invalid shadow spot predecessor")
    try:
        stamp = AdmissionRosterStamp(**anchor["roster"])
        if stamp.descriptor_sha256 is None:
            raise ValueError("missing descriptor digest")
    except (TypeError, ValueError) as exc:
        raise ExternalReplayUnavailable("invalid shadow spot roster predecessor") from exc


class ShadowIVSamplerReducer:
    """Pure bounded materialization with read-only historical dictionary access."""
    def __init__(self, dictionary):
        self.dictionary = dictionary

    def __call__(self, page, prior):
        if len(page.observations) > MAX_PAGE:
            raise ExternalReplayUnavailable("shadow sampler page exceeds bound")
        if prior == {} and page.after_sequence == 0:
            old_audit = {}
            anchors = dict.fromkeys(STREAMS)
            recent = {name: [] for name in STREAMS}
        else:
            if (type(prior) is not dict or set(prior) != {"stream_id", "audit", "spot", "recent"}
                    or prior["stream_id"] != page.stream_id
                    or type(prior["audit"]) is not dict
                    or type(prior["spot"]) is not dict or set(prior["spot"]) != set(STREAMS)
                    or type(prior["recent"]) is not dict or set(prior["recent"]) != set(STREAMS)):
                raise ExternalReplayUnavailable("invalid shadow sampler predecessor")
            old_audit = prior["audit"]
            anchors = dict(prior["spot"])
            recent = prior["recent"]
        audit = reduce_iv_replay(page, old_audit)
        windows = {}
        for symbol in STREAMS:
            _anchor_valid(anchors[symbol], page.after_sequence)
            rows = recent[symbol]
            if type(rows) is not list or len(rows) > WINDOW:
                raise ExternalReplayUnavailable("invalid shadow sampler window")
            if old_audit and len(rows) != min(old_audit["chains"][symbol]["count"], WINDOW):
                raise ExternalReplayUnavailable("shadow sampler cardinality mismatch")
            previous = 0
            for row in rows:
                if (type(row) is not dict or row.get("underlying") != symbol
                        or type(row.get("sequence")) is not int
                        or not previous < row["sequence"] <= page.after_sequence
                        or row.get("iv") is not None
                        or row.get("iv_status") != "NATIVE_IV_NOT_RECORDED"):
                    raise ExternalReplayUnavailable("invalid shadow sampler predecessor row")
                previous = row["sequence"]
            if old_audit and previous != old_audit["chains"][symbol]["last_sequence"]:
                raise ExternalReplayUnavailable("shadow sampler predecessor sequence mismatch")
            windows[symbol] = deque(rows, maxlen=WINDOW)

        # Exact historical option metadata is mandatory; no current roster.
        bindings = {item.sequence: item for item in bind_historical_iv_page(page, self.dictionary)}
        spot_rosters = {}
        for observation in page.observations:
            record = observation.record
            symbol = record.underlying
            if symbol not in STREAMS:
                continue
            seq = observation.sequence
            stamp = observation.preflight_roster
            if record.instrument_type is InstrumentType.INDEX:
                if stamp is None or stamp.descriptor_sha256 is None:
                    # An unproven spot must not leave an apparently valid old anchor.
                    anchors[symbol] = None
                    continue
                key = (stamp.descriptor_sha256, stamp.keys_sha256, stamp.key_count)
                try:
                    if key not in spot_rosters:
                        spot_rosters[key] = {d.key: d for d in self.dictionary.resolve(stamp)}
                    descriptor = spot_rosters[key].get(record.instrument)
                except RosterDictionaryError as exc:
                    raise ExternalReplayUnavailable("shadow spot roster resolution failed") from exc
                if (descriptor is None or descriptor.instrument_type != "index"
                        or descriptor.underlying != symbol or descriptor.symbol != record.symbol
                        or record.instrument.exchange != "NSE" or record.instrument.segment != "NSE"):
                    raise ExternalReplayUnavailable("shadow spot identity mismatch")
                if record.timestamp_ns <= 0 or record.ltp is None or record.ltp <= 0:
                    anchors[symbol] = None
                    continue
                evidence = _roster(stamp)
                previous = anchors[symbol]
                if (previous is not None and previous["roster"] == evidence
                        and record.timestamp_ns < previous["timestamp_ns"]):
                    # Do not regress an anchor on delayed source data. The
                    # observation still counts in the global replay prefix.
                    continue
                anchors[symbol] = {
                    "sequence": seq, "token": record.instrument.token,
                    "timestamp_ns": record.timestamp_ns,
                    "exchange_timestamp_ns": record.exchange_timestamp_ns,
                    "price": record.ltp, "roster": evidence,
                }
                continue
            if record.instrument_type is not InstrumentType.OPTION:
                continue
            binding = bindings[seq]
            anchor = anchors[symbol]
            evidence = _roster(stamp)
            if anchor is None:
                spot, status = None, "NO_PROVEN_PRIOR_SPOT"
            elif anchor["roster"] != evidence:
                spot, status = None, "ROSTER_MISMATCH"
            elif anchor["timestamp_ns"] > record.timestamp_ns:
                spot, status = None, "PRIOR_ARRIVAL_SPOT_AFTER_OPTION_SOURCE_TIME"
            else:
                spot, status = dict(anchor), "PRIOR_ARRIVAL_SAME_PREFLIGHT_ROSTER"
            windows[symbol].append({
                "sequence": seq, "underlying": symbol, "token": record.instrument.token,
                "expiry": binding.descriptor.expiry, "strike": binding.descriptor.strike,
                "option_type": binding.descriptor.option_type,
                "timestamp_ns": record.timestamp_ns,
                "exchange_timestamp_ns": record.exchange_timestamp_ns,
                "provider_session_id": record.provider_session_id,
                "provider_sequence_number": record.provider_sequence_number,
                "ltp": record.ltp, "bid": record.bid, "ask": record.ask,
                "oi": record.oi, "volume": record.volume,
                "roster": evidence, "spot": spot, "spot_status": status,
                "iv": None, "iv_status": "NATIVE_IV_NOT_RECORDED",
                "authorizes_signals": False,
            })
        return {"stream_id": page.stream_id, "audit": audit, "spot": anchors,
                "recent": {name: list(windows[name]) for name in STREAMS}}


def open_shadow_iv_sampler(reader, directory, dictionary, *, name="iv-shadow-sampler", page_size=128):
    """Explicit private worker. Caller owns checkpoint lifetime and CPU budget."""
    checkpoint = ExternalProjectionCheckpoint(directory, name, reducer_contract=CONTRACT)
    try:
        consumer = ExternalProjectionConsumer(reader, checkpoint, page_size=page_size)
    except BaseException:
        checkpoint.close()
        raise
    return consumer, checkpoint, ShadowIVSamplerReducer(dictionary)
