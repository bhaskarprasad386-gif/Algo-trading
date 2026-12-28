"""Durability and integrity regressions for canonical spool frame proof caching."""
import json

import pytest

from app.market_data.shared_index_durable_spool import (
    SharedIndexDurableSpool,
    SpoolCorruptionError,
    _CanonicalFrameProofs,
)
from app.market_data.shared_index_segmented_spool import SharedIndexSegmentedSpool


@pytest.mark.parametrize("spool_type", [SharedIndexDurableSpool, SharedIndexSegmentedSpool])
def test_fsynced_frames_replay_without_second_canonical_encode(tmp_path, monkeypatch, spool_type):
    path = tmp_path / "verified.spool"
    payload = {"record": {"token": "1234", "price": 100.5, "name": "é"}}
    spool = spool_type(path)
    try:
        assert spool.append(payload) == 0
        raw = SharedIndexDurableSpool._frame(payload)[:-1]
        checksum = raw[-66:-2].decode("ascii")
        assert spool._canonical_proofs.matches(raw, checksum)

        with monkeypatch.context() as patch:
            def unexpected_reencode(_):
                raise AssertionError("fsynced canonical frame re-encoded")
            patch.setattr(SharedIndexDurableSpool, "_canonical",
                          staticmethod(unexpected_reencode))
            assert list(spool.replay()) == [(0, payload)]

        altered = raw.replace(b"100.5", b"100.6")
        assert not spool._canonical_proofs.matches(altered, checksum)
        with pytest.raises(SpoolCorruptionError, match="checksum mismatch"):
            SharedIndexDurableSpool._decode_frame(
                altered, proofs=spool._canonical_proofs
            )

        # A legacy noncanonical JSON envelope is valid only after full
        # canonical-body validation, never because of a cached proof.
        legacy = json.dumps(json.loads(raw), indent=2).encode("utf-8")
        assert not spool._canonical_proofs.matches(legacy, checksum)
        assert SharedIndexDurableSpool._decode_frame(
            legacy, proofs=spool._canonical_proofs
        ) == payload
    finally:
        spool.close()

    reopened = spool_type(path)
    try:
        assert not reopened._canonical_proofs._known
        assert list(reopened.replay()) == [(0, payload)]
    finally:
        reopened.close()


def test_canonical_frame_proofs_are_bounded_and_evictions_fall_back(monkeypatch):
    proofs = _CanonicalFrameProofs()
    monkeypatch.setattr(proofs, "LIMIT", 2)
    frames = tuple(SharedIndexDurableSpool._frame({"id": i}) for i in range(3))
    proofs.remember_fsynced(frames)
    assert len(proofs._known) == 2
    for i, frame in enumerate(frames):
        raw = frame[:-1]
        checksum = raw[-66:-2].decode("ascii")
        assert proofs.matches(raw, checksum) == (i > 0)
        assert SharedIndexDurableSpool._decode_frame(raw, proofs=proofs) == {"id": i}


def test_noncanonical_body_with_self_consistent_raw_hash_cannot_bypass_validation():
    import hashlib
    body = b'{ "payload":{"id":1},"version":1}'
    digest = hashlib.sha256(body).hexdigest()
    raw = b'{"body":' + body + b',"sha256":"' + digest.encode() + b'"}'
    proofs = _CanonicalFrameProofs()
    # No writer-generated proof exists for the noncanonical body.
    assert not proofs.matches(raw, digest)
    with pytest.raises(SpoolCorruptionError, match="checksum mismatch"):
        SharedIndexDurableSpool._decode_frame(raw, proofs=proofs)
