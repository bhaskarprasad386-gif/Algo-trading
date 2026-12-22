"""Validation guards for the opt-in IV spool destination adapter."""
import pytest

from app.scanner.iv_skew_flip.spool_destination import commit_iv_spool_batch


def payload():
    return {
        "token": "123", "underlying": "NIFTY", "expiry": "2026-12-24",
        "strike": 26000.0, "option_type": "CE",
        "source_timestamp_ns": 123456789, "spot_timestamp_ns": 123456789,
        "sampled_at_ns": 123456789, "observation_kind": "WS_QUOTE",
    }


def test_empty_batch_does_not_open_database():
    commit_iv_spool_batch(lambda: (_ for _ in ()).throw(AssertionError()), [])


@pytest.mark.parametrize("mutation", [
    lambda p: p.pop("token"),
    lambda p: p.update(observation_kind="REST_SNAPSHOT"),
    lambda p: p.update(source_timestamp_ns=True),
    lambda p: p.update(source_timestamp_ns=-1),
])
def test_invalid_payload_rejected_before_opening_database(mutation):
    p = payload()
    mutation(p)
    with pytest.raises(ValueError):
        commit_iv_spool_batch(
            lambda: (_ for _ in ()).throw(AssertionError("database opened")),
            [{"identity": "123:123456789", "payload": p}],
        )


def test_mismatched_envelope_identity_rejected():
    with pytest.raises(ValueError, match="IDENTITY_MISMATCH"):
        commit_iv_spool_batch(
            lambda: (_ for _ in ()).throw(AssertionError("database opened")),
            [{"identity": "other:123456789", "payload": payload()}],
        )
