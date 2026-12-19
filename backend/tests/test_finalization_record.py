import json

import pytest

from app.backtesting.finalization_record import (
    finalization_maps, parse_finalization_record,
)


def record(**changes):
    data = {
        "version": 1, "session": "2026-12-18",
        "manifest_sha256": "a" * 64,
        "source": "drive", "finalized": True,
    }
    data.update(changes)
    return json.dumps(data).encode()


def test_finalized_record_maps_to_bound_manifest_inputs():
    parsed = parse_finalization_record(record())
    assert parsed.session == "2026-12-18"
    assert parsed.source == "drive"
    evidence, digests = finalization_maps([parsed])
    assert evidence == {"2026-12-18": True}
    assert digests == {"2026-12-18": "a" * 64}


@pytest.mark.parametrize("changes", [
    {"finalized": False}, {"finalized": 1}, {"version": True},
    {"session": "2026-02-30"}, {"session": "2026-12-1"},
    {"source": "unknown"}, {"manifest_sha256": "bad"},
])
def test_invalid_attestations_rejected(changes):
    with pytest.raises(ValueError):
        parse_finalization_record(record(**changes))


def test_duplicate_finalized_records_rejected():
    parsed = parse_finalization_record(record())
    with pytest.raises(ValueError, match="duplicate"):
        finalization_maps([parsed, parsed])
