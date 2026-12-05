"""Source-event replay edge matrix for the Early Move detector.

The tests protect identity, quote eligibility, cumulative-volume reset, and
bucket-boundary behavior without changing the frozen strategy thresholds.
"""
from types import SimpleNamespace

import pytest

from app.scanner.iv_skew_flip.early_move import IVEarlyMoveDetector


TOKEN = "NIFTY-25000-CE"
NS = 1_800_000_000_000_000_000


def _quote(timestamp, *, volume=100, bid=99.5, ask=100.5, token=TOKEN):
    return SimpleNamespace(
        token=token,
        timestamp_ns=timestamp,
        volume=volume,
        option_type="CE",
        bid=bid,
        ask=ask,
    )


def _metric(timestamp, *, spot_timestamp=None, iv=0.22, token=TOKEN):
    return {
        "token": token,
        "source_timestamp_ns": timestamp,
        "spot_timestamp_ns": timestamp if spot_timestamp is None else spot_timestamp,
        "iv_input": "BID_ASK_MIDPOINT",
        "iv": iv,
    }


def _update(detector, quote, metrics=None, *, now=None):
    stamp = quote.timestamp_ns if now is None else now
    return detector.update(
        quotes=(quote,),
        metrics=() if metrics is None else metrics,
        spot_price=25000.0,
        now_ns=stamp,
        spot_timestamp_ns=stamp,
    )


@pytest.mark.parametrize(
    "bad_timestamp",
    [True, False, 0, -1, "1800000000000000000", [], {}, None],
)
def test_invalid_metric_source_identity_is_ignored_without_refresh_failure(
    bad_timestamp,
):
    detector = IVEarlyMoveDetector()
    quote = _quote(NS)
    metric = _metric(NS)
    metric["source_timestamp_ns"] = bad_timestamp

    result = _update(detector, quote, (metric,))

    assert result["state"] == "WATCH"
    assert TOKEN not in detector._last


@pytest.mark.parametrize(
    "bid,ask",
    [
        (None, 100.0),
        (0.0, 100.0),
        (101.0, 100.0),
        (90.0, 110.0),  # spread exceeds the frozen 8% eligibility ceiling
    ],
)
def test_ineligible_quote_never_advances_source_or_volume_baseline(bid, ask):
    detector = IVEarlyMoveDetector()
    quote = _quote(NS, bid=bid, ask=ask)

    _update(detector, quote, (_metric(NS),))

    assert TOKEN not in detector._last
    assert TOKEN not in detector._volume_buckets


def test_future_quote_and_future_spot_provenance_are_rejected():
    detector = IVEarlyMoveDetector()
    quote = _quote(NS + 1)

    _update(detector, quote, (_metric(NS + 1),), now=NS)

    assert TOKEN not in detector._last

    quote = _quote(NS + 2)
    _update(
        detector,
        quote,
        (_metric(NS + 2, spot_timestamp=NS + 3),),
        now=NS + 2,
    )
    assert TOKEN not in detector._last


def test_cumulative_volume_reset_reseeds_without_negative_or_spurious_delta():
    detector = IVEarlyMoveDetector()

    _update(detector, _quote(NS, volume=100), (_metric(NS),))
    _update(detector, _quote(NS + 1_000_000_000, volume=5), (_metric(NS + 1_000_000_000),))

    assert detector._last[TOKEN].volume == 5
    assert sum(detector._volume_buckets[TOKEN].values()) == 0

    _update(
        detector,
        _quote(NS + 2_000_000_000, volume=15),
        (_metric(NS + 2_000_000_000),),
    )
    assert detector._last[TOKEN].volume == 15
    assert sum(detector._volume_buckets[TOKEN].values()) == 10


def test_short_bucket_boundary_crossing_drops_only_ambiguous_volume_delta():
    detector = IVEarlyMoveDetector()
    first = NS + 9_000_000_000
    crossed = NS + 11_000_000_000
    same_bucket = NS + 12_000_000_000

    _update(detector, _quote(first, volume=100), (_metric(first),))
    _update(detector, _quote(crossed, volume=140), (_metric(crossed),))
    assert detector._last[TOKEN].timestamp_ns == crossed
    assert sum(detector._volume_buckets[TOKEN].values()) == 0

    _update(
        detector,
        _quote(same_bucket, volume=155),
        (_metric(same_bucket),),
    )
    assert detector._last[TOKEN].timestamp_ns == same_bucket
    assert sum(detector._volume_buckets[TOKEN].values()) == 15


def test_cumulative_volume_reset_discards_previous_counter_epoch_history():
    detector = IVEarlyMoveDetector()
    start_bucket = NS // detector.BUCKET_NS
    start = start_bucket * detector.BUCKET_NS

    _update(detector, _quote(start, volume=100), (_metric(start),))
    for offset in range(1, 14):
        stamp = start + offset * detector.BUCKET_NS
        _update(
            detector,
            _quote(stamp, volume=100 + offset * 10),
            (_metric(stamp),),
        )

    assert sum(detector._volume_buckets[TOKEN].values()) == 130
    assert detector._first_volume_bucket[TOKEN] == start_bucket

    reset_stamp = start + 14 * detector.BUCKET_NS
    _update(
        detector,
        _quote(reset_stamp, volume=3),
        (_metric(reset_stamp),),
    )

    reset_bucket = reset_stamp // detector.BUCKET_NS
    assert detector._last[TOKEN].volume == 3
    assert detector._volume_buckets[TOKEN] == {}
    assert detector._first_volume_bucket[TOKEN] == reset_bucket

    next_stamp = reset_stamp + detector.BUCKET_NS
    _update(
        detector,
        _quote(next_stamp, volume=8),
        (_metric(next_stamp),),
    )
    assert detector._volume_buckets[TOKEN] == {next_stamp // detector.BUCKET_NS: 5}
    assert detector._first_volume_bucket[TOKEN] == reset_bucket

def test_volume_counter_reset_is_token_local_and_delayed_old_epoch_tick_is_ignored():
    detector = IVEarlyMoveDetector()
    other_token = "NIFTY-25000-PE"
    first = NS
    second = NS + 1_000_000_000

    quotes = (
        _quote(first, volume=100, token=TOKEN),
        _quote(first, volume=500, token=other_token),
    )
    metrics = (
        _metric(first, token=TOKEN),
        _metric(first, token=other_token),
    )
    detector.update(
        quotes=quotes,
        metrics=metrics,
        spot_price=25000.0,
        now_ns=first,
        spot_timestamp_ns=first,
    )

    detector.update(
        quotes=(
            _quote(second, volume=4, token=TOKEN),
            _quote(second, volume=510, token=other_token),
        ),
        metrics=(
            _metric(second, token=TOKEN),
            _metric(second, token=other_token),
        ),
        spot_price=25001.0,
        now_ns=second,
        spot_timestamp_ns=second,
    )

    # The reset starts a new epoch only for TOKEN; PE keeps its own history.
    assert detector._last[TOKEN].volume == 4
    assert detector._last[other_token].volume == 510
    assert detector._volume_buckets[TOKEN] == {}
    assert sum(detector._volume_buckets[other_token].values()) == 10

    delayed = NS + 500_000_000
    detector.update(
        quotes=(_quote(delayed, volume=900, token=TOKEN),),
        metrics=(_metric(delayed, token=TOKEN),),
        spot_price=25002.0,
        now_ns=second + 1,
        spot_timestamp_ns=second,
    )
    assert detector._last[TOKEN].timestamp_ns == second
    assert detector._last[TOKEN].volume == 4
    assert detector._volume_buckets[TOKEN] == {}

    next_stamp = second + 1_000_000_000
    detector.update(
        quotes=(_quote(next_stamp, volume=9, token=TOKEN),),
        metrics=(_metric(next_stamp, token=TOKEN),),
        spot_price=25003.0,
        now_ns=next_stamp,
        spot_timestamp_ns=next_stamp,
    )
    assert detector._volume_buckets[TOKEN] == {next_stamp // detector.BUCKET_NS: 5}
