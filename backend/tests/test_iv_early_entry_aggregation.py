from dataclasses import dataclass

from app.scanner.iv_skew_flip.alerts.aggregation import SourceMinuteAggregator, NS_PER_MINUTE


@dataclass
class Sample:
    token: str = "123"
    underlying: str = "NIFTY"
    expiry: str = "2026-11-19"
    strike: float = 25000
    option_type: str = "CE"
    sampled_at_ns: int = 0
    source_timestamp_ns: int = 0
    spot_timestamp_ns: int = 0
    spot_price: float = 25000
    iv: float = 12
    iv_input: str = "BID_ASK_MIDPOINT"
    bid: float = 99
    ask: float = 101
    ltp: float = 100
    oi: int = 1000
    oi_timestamp_ns: int = 0
    volume: int = 100


@dataclass
class Spot:
    price: float
    timestamp_ns: int


def test_source_observations_are_retained_even_while_spot_minute_is_partial():
    agg = SourceMinuteAggregator()
    base = 1_800_000_000_000_000_000
    sample = Sample(sampled_at_ns=base, source_timestamp_ns=base+1,
                    spot_timestamp_ns=base+1, oi_timestamp_ns=base+1)
    agg.ingest([sample, sample], Spot(25000, base+1), now_ns=base+30_000_000_000)
    rows = agg.option_history("123", now_ns=base+30_000_000_000)
    assert len(rows) == 1
    assert rows[0].source_timestamp_ns == base+1
    assert agg.spot_bars(now_ns=base+30_000_000_000) == ()


def test_completed_minute_bucket_emits_one_source_observation():
    agg = SourceMinuteAggregator()
    base = 1_800_000_000_000_000_000
    sample = Sample(sampled_at_ns=base, source_timestamp_ns=base+1,
                    spot_timestamp_ns=base+1, oi_timestamp_ns=base+1)
    agg.ingest([sample], Spot(25000, base+1), now_ns=base+NS_PER_MINUTE+1)
    rows = agg.option_history("123", now_ns=base+NS_PER_MINUTE+1)
    bars = agg.spot_bars(now_ns=base+NS_PER_MINUTE+1)
    assert len(rows) == 1
    assert len(bars) == 1
    assert bars[0].open == bars[0].high == bars[0].low == bars[0].close == 25000


def test_repeated_spot_source_timestamp_does_not_change_bar():
    agg = SourceMinuteAggregator()
    base = 1_800_000_000_000_000_000
    agg.ingest([], Spot(25000, base+1), now_ns=base+10_000_000_000)
    agg.ingest([], Spot(25100, base+1), now_ns=base+20_000_000_000)
    # Still a partial bucket; no completed bar can be emitted.
    assert agg.spot_bars(now_ns=base+30_000_000_000) == ()
    bar = agg.spot_bars(now_ns=base+NS_PER_MINUTE)[0]
    assert (bar.open, bar.high, bar.low, bar.close) == (25000,)*4
    assert agg.spot_timestamp_conflicts == 1
    assert agg.conflicts_with_spot(base+1, 25100)


def test_distinct_option_changes_in_same_minute_are_both_preserved():
    agg = SourceMinuteAggregator()
    base = 1_800_000_000_000_000_000
    first = Sample(sampled_at_ns=base, source_timestamp_ns=base+1,
                   spot_timestamp_ns=base+1, oi_timestamp_ns=base+1, iv=12.0)
    second = Sample(sampled_at_ns=base+10_000_000_000,
                    source_timestamp_ns=base+10_000_000_000,
                    spot_timestamp_ns=base+10_000_000_000,
                    oi_timestamp_ns=base+10_000_000_000, iv=12.4)
    agg.ingest([first], Spot(25000, base+1), now_ns=base+11_000_000_000)
    agg.ingest([second], Spot(25001, base+10_000_000_000), now_ns=base+12_000_000_000)
    rows = agg.option_history("123", now_ns=base+12_000_000_000)
    assert [row.iv for row in rows] == [12.0, 12.4]
    assert [row.source_timestamp_ns for row in rows] == [base+1, base+10_000_000_000]


def test_oi_change_is_preserved_when_price_quote_timestamp_is_unchanged():
    agg = SourceMinuteAggregator()
    base = 1_800_000_000_000_000_000
    first = Sample(sampled_at_ns=base, source_timestamp_ns=base+1,
                   spot_timestamp_ns=base+1, oi_timestamp_ns=base+1, oi=1000)
    oi_update = Sample(sampled_at_ns=base+5_000_000_000,
                       source_timestamp_ns=base+1,
                       spot_timestamp_ns=base+1,
                       oi_timestamp_ns=base+5_000_000_000, oi=900)
    agg.ingest([first], None, now_ns=base+6_000_000_000)
    agg.ingest([oi_update], None, now_ns=base+7_000_000_000)
    rows = agg.option_history("123", now_ns=base+7_000_000_000)
    assert len(rows) == 2
    assert [row.oi for row in rows] == [1000, 900]
    assert [row.source_timestamp_ns for row in rows] == [base+1, base+1]
    assert rows[1].oi_timestamp_ns > rows[0].oi_timestamp_ns


def test_sampler_history_rehydrates_full_retained_option_and_spot_window():
    class HistorySampler:
        def __init__(self, rows):
            self.rows = rows

        def history_snapshot(self, token):
            return tuple(row for row in self.rows if row.token == token)

    base = 1_800_000_000_000_000_000
    minute = NS_PER_MINUTE
    old = Sample(
        sampled_at_ns=base, source_timestamp_ns=base - 391 * minute,
        spot_timestamp_ns=base - 391 * minute, oi_timestamp_ns=base - 391 * minute,
        iv=10.0,
    )
    first = Sample(
        sampled_at_ns=base, source_timestamp_ns=base + 1_000_000_000,
        spot_timestamp_ns=base + 1_000_000_000,
        oi_timestamp_ns=base + 1_000_000_000, iv=12.0,
    )
    second = Sample(
        sampled_at_ns=base + minute, source_timestamp_ns=base + minute + 1_000_000_000,
        spot_timestamp_ns=base + minute + 1_000_000_000,
        oi_timestamp_ns=base + minute + 1_000_000_000, iv=12.5,
    )
    aggregator = SourceMinuteAggregator(retention_minutes=390)

    restored = aggregator.restore_sampler_history(
        HistorySampler([old, first, second]), ("123",), now_ns=base + 2 * minute,
    )

    assert restored == 3
    rows = aggregator.option_history("123", now_ns=base + 2 * minute)
    assert [row.iv for row in rows] == [12.0, 12.5]
    bars = aggregator.spot_bars(now_ns=base + 2 * minute)
    assert len(bars) == 2
    assert [bar.close for bar in bars] == [25000, 25000]

def test_sampler_history_rehydrates_dedicated_durable_spot_ticks():
    class HistorySampler:
        def __init__(self, rows):
            self.rows = rows

        def history_snapshot(self, token):
            return tuple(row for row in self.rows if row.token == token)

        def spot_history_snapshot(self, *, now_ns):
            return (
                (base + 1_000_000_000, 25000.0),
                (base + 20_000_000_000, 25002.0),
                (base + minute + 1_000_000_000, 25001.0),
            )

    base = 1_800_000_000_000_000_000
    minute = NS_PER_MINUTE
    # Paired option observations intentionally contain only one sparse spot
    # point; the dedicated spot journal must be preferred during recovery.
    sample = Sample(
        sampled_at_ns=base + minute,
        source_timestamp_ns=base + minute + 2_000_000_000,
        spot_timestamp_ns=base + minute + 2_000_000_000,
        spot_price=24999.0,
        oi_timestamp_ns=base + minute + 2_000_000_000,
        iv=12.0,
    )
    aggregator = SourceMinuteAggregator(retention_minutes=390)

    aggregator.restore_sampler_history(
        HistorySampler([sample]), ("123",), now_ns=base + 2 * minute,
    )

    bars = aggregator.spot_bars(now_ns=base + 2 * minute)
    assert len(bars) == 2
    assert bars[0].open == 25000.0
    assert bars[0].high == 25002.0
    assert bars[0].close == 25002.0
    assert bars[1].close == 25001.0



def test_ordered_tail_matches_full_history_for_delays_duplicates_and_retention():
    agg = SourceMinuteAggregator(retention_minutes=15)
    now = 1_800_000_000_000_000_000
    stamps = [now-9, now-100, now-50, now-9, now-300, now-20]
    samples = [Sample(source_timestamp_ns=stamp, sampled_at_ns=now,
                      spot_timestamp_ns=stamp, oi_timestamp_ns=stamp, oi=i)
               for i, stamp in enumerate(stamps)]
    agg.ingest(samples, None, now_ns=now)
    full = agg.option_history("123", now_ns=now)
    assert len(full) == 5
    assert full[-1].oi == 3  # same source key replaced, never duplicated
    before = (now-9, now-9)
    eligible = tuple(row for row in full if row.source_timestamp_ns < before[0])
    assert agg.option_tail("123", before=before, now_ns=now, limit=3) == eligible[-3:]
    assert agg.option_tail("123", before=before, now_ns=now, limit=3,
                           predicate=lambda row: row.oi % 2 == 0) == tuple(row for row in eligible if row.oi % 2 == 0)[-3:]
    agg.ingest([], None, now_ns=now+15*NS_PER_MINUTE-50)
    assert [row.source_timestamp_ns for row in agg.option_history("123", now_ns=now+15*NS_PER_MINUTE)] == [now-50, now-20, now-9]


def test_bulk_spot_restore_does_not_prune_entire_option_history_for_each_tick(monkeypatch):
    agg = SourceMinuteAggregator()
    now = 1_800_000_000_000_000_000
    base = now - NS_PER_MINUTE
    samples = [Sample(source_timestamp_ns=base+i, sampled_at_ns=now,
                      spot_timestamp_ns=base+i, oi_timestamp_ns=base+i) for i in range(1, 100)]
    class Sampler:
        def history_snapshot(self, token):
            return samples
        def spot_history_snapshot(self, *, now_ns):
            return tuple((base+i, 25000+i) for i in range(1, 100))
    calls = []
    original = agg._prune
    def prune(cutoff):
        calls.append(cutoff)
        original(cutoff)
    monkeypatch.setattr(agg, "_prune", prune)
    assert agg.restore_sampler_history(Sampler(), ("123",), now_ns=now) == 99
    assert len(calls) == 2
    assert len(agg.option_history("123", now_ns=now)) == 99


def test_sparse_oi_tail_matches_full_history_after_duplicate_and_prune():
    from dataclasses import replace
    now = 1_800_000_000_000_000_000
    agg = SourceMinuteAggregator(retention_minutes=15)
    rows = [Sample(source_timestamp_ns=now-i, oi_timestamp_ns=now-i,
                   sampled_at_ns=now, oi=None) for i in range(1, 1001)]
    rows[899] = replace(rows[899], oi=0)
    rows[799] = replace(rows[799], oi=50)
    agg.ingest(rows, None, now_ns=now)
    # Update an existing key: remove one OI value, add another.
    agg.ingest([replace(rows[899], oi=None), replace(rows[699], oi=100)], None, now_ns=now)
    visits = []
    result = agg.option_tail("123", before=(now, now), now_ns=now,
                            limit=3, oi_only=True, predicate=lambda row: not visits.append(row))
    assert [row.oi for row in result] == [50, 100]
    assert len(visits) == 2  # No scan of the other 998 source observations.
    agg.ingest([], None, now_ns=now + 15*NS_PER_MINUTE-750)
    assert [row.oi for row in agg.option_tail("123", before=(now, now), now_ns=now,
                                            limit=3, oi_only=True)] == [100]


def test_dedicated_spot_journal_restores_with_empty_options():
    now = 1_800_000_000_000_000_000
    stamp = now - 2*NS_PER_MINUTE
    class Sampler:
        def history_snapshot(self, token):
            return ()
        def spot_history_snapshot(self, *, now_ns):
            return [(stamp, 25001.0)]
    agg = SourceMinuteAggregator()
    assert agg.restore_sampler_history(Sampler(), ("missing",), now_ns=now) == 0
    assert agg.spot_bars(now_ns=now)[0].close == 25001.0


def test_completed_bars_cache_reuses_only_unchanged_completed_buckets():
    base = 1_800_000_000_000_000_000
    minute = NS_PER_MINUTE
    agg = SourceMinuteAggregator(retention_minutes=15)
    agg.ingest([], Spot(25000, base+1), now_ns=base+minute+1)
    first = agg.spot_bars(now_ns=base+minute+1)
    assert len(first)==1
    assert agg.spot_bars(now_ns=base+minute+2) is first
    # Delayed source advance updates a completed bar, not the current minute.
    agg.ingest([], Spot(25010, base+2), now_ns=base+minute+3)
    corrected = agg.spot_bars(now_ns=base+minute+3)
    assert corrected is not first and corrected[0].high==25010
    assert corrected[0].close==25010 and first[0].close==25000
    # Partial minute updates must not invalidate completed history.
    agg.ingest([], Spot(25020, base+minute+4), now_ns=base+minute+4)
    assert agg.spot_bars(now_ns=base+minute+4) is corrected
    next_bars = agg.spot_bars(now_ns=base+2*minute)
    assert len(next_bars)==2 and next_bars[1].close==25020
    # Backward evaluation clock and forward retention must recompute.
    assert agg.spot_bars(now_ns=base+minute)==corrected
    agg.ingest([], None, now_ns=base+16*minute)
    assert len(agg.spot_bars(now_ns=base+16*minute))==1
    assert agg.spot_bars(now_ns=base+16*minute)[0].close==25020


def test_pre_normalized_observations_are_reused_without_losing_same_key_updates():
    from dataclasses import replace
    from app.scanner.iv_skew_flip.alerts.data_adapter import option_observation
    base = 1_800_000_000_000_000_000
    agg = SourceMinuteAggregator()
    row = option_observation(Sample(sampled_at_ns=base, source_timestamp_ns=base-1,
                                   oi_timestamp_ns=base-1, spot_timestamp_ns=base-1))
    agg.ingest_observations((row,), None, now_ns=base)
    assert agg.option_history("123", now_ns=base)[0] is row
    updated = replace(row, iv=13.0, iv_timestamp_ns=base+1)
    agg.ingest_observations((updated,), None, now_ns=base+1)
    assert agg.option_history("123", now_ns=base+1)==(updated,)
    assert agg.option_history("123", now_ns=base+1)[0] is updated


def test_distinct_momentum_tail_retains_oi_revisions_without_counting_them():
    a = SourceMinuteAggregator()
    base = 1_800_000_000_000_000_000
    samples = [Sample(source_timestamp_ns=base+i, sampled_at_ns=base+100,
                      spot_timestamp_ns=base+i, oi_timestamp_ns=base+10+i*4+j)
               for i in range(5) for j in range(3)]
    a.ingest(samples, None, now_ns=base+100)
    assert len(a.option_history("123", now_ns=base+100)) == 15
    tail = a.option_tail("123", before=(base+4,base+100), now_ns=base+100,
                         limit=4, distinct_quotes=True)
    assert [x.source_timestamp_ns for x in tail] == [base+i for i in range(4)]
    assert [x.oi_timestamp_ns for x in tail] == [base+12+i*4 for i in range(4)]


def test_wall_conflict_survives_same_event_replacement():
    from dataclasses import replace
    from app.scanner.iv_skew_flip.alerts.data_adapter import option_observation
    base = 1_800_000_000_000_000_000
    row = replace(option_observation(Sample(sampled_at_ns=base,
        source_timestamp_ns=base, spot_timestamp_ns=base, oi_timestamp_ns=base)),
        iv_input="BROKER_NATIVE", iv_source="ANGEL_ONE", iv_timestamp_ns=base)
    agg = SourceMinuteAggregator()
    conflicting = replace(row, iv=12.2, oi=1100)
    agg.ingest_observations([row, conflicting], None, now_ns=base)
    assert agg.wall_capture_conflict((conflicting,), prior_iv=None)
