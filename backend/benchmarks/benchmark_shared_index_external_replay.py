"""Reproducible replay-only profile; no broker, live orders or production state.

Run from backend with PYTHONPATH=. python benchmarks/benchmark_shared_index_external_replay.py.
Timing is diagnostic; the exact FIFO, payload stripping and SQL scaling checks
are deterministic gates. The separate paced test qualifies ingress contention.
"""
from __future__ import annotations

import argparse
from contextlib import contextmanager
from dataclasses import replace
import json
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from time import monotonic, process_time, time_ns

from benchmarks.benchmark_shared_index_production_paced import record, wait_for
from app.market_data.registry import InstrumentDescriptor
from app.market_data.shared_index_event_transport import LANES
from app.market_data.shared_index_observation_journal import SharedIndexObservationJournal
from app.market_data.shared_index_process_snapshot import FeedProcessSnapshotPublisher
from app.market_data import shared_index_external_replay as replay


class Projection:
    def __init__(self):
        self.records = tuple(record(lane, i) for lane, count in
                             (("spot", 2), ("futures", 2), ("options", 48)) for i in range(count))
        self.descriptors = tuple(InstrumentDescriptor(
            key=r.instrument, symbol=r.symbol, instrument_type=r.instrument_type.value,
            exchange=r.instrument.exchange, segment=r.instrument.segment, expiry=r.expiry,
            strike=r.strike, option_type=r.option_type.value if r.option_type else None,
            underlying=r.underlying,
            expiry_type=("WEEKLY" if r.underlying == "NIFTY" else "MONTHLY") if r.option_type else None,
        ) for r in self.records)

    def capture_process_export(self):
        return dict(enabled=True, initial_option_bootstrap_done=True, run_generation=1,
                    durable_admission_failed=False, records=self.records, descriptors=self.descriptors,
                    lanes={lane: dict(status="RUNNING", generation=1, local_loss_events=0) for lane in LANES})


def run(events=12_000, trials=3):
    if not 1 <= events <= 120_000 or not 1 <= trials <= 10:
        raise ValueError("use 1..120000 events and 1..10 trials")
    with TemporaryDirectory(prefix="external-replay-profile-") as root:
        path = Path(root) / "journal.sqlite3"
        mailbox = Path(root) / "feed.json"
        journal = SharedIndexObservationJournal(
            str(path), spool_path=str(path) + ".spool", external_replay_enabled=True,
            spool_append_batch_wait_seconds=0, spool_checkpoint_interval_seconds=.25,
        )
        journal.start()
        publisher = FeedProcessSnapshotPublisher(Projection(), mailbox, journal=journal, interval_seconds=.5)
        try:
            base_time = time_ns()
            records = [replace(record("options" if i % 20 < 17 else
                                      "futures" if i % 20 < 19 else "spot", i),
                               timestamp_ns=base_time + i) for i in range(events)]
            for start in range(0, events, 64):
                journal.admit_spool_batch(tuple(records[start:start + 64]))
            assert wait_for(lambda: journal.recorder_snapshot()["sqlite_committed"] == events, 120)
            assert publisher.publish_once()
            publisher.start()
            reader = replay.ExternalFeedReplayReader(path, mailbox)

            def consume():
                after, pages = 0, 0
                while after < events:
                    page = reader.page(after_sequence=after)
                    assert page.observations
                    for item in page.observations:
                        assert item.sequence == after + 1
                        original = records[after]
                        assert (item.record.instrument, item.record.timestamp_ns, item.record.ltp,
                                item.record.volume, item.record.oi, item.record.payload) == (
                                    original.instrument, original.timestamp_ns, original.ltp,
                                    original.volume, original.oi, {})
                        after += 1
                    assert page.next_sequence == after
                    pages += 1
                assert after == events
                return pages

            timings = []
            for _ in range(trials):
                wall, cpu = monotonic(), process_time()
                pages = consume()
                timings.append({"wall_seconds": monotonic() - wall, "cpu_seconds": process_time() - cpu})
            statements, payload_statements = 0, 0
            original_read = replay._readonly

            def trace(sql):
                nonlocal statements, payload_statements
                statements += 1
                payload_statements += int(sql.lstrip().startswith("WITH requested"))

            @contextmanager
            def traced(path, deadline):
                with original_read(path, deadline) as db:
                    db.set_trace_callback(trace)
                    yield db

            replay._readonly = traced
            try:
                assert consume() == pages
            finally:
                replay._readonly = original_read
            # Fixture has one source-day shard except the rare midnight boundary.
            shard_count = len(journal.try_external_replay_manifest()["shards"])
            assert 0 < payload_statements <= 2 * pages * shard_count
            assert statements <= pages * (4 + 10 * shard_count), "unexpected per-row SQL round trips"
            return {"events": events, "pages": pages, "shards": shard_count,
                    "statements": statements, "payload_statements": payload_statements,
                    "median_wall_seconds": median(row["wall_seconds"] for row in timings),
                    "median_cpu_seconds": median(row["cpu_seconds"] for row in timings),
                    "trials": timings, "exact_fifo": True}
        finally:
            publisher.stop()
            journal.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--events", type=int, default=12000)
    parser.add_argument("--trials", type=int, default=3)
    args = parser.parse_args()
    print(json.dumps(run(args.events, args.trials), indent=2))
