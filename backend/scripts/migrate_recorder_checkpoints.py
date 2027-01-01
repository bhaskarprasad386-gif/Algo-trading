"""Safe offline maintenance CLI for legacy recorder shards.

Idempotently upgrades unverified shards; already verified v2 shards use metadata only.
Optionally provisions covering indexes (FAST_SEQUENCE_INDEX, RECEIVE_FLOOR_INDEX)
and backfills verified recorder_committed_checkpoints bound to the stream
identity in journal_arrival_sequence.sqlite3.

Never run against a shard with an active live writer unless the recorder is
stopped or the shard is a closed historical day.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys

BACKEND_DIR = Path(__file__).resolve().parents[1]
if str(BACKEND_DIR) not in sys.path:
    sys.path.insert(0, str(BACKEND_DIR))

from app.market_data.arrival_sequence_coordinator import SQLiteArrivalSequenceCoordinator
from app.market_data.daily_shard_catalog import SHARD_SUFFIX
from app.market_data.recorder_startup_watermarks import migrate_shard_checkpoint_offline


def migrate_directory(
    journal_base: Path, *, source: str = "shared-index-runner", timeframe: str = "tick",
    provision_indexes: bool = True,
) -> list[dict[str, object]]:
    coordinator = SQLiteArrivalSequenceCoordinator(journal_base)
    try:
        stream_identity = coordinator.stream_identity
        pattern = f"{journal_base.stem}_????_??_??{journal_base.suffix or SHARD_SUFFIX}"
        shards = sorted(journal_base.parent.glob(pattern))
        if journal_base.is_file():
            shards.insert(0, journal_base)
        results = []
        max_sequence = 0
        for shard in shards:
            res = migrate_shard_checkpoint_offline(
                shard,
                source=source,
                timeframe=timeframe,
                stream_identity=stream_identity,
                provision_indexes=provision_indexes,
            )
            max_sequence = max(max_sequence, int(res["committed_sequence"]))
            results.append(res)
        if max_sequence > 0:
            coordinator.ensure_at_least(source=source, timeframe=timeframe, minimum=max_sequence)
        return results
    finally:
        coordinator.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="Offline recorder checkpoint & index migration")
    parser.add_argument("journal_base", type=Path, help="Path to shared_index_observations.sqlite3")
    parser.add_argument("--source", default="shared-index-runner")
    parser.add_argument("--timeframe", default="tick")
    parser.add_argument("--no-indexes", action="store_true", help="Skip creating covering indexes")
    args = parser.parse_args()
    results = migrate_directory(
        args.journal_base,
        source=args.source,
        timeframe=args.timeframe,
        provision_indexes=not args.no_indexes,
    )
    print(json.dumps(results, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
