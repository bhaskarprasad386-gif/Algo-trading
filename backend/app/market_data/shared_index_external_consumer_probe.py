"""Opt-in shadow replay process; validates canonical journal pages, never trades."""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import signal
from threading import Event
from app.core.service_watchdog import ServiceWatchdog

from .shared_index_external_replay import (
    ExternalConsumerCheckpoint, ExternalDurableConsumer, ExternalFeedReplayReader,
)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--journal-path", required=True, type=Path)
    parser.add_argument("--snapshot-path", required=True, type=Path)
    parser.add_argument("--checkpoint-directory", required=True, type=Path)
    parser.add_argument("--consumer-name", required=True)
    parser.add_argument("--validation-only", required=True, action="store_true",
                        help="acknowledge validated pages only; never execute strategy or orders")
    args = parser.parse_args(argv)
    reader = ExternalFeedReplayReader(args.journal_path, args.snapshot_path)
    if args.checkpoint_directory.resolve() == reader.base.parent:
        parser.error("checkpoint directory must be separate from the journal directory")
    stop = Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    with ExternalConsumerCheckpoint(args.checkpoint_directory, args.consumer_name) as checkpoint:
        consumer = ExternalDurableConsumer(reader, checkpoint)
        # The actual page read verifies checksum, identity and canonical fields.
        # This shadow sink intentionally has no business side effects.
        watchdog = ServiceWatchdog()
        watchdog.ready()
        print("external replay validation worker started", flush=True)
        try:
            consumer.run_forever(
                lambda _page: True, stop,
                progress_callback=watchdog.pulse,
                status_callback=lambda status: print(json.dumps(status), flush=True),
            )
        finally:
            watchdog.stopping()
            print(json.dumps(consumer.snapshot()), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
