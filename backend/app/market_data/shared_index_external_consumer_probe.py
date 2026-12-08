"""Opt-in shadow replay process; validates canonical journal pages, never trades."""
from __future__ import annotations

import argparse
from contextlib import ExitStack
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
    parser.add_argument("--cpu-budget-fraction", type=float, default=None,
                        help="cooperative fraction of one CPU core between validated pages")
    parser.add_argument("--adaptive-min-cpu-fraction", type=float, default=None,
                        help="opt-in CPU PSI feedback; floor beneath the configured maximum")
    parser.add_argument("--cpu-allocation-directory", type=Path)
    parser.add_argument("--cpu-allocation-policy", type=Path)
    args = parser.parse_args(argv)
    if bool(args.cpu_allocation_directory) != bool(args.cpu_allocation_policy):
        parser.error("shared CPU allocation requires directory and policy")
    policy = None
    if args.cpu_allocation_policy is not None:
        from app.core.shared_cpu_budget import AllocationPolicy
        try:
            policy = AllocationPolicy.load(args.cpu_allocation_policy)
            slot = policy.worker(args.consumer_name)
            if (args.cpu_budget_fraction is not None and args.cpu_budget_fraction != slot.ceiling / 10000
                    or args.adaptive_min_cpu_fraction is not None and args.adaptive_min_cpu_fraction != slot.floor / 10000):
                raise ValueError("shared CPU slot does not match configured process limits")
            args.cpu_budget_fraction, args.adaptive_min_cpu_fraction = slot.ceiling / 10000, slot.floor / 10000
        except (ValueError, OSError) as exc:
            parser.error(str(exc))
    if args.adaptive_min_cpu_fraction is not None and args.cpu_budget_fraction is None:
        parser.error("adaptive CPU pacing requires --cpu-budget-fraction")
    if args.cpu_budget_fraction is not None:
        from .shared_index_external_replay import ExternalWorkerCPUBudget
        try:
            ExternalWorkerCPUBudget(args.cpu_budget_fraction, min_fraction=args.adaptive_min_cpu_fraction)
        except ValueError as exc:
            parser.error(str(exc))
    reader = ExternalFeedReplayReader(args.journal_path, args.snapshot_path)
    if args.checkpoint_directory.resolve() == reader.base.parent:
        parser.error("checkpoint directory must be separate from the journal directory")
    stop = Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())
    with ExitStack() as stack:
        shared_client = None
        if policy is not None:
            from app.core.shared_cpu_budget import SharedCPUClient
            shared_client = stack.enter_context(SharedCPUClient(args.cpu_allocation_directory, policy, args.consumer_name))
        checkpoint = stack.enter_context(ExternalConsumerCheckpoint(args.checkpoint_directory, args.consumer_name))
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
                cpu_budget_fraction=args.cpu_budget_fraction,
                adaptive_min_cpu_fraction=args.adaptive_min_cpu_fraction,
                shared_cpu_client=shared_client,
                status_callback=lambda status: print(json.dumps(status), flush=True),
            )
        finally:
            watchdog.stopping()
            print(json.dumps(consumer.snapshot()), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
