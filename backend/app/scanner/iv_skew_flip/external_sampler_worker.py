"""Opt-in read-only-feed IV shadow decision worker, never a live scanner.

Consumes a stamped committed journal from sequence zero. This executable has
no broker cache, REST calls, WebSocket owner, strategy alerts or order routes.
Native IV stays explicitly unknown until an actual durable decision producer
is wired. Private checkpoint is a bounded qualification store.
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path
import signal
from threading import Event

from app.core.service_watchdog import ServiceWatchdog
from app.core.process_cpu_budget import ProcessCPUBudget
from app.market_data.admission_roster_dictionary import AdmissionRosterDictionary
from app.market_data.shared_index_external_replay import ExternalFeedReplayReader
from .external_sampler_transaction import open_shadow_iv_decision_sampler, WINDOW


def _overlap(left, right):
    return left.is_relative_to(right) or right.is_relative_to(left)


def validate_paths(journal, snapshot, private, rosters):
    journal, snapshot = Path(journal).resolve(), Path(snapshot).resolve()
    private, rosters = Path(private).resolve(strict=True), Path(rosters).resolve(strict=True)
    if not private.is_dir() or not rosters.is_dir():
        raise ValueError("provisioned private and roster directories required")
    if any(_overlap(private, other) for other in (journal.parent, snapshot.parent, rosters)):
        raise ValueError("private checkpoint overlaps read-only feed input")
    return journal, snapshot, private, rosters


def _native_paths(private, producer_db, captures):
    if (producer_db is None) != (captures is None):
        raise ValueError("native producer database and capture directory must be supplied together")
    if producer_db is None:
        return None,None
    db, directory = Path(producer_db).resolve(),Path(captures).resolve(strict=True)
    if not directory.is_dir() or any(_overlap(Path(private).resolve(), p) for p in (db.parent,directory)):
        raise ValueError("private checkpoint overlaps native evidence input")
    if db.exists() and not db.is_file():
        raise ValueError("native producer database must be a file")
    return db,directory


def run_worker(journal, snapshot, private, rosters, *, name, page_size, cpu_fraction, stop, watchdog,
               producer_db=None, captures=None):
    journal, snapshot, private, rosters = validate_paths(journal, snapshot, private, rosters)
    ProcessCPUBudget(cpu_fraction)  # validate before opening checkpoint
    reader = ExternalFeedReplayReader(journal, snapshot)
    dictionary = AdmissionRosterDictionary(rosters)
    producer_db,captures = _native_paths(private,producer_db,captures)
    provider = capture_store = None
    if producer_db is not None:
        from .native_iv_decision_producer import NativeDecisionReplayProvider
        from .native_iv_capture import NativeIVCaptureStore
        provider = NativeDecisionReplayProvider(producer_db)
        capture_store = NativeIVCaptureStore(captures)
    consumer, checkpoint, reducer = open_shadow_iv_decision_sampler(
        reader, private, dictionary, name=name, page_size=page_size,
        decision_provider=provider,capture_store=capture_store,
        require_native_provider=provider is not None,
    )

    def publish(status):
        print(json.dumps({**status, "mode": "IV_SHADOW_DECISIONS",
                          "native_decision_provider": provider is not None, "authorizes_signals": False,
                          "orders_enabled": False}, sort_keys=True), flush=True)

    with checkpoint:
        watchdog.ready()
        try:
            publish(consumer.snapshot())
            consumer.run_forever(
                reducer, stop, cpu_budget_fraction=cpu_fraction,
                progress_callback=watchdog.pulse, status_callback=publish,
            )
        finally:
            watchdog.stopping()
            publish(consumer.snapshot())


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--journal-path", type=Path, required=True)
    parser.add_argument("--snapshot-path", type=Path, required=True)
    parser.add_argument("--roster-dictionary-directory", type=Path, required=True)
    parser.add_argument("--checkpoint-directory", type=Path, required=True)
    parser.add_argument("--consumer-name", default="iv-shadow-decisions")
    parser.add_argument("--native-producer-db",type=Path)
    parser.add_argument("--native-capture-directory",type=Path)
    parser.add_argument("--page-size", type=int, default=32)
    parser.add_argument("--cpu-budget-fraction", type=float, default=.15)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--check-config", action="store_true")
    mode.add_argument("--shadow-only", action="store_true")
    args = parser.parse_args(argv)
    try:
        validate_paths(args.journal_path,args.snapshot_path,args.checkpoint_directory,
                       args.roster_dictionary_directory)
        _native_paths(args.checkpoint_directory,args.native_producer_db,args.native_capture_directory)
        ProcessCPUBudget(args.cpu_budget_fraction)
        if not 1 <= args.page_size <= WINDOW:
            raise ValueError("page size outside sampler window")
        from app.market_data.shared_index_external_replay import _NAME
        if not _NAME.fullmatch(args.consumer_name):
            raise ValueError("invalid consumer name")
    except (ValueError,OSError) as exc:
        parser.error(str(exc))
    if args.check_config:
        print("IV shadow worker configuration valid (no checkpoint, broker or replay opened)",flush=True)
        return 0
    stop = Event()
    previous = {}
    try:
        for sig in (signal.SIGINT,signal.SIGTERM):
            previous[sig] = signal.signal(sig,lambda *_: stop.set())
        run_worker(args.journal_path,args.snapshot_path,args.checkpoint_directory,
                   args.roster_dictionary_directory,name=args.consumer_name,page_size=args.page_size,
                   cpu_fraction=args.cpu_budget_fraction,stop=stop,watchdog=ServiceWatchdog(),
                   producer_db=args.native_producer_db,captures=args.native_capture_directory)
    finally:
        for sig,handler in previous.items():
            signal.signal(sig,handler)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
