"""Read-only by default. Publishing a derived partition requires explicit opt-in."""
from __future__ import annotations

from contextlib import contextmanager, nullcontext
from functools import partial
import hashlib
import json
import os
import selectors
import subprocess
import time

from .drive_catalog_refresh import _idle, _run, lookup_drive_sessions
from .journal_rows import equivalent_choice, remember_rows, row_evidence
from .physical_archive_adapter import parse_physical_snapshot
from .physical_archive_inventory import parse_physical_inventory
from .physical_manifest_inspector import rclone_manifest_reader


class VerificationError(RuntimeError):
    pass


class SnapshotTie(VerificationError):
    """Multiple top-ranked sources need independent row verification."""


def plan_drive_verification(state_dir, *, sessions, pins=None):
    """Prioritize by declared rows only for byte checks. Never infer replay readiness."""
    catalog = lookup_drive_sessions(state_dir, sessions=sessions)
    pins = {} if pins is None else pins
    if set(pins) - set(catalog["sessions"]):
        raise ValueError("pin outside requested dates")
    plan = {}
    for day, rows in catalog["sessions"].items():
        if not rows:
            raise VerificationError(f"{day} missing")
        if any(r["metadata_status"] != "METADATA_VALID" or not r["manifest_sha256"]
               for r in rows):
            raise VerificationError(f"{day} incomplete metadata")
        if day in pins:
            choices = [r for r in rows if r["snapshot_id"] == pins[day]]
        else:
            largest = max(r["declared_records"] for r in rows)
            if largest <= 1:
                raise VerificationError(f"{day} single-record snapshot requires pin")
            choices = [r for r in rows if r["declared_records"] == largest]
            if len(choices) > 1:
                selected = equivalent_choice(state_dir, day, choices)
                if selected:
                    choices = [selected]
                else:
                    raise SnapshotTie(f"{day} specify a unique snapshot ID")
        if len(choices) != 1:
            raise VerificationError(f"{day} specify a unique snapshot ID")
        plan[day] = choices[0]
    return plan


@contextmanager
def _child(cmd, stdin=subprocess.DEVNULL):
    with subprocess.Popen(cmd, stdin=stdin, stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL) as child:
        try:
            yield child
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()


def _verify_component(part, guard, deadline, *, write=None):
    decoder = (["zstd", "-dc", "--memory=64MB"] if part.remote.endswith(".zst")
               else ["gzip", "-dc"])
    digest = hashlib.sha256()
    size = 0

    # A guard may query the service manager. Never do that per pipe read.
    next_check = 0.0

    def remaining():
        nonlocal next_check
        now = time.monotonic()
        if now >= next_check:
            _idle(guard)
            next_check = time.monotonic() + 0.5
        left = deadline - time.monotonic()
        if left <= 0:
            raise VerificationError("snapshot timeout")
        return min(left, 0.5)

    remaining()
    with _child(["rclone", "cat", part.remote, "--retries", "1"]) as source:
        with _child(decoder, source.stdout) as decoded:
            source.stdout.close()
            _idle(guard)
            with selectors.DefaultSelector() as selector:
                selector.register(decoded.stdout, selectors.EVENT_READ)
                while True:
                    if not selector.select(remaining()):
                        continue
                    chunk = os.read(decoded.stdout.fileno(), 256 * 1024)
                    if not chunk:
                        break
                    size += len(chunk)
                    if size > part.uncompressed_bytes:
                        raise VerificationError("component exceeds declared size")
                    digest.update(chunk)
                    if write is not None:
                        write(chunk)
            for proc in (decoded, source):
                while proc.poll() is None:
                    try:
                        proc.wait(timeout=remaining())
                    except subprocess.TimeoutExpired:
                        continue
                if proc.returncode:
                    raise VerificationError("transfer or decompression failed")
    _idle(guard)
    if size != part.uncompressed_bytes or digest.hexdigest() != part.sha256:
        raise VerificationError("component length or SHA-256 mismatch")
    return size


def verify_drive_sessions(state_dir, *, sessions, guard, pins=None,
                          max_session_bytes=32 * 1024**3, timeout_seconds=3600, audit_sqlite=False,
                          export_parquet=False, publish_parquet=False):
    """Preflight all dates, then stream one component at a time into SHA-256.

    audit_sqlite=True temporarily restores one DB and WAL under state_dir.
    export_parquet=True implies audit and publishes one local partition.
    publish_parquet=True uploads derived partitions sequentially and keeps only receipts.
    pins maps ISO dates to snapshot IDs. Nothing is written to the catalog.
    A failure raises without returning a partial batch as successful.
    """
    if type(publish_parquet) is not bool:
        raise TypeError("publication requires an explicit boolean")
    if type(max_session_bytes) is not int or max_session_bytes <= 0:
        raise ValueError("invalid byte budget")
    if type(timeout_seconds) is not int or not 1 <= timeout_seconds <= 86400:
        raise ValueError("invalid timeout")
    _idle(guard)
    plan = plan_drive_verification(state_dir, sessions=sessions, pins=pins)
    if export_parquet and publish_parquet:
        raise ValueError("choose local export or Drive publication")
    if export_parquet or publish_parquet:
        from .journal_parquet import preflight
        if export_parquet and len(plan) != 1:
            raise ValueError("export one session at a time")
        for day in plan:
            preflight(day)
    if any(not 0 < row["declared_bytes"] <= max_session_bytes for row in plan.values()):
        raise VerificationError("session exceeds byte budget")
    lock = nullcontext()
    if publish_parquet:
        from .drive_parquet import publication_lock
        lock = publication_lock(state_dir)
    with lock:
        return _execute(state_dir, plan, guard, timeout_seconds, audit_sqlite,
                        export_parquet, publish_parquet)


def _execute(state_dir, plan, guard, timeout_seconds, audit_sqlite, export_parquet, publish_parquet):
    reader = rclone_manifest_reader(runner=partial(_run, guard=guard),
                                    timeout_seconds=min(timeout_seconds, 60))
    receipts = {}
    for day, row in plan.items():
        _idle(guard)
        deadline = time.monotonic() + timeout_seconds
        remote = row["manifest_remote"]
        relative = remote.removeprefix("gdrive:AlgoTrading-Historical/")
        discovered = parse_physical_inventory(json.dumps([{"Path": relative}]))
        if (len(discovered) != 1 or discovered[0].manifest_remote != remote
                or discovered[0].session != day or discovered[0].snapshot_id != row["snapshot_id"]):
            raise VerificationError("invalid catalog identity")
        raw = reader(remote)
        if hashlib.sha256(raw).hexdigest() != row["manifest_sha256"]:
            raise VerificationError("manifest changed after discovery")
        snapshot = parse_physical_snapshot(raw, manifest_remote=remote)
        if (snapshot.records != row["declared_records"] or
                sum(p.uncompressed_bytes for p in snapshot.components) != row["declared_bytes"]):
            raise VerificationError("catalog metadata mismatch")
        if publish_parquet:
            from .drive_parquet import resume_partition
            existing = resume_partition(state_dir, snapshot, row["manifest_sha256"], guard, deadline)
            if existing is not None:
                _idle(guard)
                receipts[day] = dict(publication="REUSED", snapshot_id=row["snapshot_id"],
                                     manifest_remote=remote, manifest_sha256=row["manifest_sha256"],
                                     verified_bytes=0, payload_sha256_verified=False,
                                     sqlite_consistent=None, coverage_status="UNKNOWN",
                                     replay_qualified=False, parquet=existing)
                continue
        details = dict(sqlite_consistent=None, coverage_status="UNKNOWN")
        if audit_sqlite or export_parquet or publish_parquet:
            from .journal_audit import audit_snapshot
            details = audit_snapshot(state_dir, snapshot, guard, deadline, _verify_component,
                                     export_hash=row["manifest_sha256"] if export_parquet or publish_parquet else None,
                                     publish=publish_parquet)
            _idle(guard)
            remember_rows(state_dir, day, row, details)
            if publish_parquet:
                details["publication"] = "PUBLISHED"
            count = row["declared_bytes"]
        else:
            count = sum(_verify_component(p, guard, deadline) for p in snapshot.components)
        _idle(guard)
        receipts[day] = dict(snapshot_id=row["snapshot_id"], manifest_remote=remote,
                             manifest_sha256=row["manifest_sha256"], verified_bytes=count,
                             components=len(snapshot.components), payload_sha256_verified=True,
                             **details)
    return receipts


def compare_drive_snapshots(state_dir, *, session, first_id, second_id, guard,
                            max_session_bytes=32 * 1024**3, timeout_seconds=3600):
    """Audit two pinned versions sequentially. Compare sets, not callback ordering."""
    if first_id == second_id:
        raise ValueError("two different snapshot IDs required")
    _idle(guard)
    ids = (first_id, second_id)
    # Resolve both before spending bandwidth on either version.
    plans = [plan_drive_verification(state_dir, sessions=[session],
                                     pins={session: key})[session] for key in ids]
    if any(row["declared_bytes"] > max_session_bytes for row in plans):
        raise VerificationError("session exceeds byte budget")
    results = []
    for row in plans:
        result = verify_drive_sessions(
            state_dir, sessions=[session], pins={session: row["snapshot_id"]},
            guard=guard, max_session_bytes=max_session_bytes,
            timeout_seconds=timeout_seconds, audit_sqlite=True)[session]
        if (result["manifest_sha256"] != row["manifest_sha256"] or
                result["manifest_remote"] != row["manifest_remote"]):
            raise VerificationError("snapshot identity changed during comparison")
        results.append(result)
    first, second = results
    a, b = first["payload_set_sha256"], second["payload_set_sha256"]
    relation = "UNKNOWN"
    if a and b:
        relation = "SAME_SET" if a == b else "DIFFERENT_SET"
    left, right = first.get("journal_rows_sha256"), second.get("journal_rows_sha256")
    row_relation = "UNKNOWN"
    if left and right:
        row_relation = ("IDENTICAL" if left == right and first["journal_rows"] == second["journal_rows"]
                        else "DIFFERENT")
    return dict(session=session, first=first, second=second, journal_row_relation=row_relation,
                observation_delta=second["journal_rows"] - first["journal_rows"],
                broker_payload_relation=relation, replay_qualified=False)


def resolve_journal_tie(state_dir, *, session, guard, timeout_seconds=3600):
    """Audit tied sources sequentially, preserving completed evidence across retries."""
    _idle(guard)
    rows = lookup_drive_sessions(state_dir, sessions=[session])["sessions"][session]
    if not rows or any(r["metadata_status"] != "METADATA_VALID" for r in rows):
        raise VerificationError("complete manifest metadata required")
    top = max(r["declared_records"] for r in rows)
    choices = [r for r in rows if r["declared_records"] == top]
    if top <= 1 or len(choices) < 2:
        raise VerificationError("no eligible tie")
    for row in choices:
        _idle(guard)
        if row_evidence(state_dir, session, row) is None:
            verify_drive_sessions(state_dir, sessions=[session], pins={session: row["snapshot_id"]},
                                  guard=guard, audit_sqlite=True, timeout_seconds=timeout_seconds)
    selected = equivalent_choice(state_dir, session, choices)
    if selected is None:
        raise VerificationError("journal rows differ or evidence incomplete")
    _idle(guard)
    current = plan_drive_verification(state_dir, sessions=[session])[session]
    if current != selected:
        raise VerificationError("catalog changed during tie resolution")
    return selected
