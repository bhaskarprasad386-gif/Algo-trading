# Google Drive historical-data fetch

The PR's supported entry point is
`app.backtesting.drive_alert_backtest.fetch_drive_historical_data`.

**This component fetches data only. It does not run a backtest.** There are
no predefined strategies, scanner selections, alert filters, indicators,
BUY/SELL rules, replay modes, or alert-count calculations in this entry point.
After the files are fetched and verified, the operator describes the required
backtest separately; that instruction determines the analysis performed
outside this fetch layer.

## Fetch example

The application must supply its real backup-idle guard.

```python
from app.backtesting.drive_alert_backtest import (\n    fetch_drive_historical_data,\n    resume_sessions_from_receipt,\n)

result = fetch_drive_historical_data(
    cache_root="/var/lib/algo-replay/cache",
    guard=backup_idle_guard,
    remote="gdrive",
    archive="AlgoTrading-Historical",
    instrument="FINNIFTY",      # any safe operator-supplied instrument identifier
    start="2026-01-01",        # inclusive; None means earliest discovered
    end="2026-03-31",          # inclusive; None means latest discovered
)

# Or fetch only explicitly selected, non-contiguous dates (do not combine
# this argument with start/end):
result = fetch_drive_historical_data(
    cache_root="/var/lib/algo-replay/cache",
    guard=backup_idle_guard,
    sessions=["2026-01-05", "2026-01-12", "2026-02-03"],
)

# Optional bounded batches for large archives. The receipt contains the
# remaining discovered dates; persist that JSON with the operator's run
# metadata and pass pending_sessions back as sessions on the next invocation.
batch = fetch_drive_historical_data(
    cache_root="/var/lib/algo-replay/cache",
    guard=backup_idle_guard,
    start="2026-01-01",
    end="2026-03-31",
    batch_size=20,
)
batch_receipt = batch.to_receipt()
# Persist batch_receipt before the next call. Inspect failed_sessions and
# pending_sessions; retry/resume explicitly rather than looping forever on a
# date that may be persistently unavailable or corrupt.
if batch_receipt["pending_sessions"]:
    next_batch = fetch_drive_historical_data(
        cache_root="/var/lib/algo-replay/cache",
        guard=backup_idle_guard,
        sessions=batch_receipt["pending_sessions"],
        batch_size=20,
    )
    next_receipt = next_batch.to_receipt()

if not result.complete:
    raise RuntimeError({
        "error": result.error,
        "failed_sessions": result.failed_sessions,
    })

for session in result.fetched_sessions:
    print(session.session, session.path, session.part_count, session.total_bytes)

# File-level inventory: name, declared bytes, SHA-256 and local path.
for item in result.files:
    print(item.session, item.name, item.bytes, item.sha256, item.local_path)

# Machine-readable hand-off receipt (JSON serializable).
# Creating it re-verifies the file inventory under the cache lock.
import json
receipt = result.to_receipt()
receipt_json = json.dumps(receipt, indent=2, sort_keys=True)
print(receipt_json)

# Resume only discovered sessions that failed in this run. Previously
# successful sessions remain verified cache hits and are not downloaded again.
retry_dates = receipt["retryable_sessions"]
if retry_dates:
    retry_result = fetch_drive_historical_data(
        cache_root="/var/lib/algo-replay/cache",
        guard=backup_idle_guard,
        sessions=retry_dates,
    )
```

The instrument argument is currently only a cache namespace (for example,
`FINNIFTY-2026-01-05`). The present Drive archive layout is date-folder based:
the fetcher downloads every part listed in that session's `manifest.json`.
It does not inspect or filter instrument records inside those files. Therefore,
changing `instrument` does not make the remote fetch instrument-specific; it
creates a separate local cache entry for the same session. Instrument-level
selection must follow the actual downloaded file schema and an explicit
operator instruction, never an assumed predefined filter.

## What this layer does

1. Discovers available date folders on the configured read-only Drive remote.
2. Selects discovered date folders either by the inclusive `start`/`end` range or by the exact operator-supplied `sessions=[...]` date list. The explicit list supports non-contiguous dates, is validated as unique ISO dates, and cannot be combined with `start`/`end`; the instrument value only namespaces local cache entries.
3. Downloads each selected session into an isolated staging/cache area.
4. Reads downloaded, staging, and existing cache-hit manifests through a no-follow file descriptor, rejects non-regular or oversized manifests (over 1 MiB), detects mutation during the read, requires the cache directory to contain exactly the manifest and its declared regular files, then verifies file sizes and SHA-256 digests before publishing or reusing cache entries.
5. Returns each verified local path, part count, byte count, and any
   per-session failures so missing or corrupt dates remain visible.
6. Exposes `result.files`, a file-level inventory sourced from each verified
   session manifest: session, filename, declared size, SHA-256 and local path.
   Exposes `result.to_receipt()`, a JSON-serializable versioned hand-off
   object containing completion status, discovered/fetched/failed sessions,
   per-session local paths and sizes, and each file's name, size, SHA-256 and
   local path. The receipt also includes a sorted `session_progress` ledger
   with one status per relevant date: `verified`, `failed`, `pending`, or
   `unavailable`. Failed dates discovered on Drive are marked retryable;
   not-yet-attempted dates remain pending; requested dates absent from Drive
   are unavailable and not retryable. This lets an operator persist progress
   after each batch and resume only the dates that still need fetching.
   Receipt creation calls the same locked, fresh file verification
   as `result.files`; it does not serialize strategy or backtest results.
   It also provides `retryable_sessions`: only failed dates that were
   actually discovered on Drive. Pass this list to a later call's `sessions=`
   argument to resume that subset. Already successful dates remain verified
   cache hits; dates absent from Drive are reported as gaps, not retry targets.
   Accessing this inventory acquires the cache's exclusive publication lock,
   rechecks each cached part's size and SHA-256, and detects post-fetch
   modification before the files are handed off. If another cache operation
   holds the lock, inventory access fails with a retryable cache-busy error. The session directory must contain exactly the manifest and its declared regular files; unlisted files, symlinks, directories, and other entry types are rejected.

## Validating a saved continuation receipt

Before resuming from a receipt saved outside the process, compare its cursor
with the current Drive inventory. The helper checks the receipt schema, ISO
date format, duplicate dates, progress-ledger consistency, and confirms every
pending date is still present in Drive:

```python
from app.backtesting.session_inventory import discover_drive_sessions

current_inventory = discover_drive_sessions(
    remote="gdrive",
    archive="AlgoTrading-Historical",
)
current_dates = sorted({item.session for item in current_inventory})
resume_dates = resume_sessions_from_receipt(
    saved_receipt,
    discovered_sessions=current_dates,
)
if resume_dates:
    resumed = fetch_drive_historical_data(
        cache_root="/var/lib/algo-replay/cache",
        guard=backup_idle_guard,
        sessions=resume_dates,
        batch_size=20,
    )
```

This is structural and live-inventory validation, not a cryptographic
signature. Keep saved receipts in a trusted location. The current Drive
listing is authoritative: if a pending date disappeared, validation fails
rather than silently skipping it. Newly discovered dates are not silently
added to an older receipt's worklist; start a fresh date-range fetch when
those dates should be included.

## Format-neutral verified file access

A caller can read an individual manifest-listed part without asking this layer
to interpret its format. The read requires an explicit byte ceiling, rechecks
the session inventory and SHA-256, rejects path traversal and symlinks, and
returns opaque bytes. The operator can then specify how those bytes should be
parsed or backtested in a separate step:

```python
payload = result.read_file(
    session="2026-12-16",
    name="ticks-part-0001.parquet",
    max_bytes=64 * 1024 * 1024,
)
# Parsing is deliberately left to the operator's chosen workflow.
```

The example filename is illustrative; use an actual filename from
`result.files`. No CSV/Parquet/JSON schema, column mapping, filtering,
indicator, or strategy is assumed by the fetch layer. Reads larger than the
caller-supplied limit fail closed.

The returned `fetched_sessions` entries are the data hand-off to the next
step. The caller can inspect or parse those files according to the operator's
instructions. No strategy interpretation occurs during fetch.

## Safety and boundaries

- Drive access is read-only; remote archive files are never edited or deleted.
- A real backup-idle guard is mandatory. Transfers defer/fail closed when the
  guard does not permit them.
- Unverified or incomplete sessions are not reported as successfully fetched.
- The date range selects discovered archive folders; it does not prove that
  Drive contains every exchange trading session.
- No scanner, live alert, order, broker, P&L, Telegram, or strategy code is
  invoked or modified by this data-fetch entry point.
- Existing low-level replay modules elsewhere in the repository are not
  called by this facade. A future backtest must be explicitly requested and
  configured after the data hand-off; this layer will not choose one.


## Bounded multi-file opaque hand-off

When an operator has chosen exact files from the verified inventory, the fetch
result can return them together while enforcing both per-file and aggregate
memory limits. Selection order is preserved; duplicate or unlisted selections
are rejected. Each payload is revalidated immediately before hand-off.

```python
selected = result.read_files(
    selections=[
        ("2026-12-16", "ticks-part-0001.parquet"),
        ("2026-12-17", "ticks-part-0002.parquet"),
    ],
    max_file_bytes=64 * 1024 * 1024,
    max_total_bytes=96 * 1024 * 1024,
)
for file_info, opaque_bytes in selected:
    # The caller decides how these bytes are parsed and used.
    print(file_info.session, file_info.name, len(opaque_bytes))
```

The aggregate ceiling is checked against the verified manifest before payload
allocation. This API does not infer file formats, columns, instruments, filters,
indicators, scanner conditions, or backtest behavior.


## Bounded-memory streaming hand-off

For large files, stream opaque bytes into a caller-owned binary writer instead
of materializing the whole file in memory. The caller must provide an explicit
maximum file size and chunk size.

```python
from pathlib import Path

temporary = Path("/data/staging/ticks.bin.tmp")
with temporary.open("wb") as destination:
    written = result.stream_file_to(
        session="2026-12-16",
        name="ticks-part-0001.parquet",
        destination=destination,
        max_bytes=8 * 1024 * 1024 * 1024,
        chunk_bytes=4 * 1024 * 1024,
    )
# Publish/rename the temporary file only after the method returns successfully.
```

The method rechecks the manifest-listed file, streams in bounded chunks, and
checks the declared size, stable file metadata, and SHA-256 before reporting
success. The destination is caller-owned and can contain partial bytes if an
I/O or integrity error occurs; use a temporary destination and publish it only
after successful return. Parsing and all downstream backtest instructions
remain the operator's responsibility.


## Resumable verified file transfer

If a downstream copy is interrupted, reopen its partial destination in binary
read/write mode (for example, `r+b`) and call `resume_stream_file_to` again.
The existing bytes are compared with the source prefix before any append.
Corrupt or oversized partial destinations are rejected without being silently
truncated or overwritten.

```python
with open("/data/staging/ticks.bin.part", "r+b") as destination:
    total = result.resume_stream_file_to(
        session="2026-12-16",
        name="ticks-part-0001.parquet",
        destination=destination,
        max_bytes=8 * 1024 * 1024 * 1024,
        chunk_bytes=4 * 1024 * 1024,
    )
# Only after success: atomically rename the .part file to its final name.
```

The resume operation validates the existing prefix, appends remaining opaque
bytes in bounded chunks, and checks the complete SHA-256 and byte count before
success. The caller owns the partial destination and its final atomic publish;
this API does not persist a separate resume cursor or infer parsing/backtest
semantics.


## Portable manifest-bound transfer plans

For a multi-step or interrupted operator workflow, create a small JSON-serializable
plan from the exact file selections. Save it with the caller's own workflow
state, then validate it against the current verified cache before resuming.
The plan records names, byte lengths, SHA-256 fingerprints, explicit size
ceilings, and selection order; it contains no parsed market data.

```python
plan = result.create_transfer_plan(
    selections=[
        ("2026-12-16", "ticks-part-0001.parquet"),
        ("2026-12-17", "ticks-part-0002.parquet"),
    ],
    max_file_bytes=8 * 1024 * 1024 * 1024,
    max_total_bytes=16 * 1024 * 1024 * 1024,
)
# Persist plan as JSON in the operator's own workflow state.
validated_files = result.validate_transfer_plan(plan)
```

Validation rejects edited plans, duplicate or missing entries, changed file
fingerprints, and plans that exceed their recorded limits. The plan digest is
an integrity checksum against accidental edits, not a signature or trusted
identity mechanism. Re-validate after fetching/re-discovering the archive;
the current verified cache remains authoritative.


## Multi-process safe destination transfers

Every `execute_transfer_plan` call now requires an explicit `lock_root`.
All cooperating processes that may write the same logical session/file must
use the same lock directory (normally on the same local filesystem):

```python
receipt = result.execute_transfer_plan(
    plan=plan,
    destinations=operator_opened_destinations,
    lock_root="/var/lock/algo-drive-transfers",
    chunk_bytes=4 * 1024 * 1024,
    prior_receipt=saved_execution_receipt,
)
```

Before writing any destination, the executor acquires an exclusive OS
`flock` for every planned destination, in deterministic lock-name order.
File-backed targets are keyed by device/inode, so separate processes opening
the same file coordinate even when they use different source-file selections;
in-memory streams fall back to the source session/filename identity. If any
target is already locked, the call fails before it writes the first byte.
Locks are kernel-managed and are released when the process exits or crashes.
Small, empty lock files intentionally remain in the lock directory: removing
them after unlock can create an inode race between waiters. The lock directory
must be writable and shared by every cooperating worker; separate lock roots
do not coordinate, and non-cooperating programs can still modify destinations.
This implementation uses POSIX `fcntl.flock` and therefore targets POSIX
deployment environments.

This protects transfer concurrency only. It does not choose files, parse
market data, select scanners, or define any backtest conditions.


## Atomic verified-file publication

For a normal file hand-off, stage the complete transfer in a temporary file
inside the final destination directory, close it, then call
`result.publish_verified_file(...)`:

```python
published = result.publish_verified_file(
    session="2026-12-16",
    name="ticks.bin",
    staged_path="/data/backtests/.ticks.bin.partial",
    destination_path="/data/backtests/ticks.bin",
    lock_root="/var/lock/algo-drive-transfers",
    max_bytes=2_000_000_000,
)
```

The method rechecks the current Drive manifest inventory, rejects symlinks and
non-regular staging files, enforces the byte ceiling, verifies exact size and
SHA-256 while checking stable file metadata, fsyncs the staged file, and uses
same-filesystem `os.replace` followed by a parent-directory fsync. The staging
file and destination must share a filesystem and their parent directories must
already exist. Both staging and final paths are locked while publication runs;
the caller must not modify the staged file concurrently and owns cleanup of a
failed staging file.

An existing destination is preserved by default. Replacing one requires the
explicit `replace=True` argument; verification happens before the rename, so
an invalid stage never replaces the existing file. The final path is locked
using a canonical path identity, including while it does not yet exist. All
cooperating publishers must share the same lock root.

This is a byte-integrity hand-off only. The method does not inspect file
formats, infer columns, choose data, or execute any scanner/backtest logic.



## Durable publication reconciliation and restart audit

After a transfer or atomic publication, persist the returned reconciliation
receipt with the operator's own workflow state. On restart, pass the saved
receipt as `prior_receipt`; it is schema- and plan-validated, but every
destination is still opened and hashed again. A prior `verified` status is
never accepted as proof that the file remains intact.

```python
audit = result.reconcile_published_files(
    plan=plan,
    destinations={
        ("2026-12-16", "ticks-part-0001.parquet"): "/data/backtests/day1.parquet",
        ("2026-12-17", "ticks-part-0002.parquet"): "/data/backtests/day2.parquet",
    },
    lock_root="/var/lock/algo-drive-transfers",
    chunk_bytes=4 * 1024 * 1024,
    prior_receipt=saved_publication_receipt,  # omit on first audit
)
# Persist audit as JSON. It contains verified/missing/mismatch per-file states.
```

Use `validate_publication_reconciliation_receipt(plan=..., receipt=...)`
when only validating the saved receipt's schema, plan binding, ordered file
fingerprints, destination paths, state fields, and completion flag. This is
structural consistency validation, not authentication and not a live disk
check; call `reconcile_published_files` for a fresh audit.

Each planned item must have a distinct, explicit destination path. The audit
rejects symlinks in any existing path component, opens only regular files,
checks exact size and SHA-256 in bounded chunks, and detects metadata changes
during the read. It is read-only: missing or mismatched files are reported,
never silently repaired, replaced, or removed. All cooperating processes
must use the same POSIX lock root. The receipt digest/plan digest are not
cryptographic signatures; protect persisted workflow state separately.

No file contents are parsed and no scanner, strategy, alert rule, or
backtesting instruction is selected or executed.


## Atomic publication-batch commit marker

After the operator has transferred the selected files, use
`commit_publication_batch(...)` to perform a fresh full-file reconciliation
and atomically write one batch-level commit marker. The marker is created only
when every selected destination matches its current Drive manifest size and
SHA-256. It is staged in the marker's own directory, fsynced, atomically
renamed into place, and followed by a directory fsync:

```python
commit = result.commit_publication_batch(
    plan=plan,
    destinations=operator_destination_map,
    receipt_path="/data/backtests/BATCH-COMMITTED.json",
    lock_root="/var/lock/algo-drive-transfers",
    chunk_bytes=4 * 1024 * 1024,
)
# Persist/inspect the returned JSON receipt as part of operator workflow state.
```

The default is no-overwrite: an existing marker raises `FileExistsError`.
Use `replace=True` only when deliberately publishing a new audit for that
same marker path. Incomplete or mismatched batches never produce a marker.
`validate_publication_batch_commit(plan=..., receipt=...)` checks the saved
marker schema, plan binding, aggregate file/byte counts, and embedded
reconciliation ledger.

The marker means all files were verified at commit-audit time; it is not a
filesystem transaction spanning all data files and cannot stop later writes
by non-cooperating processes. Consumers must re-run
`reconcile_published_files(...)` before using the dataset after restart or
whenever freshness matters. The marker is an integrity record, not a digital
signature or authentication mechanism. No data is decoded, parsed, filtered,
or sent through a scanner/backtest.


## Persisted publication snapshot verification

A batch commit receipt can also serve as a durable, plan-bound snapshot of
which exact files and destination paths were verified at publication time.
After a restart, validate that snapshot against the same operator-selected
transfer plan and exact destination map, then re-hash every destination:

```python
snapshot_check = result.verify_publication_batch_snapshot(
    plan=plan,
    snapshot=saved_batch_commit_receipt,
    destinations=operator_destination_map,
    lock_root="/var/lock/algo-drive-transfers",
    chunk_bytes=4 * 1024 * 1024,
)
if not snapshot_check["matches_snapshot"]:
    # Do not hand this dataset to the next user-directed stage.
    inspect(snapshot_check["reconciliation"])
```

The verifier rejects a changed plan, missing/extra destination keys, or any
destination path that differs from the committed snapshot. It then performs
a fresh bounded read and SHA-256 check; a saved `verified` status is never
trusted as current proof. The result reports `matches_snapshot` plus the
fresh per-file reconciliation ledger. This detects post-commit mutation but
does not prevent it; use the shared lock protocol for cooperating writers
and re-run verification immediately before downstream use.

The snapshot is an integrity/provenance record, not a cryptographic signature,
immutable storage guarantee, or data-format parser. No strategy, scanner,
alert condition, or backtest instruction is selected or executed.


## Comparing persisted publication snapshots

When a later operator-directed fetch selects a different set of files, compare
its committed publication receipt with an earlier one. The comparison reports
files as `added`, `removed`, `changed`, or `unchanged`. A file is changed
when its manifest size, SHA-256, or recorded destination path differs:

```python
comparison = result.compare_publication_snapshots(
    older_plan=previous_plan,
    older_snapshot=previous_batch_commit,
    newer_plan=current_plan,
    newer_snapshot=current_batch_commit,
)
print(comparison["counts"])
for item in comparison["changes"]:
    print(item["session"], item["name"], item["status"])
```

Both saved commit receipts are validated against their respective transfer
plans and the current verified Drive inventory. This is a historical
fingerprint/path comparison only: it does not read or re-hash destination
files, and `live_files_verified` is always false. Before handing a dataset to
any downstream step, call `verify_publication_batch_snapshot` for the
corresponding snapshot and exact destination mapping to perform a fresh disk
audit. No file content is decoded or interpreted, and no scanner or backtest
condition is selected.


### Validating a saved snapshot comparison

A comparison can be persisted as JSON and checked later against the two
original plans and commit receipts:

```python
validated = result.validate_publication_snapshot_comparison(
    older_plan=previous_plan,
    older_snapshot=previous_batch_commit,
    newer_plan=current_plan,
    newer_snapshot=current_batch_commit,
    comparison=saved_comparison,
)
```

The comparison includes a SHA-256 consistency digest. Validation checks that
digest, rebuilds the comparison from both source snapshots, and rejects
tampered counts, altered file entries, or receipts bound to the wrong plans.
The digest is not a digital signature or authentication mechanism. This
remains a historical comparison, not a live destination audit; verify the
relevant publication snapshot again before downstream use.


## Validating a persisted fetch hand-off receipt

`result.to_receipt()` now includes a canonical SHA-256 consistency digest. When the same fetch result is available after a workflow step, validate the saved JSON receipt with `validate_fetch_receipt(...)`. Validation checks the digest, rebuilds a fresh receipt, and re-verifies the current cached files before accepting the saved metadata:

```python
saved = json.loads(receipt_json)
validated = result.validate_fetch_receipt(saved)
```

This binds the receipt to the current result's exact instrument cache namespace, session ledger, file paths, sizes, and SHA-256 fingerprints. It rejects edited receipts even when an editor recomputes the unkeyed digest, because the rebuilt live receipt must also match. The digest is not a signature or authentication mechanism; this validation requires the original fetch result/cache context and does not parse data or run a backtest.


## Atomically persisting a fetch receipt

Use `write_fetch_receipt(path)` to write the freshly verified JSON hand-off receipt to an operator-selected existing directory. It stages and fsyncs the file before atomic publication, refuses to overwrite by default, and accepts `replace=True` only when the operator explicitly requests replacement. Symlinked path components are rejected. The receipt remains integrity metadata; it does not interpret archive contents or run a backtest.


## Loading and re-verifying a persisted fetch receipt

Use `load_fetch_receipt(path, max_bytes=...)` to read a saved receipt with a caller-controlled size cap. It rejects symlink paths, non-regular files, oversized or changing files, invalid UTF-8/JSON, and duplicate JSON keys, then validates the receipt against the current fetch result and re-verifies the cached archive files. This is a live-context hand-off check, not a standalone trust signature; it does not parse market data or run a backtest.


Receipt loading also walks directory components through open directory descriptors with no-follow semantics, so a path swap cannot redirect the final open through a symlinked ancestor. Non-standard JSON constants and excessive JSON nesting are rejected as invalid receipt input.

The final receipt file is opened in non-blocking mode before its type is checked, so a FIFO substituted for the receipt cannot stall the loader; non-regular files are rejected immediately.

All manifest-listed archive part reads and publication-destination audits use non-blocking, no-follow opens before checking the file type. A FIFO or other special-file substitution is rejected instead of stalling a fetch verification or data hand-off operation.


Archive manifest parsing is strict: duplicate JSON keys and non-standard JSON
constants are rejected, and both the top-level manifest and each part must
match the supported schema exactly. Unknown fields are not silently ignored.
The caller-supplied part-count and per-part byte limits are themselves checked
as positive, non-boolean integers before the manifest is accepted. This
prevents ambiguous metadata from being interpreted differently by separate
tools in the fetch and hand-off chain.


Archive part verification now opens the archive root by walking every
directory component with directory file descriptors and no-follow semantics.
Each manifest-listed part is then opened relative to that already-open root
descriptor, also with no-follow and non-blocking flags. This prevents a
symlinked archive root or ancestor from redirecting verification to a
different directory, and avoids re-resolving the root path for every part.
The archive root must therefore be a real directory on a POSIX-style
deployment; symlinked roots and ancestors are rejected.



Archive verification also binds the manifest session to the caller's requested
session at the cache boundary. The directory contents are therefore not
accepted merely because their own manifest is internally consistent: a
manifest for one date presented while resolving another date is rejected
before any part is opened. Descriptor-relative directory verification now
fails closed when the platform cannot provide both directory-only and
no-follow opens; it does not silently fall back to weaker path resolution.



### Pro-plus session-directory identity binding

Cache verification now opens each session directory once and reads its
manifest, inventories its entries, and verifies every manifest-listed part
relative to that same open directory descriptor. A pathname swap cannot
redirect later file opens to a different directory during the verification
pass. Before returning the cache entry, the verifier also checks that the
session pathname still identifies the directory object it opened; if the
directory was renamed or replaced during verification, the operation fails
closed. The cache hand-off remains protected by the existing exclusive cache
lock for cooperating workers. This does not make the filesystem immutable
against non-cooperating writers, so consumers must retain the lock across
verification and hand-off. No archive data is parsed and no scanner or
backtest condition is selected.


### Pro-plus descriptor-pinned verified data hand-off

`VerifiedReplayCache.open_verified_session(key, session)` now provides
a context-managed read boundary for downstream consumers. It opens and verifies
the published session directory once, then yields a handle whose file reads are
relative to that pinned directory descriptor. The exclusive replay-cache lock
remains held until the context exits, so cooperating cache publishers cannot
replace the entry during the hand-off. Each `read_part(name, max_bytes=...)`
call accepts only a manifest-listed filename, enforces the caller's explicit
byte ceiling, opens without following symlinks or blocking on special files,
and rechecks file type, exact size, stable metadata, and SHA-256 before returning
opaque bytes. A directory renamed by a non-cooperating process does not redirect
the open handle to a replacement directory; reads remain pinned to the original
verified directory. Consumers should perform all reads inside the context and
close it promptly. This is still data access only: no decoding, scanner,
strategy, alert rule, or backtest condition is selected or executed.


The fetch facade exposes this boundary directly as
`DriveDataFetchResult.open_session(session=...)`. It rejects sessions that
were not verified in the current result and binds the cache key to the
result's instrument namespace. Existing `read_file(session=..., name=..., max_bytes=...)`
now delegates to this descriptor-pinned context, so single-file reads no longer
reopen a pathname after a separate inventory pass. The context manager is the
preferred interface when an operator-directed consumer needs more than one
file from the same session.


### Pro-plus pinned streaming and resume

`DriveDataFetchResult.stream_file_to()` and
`resume_stream_file_to()` now use the descriptor-pinned `open_session()`
boundary rather than reopening a cached file by pathname. The source directory
descriptor and cache lock remain held throughout the transfer. Streaming reads
in caller-bounded chunks, checks exact manifest size, stable file identity and
SHA-256, and rejects short destination writes. Resuming first compares every
existing destination byte with the source prefix; only a matching prefix can
be extended. No format decoding or strategy interpretation occurs. As with
other caller-owned streaming destinations, a failed transfer may leave newly
written partial bytes; callers needing atomic publication should stage to a
temporary destination and publish only after successful return.


## VPS local archive fetch-only entry point

For already-finalized, immutable VPS archive snapshots, use the independent
read-only local inventory and verification API. It does not copy or delete
source files, start replay, or execute any strategy:

```python
from app.backtesting.local_historical_data_fetch import fetch_local_historical_data

local = fetch_local_historical_data(
    archive_root="/var/lib/algo-historical-finalized",
    guard=backup_idle_guard,
    start="2026-12-16",
    end="2026-12-18",
)
if local.deferred:
    raise RuntimeError("backup is active; retry local inspection later")
if not local.complete:
    raise RuntimeError({"failed_sessions": local.failed_sessions})
for item in local.files:
    print(item.session, item.name, item.bytes, item.sha256, item.path)
```

The path above is illustrative; configure the actual **finalized immutable**
archive root on the VPS. Do not point it at an actively written recorder
directory. The local API checks the declared manifest, member inventory,
SHA-256 digests and backup guard, then returns file metadata and paths.
It does **not** guarantee that a returned path cannot change later: consumers
must re-verify bytes before use and must never treat an archive listing as
proof of exchange-session completeness. It does not automatically fall back
to Drive or merge local and remote inventories; that orchestration requires
a separately verified operator-selected source policy.

## Unified source selection and at-use integrity check

The strategy-neutral coordinator selects **verified local first**, then
attempts Drive only for missing or locally unverified requested dates:

```python
from app.backtesting.historical_data_fetch import (
    fetch_historical_sessions, read_verified_historical_file,
)

report = fetch_historical_sessions(
    archive_root="/path/to/finalized/archive",
    cache_root="/var/lib/algo-replay/cache",
    guard=backup_idle_guard,
    sessions=["2026-12-16", "2026-12-17"],
)
if not report.complete:
    raise RuntimeError({
        "deferred": report.deferred,
        "failed": report.failed,
    })

# Use actual file names from report.sessions; never assume a tick schema.
file_info = report.sessions[0].files[0]
payload = read_verified_historical_file(
    report,
    session=report.sessions[0].session,
    name=file_info.name,
    max_bytes=64 * 1024 * 1024,
    guard=backup_idle_guard,
)
```

The handoff reopens a selected file with no-follow semantics and checks
type, declared size, stable file metadata and SHA256. A caller-supplied
byte ceiling prevents unexpectedly large in-memory reads. No strategy
logic is executed. For large archives use the Drive facade's bounded
streaming APIs rather than requesting huge byte buffers.

**Operational boundary:** Local-first is only safe for finalized,
immutable archive snapshots, not an actively written recorder directory.
A missing local archive root is treated as an expired retention copy
and triggers Drive fallback; an unsafe existing local root fails closed.
Do not assume a session absent from both sources was a market holiday.
Actual VPS path configuration, live backup concurrency and full CI
validation remain separate production acceptance gates.
