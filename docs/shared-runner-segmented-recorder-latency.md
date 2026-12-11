# Shared Runner — isolated segmented recorder and IPC latency

## Audit

The prior single-file spool copies its immutable suffix outside the append
lock, but final catch-up, replacement and directory fsync are serialized with
acknowledged append. Repeated compaction also resets physical offsets and
requires a durable checkpoint-zero transition. Storage stalls and CPU
contention can still exhaust the Options lane even with bounded microbatches.
The preceding PR head f7d7aa4 passed all six GitHub workflows, including exact
60,000-tick microbatch FIFO and P99 Spot/Options/Futures 7.374/6.361/6.712 ms on
that CI host; earlier local results were materially slower. This is not a
VPS or market-session capacity guarantee.

## Design

Qualification-only `SHARED_INDEX_SEGMENTED_SPOOL_ENABLED=false` by default.
Requires bounded microbatch, continuation, isolated recorder, dedicated owner
and external replay. A fresh spool path is required; no automatic conversion,
fallback, migration or destructive reset. Existing single-file mode unchanged
except a fail-closed format guard and the IPC deadline fix.

- Append-only active segments roll at the next group boundary after 4 MiB
  (soft target; one group can exceed the target, at most 64 frames). A group
  never spans segments. Empty new segment and directory entry are fsynced
  before writing any group, then each group is fsynced before ACK/publication.
- Existing SHA-256 canonical frame codec, 1 MiB per-frame limit, single-owner
  sidecar lease, 1 GiB record-byte cap and 1,024 stored segment maximum. At most
  four pinned replay iterators; retired pinned files remain charged to the
  byte/segment budget until readers retire. Closing with active readers
  refuses to release the owner lease.
- Logical offsets are never rebased. No copy/rename of active data. The SQLite
  worker first durably persists its committed logical checkpoint and then
  retires whole sealed segments at or below it. A checksummed, fsynced floor
  is atomically published before any unlink, then the directory is fsynced.
  No append lock is held during reclamation I/O. This isolates lock waiting,
  not kernel CPU/disk scheduling or disk-level contention.
- Startup validates the floor, contiguous retained segment inventory, every
  complete frame, and the exact checkpoint boundary. Only the active final
  segment may have its incomplete tail truncated. Stale prefix files below a
  durable floor can be cleaned after an interrupted unlink. Unknown/corrupt
  metadata, partial initialization, vanished marker/directory, invalid
  checkpoint and uncertain rollback or reclamation fail closed.
- A durable marker at the old spool path deliberately cannot decode as a
  legacy observation. Both this implementation and pre-segmented frame
  decoders refuse downgrade rather than opening an empty legacy file.
  Offline migration/export and rollback must be explicitly planned before
  production activation; do not remove the marker, floor or checkpoint.
- In isolated segmented mode the serial IPC child directly performs the
  already-coalesced append group. No second append queue/thread or per-record
  Event allocation. Record capacity, owner fencing, identity allocation,
  canonical serialization, durable offset validation and independent parent
  receipt watchdog remain. A timed out fsynced group is durable-but-not-ACKed.
  Other callers cannot overlap the child owner append; shutdown waits for
  admitted in-flight append. Legacy modes retain background writer.
- Active requests use their own ACK deadline rather than the older last
  response heartbeat (idle response watchdog still applies when no request
  is outstanding). No deadline extension.

## Measurements

Bounded count/total/max stage metrics: IPC record-weighted queue wait, send
(serialization + pipe write), receive (includes child work, pipe and decode),
receipt resolution, child status sample; recorder record encoding, identity
reservation, append worker queue and ACK; segmented codec encoding, append
lock wait, rollover, actual write, actual fsync, maintenance. Recorder's old
`append_fsync_*` measures the entire append call (not just syscall). New
`spool.fsync_*` isolates the real syscall. Direct mode's ACK time includes
record serialization, unlike the legacy writer wait metric. Metrics report
wall durations, including CPU descheduling, rather than CPU attribution.

No scanner logic, source-time age rejection, subscription universe, single
Shared Runner or three Angel group changes. Live orders remain OFF; this
is not a deployment or activation.

### Local qualification, 2026-12-08

Same two-core paced workload, external replay and API pressure budgets,
5 ms checkpoint injection, 250 ms P99 limit and exact live/committed
per-key identity checks. The intermediate segmented background-writer
smoke passed 4,000/4,000, P99 19.606/15.705/20.812 ms
(Spot/Options/Futures). Its 60,000-tick 30-second sustained trial passed:
P99 118.930/226.599/167.697 ms, exact live and durable FIFO, both readers
60,000, checkpoint 60,000, 2,513 API successes, zero rejects/timeouts/
uncertain receipts, 10 sealed segments reclaimed (42,009,426 bytes).
Actual fsync max 7.524 ms, append lock wait max 0.570 ms, reclaim max
3.526 ms, SQLite commit max 84.955 ms, parent IPC queue wait 127.261 ms.
The 120,000-tick coarse-time 60-second repeat failed capacity (Options
pending hit 2,048; 75,706 durable, 75,514 live, 42,246 ingress rejects,
2,048 queued discards, 192 durable fenced); no recorder errors, no
compaction, 14 segment reclaims; reclaim max 1.658 ms. Thus removing
compaction's lock dependency does not eliminate all capacity limits.

After enabling the exclusive child append path and durable downgrade
marker the final 4,000-tick smoke passed exact FIFO, P99
15.981/12.214/16.008 ms. The final normal 60,000-tick repeat failed
Options capacity: 41,811 durable, 41,670 live, 16,141 enqueue rejects,
2,048 queued discards, 141 durable-not-live, zero IPC uncertain/timeouts
and zero recorder errors; 7 segment reclaims (29,434,224 bytes), no
compaction. Actual fsync max 13.945 ms, codec max 24.298 ms, parent IPC
send/receive max 100.729/100.257 ms, SQLite commit max 129.268 ms.
These are separate host samples, not a controlled A/B speedup or causal
attribution.

The final direct-mode coarse-time 120,000-tick trial reached the complete
live state count, healthy consumer count and SQLite durable count, but
failed the unchanged 30-second independent external-reader reconciliation
deadline. It exited before exact identity and lane P99 assertions, so
neither is certified for this run. The benchmark now retains reader
counts, liveness, budget pauses, lane P99 and recorder evidence on that
failure rather than only reporting a generic timeout.

CI adds both mandatory segmented sustained (60,000) and coarse-time
endurance (120,000) gates, with all earlier modes and 250 ms cap retained.
No queue inflation or relaxed catch-up deadlines. Further work: attribute
CPU contention and IPC handoff scheduling (not just disk syscall latency),
optimize bounded external replay/projection throughput, repeat exact FIFO
and latency qualification under representative pressure and storage.
Production/VPS acceptance remains incomplete.
