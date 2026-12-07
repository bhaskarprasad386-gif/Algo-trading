# Dedicated shared market-data process (foundation; not deployed)

The production default remains the existing single embedded SharedIndexMarketDataRunner.
The dedicated entry point, `app.market_data.shared_index_feed_process`, creates
only that runner, the same durable admission journal/spool, and the same serialized
recovery controller. It does not start FastAPI, IV, analytics, strategies or orders.
The production units force the same stable OS lease path after EnvironmentFile
loading; a second owner is refused (exit 73) before broker/journal initialization.
The lock is held until process exit, never unlinked.

The example service is **not installed, enabled or activated**. Do not start it on
the live VPS while the embedded owner is in use. In particular, older embedded
revisions may not yet acquire the lease. It requires the new lease-enforcing
embedded version before even a staged cutover is considered. `--check-config`
performs local validation without a broker connection or lease acquisition.
Any real owner requires the explicit `--enable-live-owner` flag. The example's
CPU/IO weights are relative scheduling priorities, not reserved capacity.

## Read-only shadow interface

A provisioned absolute JSON path in `SHARED_INDEX_EXPORT_SNAPSHOT_PATH` optionally
exports latest canonical state from the existing owner (default: disabled). Use a
dedicated local runtime directory writable only by the owner. Readers require
read permission, never write permission. The mailbox is atomically replaced, at
most 256 KiB, up to 52 active descriptors/records, and published by a bounded
background thread every 0.5 seconds. Contended locks cause a skipped publication,
not a wait on feed ingress; a slow reader cannot submit work to the feed owner.
Payloads from the broker SDK are omitted. The owner identity includes PID, Linux
boot ID, process start ticks and instance UUID. Stale, corrupted, oversized, dead
owner and mismatched schema frames fail closed. The three-second heartbeat is
process-publication liveness, **not exchange tick age**; delayed records retain
their canonical timestamps. The processing-ready flag is not quote coverage,
trade readiness or a guarantee of exchange connectivity.

This mailbox is **latest only**: intermediate ticks may be superseded. It is not
the ordered durable replay path or an IV strategy input by itself. The journal
and durable consumer checkpoints remain authoritative. A live snapshot is not
proof of every tick having been delivered. Reconfigure paths only after the owner
has stopped; never point the mailbox at other application data.

## External durable consumer qualification (Batch 4)

Snapshot schema v2 adds an optional committed-replay manifest containing the
persistent stream UUID, actual SQLite-committed global arrival sequence and
per-shard committed maxima/file identities. It is not an allocator reservation
or a spool-only acknowledgement. Existing embedded runtime does not enable the
manifest unless the shadow snapshot path is configured. Dedicated mode enables it.

The external reader opens only local SQLite URI `mode=ro` / `query_only` connections,
uses existing per-instrument arrival indexes, and reads only the immutable
published committed prefix. New shard creation and delayed prior-day ticks cannot
cross the replay fence. Every returned payload is checksum-verified and converted
to canonical records; raw SDK payloads are not passed to strategy callbacks.
No schema/index migration or writer lock is needed by the reader. Existing
journal shard indexes and transactional source_watermarks must be intact.
All connections and cursors are closed before invoking a handler.

Limits: 256 records, 4 MiB serialized payload per page, 1 MiB per record, 366
advertised shards, 4,096 metadata instruments per shard, two-second query budget.
Reader errors/fencing never advance its checkpoint or change feed readiness.
A repeated post-commit/uncertain multi-shard write error disables only the external
manifest until a clean owner restart rebuilds its committed baseline. The existing
spool recorder still performs its normal recovery. Do not delete/archive/replace
advertised shards, restore a ledger, or change journal paths during qualification:
consumers persist known shard identity/watermark metadata and fail closed on a
changed history. This protects known history, not undetectable offline alteration
of pre-existing unseen history. A fresh consumer starts at sequence zero.

External workers use a separate provisioned private checkpoint directory, one
exclusive OS lease and FULL-sync SQLite checkpoint per consumer. Each handler
must truthfully acknowledge durable materialization with True. If a process dies
after materialization but before ack, its next incarnation replays that page; use
idempotent side effects keyed by (stream ID, global sequence). This is **at-least-once**,
not exactly-once or a migration of the existing IV durable projection.
Slow or failed readers cannot hold the owner journal lock; they still share VPS
CPU/disk capacity, so resource budgets and sustained market-session evidence matter.

`algo-external-replay@.service.example` is an opt-in, network-isolated shadow
validation worker template with bounded CPU/memory and restart-on-failure.
It does not execute a strategy, call Angel One, or place orders. It is not
installed or enabled. Provision a separate read-only user and correct paths,
verify SQLite WAL/SHM read access, and use only independent shadow checkpoint
names; never copy these cursors into existing production strategy checkpoints.

## Cutover prerequisites (future, not performed here)

1. Verify both owner modes and lease fencing in CI; certify on a non-live host.
2. Wire the existing API and IV replay/projection consumers to the new read-only
   facade with checkpoint/replay parity, including atomic materialization and
   restart behavior. The generic facade now exists; these production migrations
   remain pending. No strategy-rule or trading policy changes.
3. Shadow compare actual feed roster, quote coverage, sequence/replay results,
   restart gaps, journal health and processing latency under paced load.
4. Establish measured market-session and VPS resource budgets, fail-closed
   readiness, startup/stop ordering and a rollback plan. Never run two live
   broker owners simultaneously. Keep live orders disabled.
5. Only after explicit operational approval, retire the embedded owner fully
   before activating the standalone owner; verify all three physical socket
   lane subscriptions and the unchanged NIFTY/BANKNIFTY universe.
