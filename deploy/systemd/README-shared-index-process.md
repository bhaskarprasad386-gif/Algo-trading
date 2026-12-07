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

## Cutover prerequisites (future, not performed here)

1. Verify both owner modes and lease fencing in CI; certify on a non-live host.
2. Introduce a read-only API projection and durable external consumer facade,
   including committed sequence polling and checkpoint/replay parity for IV and
   other existing consumers. No strategy-rule or trading policy changes.
3. Shadow compare actual feed roster, quote coverage, sequence/replay results,
   restart gaps, journal health and processing latency under paced load.
4. Establish measured market-session and VPS resource budgets, fail-closed
   readiness, startup/stop ordering and a rollback plan. Never run two live
   broker owners simultaneously. Keep live orders disabled.
5. Only after explicit operational approval, retire the embedded owner fully
   before activating the standalone owner; verify all three physical socket
   lane subscriptions and the unchanged NIFTY/BANKNIFTY universe.
