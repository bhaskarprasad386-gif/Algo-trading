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

## Batch 5: API and browser transport bulkheads (qualification)

The embedded production runner remains the only owner. These controls affect
ASGI/browser traffic, **not** Angel broker callbacks or the three physical
socket-affinity lanes. They do not reject records by exchange timestamp.

### Embedded ASGI boundaries

Per worker, defaults (integer environment overrides, range 1–256):

| Admission group | Default | Environment |
|---|---:|---|
| General HTTP, including streaming bodies | 24 | API_HTTP_MAX_INFLIGHT |
| GET/HEAD readiness | 4 | API_READINESS_MAX_INFLIGHT |
| GET/HEAD liveness | 8 | API_LIVENESS_MAX_INFLIGHT |
| Dashboard WebSocket | 16 | API_DASHBOARD_WS_MAX_CLIENTS |
| Page updates WebSocket | 24 | API_PAGE_WS_MAX_CLIENTS |
| Other WebSockets | 24 | API_OTHER_WS_MAX_CLIENTS |

The full ASGI lifecycle holds each slot. HTTP overload returns 503 and
`Retry-After: 1`; WebSocket overload refuses the upgrade (ASGI close 1013,
which commonly reaches the client as HTTP 403 before upgrade). Clients
should reconnect with exponential backoff and jitter, not spin on reconnect.
These are admission limits, not an OS-level CPU reservation or a per-IP
rate limiter; reverse-proxy connection/handshake/HTTP-body limits still apply.
The service's browser WebSocket protocol queue is 8 and inbound message limit
is 64 KiB. Page commands have an additional 16 KiB, 8-command burst and
2-command/second refill budget. Browser frames are limited to 2 MiB.
A slow browser is disconnected rather than accumulating infinite history.
A page overflow reconciles from authoritative snapshots instead of dropping
broker observations. Receive-only dashboard and mailbox endpoints reject
application messages (WebSocket protocol ping/pong remains supported).

The dashboard, readiness, page journal tail, cursor, snapshot and frame
serialization have separate bounded read executors. Deadline expiry releases
the caller but retains the worker's capacity until the actual thread returns.
An owned recovery mutation uses its own offload and must complete before
another ownership transition, even through repeated cancellation. It cannot
be force-cancelled safely. A hung mutation in the embedded process still
requires process fencing; this batch does not implement automatic failover of
the live owner. `GET /api/v1/runtime/admission` exposes fixed-cardinality
admission and worker counters for observing overload and saturation.

### Independent external replay watchdog

The example replay unit uses `Type=notify`, `WatchdogSec=20s`,
`TimeoutAbortSec=5s` and `LimitCORE=0`. Only the external consumer process
sends READY and a watchdog notification following a completed replay
iteration (including healthy idle or controlled retries). A background timer
cannot falsely claim the handler is healthy while the handler is stuck. PID 1
can terminate/restart a hung validation-only consumer without restarting the
broker owner; existing checkpoint and owner guards remain authoritative.
Persistent controlled errors may still emit watchdog notifications; inspect
consumer phase/error/cursor telemetry separately. Local fault injection
exercises the progress loop in a spawned process. The Unix datagram delivery
test runs wherever the runner permits AF_UNIX; real systemd restart and
permission checks require host qualification.

### Independent read-only projection API (shadow, not routed)

`algo-market-data-api.service.example` is an opt-in separate unprivileged
process on loopback 127.0.0.1:8012, with CPU/memory/task budgets.
Provision read access to the owner mailbox and allow local process identity
inspection; do not provide broker credentials, journal write access or a
public reverse-proxy route. The embedded owner may publish the same mailbox
using the existing export configuration. Do not start a second feed owner.

- `GET /health/live`: process alive, no DB, broker or mailbox I/O.
- `GET /health/ready`: a valid cached projection and processing-ready flags;
  not a claim of current exchange coverage.
- `GET /api/v1/market-data/external/latest`: pre-serialized compact latest
  canonical roster/records, publication identity and optional committed
  sequence; no raw SDK payload or journal paths and no order API.

One sampler reads the mailbox every 250 ms after a completed read, with a
750 ms deadline and a one-worker capacity fence. HTTP requests do not read
the mailbox, acquire a journal/DB connection, or run strategy calculations.
Invalid, regressed or missing snapshots fail closed on sampling; cached
samples expire after 1.5s, owner heartbeat after 3s. These are process
publication freshness guards, **not tick-age filtering**. No cached fallback
on an observed invalid frame; detection is sampling-based, not instantaneous.
A disabled owner can expose its explicit disabled state with HTTP 200 while
readiness remains 503; callers must honor processing_ready.

The paced qualification command:
```sh
cd backend
PYTHONPATH=. python benchmarks/benchmark_shared_index_production_paced.py \
  --external-consumers --api-pressure --rate 2000 --seconds 6 --p99-budget-ms 250
```
It runs real durable ingress, a 52-instrument latest-state mailbox, two
spawned external replay consumers and a third spawned read-only API process.
The API load driver uses HTTPX ASGITransport inside that process (no real
network, proxy, TLS or production hardware). It verifies the full roster,
liveness, no ingress rejection, exact durable and consumer reconciliation
and per-lane p99 budgets. It does not certify production latency, actual
socket traffic, all strategy computations or full legacy API/IV parity.
Do not install/activate templates, move traffic or deploy based solely on
this benchmark. Existing API and IV routes remain embedded pending contract
parity and a monitored VPS shadow/cutover validation.

## Batch 4 follow-up: transaction-local replay receipt integrity

A committed maximum is not proof of every earlier arrival. Sequence
reservations and duplicate suppression legitimately leave gaps. A missing
interior observation must not be mistaken for one of those gaps.

With the existing opt-in external replay flag, the owner installs a
receipt table, a one-row coverage/tail table, and an INSERT trigger in each
shared journal daily shard. The trigger writes the canonical observation's
sequence, previous **same-shard committed** sequence, instrument, source
timestamp and payload hash in the same SQLite transaction as the event and
its callback identity. No second journal write or cross-process call is
introduced on the callback lane; the extra SQLite work occurs in the
existing recorder transaction. The default, never-opted-in journal does
not create these tables or triggers. Once installed, a trigger persists in
its shard and maintains receipts even if older software subsequently writes
to it. Do not manually remove the trigger or tables to disable external
consumption. Disable the external reader/manifest instead.

Activation records the existing maximum as `proof_floor` (one-time
metadata/index scan, no historical payload rewrite). Entries strictly above
the floor receive proof coverage. New shards have floor zero. Legacy
entries at or below the floor remain readable through the existing indexed
legacy path; they are **not** retroactively receipt-certified. Old mailbox
and checkpoint roster formats remain readable by the new reader. Old
software that does not recognize the new mailbox fields must fail closed,
so update external readers before enabling receipt-bearing publications.

The proven suffix uses indexed sequence seeks directly on receipts,
cross-checking canonical identity and digest and following the committed
predecessor chain. Missing observations, missing receipts, altered hashes,
schema removal, truncated tails, and proof-floor downgrade fence the
consumer before handler/checkpoint advancement. Legitimate allocation
gaps and delayed source dates are accepted. Legacy reads use a bounded
merge of instrument index cursors rather than K rows materialized for every
instrument. All shard passes have a consistent read transaction, SQL
deadline, row/page byte limits and close before strategy code.

A persisted checkpoint records the proof floor alongside shard identity
and committed maximum. Startup refuses to initialize partial receipt
schemas, and detects a missing canonical tail even if a formerly
committed shard now appears empty. The optional external manifest is
fenced rather than silently blessing a shorter history. Receipt table
growth follows daily journal growth; there is no automatic pruning,
backfill or repair in this batch.

This is consistency protection, not a signature or independent immutable
backup. It does not prove legacy interior completeness, detect coordinated
tampering of both source and receipt evidence, or detect an entire shard
and its evidence removed before a fresh reader without a prior checkpoint
starts. Existing checkpoint roster fencing detects known shard removals.
A durable owner-independent retention/manifest ledger and explicit archive
handoff remain separate qualification work.

Replay and projection packages now import without loading Angel's SDK.
The existing close/abort fallback is installed only when the broker
transport module itself is imported. No change to the broker fallback
algorithm, physical sockets, stream ownership or strategy formulas.
