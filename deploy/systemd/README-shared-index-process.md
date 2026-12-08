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
The independent roster and offline archive handoff added below address
these gaps for enrolled history; production qualification remains separate.

Replay and projection packages now import without loading Angel's SDK.
The existing close/abort fallback is installed only when the broker
transport module itself is imported. No change to the broker fallback
algorithm, physical sockets, stream ownership or strategy formulas.

## Remaining Batch 4: independent roster, offline audit and archive seals

The existing FULL-sync arrival-sequence ledger now holds a durable
versioned inventory of replay-enrolled shards (name, device, inode and
receipt coverage floor). On first opt-in activation it enrolls the actual
existing inventory; it cannot prove what was deleted before activation.
Once initialized, it never silently re-enrolls missing or replaced history.

Before a **new** daily shard's first observation transaction, the recorder
creates the canonical shard, fsyncs its parent directory and persists its
inventory intent in the independent ledger. This happens under the ordered
arrival reservation/commit lock, not per callback or per tick. Registered
shards need only a stat per distinct source day in an existing write batch.
An intent can legitimately refer to an empty shard after crash-before-write.
A fresh reader verifies all known identities, including empty intents, as
well as the owner mailbox and its committed sequence. A stale mailbox may
omit newer registered intents, never known missing files. Receipt chains
still prove per-row coverage for post-activation records. An earlier
protocol cannot downgrade an initialized inventory.

A missing/replaced registered shard, invalid receipt baseline, unknown
nonempty shard after enrollment or inventory capacity exhaustion permanently
fences the optional external roster. Ordinary restart cannot reset the
fence. Canonical spool admission can continue for surviving/rebuilt shards
after restart; a runtime inode replacement fences that process's writer
until restart so a cached SQLite connection cannot write a removed inode.
If an opt-in ledger intent/fence cannot be durably committed, fail the
recorder operation and preserve the pending spool rather than claim a
protected write. Default never-opted-in journals do not create an inventory,
and continue their prior behavior. The current bounded inventory capacity
remains 366 shards (including empty intents). Legacy completeness and
simultaneous loss/tampering of both the independent ledger and shard data
cannot be proved by this local scheme. Keep independent off-host copies.

Journal diagnostics include `external_replay` counters/flags (memory-only:
roster version, enabled, valid, manifest fenced, registered/committed
shards, committed sequence and runtime storage fault). A valid roster is
not proof that a live market is delivering ticks. At startup an invalid
inventory remains fenced rather than silently bless a short history.

### Offline audit/archive (non-destructive)

Use the canonical production owner lease; the verify/archive commands refuse
to proceed while the live feed owner holds the lock. Run only in an
approved maintenance window, after the owner and spool writer drain and
stop. The commands do **not** stop services themselves. Provision a separate
archive directory with sufficient space. Do not enable this tooling on the
production service until CI and host qualification have passed.

```sh
cd /opt/Algo-Trading/backend
# Substitute the actual configured journal base and actual daily shard name.
/opt/Algo-Trading/.venv/bin/python -m app.market_data.shared_replay_archive verify \
  --journal /path/to/journal.sqlite3 --shard journal_YYYY_MM_DD.sqlite3 --seconds 300
/opt/Algo-Trading/.venv/bin/python -m app.market_data.shared_replay_archive archive \
  --journal /path/to/journal.sqlite3 --shard journal_YYYY_MM_DD.sqlite3 \
  --archive-directory /path/to/separate-archive --seconds 300
/opt/Algo-Trading/.venv/bin/python -m app.market_data.shared_replay_archive verify-archive \
  --artifact /path/to/separate-archive/journal_YYYY_MM_DD.sqlite3.archive.sqlite3
/opt/Algo-Trading/.venv/bin/python -m app.market_data.shared_replay_archive verify-inventory \
  --journal /path/to/journal.sqlite3 --audit-directory /path/to/separate-audit \
  --seconds 300 --max-index-bytes 536870912
```

Audit performs bounded row-key paging, canonical identity and per-row SHA256
verification, SQLite quick_check, duplicate arrival-sequence detection and
full successor/count/tail verification for receipt-covered records in that
shard. The deadline limits SQL and copy work; no unlimited payload or
history array is materialized. Legacy rows receive checksum/identity
verification and an explicit unproven-completeness count, not invented
historical receipts. Single-shard verify covers the shared tick stream in the named DB.
verify-inventory checks all local shards against enrolled identities and floors,
computes an aggregate logical digest, and detects duplicate global arrival
sequences (including legacy rows across different days). It uses a temporary
SQLite primary-key index in a separate provisioned audit directory (default
512 MiB, configurable 1 MiB to 2 GiB; capacity/deadline failure is fail-closed),
not an unbounded in-memory sequence set. It does not prove pre-enrollment
completeness, include unrelated historical streams, or remove source files.

Archive uses SQLite's consistent backup, not a raw main-file copy (which
could omit WAL data). It compares the shared logical report, hashes the
standalone database, fsyncs the artifact and directory, publishes without
overwrite, then installs a separate read-only JSON seal. Crash after the
copy but before the seal is recoverable only if the orphan copy re-verifies
against the source. Existing seals are idempotent, changed/corrupt
archives fail closed and are never overwritten. The seal records source
identity, stream, roster coverage, logical digest, physical digest and row
counts. A healthy enrolled copy is then registered in the FULL-sync independent
ledger as COPY_VERIFIED_SOURCE_RETAINED (bounded, idempotent by seal hash).
Crash after seal publication but before registration is safely retryable.
Legacy/forensic copies without roster coverage do not register as verified
handoff evidence. It is local consistency evidence, not a cryptographic
signature or off-host disaster recovery. A late tick can legitimately extend the source
after an offline archive; a stale seal is not evidence of current contents.

No source files are deleted or relocated. Generic daily retention is now
explicitly blocked for enrolled shared journals, even with an archive seal
and even when a default catalog caller invokes pruning. An archive is a
verified handoff artifact, not a grant to prune: online archive resolver,
consumer retirement acknowledgement, explicit off-host replication and
authorized retention cutover remain separate operational work. Storage
capacity must be monitored before enabling this bounded export.

### Live browser cancellation correction

A browser disconnect can cancel the route's AnyIO scope before child receive
tasks have unwound. Subscription removal is synchronous, child tasks are
cancelled and drained in a shielded bounded cleanup, and a peer disconnect
does not send a second close frame. This is transport-only; generation fences
and scanner calculations are unchanged.


## Mixed-load durability and transport latency hardening

A previous paced mixed API + external-replay CI run delivered all 4,000
observations but exceeded the unchanged 250 ms P99 gate. Two distinct
hot-path bottlenecks were addressed:

* The recorder's append wake notification previously short-circuited the
  background SQLite commit collection window. It now clears the notification
  before reading, coalesces only the unread durable suffix for at most the
  configured 12 ms window, and commits up to 128 frames per transaction.
  Shutdown interrupts the window and drains the durable suffix. The live
  callback never waits for this background timer, SQL commit, or checkpoint.
* The append worker waits at most the configured 1 ms group collection
  window, flushes immediately once four requests are ready, and still
  bounds each append to 64 frames. Every callback waits for successful
  spool fsync exactly as before. Receive-ID reservation blocks now contain
  2,048 already-durable IDs (previously 256). An unused reserved range is
  intentionally abandoned after crash, never recycled. IDs are not the
  journal arrival sequence or evidence of observed market ticks.
* Both owner entry points use a fixed 4/12/4 worker layout for
  Spot/Options/Futures respectively. The 20 internal workers are not broker
  connections. Stable per-instrument FIFO hashing, the 2,048 queued events
  per lane budget, overflow fencing, and lane-generation retirement
  guarantees remain intact. No dynamic thread creation during overload.
  Existing uniform transport construction remains supported; diagnostic
  partition_counts and per-lane partitions are authoritative for a custom
  layout (partitions_per_lane is the compatibility uniform default).

The background recorder exposes coalesced frames/batches, SQLite commit
duration, normal checkpoint sync duration and existing durable ACK, fsync
and receive reservation counters. These timings identify the dominant
stage without examining broker payloads or waiting on writer locks.

The paced synthetic gate exercises the identical owner defaults, two
external replay processes, the read-only API process and a blocked consumer.
It also runs an explicit artificial 5 ms background checkpoint delay
scenario; the normal and fault gates retain the 250 ms P99 limit and require
all ticks and both external consumers to reconcile with zero rejection.
This is not real broker network traffic, or a certification of actual VPS
disk latency and capacity. Longer or hardware-constrained benchmarks can
exceed the latency budget even if durable reconciliation succeeds; do not
interpret durable delivery as a latency PASS. No source-age filter,
strategy formula, broker socket ownership, or live-order state changes.

## Coalesced recovery watermark and atomic worker projection

SQLite commit and spool recovery checkpoint have different responsibilities.
Both production owner factories now persist the physical recovery watermark
every 250 ms of dirty time (target, not a hard filesystem deadline) or 512
committed frames, whichever comes first; one in-flight batch may cross the
frame target. Idle polling flushes the remaining watermark, graceful shutdown
flushes it after drain, and compaction still persists zero before replacing
the spool. The callback still waits for real spool fsync before acceptance.
The journal remains readable on its committed prefix independently of the
physical recovery watermark. An abrupt process death may cause multiple
committed batches to be replayed; stable admission identity makes that
idempotent. No uncheckpointed suffix is discarded. Direct recorder/journal
construction retains immediate checkpointing by default for compatibility.
Inspect committed_offset, checkpoint_offset, checkpoint_dirty_frames,
checkpoint_dirty_age_ns, checkpoint_lag_bytes and sqlite_pending_bytes;
pending_bytes includes the recovery suffix, not just uncommitted SQL.
Physical disk stalls can still block durable admission; the latency gate has
not been increased.

A separate opt-in `ExternalProjectionCheckpoint` + `ExternalProjectionConsumer`
supports stateful worker development without coupling worker execution to
the owner. Use a private provisioned directory, a distinct consumer name,
and a versioned reducer contract (for example count-v1). A trusted reducer
takes a bounded replay page and freshly decoded prior state (initially an
empty object), returns a finite JSON object, and must not perform external
side effects. Its canonical state (at most 256 KiB, depth 32, 16,384 nodes)
and exact source cursor/roster are committed atomically in the same private
FULL-sync SQLite transaction. Reader snapshots return a consistent pair;
checksum, contract, mode and cursor mismatches fail closed. This does not
provide exactly-once broker orders, HTTP calls, notifications, or other
external effects. Ack-only legacy checkpoints cannot be implicitly migrated
to projection checkpoints: a new reducer needs separate replay/bootstrap
and an explicitly reviewed migration if one is required.

The mixed-load benchmark now runs one ordinary independent consumer and
one synthetic CPU-heavy atomic projection consumer, checking the latter's
durable state against total delivered observations. Crash tests kill a
worker between the two SQL writes and immediately after transaction commit;
restart recovers the complete previous or next pair. A coalesced-spool
crash test recovers three committed batches before watermark persistence.
No actual scanner reducer, live order flow, socket ownership, service
enablement or production cutover is changed by this foundation.

## Keyed dispatch and resource-managed external worker qualification

The prior fixed hash dispatch assigned unrelated instruments to permanent
worker buckets. Under uneven load, an in-flight fsync or handler could
stall another key in its bucket even while other lane workers were idle.
The production owner now uses a bounded lane-local ready-key scheduler.
The existing 4/12/4 worker counts, 2,048 queued events per lane, socket
ownership, provider-sequence validation, epoch fences and durable admission
semantics are unchanged. Every instrument retains FIFO order through the
handler **and** its sequence callbacks; only different keys can execute
concurrently. Eligible keys return to the ready queue tail after completion.
Empty key state is immediately freed, and total active keys cannot exceed
the lane worker count. Fixed hash dispatch remains available for legacy
direct transport construction. In keyed mode, event partition and
partition_queue_depths identify logical hash buckets, not physical worker
assignments. Diagnostics include dispatch_policy, ready_keys, waiting_keys,
active_keys and explicit orphaned_claims_discarded. Recovery clears pending
events under the existing lane fence and may retire orphaned key claims only
after old workers are proved exited; it does not pretend to reconstruct lost
observations or reconnect unrelated sockets.

Spool frame encoding now reuses the exact hashed canonical body bytes in
the outer envelope. On-disk version, bytes, checksums, replay integrity and
fsync acknowledgement remain identical to the legacy encoder.

Independent external workers can opt into a cooperative process CPU token
bucket via run_forever(cpu_budget_fraction=...). The validation-only shadow
service template uses 0.20 of one core alongside hard OS
CPUQuota=25%. The bucket refills by elapsed monotonic wall time, charges
actual process CPU (including its threads), caps idle burst credit and
repays CPU debt between completed pages in stop-aware <=100 ms waits.
No owner lock is held, no replay cursor is advanced while waiting, and
watchdog pulses continue. Reducers must still be bounded: a non-returning
page cannot be preempted by this cooperative budget, so retain OS cgroup
quotas, memory limits and watchdogs. No production service is enabled here.

The new mandatory paced gate exercises 2,000 ticks/s for 15 seconds with
two Linux affine CPUs, 0.20-core budgeting per independent worker and
0.15-core budgeting for the read-only API, one
atomic projection, one ordinary durable replay consumer, concurrent read-only
API requests and 5 ms injected checkpoint delay. It retains exact delivery
and the 250 ms P99 gate; existing unbudgeted 1,000 ticks/s gates also remain.
Unbudgeted sustained 2-core capacity is not certified. CPU affinity and
cooperative budgeting are explicitly reported by the benchmark; these
synthetic gates are not a VPS market-session certification.

### Complete resource-managed profile

Worker-only budgeting did not consistently qualify 2-core admission when
the API process remained unlimited. The isolated read-only API now also
supports SHARED_INDEX_PROJECTION_CPU_FRACTION (shadow template 0.15),
using the same lightweight process CPU accounting. An admitted latest
request can await available process CPU in a cancellable bounded wait
(up to 500 ms including lock acquisition); excessive API pressure returns
explicit 503 CPU_BUDGET_WAIT and Retry-After rather than queuing without
bound. This is HTTP projection admission, not market-tick rejection or
strategy throttling. Health remains separately reachable, and the existing
OS quota remains the hard protection. The sustained gate explicitly
specifies both worker and API budget fractions, still runs eight concurrent
API pollers, requires full rosters/liveness and the unchanged minimum
successful response count, and never relaxes live ingress/replay or P99
assertions. Worker-only/unbudgeted two-core attempts remain separate
diagnostic failures, not equivalent successes.


The optional shadow service templates share algo-background.slice (install
the corresponding .slice.example before starting any shadow process).
Its 60%-of-one-core aggregate hard CPU quota, low CPU/IO weight, 768 MiB
memory maximum and 64-task cap prevent a growing number of independently
capped workers from multiplying the background quota. Individual hard
worker/API CPU quotas are 25%/20%, with cooperative targets 20%/15%.
These are conservative qualification defaults for the two-core profile,
not hardware-independent sizing recommendations. The shared slice is not
installed or activated by these changes; it does not move or alter the
existing live owner, analytics service, or scanner processes. Future
strategy deployment must explicitly enroll its processes and qualify
aggregate workload, memory, catch-up lag and actual VPS I/O.

### Adaptive CPU pressure pacing (opt-in)

The existing fixed per-process budget remains the default. For validation
workers, append `--adaptive-min-cpu-fraction 0.10` to an existing
`--cpu-budget-fraction 0.20` invocation. For the isolated read-only API,
set `SHARED_INDEX_PROJECTION_CPU_MIN_FRACTION=0.10` alongside the existing
`SHARED_INDEX_PROJECTION_CPU_FRACTION`. Fractions are of one CPU core, not
of all host CPUs. The configured maximum is an upper limit, not a reservation.

The controller samples Linux host CPU PSI (`/proc/pressure/cpu`, `some avg10`)
once per second at most, while checking the existing process-time token bucket.
It starts at the floor, drops to the floor at 10% pressure or unavailable/
invalid PSI, and increases one quarter of the floor-to-ceiling range only
after three consecutive samples at or below 2%. Intermediate pressure holds
the rate. Rate changes never forgive debt or create extra burst credit.
Worker health reports effective/min/max fractions, pressure/sampling failures,
budget changes, process CPU and outstanding debt.

This is host-level feedback, not centrally coordinated per-scanner scheduling
or a cgroup limit; it may conservatively throttle on unrelated host workload.
Keep the existing aggregate background slice and hard service CPU quotas.
Durable replay checks budget only between completed pages; checkpoint ordering
and losslessness are unchanged. The read-only API can return 503 under its
existing admission deadline; liveness remains independent. A handler that
never returns still requires the existing OS watchdog. The shadow-service
templates and currently installed scanner services are not changed or enabled
by this opt-in capability. Actual host PSI and VPS workload qualification are
needed before selecting production floors/ceilings.

Reproduce a two-core, 60k-event, **non-microbatch continuation** qualification
using the existing paced benchmark:

```sh
PYTHONPATH=backend python backend/benchmarks/benchmark_shared_index_production_paced.py \
  --cpu-cores 2 --rate 2000 --seconds 30 --p99-budget-ms 250 \
  --external-consumers --api-pressure --checkpoint-delay-ms 5 \
  --recorder-process --continuation-admission \
  --external-cpu-fraction .25 --external-min-cpu-fraction .10 \
  --api-cpu-fraction .20 --api-min-cpu-fraction .10
```

Add `--microbatch-admission` to qualify the microbatch path. Both continuation
modes now verify exact per-key FIFO in live delivery and the durable prefix.
The benchmark reports adaptive counters; local environments without PSI
exercise the conservative fallback, not real pressure-driven recovery.

### Repeated recorder crash qualification (synthetic only)

Run with two available Linux affinity cores and a temporary journal:

```sh
PYTHONPATH=backend python backend/benchmarks/benchmark_recorder_fault_recovery.py \
  --cycles 8 --normal-per-cycle 2000 --hog-workers 2 --segmented-spool
```

Omit `--segmented-spool` to exercise the single active spool. The harness
deliberately exits only its own recorder child after real append fsync and
before ACK. It verifies uncertain receipts are not reported as successful,
recovered durable FIFO and both independent replay consumers' advancement.
It reports restart duration, watchdog lateness, parent Python live allocations,
FD count and recorder child/thread retirement. These bounded local checks
are not system-wide RSS, live socket latency, host PSI or production uptime
certification. Never run fault injection against the production journal.

The passive market-hours probe separately captures isolated recorder IPC
counter deltas, generation continuity, worker liveness, sampled status/IPC
reply ages and watchdog/recovery timing. The VPS health workflow records
allowlisted host CPU PSI and service resource counters without imposing load
or changing services. Sampled maxima are not event-level latency percentiles.
A recorder generation change or new uncertain/failed IPC receipts blocks an
unsegmented clean observation; a complete observation is still not automatic
production certification.

### Shared background CPU allocation (opt-in shadow processes)

Independent per-process ceilings can sum to more than the intended budget.
The optional `app.core.shared_cpu_coordinator` replaces individual PSI
controllers for an explicitly enrolled roster. It is a separate low-priority
process with no feed/journal/strategy ownership. It reserves every configured
floor, redistributes spare basis points according to bounded weighted demand,
and never publishes a plan above the aggregate cap. Replay demand uses coarse
committed/checkpoint sequence distance (not a count of rows); the read-only
API uses bounded HTTP waiter demand. An idle slot retains its floor but gets
no extra allocation. High/missing PSI collapses plans to floors; three healthy
samples allow a quarter-step increase in capacity. Intermediate PSI holds.

The example policy reserves 0.30 of one core across three workers, dynamically
allocates at most 0.50 of one core to those workers, and allows the coordinator
up to another 0.05 via its own systemd quota. The existing aggregate
`algo-background.slice` hard 0.60-core quota and individual quotas remain
mandatory. Different workers can observe adjacent plans at different times;
cooperative CPU usage may overshoot due to a page, response or expired grant
between checks. The slice, not the coordinator, supplies the hard aggregate
bound. Never claim these are guaranteed CPU reservations for a scanner or feed.

For optional shadow qualification only:
- Provision the persistent shared mailbox directory
  `/var/lib/algo-cpu-allocation` (0700, algo-replay ownership) separately from
  service lifetime. Install the root-owned readable example policy at
  `/etc/algo/cpu-allocation.json` and the coordinator service template.
- Enroll exactly one replay worker per policy name (`replay-a` and
  `replay-b`); use `--cpu-allocation-directory /var/lib/algo-cpu-allocation
  --cpu-allocation-policy /etc/algo/cpu-allocation.json`. Remove any mismatched
  explicit CPU fractions (or specify exact policy limits).
- API environment: `SHARED_INDEX_CPU_ALLOCATION_DIRECTORY`,
  `SHARED_INDEX_CPU_ALLOCATION_POLICY`, `SHARED_INDEX_CPU_ALLOCATION_SLOT=api`;
  remove the default fixed fraction override or make it match the policy.
- Add `ReadWritePaths=/var/lib/algo-cpu-allocation` to the enrolled services'
  sandbox overrides; retain hard CPU/memory/task limits and read-only
  journal access. The private mailbox is for trusted same-UID processes;
  workers not enrolled in this roster must not claim its allocations.
- Exclusive slot locks and unique leases fence duplicate owners and stale
  generation grants. Never delete or recreate mailbox files/directories
  while worker or coordinator processes hold locks. Changing policy requires
  retiring old processes and provisioning a **new** directory.
- Samples are at most 1 Hz; 3-second grant expiry, bounded files and strict
  roster/cap/lease validation enforce floor fallback. A failed coordinator
  does not prevent durable replay; allocated credit is never minted by a
  grant change. All actual record processing/checkpoint order is unchanged.
- API refresh and latest requests share the same process budget; refresh
  gets priority to avoid starving the response cache. Health bypasses the
  cooperative request limiter. Request wait remains bounded and 503 is
  possible under overload; no scanner tick-age rule is introduced.

No examples are automatically installed or enabled. Actual VPS PSI, cgroup
resource usage and market-hour evidence are required before activating this
for resident scanners. Reproduce synthetic-only mixed load and injected PSI
transitions with:

```sh
PYTHONPATH=backend python backend/benchmarks/benchmark_shared_index_production_paced.py \
  --cpu-cores 2 --rate 2000 --seconds 150 --p99-budget-ms 250 \
  --recorder-process --continuation-admission --microbatch-admission \
  --segmented-spool --coarse-source-time --external-consumers --api-pressure \
  --checkpoint-delay-ms 5 --external-cpu-fraction .25 --external-min-cpu-fraction .10 \
  --api-cpu-fraction .20 --api-min-cpu-fraction .10 \
  --aggregate-cpu-bps 5000 --synthetic-shared-pressure
```

Omit `--synthetic-shared-pressure` to use actual host CPU PSI (unavailable
telemetry must stay at floors). The injected telemetry is a policy test,
not evidence of actual OS CPU pressure. The harness reports issued plan
maxima, worker samples, per-lane P99, replay FIFO and API backpressure.
