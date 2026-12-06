# ADR: Canonical Analytics Isolation Topology

**Status:** Accepted for Batch 1 implementation on PR #872  
**Scope:** Analytics-only execution boundary. No Shared Runner or IV Scanner wiring is authorized by this ADR.

## Decision

Use one production ingress and one bounded application admission queue:

1. Shared Runner / IV Scanner producers may submit best-effort analytics payloads through a one-way, non-blocking AF_UNIX/SOCK_SEQPACKET client.
2. A dedicated unprivileged systemd service owns the socket, validates peer UID, packet version, payload shape and size.
3. The service forwards each accepted payload directly to `IsolatedAnalyticsProcessSupervisor.submit()`.
4. The supervisor owns the sole bounded application job queue, bounded result queue, spawned worker lifecycle, child RLIMIT_AS/RLIMIT_CPU limits, optional fail-closed cgroup-v2 placement, restart budget and unknown-outcome fencing.
5. The service polls results asynchronously. Results never synchronously call back into the producer, Shared Runner, scanner locks, or critical DB pools.

## Why this topology

The earlier service prototype executed handlers in a service thread. A stuck handler could not be safely terminated independently of the service. The spawned supervisor already provides worker termination, bounded recovery, resource limits and explicit unknown outcomes. The AF_UNIX service supplies the separate OS identity and ingress boundary. Combining these roles removes the competing worker-thread execution path.

The service-side ingress queue is removed. There is one application admission queue: the supervisor's bounded multiprocessing queue. The kernel socket backlog remains transport buffering, not a second application work queue.

## Failure semantics

- Socket unavailable, wrong peer UID, malformed packet, oversized payload, full supervisor queue or unhealthy worker: reject/drop analytics only.
- The producer never waits for analytics queue capacity, worker completion or a result.
- A worker crash fences accepted in-flight jobs as `outcome=unknown`; no automatic replay.
- Recovery is bounded by the configured restart budget and backoff.
- Service shutdown stops ingress and the supervisor within a bounded deadline. Completed and uncertain terminal results remain explicit.
- The service fails closed when production cgroup enforcement is required but cannot be established.

## Security boundary

The service runs under a dedicated unprivileged identity with a private network namespace, AF_UNIX-only address family, restricted filesystem, no broker credentials and no database grants. The child also strips inherited DB, Redis/cache, broker-secret and credential environment variables as defense in depth. The read-only host verifier rejects those variable names in both service and worker environments and checks the service and worker real/effective/saved/filesystem UID/GID quartets against the dedicated analytics UID and IPC primary GID. Environment stripping is not an OS security boundary; systemd identity, filesystem permissions, network namespace and database grants are the actual boundary.

A delegated cgroup-v2 service parent must be writable by the service. Startup creates sibling `manager/` and `worker/` leaves, moves the service PID into `manager/`, verifies the parent is empty, and only then enables `cpu` and `memory` in `cgroup.subtree_control`. The worker enters `worker/` with explicit `cpu.max` and `memory.max`. Production keeps `ANALYTICS_REQUIRE_CGROUP=true`; setup fails closed. Outer systemd CPUQuota/MemoryMax remain inherited caps.

## Explicit non-goals

- No producer integration or Shared Runner callback changes in this batch.
- No scanner formulas, thresholds, quote eligibility, freshness rules, expiry selection, strike coverage or 60-second cadence changes.
- No broker socket/subscription ownership in analytics.
- No analytics DB access, persistence, trading, or Box Spread activation.
- No claim of production latency isolation until target-VPS load and cgroup verification are complete.

## Acceptance tests

- Real AF_UNIX ingress reaches the spawned child and returns results through asynchronous polling.
- The service has no handler thread and no second application ingress queue.
- Queue rejection remains analytics-only.
- Worker crash/restart, unknown outcome, shutdown, CPU/memory limits and service restart behavior remain covered by supervisor and service integration tests.
- Exact-head Backend and Integration CI must pass.
- Target VPS must verify service identity, socket peer credentials, cgroup-v2 CPU/memory enforcement, filesystem/network restrictions, and producer-to-scanner latency under analytics saturation.

## Rollout

Opt-in only. Do not connect this service to Shared Runner or IV Scanner until the next integration batch has a proven asynchronous producer contract and dedicated end-to-end isolation tests. Do not merge or deploy as part of this implementation.


## IPC runtime-directory permissions

The AF_UNIX socket directory is owned by the analytics service UID and IPC
group with mode `0750`. The market-data producer is a member of the IPC group
and receives directory traversal plus write access to the socket inode itself
(`0660`), but not directory write access. This prevents the producer group from
creating, unlinking, or replacing the socket pathname. The read-only host verifier
checks directory owner, group, exact mode, socket owner/group/mode, and peer UID.
