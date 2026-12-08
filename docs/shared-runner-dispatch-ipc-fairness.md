# Bounded dispatch and recorder IPC fairness

## Scope and safety contract

This is shared backend infrastructure only. No strategy formulas, broker
ownership, subscribed universe, source-age rejection, queue capacities,
worker counts, per-key active budgets, frame size, ACK deadlines, storage
sync settings, market controls or live-order permissions are changed.
The dedicated isolated recorder, continuation, microbatch and segmented
modes retain their existing default-off qualification flags.

## Failures found

The exact previous PR head `f00c838` had five green workflows and a failed
Shared Index Admission Benchmark. Its journal regression stopped before
latency tests: a read-only test observer saw the new SQLite shard pathname
before `data_catalog` schema creation committed. The probe now uses mode=ro,
counts only an initialized schema and preserves the original exact-count
wait deadline. Other SQLite failures still propagate. A deterministic
transaction test covers the uncommitted schema and committed row. The
pre-existing standalone cache LRU regression also failed on the previous
unchanged tree; its expectation now explicitly refreshes the intended
retained key's LRU position before capacity eviction. No eviction policy
was changed.

## Implementation

- Each lane remains an independent fixed worker pool with round-robin
  ready keys and exclusive per-instrument claims across durable receipts and
  ordered callbacks. A maximum four consecutive completion work items
  precede an eligible new claim. If no new claim is eligible, completions
  continue immediately; no artificial delay, priority starvation or extra
  queue ownership. The bound is in work items, not wall-clock time, and the
  pre-existing microbatch record bounds remain in force.
- Notify workers only when a new claim is actually eligible; capture queue
  depth at insertion rather than reacquiring the queue lock to estimate
  high-water. Record completion-dispatch count, wakeup-to-dispatch total/max
  and fairness turns. The benchmark reports these alongside enqueue-to-live
  latency and exact-delivery checks.
- The recorder keeps FIFO submissions and indivisible durable groups. Its
  1-ms collection budget begins at the oldest pending receipt's actual
  enqueue time, not when the IPC thread resumes after an earlier ACK. Wake
  only on an empty-to-pending transition or reaching the existing four-record
  readiness threshold. Neither timeout nor fsync ACK semantics change.
- A valid ACK settles each receipt under the recorder condition; lane
  notifications execute afterward, so a congested lane condition cannot
  hold the producer/status/deadline lock. Registered notifications for one
  ACK group are coalesced by their lane-local target to one queue lock and
  notification call per lane, preserving each lane's completion order.
  Late registration observes the terminal ticket and notifies exactly once.
  A malformed accompanying status sample still fences the recorder and
  cannot strand an already settled receipt. Error/uncertain requests remain
  fenced, never speculatively published or automatically retried.
- Distinguish terminal settlement timing from scheduler notification timing.
  A lane's wakeup-to-dispatch time does not include prior IPC/settlement delay.
- Shared live-state history buffers are allocated only on first use; coarse
  source-time metric tail replacement is constant work, with raw observation
  FIFO and delayed-event insertion unchanged. Flat, exact immutable scalar
  cache snapshots use isolated shallow dict copies; nested values, dict or
  scalar subclasses continue to use defensive deep copies. This avoids
  redundant allocations inside the shared state publication lock.
- Extend CI trigger and regression coverage to the cache. No prior gate is
  deleted, shortened or assigned a relaxed latency budget.

## Qualification

Use the existing `benchmark_shared_index_production_paced.py` gates at
2,000 observations/s, two-core CPU affinity, two independent durable replay
workers (20% CPU budget each), independent read-only API process (15% CPU
budget) and 5-ms background checkpoint injection. The 250-ms per-lane P99
limit remains mandatory. The 120k mode also checks coarse source timestamps,
exact live and committed per-key FIFO, both independent replay counts and
atomic projection cursor. Legacy continuation-only remains a separate gate.

An intermediate fairness-only version delivered 60k and 120k exactly with
zero rejected/uncertain receipts, but exceeded P99 (60k Options 433.003ms;
120k Options 887.988ms). This established the remaining queue residence and
completion-notification tails; it did **not** establish a controlled speedup.
The final code additionally coalesces notifications and reduces state-cache
CPU. Exact final-tree local test outcomes and fresh GitHub CI are tracked on
PR #911. Do not infer VPS, network or broker-market-session qualification
from synthetic CPU-affinity tests. Production cutover remains disallowed
while any required CI/capacity gate is red.
