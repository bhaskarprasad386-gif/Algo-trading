# SQLite writer critical section cleanup

Prior exact head 25ae482 passed all seven recorded CI runs including both
shared admission runs. The PR coarse qualification had three PASS attempts,
4000 durable commits each, worst lane p99 11.071 ms, against 250 ms. No
causal claim about permanent storage latency improvement follows.

This patch constructs callback identity bind tuples before BEGIN IMMEDIATE,
then batches the already max-reduced distinct watermark keys into groups of
64 (256 binds) in the same atomic identity/event/watermark transaction.
For a 128-distinct-key batch, watermark SQL executions change from 128
to 2; this is a statement-count reduction, not a measured total CPU gain.
Duplicate receipts still cannot advance watermarks. Existing FULL sync,
rollback, receipt triggers and per-input identity results remain.

Daily callback batch routing memoizes exact source timestamps and daily
paths only within a call, retaining contiguous same-day runs and the
existing IST date rule. Presence cache invalidation no longer stops after
the first invalidated stream, avoiding omission when one batch introduces
a new shard for multiple streams. No queue or workload changes.

Tests cover multi-row watermark count, monotonicity with earlier and
duplicate observations, repeated coarse timestamp routing, sequence replay
and independent stream invalidation. New exact-head CI and measured
performance are required. No merge, deployment or activation.
