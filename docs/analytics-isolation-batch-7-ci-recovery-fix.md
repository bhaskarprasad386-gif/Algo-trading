# Supporting Reliability Work — CI Root-Cause Fixes

## Exact-head CI findings

Backend workflow run `47355947904` for `b78babe5` completed with:

- 3,164 passed
- 4 skipped
- 2 failed

The two failures were isolated from the CI log:

1. `test_worker_restart_failure_is_contained_and_ingress_stays_reject_only`
   observed `results_unknown == 0` immediately after a failed restart even
   though the supervisor had fenced the unresolved job as unknown.
2. `test_comparison_fails_when_feed_delivery_drops_below_approved_tolerance`
   expected the old unqualified check name, while the validator correctly
   emitted the phase-qualified name `pressure normalized feed delivery ratio`.

## Recovery implementation fix

`AnalyticsUnixService.serve()` drains supervisor results before each recovery
attempt. `recover_if_needed()` fences unresolved work before attempting to
restart the worker. When startup then raises (for example, mandatory cgroup
placement fails), the newly fenced terminal result previously remained in the
supervisor result deque until the next service loop iteration.

The service now immediately drains terminal results inside the recovery
exception handler, after recording the recovery error. This makes the outcome
visible in the same failure cycle, avoids a transient misleading
`results_unknown=0` snapshot, and leaves the listener running in reject-only
mode. The supervisor's restart budget and no-replay behavior are unchanged.

## Certification assertion correction

The validator's check name is intentionally phase-qualified so pressure and
recovery failures are distinguishable. The test now asserts the precise
pressure-phase name; the production validator semantics are unchanged.

## Scope and safety

- No Shared Runner or IV Scanner production strategy logic was changed.
- No scanner thresholds, expiry/strike selection, quote eligibility, freshness
  policy, or 60-second cadence was changed.
- Analytics remains opt-in and separate from market-data worker execution.
- No broker, database, or trading credentials are added to the analytics worker.
- No merge, rebase, deployment, service restart, or live activation is included.

## Verification status

The fixes are committed on the PR branch. Exact-head Backend and Integration
workflow runs must complete on the resulting commit before this batch can be
marked verified. CI results from earlier commits do not apply to the new head.

The PR branch is materially divergent from `main` (200 commits ahead and 10
behind at the time of this audit). Do not rebase or merge automatically.
Review the 33-file PR diff and resolve branch history separately before any
merge decision.

VPS host verification and same-host baseline/pressure/recovery evidence remain
separate production gates. Synthetic CI cannot certify live-feed latency.


## Engineering continuation — strict terminal-envelope accounting

- Hardened the isolation benchmark's accepted-job ledger so each accepted job can receive only one terminal classification.
- Duplicate terminal envelopes no longer overwrite the first observed outcome; they are surfaced as protocol-integrity failures.
- Foreign job IDs and malformed envelopes are counted separately instead of being silently ignored.
- Benchmark acceptance now fails when any duplicate, foreign, or malformed terminal envelope is observed, even if the accepted-job arithmetic would otherwise balance.
- Added regressions for duplicate success-after-failure, foreign IDs, malformed envelope shapes/outcomes, and preserved zero-job accounting.
- This is a benchmark/CI integrity improvement only; it does not alter the supervisor's runtime job semantics or replay policy.
