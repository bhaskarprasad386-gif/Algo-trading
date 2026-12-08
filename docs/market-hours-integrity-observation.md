# Locked Shared Runner / IV projection market-hours integrity observation

## Scope

The prior dashboard probe reports HTTP latency and its last health sample;
the periodic VPS Health Probe now additionally emits sanitized
`IV_PROJECTION_EVIDENCE` from the real nested sampler/consumer contract, and
prints checkout and **runtime deployment marker** SHAs separately. Its broker
evidence also requires the holiday-aware API `market_open` flag, not merely a
week-day clock. No additional status request was added to that workflow.

The separate `deploy/market-hours-integrity-probe.py` collector observes a
minimum 900-second phase from the VPS using one sequential loopback
`GET /api/v1/scanner/iv-skew-flip/status` every 15 seconds by default (10–60
seconds permitted). It never initiates pressure, restart, broker connections,
orders, subscriptions, or direct DB queries. It does not store raw quotes,
token lists, errors, credentials or account details. Roster identity is a
SHA-256 digest of sorted contract identifiers. Output is a new mode-0600
JSON file; an existing file is never overwritten.

## Preconditions

* Authorize the controlled rollout separately. Confirm the exact **deployed
  runtime SHA**, not the PR head or checkout alone. A deferred deploy can update
  checkout without restarting the running service: the collector rejects this.
* Confirm the existing approved scope: Angel only, Shared Runner sole owner,
  three groups 3:0/3:1/3:2, 2 spot + 2 futures + 26 NIFTY weekly + 22 BANKNIFTY
  monthly contracts, IV auto-ON, live orders OFF.
* Run the phase only during actual exchange market hours. The API reports
  holiday-aware market state; lack of that diagnostic is not a pass.
* Before any separate analytics pressure operation, obtain owner-approved
  tolerances, workload/stop conditions and review the existing
  [VPS certification template](analytics-isolation-vps-certification-template.md).
  Do not use this collector to start pressure or stop/restart live services.

## Observation

Run from the target VPS, in its deployed checkout:

```bash
cd /opt/Algo-Trading
# Obtain the approved full SHA from the successful runtime deployment evidence.
EXPECTED_SHA='REPLACE_WITH_APPROVED_DEPLOYED_40_HEX_SHA'
python3 deploy/market-hours-integrity-probe.py \
  --expected-sha "$EXPECTED_SHA" --phase baseline \
  --duration-seconds 900 --interval-seconds 15 \
  --output /var/tmp/iv-integrity-baseline.json
```

Use distinct output filenames and the same exact SHA for `--phase pressure`
and `--phase recovery` only while the separately authorized workload/observation
is actually running. The process does not establish whether pressure was
generated; that requires the existing independently recorded workload evidence.
The collector verifies checkout, runtime deployment marker, tracked runtime
cleanliness, active systemd service, main PID/start identity, restart count,
host/boot hash and kernel at each phase's boundaries. Identity mismatch or
restart invalidates the phase. The full status path reports server sample
timestamps; the collector records relative monotonic and wall timestamps,
requires progress and rejects missing/duplicated/stale samples, invalid phase
coverage, counter resets and observed failed hard integrity checks. Normal ATM
rotation is recorded by roster hash changes; expiry transitions and counter
resets invalidate unsegmented comparisons.

Inspect phase-local counter deltas and sampled gauge minima/maxima:

* 52-instrument composition, group connection ownership, market state,
  per-index CE/PE freshness and group age, option denominator of 48.
* Transport queue depth/capacity, oldest queued/in-flight age, last/max service
  time and exact/unverified/out-of-order sequence rejection counters.
* Journal spool append/commit, pending bytes, append queue and admission
  outstanding counts. Reserved-sequence distance is **not** row backlog.
* Both durable IV projection cursors, materialization phase/age, limits,
  pending/global/matching rows, successful checkpoint batches and recovery.
* Sampler heartbeat, last/max duration, deadline miss delta, pending history,
  persistence batch size/drop count, and broker-native IV coverage.
* Explicit increases in discard, overflow, durable-admission, recorder,
  consumer and history persistence drop/error counters invalidate a clean
  observation; verified exact duplicates are not treated as delivery faults.

The collector does not change scanner quote-eligibility rules. Freshness is
measured for reviewer/owner tolerances, not used as a new scanner filter.
Snapshot extrema and sample counts are **not** event-level latency percentiles;
phase deltas are independent stage counters, not an exchange-level loss proof.

## Compare the phase files offline

```bash
python3 deploy/market-hours-integrity-probe.py \
  --expected-sha "$EXPECTED_SHA" \
  --compare /var/tmp/iv-integrity-baseline.json \
            /var/tmp/iv-integrity-pressure.json \
            /var/tmp/iv-integrity-recovery.json \
  --output /var/tmp/iv-integrity-comparison.json
```

The comparison hashes each raw phase file, recomputes its summary and requires
the same exact runtime identity and session date, non-overlapping ordered
windows, complete timelines and consistency with the saved summary.
Exit 0 means observational consistency, 1 means incomplete/failed observation,
2 means invalid input, precondition or output. A passing report always retains
`production_certified: false`. A local evidence file is not signed attestation.

These are supplementary observed diagnostics for Batches 0, 3, 9 and 10.
They do **not** replace the existing Batch 10 raw-evidence and approved-tolerance
validators, host/cgroup/workload and event-level latency samples, or the Batch
6/8 authentic captured historical corpus and independent strategy oracle.
No live performance, strategy accuracy or production certification is inferred
from synthetic tests or the mere existence of phase artifacts.

## 2026-12-07 retained-OFF incident and regression

The existing read-only VPS health workflow (run 47688115581, rerun job
146501272403 at approximately 14:04 IST) observed checkout `b4aa01bf`,
three connected Angel groups and 52 active subscriptions but a stopped
shared runner, all three event lanes stopped, retained subscription owners,
and two still-running durable consumers. Option state was 0/48 fresh and
roughly 34 minutes old; broker-native IV remained 26/26 and 22/22 fresh.
This is a failed production readiness point, not evidence of candidate
deployment, sustained recovery or a certified baseline.

The lifespan recovery loop now retries a failed/partial OFF through its
existing serialized lifecycle worker before attempting ON, using the last
good instrument rows. It also recognizes retained owners on a disabled
runner even without a local pending-OFF flag. A timeout retains the existing
barriers and bounded backoff; no forced drain, socket replacement, new broker
owner, journal deletion, or order action is added. Local regressions exercise
the actual loop with virtual time and injected owner failures, including
normal cold start and shutdown cancellation. Verify live readiness and
phase evidence after an explicitly approved rollout; do not treat connected
sockets as proof of scanner recovery.


## 2026-12-08 evidence collector v2 (PR #911 runtime contract)

The market-open deployment run 47982403326 demonstrated the importance of
process-lifetime error counters: the old runtime showed 54,972 delivery
errors and 44 socket recovery attempts even though its three sampled lanes
all had queue depth zero. The new runtime initially showed 52/52 fresh
instruments, 48/48 native IV coverage and no delivery errors. That is a
startup observation, not sustained certification.

The v2 collector requires aggregate common-feed delivery/normalizer fault
counters, callback dispatch counters and queue gauges for each of the three
socket groups, and lane-local recovery/rejection/discard/ownership-generation
metrics from PR #911. Explicit delivery losses, callback overflows, ambiguous
counter resets, missing required counters and unsegmented generation changes
fail the clean observation. Routine exact duplicate rejections are still not
classified as delivery faults. Reconnect/recovery attempt counts are reported
separately; the workflow does not generate recovery or pressure.

The evidence identifies schema version 2 and a SHA-256 of the exact collector
bytes. Compare only three v2 captures made with the same collector bytes and
same approved runtime SHA/host/process identity; historical v1 captures can
be reviewed using the version that created them, but cannot be silently
upgraded or mixed with v2. Native-IV coverage minima and maxima are separately
reported from Shared Runner option quote freshness.

The dedicated read-only baseline workflow runs the reviewed collector from
its evidence checkout, verifies its SHA-256 on the target host, and runs it
from a unique temporary directory. The deployed checkout and deployment
marker must still match the explicitly provided expected runtime SHA. No
runtime code, broker session, database or systemd configuration is changed.
Artifacts contain the collector's allowlisted metrics only. The workflow
tests the collector before the SSH step and preserves incomplete observations
when available; it cannot run or claim pressure/recovery certification.

A separate signed-off workload and approved tolerance policy are still required
before any pressure operation. GitHub workflow scheduling or a green CI badge
does not establish a successful market-hours phase.

## Offline roster-epoch diagnosis

Do not interpret a whole-window null counter delta as zero activity. A roster
change can deliberately replace the IV sampler/consumer (the old sampler must
quiesce first). A smaller counter on the same roster can also indicate
replacement. For an already downloaded v1 or v2 evidence JSON file, run:

```bash
python3 deploy/market-integrity-epoch-report.py baseline.json
```

This offline-only report hashes its input, requires matching runtime identity
and strictly increasing sample timestamps, and splits adjacent observations on
roster or expiry change, counter decrease, malformed sample or sampling gap.
It reports observed lower bounds of within-epoch counter deltas, full shared
quote/native IV coverage counts and zero-record sampler counts. Boundary
intervals are excluded, including gaps, not assigned zero loss. An unchanged
roster hash is not proof of unchanged sampler/consumer ownership. The report
carries the source verdict and always sets production_certified false; it
cannot repair, override or upgrade a failed v1/v2 artifact.

For the real 2026-12-08 10:12–10:27 IST baseline (run 47988541855,
artifact 16136578154; JSON SHA-256
6061b9a15806048a46af0128e2a328dce513e93d9372996ffb5a38b077d3ce14),
61 samples under the same deployed SHA and PID had two roster changes per
stream, 76/44 observed deadline misses and 268/256 successful projection
checkpoint batches within comparable adjacent observations (NIFTY/BANKNIFTY).
Three/two samples, respectively, had zero sampler records. This observation
failed and must remain failed; transition downtime, generation continuity and
performance need additional production engineering/evidence.
