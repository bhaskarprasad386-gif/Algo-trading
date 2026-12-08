# Batch 10 release evidence bundle (offline review gate)

## Gap and boundary

The raw-artifact validator, market-hours collector comparator and approved
tolerance comparator previously operated independently. A valid hash manifest
did not ensure the market observation and performance comparison referred to
those same bytes, exact phase windows or the same running process. A process
restart with unchanged commit/pid reuse after reboot could be hidden by
matching commit and host labels alone.

The new offline entry point `backend/scripts/validate_batch10_release_bundle.py`
joins the existing three validators without changing their thresholds or the
collector's bytes. It has no runtime installation or SSH/service/broker/order
action, does not generate pressure, and requires no new API calls.

## Input extension

Use the existing raw-evidence manifest schema_version 1. Add
`release_bundle_version: 1` at the top level. In each of baseline, pressure,
and recovery add:

- `market_observation_path` and `performance_observation_path`: distinct
  relative paths listed in that phase's raw_artifacts array, with actual byte
  lengths and SHA-256 hashes. Keep separate original event/host/workload
  source files in the same inventory when available.
- `runtime_identity_start` and `runtime_identity_end`: exact eight-field
  identity recorded at the start/end of that measurement, including
  deployed_sha, checkout_sha, host_id_sha256, boot_id_sha256, kernel,
  main_pid, start_monotonic_us and restarts.
- `host_id`: the collector's SHA-256 machine identity rather than an
  ambiguous hostname; `market_session`: local date + `/NSE_OPEN`.
  The actual market observation must contain the existing exchange-open check.
- Preserve exact started_at/ended_at instants; UTC and IST representations
  of the same instant are equivalent across files.

The performance JSON retains its existing schema and adds `ended_at` and
both runtime identity objects. Its captured_at/end/duration must describe
that same phase, with its producer PID equal to the observed service MainPID.
Preserve its original host/cgroup, event latency, worker/job metrics
and appropriate time-bound raw source evidence. Its option denominator must
remain 48 (26 NIFTY weekly + 22 BANKNIFTY monthly). Do not fill unavailable
metrics with synthetic values. Observed duration must be within the locked
900-second measurement plus at most one 15-second sampling interval.

The approved policy JSON remains the policy used by the original performance
validator; supply its SHA-256 independently from the owner-approved policy,
not by trusting a digest stored only in an evidence manifest. All six
observation artifacts are read against the raw manifest and compared from
private exact-byte snapshots. JSON with duplicate keys, mismatched runtime
identity/windows, omitted collector checks/counters, or reused observation
artifacts fails closed. Existing incomplete or failed observations remain
failed when their summaries are recomputed.

## Collector metric and transition binding

The phase raw manifest must include three exact collector-derived metric
series, in addition to any independently measured host/IPC/event-level
metrics:

| Raw metric name | Source |
| --- | --- |
| `feed.ticks_received` | Cumulative received ticks at each observed request |
| `feed.option_fresh` | Sampled fresh option quote count |
| `feed.option_total` | Sampled locked option denominator (48) |

All three use the locked 15-second cadence, and each timestamp/value must
equal that observed collector row. The canonical instant is the request's
`wall_start_ms`; only sub-millisecond flooring at the first phase edge is
anchored to the exact capture start. Use the capture's UTC offset in the
manifest (or convert both phase timestamps and all metric timestamps to
the same offset). No failed request gets a synthetic zero/value. Export
the exact three series offline for each captured phase:

```bash
python backend/scripts/validate_batch10_release_bundle.py   --extract-collector-metrics /path/to/baseline-market.json
```

Copy the resulting `metrics` entries into that phase manifest. The export
includes the source file digest, but it is **not** validation or certification.
For the performance artifact, set `metrics.feed.ticks_received` from the
last minus first cumulative count, with no reset, and
`metrics.scanner.option_quote_fresh` to the minimum observed sample count
over the same phase (not the final sample or an optimistic average).
`metrics.scanner.option_quote_total` stays integer 48. The joined validator
recomputes these overlapping values; mismatch is invalid evidence. A
missing/non-continuous tick series cannot establish a passing rate.
Other host/IPC, event-level latency and workload measurements still
require independent sources; sampled counters are never substituted for
event-level percentiles.

The validator also evaluates the exact last/first sample across
baseline→pressure and pressure→recovery, using the deployed collector's
counter and generation classifications. Regressions, missing edge
samples, lane/callback generation changes, observed integrity-counter
increases, expiry changes or a reversed server timeline prevent a pass
even when all three phases independently look clean. Phase gaps are
reported, not treated as continuously sampled time; this is not proof
against an unobserved reset with numeric catch-up. Wall-clock phase
duration must agree with the collector's monotonic duration within its
existing two-second timeline alignment tolerance.

## Offline invocation

```bash
python backend/scripts/validate_batch10_release_bundle.py \
  --manifest /path/to/evidence/manifest.json \
  --evidence-root /path/to/evidence \
  --approved-policy /path/to/owner-approved-tolerances.json \
  --expected-sha "$APPROVED_DEPLOYED_SHA" \
  --expected-policy-sha256 "$OWNER_APPROVED_POLICY_SHA256"
```

Use the reviewed collector revision that produced the captures; collector
SHA-256 validation is exact. Exit 0 means all three offline comparisons
agree and meet supplied tolerances. Exit 1 means validly bound evidence
failed checks; exit 2 means invalid/incomplete input. Every report is
**OBSERVED — NOT CERTIFIED**. The script does not authenticate the identity
of the policy approver, attest artifact origin, recompute arbitrary raw
performance metric values beyond the named collector overlap, or establish
actual workload execution.
The operator must approve a bounded workload before pressure and preserve
its independent execution and raw event-level evidence; reviewer acceptance
remains mandatory. A green offline test or PR is not production evidence.

## Qualification

The new fault tests use synthetic local data solely to exercise the actual
three validators and check negative cases (wrong release/policy/host/boot/PID,
phase/window mismatch, inventory hash tampering, missing check/counter,
bad types, observed failure, tolerance failure, and exact scope). No
strategy or live feed changes are made. Actual same-runtime market-session
baseline, approved pressure and recovery are still pending.
