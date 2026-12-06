# Consolidated Acceptance Hardening — Batches 6, 8 and 10

## Status and boundary

This document defines the next implementation slice for the canonical PR #872 roadmap.
It is an acceptance-contract change only. It does not certify a historical corpus,
a strategy, a VPS, or production latency. It does not download or fabricate data.

Frozen invariants:
- Shared Runner remains the sole broker WebSocket/subscription owner.
- The three physical socket groups remain 3:0, 3:1 and 3:2.
- IV Skew/Flip formulas, thresholds, expiry and strike selection, quote eligibility,
  sampling cadence and evaluation cadence remain unchanged.
- Analytics remains isolated and opt-in; no producer wiring or order-routing changes.
- Live trading and Box Spread remain OFF.

## Batch 6 — historical replay artifact integrity (not detector replay acceptance)

A replay-artifact integrity manifest must identify:
- repository commit and replay harness version;
- source provider, dataset manifest SHA-256 and source-event ID namespace;
- underlying, expiry class, session date and source-event count;
- deterministic input ordering rule and replay speed;
- independent expected-state oracle version and its source;
- counts for duplicate, delayed, out-of-order, volume-reset, malformed and valid events;
- per-case expected and observed state transitions, including signal state;
- explicit rejected/ambiguous event counts and final reconciliation.

Required event classes:
1. duplicate source identity;
2. delayed event arriving after a newer accepted event;
3. out-of-order cumulative-volume observation;
4. volume counter reset/new epoch;
5. stale spot packet while a valid PRE_MOVE state is held;
6. conflicting IV metric for the same source identity;
7. malformed token/timestamp/volume alongside valid sibling observations.

Artifact-integrity rules:
- Every required event class must be represented by at least one independently identified
  source event; synthetic fixtures remain unit-test evidence only.
- Expected state must be authored independently of the detector output.
- The validator compares the manifest's observed-state fields with the independent oracle; it does not execute the detector against raw events. Its result is artifact-integrity acceptance only, not proof of historical detector replay.
- No event may create a volume delta, regress accepted source ordering, or silently
  replace an ambiguous metric.
- The report must state `detector_executed_by_validator: false`, `historical_detector_replay_accepted: false`, and that strategy performance/profitability is not evaluated.

## Batch 8 — corpus intake versus research acceptance

Keep two distinct decisions:
- `CORPUS_ACCEPTED_FOR_OFFLINE_RESEARCH`: schema, provenance, hash and row-integrity
  checks passed; this is intake only.
- `RESEARCH_ACCEPTANCE_PASSED`: owner-approved completeness policy and independent
  research review passed.

The strict research policy must be supplied in the manifest before validation and
must not be inferred from observed data. It must define:
- minimum distinct market sessions per underlying/expiry class;
- minimum source rows and distinct contracts;
- required CE/PE pair coverage by session, expiry, strike and source timestamp;
- minimum matched independent-label count and matched-label ratio;
- maximum allowed missing/invalid quote fraction;
- required label classes and minimum representation per class;
- chronological train/validation/test boundaries and embargo policy, if model fitting
  or parameter selection is performed.

Strict validation must reject:
- a corpus containing only one side (CE or PE) for a contract-time pair;
- a corpus with insufficient sessions/rows/contracts under its declared policy;
- labels that do not map to source event IDs or fall outside the declared label horizon;
- duplicate or overlapping train/validation/test time windows;
- a policy that is missing, malformed, or changed after results are inspected.

No universal minimum sample counts or label ratios are hard-coded here. The project
owner must approve those values before examining acceptance results. The validator
must echo the exact policy and its hash in the report.

## Batch 10 — artifact authenticity and measurement quality

Each baseline, pressure and recovery artifact must include:
- exact commit SHA, host identity, kernel, Python and market-session identity;
- timezone-aware phase start/end and collector version;
- collector command/configuration digest;
- raw artifact filenames, byte sizes and SHA-256 hashes;
- metric sampling interval and sample count per metric;
- monotonic sample timestamps (or an explicitly documented aggregation method);
- phase-local counter deltas, with units and source paths;
- isolation evidence for service and persistent worker identity/cgroup;
- benchmark run ID and accepted/success/failed/unknown/outstanding accounting.

Validator rules:
- verify each referenced raw artifact exists, remains under the evidence root and matches
  its SHA-256 digest;
- reject duplicate, missing, non-monotonic or timezone-naive sample timestamps;
- reject missing metric samples and counter resets unless the metric contract explicitly
  defines reset handling;
- ensure phase windows are ordered, non-overlapping and at least 900 seconds each;
- require the exact same deployed commit, host, kernel, Python and market session across
  all phases;
- retain the existing rule that an offline comparison result is
  `OBSERVED — NOT CERTIFIED`; human review and owner approval remain mandatory.

## Consolidated implementation order

1. Extend the Batch 8 validator with a separate strict research-acceptance mode while
   preserving existing corpus-intake behavior.
2. Add Batch 6 replay-artifact integrity validation and deterministic event-class coverage
   checks; do not treat manifest state comparisons as executed detector replay.
3. Extend the Batch 10 validator with raw-artifact hash verification and sample-timeline
   validation; preserve offline-only behavior.
4. Add negative tests for missing pairs, insufficient sessions, label mismatch,
   altered raw artifact, path traversal, timestamp gaps/resets, phase identity mismatch,
   and invalid policy.
5. Run focused tests, Backend Tests and Integration Tests on the final PR head.
6. Report code/CI acceptance separately from real-data and target-VPS acceptance.

## Explicit non-goals

- No historical data acquisition or fabrication.
- No scanner formula, threshold, freshness, expiry, strike or cadence changes.
- No Shared Runner/WebSocket subscription changes.
- No new sockets, producer wiring, service activation, VPS pressure run or deployment.
- No claim of strategy accuracy, profitability or production certification.


### Batch 10 raw-evidence manifest implementation

The offline integrity entry point is
`backend/scripts/validate_batch10_raw_evidence.py`. It requires:
- `schema_version: 1` and `evidence_kind: captured_vps_raw_evidence`;
- collector name/version/command and a lowercase SHA-256 configuration digest;
- the SHA-256 of the separately approved policy file; the CLI requires this file and rejects missing or changed policy content;
- exactly the baseline, pressure and recovery phases;
- a common commit/host/kernel/Python/market-session identity;
- timezone-aware phase start/end, each at least 900 seconds, ordered and non-overlapping;
- one or more raw artifacts per phase, each constrained to the evidence root and
  verified against both byte size and SHA-256;
- per-metric positive sampling interval, exact sample count, timezone-aware strictly
  increasing timestamps inside the phase window, no gap greater than 1.5 times
  the declared interval, and samples reaching both phase edges within 1.5 intervals.

Example invocation:

```bash
python backend/scripts/validate_batch10_raw_evidence.py \\
  --manifest /path/to/evidence/manifest.json \\
  --evidence-root /path/to/evidence \\
  --approved-policy /path/to/approved-tolerances.json
```

This validator checks raw evidence integrity and timeline quality only. It does not
replace `validate_analytics_vps_certification.py`, does not itself verify performance
tolerances or worker isolation, and can never return production certification.


### Batch 6 actual detector replay harness

The separate execution entry point is
`backend/scripts/replay_batch6_early_move_detector.py`. Unlike the artifact-integrity
validator above, this harness imports and executes the repository's actual
`IVEarlyMoveDetector.update()` for each captured source-event frame. It reads source
frames and independent expected states from separate SHA-256-pinned JSONL files,
checks source identity and strict timestamp/sequence order, then compares the
detector's projected state against the independent oracle. It rejects synthetic
evidence, missing/extra oracle identities, invalid ordering and hash mismatches.

The harness is read-only: it does not construct a runtime, connect to a broker,
write to a database, persist scanner events, publish signals or route orders.
Its decision means only that this detector implementation matched the declared
independent oracle on the supplied captured corpus. It does not establish strategy
performance, profitability, or live-market acceptance.

Example invocation:

```bash
cd backend
python scripts/replay_batch6_early_move_detector.py --manifest /path/to/replay/manifest.json
```

The manifest must identify `captured_historical` evidence, repository commit,
provider, underlying/expiry class, session, source namespace, source-event and
independent-oracle relative paths and SHA-256 digests, plus independent oracle
author/methodology/reference. Each source frame includes source event identity,
source timestamp, source sequence, evaluation timestamp, spot, quote array and
metric array. The oracle JSONL contains one expected detector state per source
event ID. No synthetic fixture may be used to claim historical replay acceptance.
