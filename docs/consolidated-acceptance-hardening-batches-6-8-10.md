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
metric array. The oracle JSONL contains one expected detector state per delivery
ID (including repeated deliveries of one source event ID). No synthetic fixture may be used to claim historical replay acceptance.

## Offline acceptance addendum — PR #889, 2026-12-06

This closes the locally reproducible engineering checks, **not** the external
evidence gates. The canonical numbering is PR #872's 0–10 roadmap. No runtime
producer attachment, strategy formula/threshold, expiry selection, contract
count, WebSocket ownership, deployed service, or trading state is changed.

### Batch 5: independent numerical/domain review

- The standalone model takes a caller-supplied year fraction, continuously
  compounded annual risk-free rate and dividend yield, and annualized decimal
  volatility. Price sensitivities are per model price unit, not per lot.
  Vega/rho/vanna/vomma use the declared full-decimal units; theta is per year of
  decay. An adapter must explicitly convert display units if necessary.
- NSE's [current equity derivatives specifications](https://betanseapi.nseindia.com/static/products-services/equity-derivatives-contract-specifications)
  and [circular NSE/FAOP/68747](https://nsearchives.nseindia.com/content/circulars/FAOP68747.pdf)
  support the project's NIFTY weekly / BANKNIFTY monthly contract classes and
  Tuesday expiry convention, subject to the exchange's holiday adjustment.
  [NSE Clearing's settlement rules](https://www.nseclearing.in/clearing-settlement/equity-derivatives/settlement-mechanism)
  establish European exercise for index options; its
  [settlement price specification](https://www.nseclearing.in/clearing-settlement/equity-derivatives/settlement-price)
  identifies the underlying index closing price as the final settlement basis.
  The model is compatible with an expiry-only European payoff. This review
  does not assert that the model reproduces a particular broker's live IV,
  chosen rate/dividend inputs or time-to-expiry implementation. Those remain
  caller-owned and must be attested before producer integration.
- Independent Simpson quadrature of discounted terminal payoff (not the tested
  closed-form pricing function) produces premiums and finite-difference
  sensitivities. Twelve synthetic weekly/monthly CE/PE cases cover three
  moneyness levels, all seven Greeks and recovery of the input IV. All passed.
- Canonicalized expiry keys now reject whitespace variants of the same
  expiry/strike/side surface point. The point-only contract is unchanged.

### Batch 6: fail-closed replay coverage mode

The existing scoped detector match is preserved. To require all seven
observable edge classes, the extended oracle projection (volume ratio,
premium change, IV change, evidence timestamp and baseline status in addition
to the existing state fields), IST session-date clock consistency and an
externally verified repository SHA, use:

```bash
cd backend
python scripts/replay_batch6_early_move_detector.py \
  --manifest /path/to/replay/manifest.json \
  --expected-commit EXACT_REPLAY_CHECKOUT_SHA \
  --require-acceptance-coverage
```

The exit status is 0 for the requested scope, 1 for mismatch/incomplete strict
coverage and 2 for invalid evidence. Strict witnesses are derived from delivery
identities, source order, raw quote/metric identity, volume, and real detector
state transitions, rather than the supplied event-class strings. All bytes
parsed from each distinct relative artifact are hashed while reading; line,
row and artifact byte limits bound offline input. Repeated source identity
fingerprints exclude delivery metadata, including the per-delivery class label.
The expected SHA must be obtained by the invoking reviewer from the checkout
being exercised; a manifest's SHA is not itself proof of the checkout.

A synthetic 17-delivery fixture with a separately hand-written state oracle
exercises all seven required witnesses and the strict CLI exit contract.
This is regression evidence only, not a market capture. Even a
`scoped_full_coverage_match: true` result explicitly leaves
`historical_detector_replay_accepted`, provider authenticity and independent
oracle authenticity false. Review must attest authentic, retained historical
captures and the independent oracle before claiming external acceptance.

### Batch 10: evidence integrity hardening

The raw evidence validator additionally rejects absolute/empty artifact paths
and reuse of the same raw file (including aliases) across phases, rejects
single-observation metric series, and requires the same per-metric sampling
interval in baseline, pressure and recovery. It distinguishes verified policy
bytes from authenticated owner approval and declares that it does not recompute
metric values from raw telemetry. These checks do not constitute source/collector
authenticity, threshold acceptance, or host certification.

### Remaining acceptance ledger

| Batch | Offline, source and regression work | Evidence not supplied or intentionally deferred |
|---|---|---|
| 0 Deep audit / baseline | Source ownership, freeze and capture contract complete | Exact deployed target-VPS market-hours baseline (live) |
| 5 Greeks / surface | Independent numerical and exchange-convention technical checks pass | Actual caller-supplied model input conventions / broker equivalence if integrated; no integration authorized |
| 6 Early Move / Gamma Blast | Real detector strict replay mechanism, 7/7 synthetic edge cases and negative controls pass | Authentic historical source frames + independently authored / authenticated oracle |
| 8 Research / strategy | Corpus intake and signed, predeclared research-policy validators pass regression suite | Authentic NIFTY weekly / BANKNIFTY monthly historical corpus, independently labeled outcomes and owner-approved predeclared policy |
| 9 Observability / recovery | Source, fault-recovery and host-verifier contracts; prior exact-head CI green | Actual target-host UID/GID, cgroup, security and service/recovery evidence (live) |
| 10 Production certification | Raw artifact, timeline, policy-byte and comparison gates implemented and regression-tested | Same-deployed-SHA 15-min baseline/pressure/recovery evidence and owner-approved tolerances (live); NOT CERTIFIED |

No synthetic JSON manifest, synthetic replay, historical off-market snapshot,
or prior CI run constitutes a substitute for the missing evidence. The previous
exact-head CI head was `f27f84fc53406422dcde0846ec6418d02f077a88` (3663 tests
passed, 4 skipped, 17 subtests passed and all five workflows green). All new code
must independently pass CI on its own exact commit. Focused local checks on this
addendum: 15 detector harness + 7 artifact integrity + 8 corpus intake + 12 signed
policy + 16 raw evidence + 2 independent numerical/surface + 10 detached
projection reconciliation tests = 70 passing test functions; the numerical test
also exercises 12 parameter combinations. No pytest/DB setup was installed in
the scratch workspace; fixture-style pure tests ran with temporary directories,
and the two numerical and ten projection tests via unittest. Full GitHub CI
remains the authoritative integration check.
