# PR #872 — Batches 3 and 4 implementation summary

This file is the concise implementation record. Historical per-commit progress diary entries were removed because they duplicated the Git history, CI runs, and the focused certification documents.

## Batch 3 — Durable admission and producer boundary

### Implemented
- Added an opt-in `BestEffortAnalyticsProducer` over the AF_UNIX/SOCK_SEQPACKET client.
- Submission is one-shot and non-blocking: no retry, no result wait, no callback lock, no DB work, and no error propagation to the caller.
- Service ingress forwards accepted packets to the supervisor's single bounded multiprocessing queue; no second application queue or handler thread is introduced.
- Regression coverage exercises success, rejection without retry, and exception containment.

### Acceptance still pending
- Exact-head CI and Shared Index Admission Benchmark.
- Real-kernel AF_UNIX saturation and service/worker failure evidence.
- Producer payload/call-site budget review.
- Target-VPS baseline, pressure, recovery, and scanner-continuity evidence with owner-approved tolerances.

**Status:** Implementation present; acceptance and production certification pending. Producer wiring into Shared Runner or IV Scanner remains prohibited.

## Batch 4 — Model IV engine

### Implemented
- Standalone European Black-Scholes pricing and bounded implied-volatility inversion.
- Explicit continuously compounded risk-free rate and dividend yield; annualized decimal volatility; caller-supplied year fraction.
- Input validation for finite values, CE/PE type, positive spot/strike/time/premium, no-arbitrage bounds, volatility bracket, iteration budget, and price-error convergence.
- Spawned worker handler accepts bounded contract batches and isolates row-level failures without dropping valid siblings.
- Deterministic CE/PE round-trip, parity, boundary, and partial-batch regression coverage.
- Reproducible handler and spawned-process benchmark harnesses; benchmark reports explicitly do not claim broker, scanner, cgroup, or production isolation.

### Acceptance still pending
- Independent review of Indian index-option rate/dividend/expiry/day-count conventions.
- Numerical and replay parity review against representative source observations.
- Run and review the process benchmark on the target VPS.
- End-to-end pressure/recovery isolation evidence before any service activation.

**Status:** Engine, worker, tests, and benchmark harness implemented; domain and target-host acceptance pending. Model IV remains separate from broker-native IV and is not wired into the live IV Skew Flip scanner.

## Frozen safety boundary
- Shared Runner remains the sole broker socket/subscription owner.
- No producer wiring, broker I/O, DB access, scanner mutation, order routing, or live trading.
- IV Skew Flip formulas, thresholds, expiry/strike selection, quote eligibility, freshness policy, one-second sampling, and 60-second evaluation cadence remain unchanged.
- No service install/start, merge, rebase, deployment, or restart is authorized by this implementation record.

## Source of truth
Use the current PR head, exact-head GitHub Actions results, focused test files, and:
- `docs/analytics-isolation-batch-0-baseline-freeze.md`
- `docs/analytics-isolation-batch-5-certification-gates.md`
- `docs/analytics-isolation-vps-certification-template.md`
- `docs/analytics-vps-baseline-artifact-contract.md`

Earlier progress entries are intentionally not retained here; they are not acceptance evidence for the current head.
