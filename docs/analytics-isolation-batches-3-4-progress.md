# PR #872 — Locked Roadmap Batches 3 and 4

**Scope:** Batch 3 non-blocking analytics admission / producer boundary; Batch 4 isolated Model IV engine.
**Safety:** No Shared Runner or IV Scanner wiring, no scanner behavior changes, no broker I/O, no database access, no trading.

## Batch 3 — Producer boundary

### Implemented on this branch
- Added `BestEffortAnalyticsProducer` as an explicit opt-in facade over the existing AF_UNIX/SOCK_SEQPACKET client.
- The facade performs one submission attempt, no retries, no result wait, and converts IPC exceptions or admission rejection into `False`; analytics failures do not propagate to the caller.
- Added submitted/rejected/error counters that require no lock, callback, I/O or DB work.
- Existing Unix client uses non-blocking connect/send and returns rejection on local congestion rather than polling for capacity.
- Existing service still forwards accepted packets into the supervisor's single bounded multiprocessing queue. It has no second application queue or handler thread.
- Added regression tests for successful one-way acceptance, rejection without retry, and exception containment.

### Explicit integration boundary
- This adapter is deliberately not wired into Shared Runner or IV Scanner. The accepted ADR prohibits producer wiring in the foundation batch until the asynchronous producer contract and end-to-end isolation tests are reviewed.
- No callback, scanner lock, critical DB pool, signal, or UI result path is called by this adapter.
- A kernel-accepted packet is not a completed analytics job. Callers must not infer success from the returned boolean.

### Exit evidence still required
- Exact-head Backend, Integration, and admission benchmark success.
- Dedicated tests under real Linux AF_UNIX saturation and service/worker failure.
- Review of producer call-site budgets and serialized payload size on target host.
- Same-host market-session baseline/pressure/recovery and scanner continuity certification before any later integration.
- Written owner-approved resource and latency tolerances.

**Status:** Producer boundary implementation added; exact-head Backend, Integration and Shared Index Admission Benchmark are green. Dedicated real-kernel saturation/failure tests, call-site budget review, owner-approved tolerances and target-host baseline/pressure/recovery certification remain pending. Any producer wiring remains prohibited in this phase. Batch 3 is not production-certified.

## Batch 4 — Model IV engine

### Implemented on this branch
- Added standalone European Black-Scholes pricing and implied-volatility inversion using bounded bisection.
- Solver validates finite inputs, CE/PE contract type, positive spot/strike/time/premium, European no-arbitrage bounds, maximum volatility bracket, iteration budget, and price-error convergence.
- Output reports annualized decimal volatility, model price, absolute price error, iteration count and no-arbitrage bounds.
- Added a spawned-worker handler `app.analytics.model_iv_worker:run_model_iv` accepting 1–256 caller-supplied contract snapshots.
- Worker returns per-contract validation errors without discarding valid rows in the same bounded batch.
- The handler consumes only supplied snapshots plus explicit continuously compounded risk-free rate and dividend yield; it performs no broker fetch, DB access, persistence, or scanner mutation. `years_to_expiry` is a caller-computed year fraction: the caller owns exchange expiry timestamp, timezone, and day-count convention. The engine is European Black-Scholes with continuous compounding; it does not infer rates, dividends, forwards, settlement, or expiry conventions.
- Added deterministic CE/PE volatility round-trip tests, invalid-boundary tests, explicit rate/dividend input tests, and partial-batch worker tests.

### Frozen live-scanner boundary
- This is a separate analytics calculation. It does not replace broker-native IV in IV Skew Flip.
- Do not enable local IV inversion in `backend/app/scanner/iv_skew_flip/engine.py`.
- No changes to scanner formulas, thresholds, quote eligibility, expiry/strike selection, freshness policy, sampler or 60-second cadence.

### Exit evidence still required
- Exact-head numerical unit and worker-process CI.
- Independent benchmark over representative contract batches and resource limits.
- Domain review of rate/dividend/expiry inputs and market convention assumptions.
- Replay parity and error-envelope review.
- End-to-end isolation pressure/recovery certification on target VPS before production service activation.

**Status:** Initial Model IV engine and worker implementation added; exact-head CI is green (Backend, Integration, Fast Broker Safety Gate). Independent domain review, representative performance benchmark, replay/error-envelope review and target-host pressure/recovery certification remain pending. Batch 4 is not production-certified.

## Release status
No service install/start, producer integration, merge, rebase, VPS deployment, restart, scanner activation, live trading or Box Spread activation is performed by these changes.
