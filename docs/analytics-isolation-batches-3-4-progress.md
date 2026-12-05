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

### Benchmark implementation added in this continuation
- Added `backend/scripts/benchmark_model_iv.py` to exercise the exact bounded Model IV worker handler with deterministic synthetic CE/PE marks at 1, 32, 128 and 256 contracts (configurable).
- Reports repeated wall-time distribution, Python allocation peak, maximum absolute pricing error, and complete per-row accounting.
- The report explicitly labels itself as a handler-only benchmark, not process/IPC, cgroup, broker-callback, scanner-latency, or production certification. It applies no arbitrary CI timing threshold.
- Run from `backend/`: `python scripts/benchmark_model_iv.py --repeats 5 --output artifacts/model-iv-benchmark.json`.

### Exit evidence still required
- Exact-head numerical unit, worker-process and benchmark-harness CI.
- Execute representative contract batches on the target VPS and review resource limits.
- Domain review of rate/dividend/expiry inputs and market convention assumptions.
- Replay parity and error-envelope review.
- End-to-end isolation pressure/recovery certification on target VPS before production service activation.

**Status:** Initial Model IV engine/worker and a reproducible handler benchmark harness are implemented. The benchmark harness has not yet been executed in this environment. Exact-head Backend and Shared Index Admission Benchmark workflows are not yet complete; Integration Tests passed on the preceding head. Independent domain review, target-VPS benchmark, replay/error-envelope review and target-host pressure/recovery certification remain pending. Batch 4 is not production-certified.

## Release status
No service install/start, producer integration, merge, rebase, VPS deployment, restart, scanner activation, live trading or Box Spread activation is performed by these changes.


## Continuation update — 2026-12-05
- Added the Model IV handler benchmark harness; it is deterministic and bounded to the worker's 1–256 contract limit.
- Latest previously inspected exact-head CI before this harness commit: Integration Tests PASS; Backend Tests and Shared Index Admission Benchmark IN PROGRESS. A new commit changes the head, so only CI runs whose `head_sha` equals the current branch head can certify it.
- Batch 3 remains blocked on real-kernel saturation/failure evidence, approved tolerances, and target-VPS baseline/pressure/recovery artifacts. No live producer wiring is allowed.
- Batch 4 remains blocked on independent financial-domain convention review, running/reviewing the new batch benchmark, replay/error-envelope evidence, and target-VPS isolation certification.


## Engineering continuation — 2026-12-05

### CI failure root cause and correction
- Inspected the failed Backend Tests job from HEAD `19d519329d14e7e9111a7fe1468a1e13eb72491b`: 3 failures, 3,233 passed, 4 skipped.
- All 3 failures were test-fixture omissions: invalid-input cases called `implied_volatility` without the now-required explicit `dividend_yield`, causing Python `TypeError` before the intended validation assertion.
- Corrected those three test cases to provide explicit `dividend_yield: 0.0`. The solver API remains explicit; no implicit market assumption/default was introduced.
- Added Model IV benchmark smoke coverage for 1/32/128/256 contracts, full row accounting and non-certification labeling. Added direct input validation to the benchmark runner so invalid, duplicate or out-of-range batch sizes fail immediately.
- The changes are pushed, but must be judged only by CI on the latest branch HEAD.

### Current status
- Batch 3: existing service saturation, worker crash/restart, restart-failure reject-only, unknown-outcome and bounded shutdown tests are present. CI execution of these tests is required; target-host real feed/scanner baseline-pressure-recovery remains unperformed.
- Batch 4: Model IV benchmark harness and CI smoke test now exist. Numerical/domain review and replay parity remain pending. Handler benchmark does not certify process/IPC/cgroup or market-feed isolation.
- No producer wiring, scanner changes, service activation, merge or deployment.


## Engineering continuation — 2026-12-05 (Model IV numerical boundary coverage)
- Added solver regression coverage for CE/PE premiums outside the configured volatility bracket.
- Added invalid solver-control coverage for zero/NaN/boolean tolerance, invalid iteration counts, and non-positive maximum volatility.
- Added CE/PE round-trip coverage with negative risk-free rates and positive dividend carry.
- These tests exercise explicit European Black-Scholes assumptions only; they do not establish exchange expiry/day-count conventions or market-data parity.
- Changes are pending exact-head CI. No local test execution or target-host benchmark is claimed.
- Batch 4 remains partial; Batch 3 real-kernel and VPS certification remain pending. No scanner wiring, service activation, merge or deployment.


## Engineering continuation — 2026-12-05 (exact-head CI fixture correction)
- Exact-head Backend Tests for prior HEAD `978c31159e9dc6c536cba283541a97197711f1e0` completed with 3,254 passed, 4 skipped, and 1 failed. Integration Tests passed; Fast Broker Safety Gate passed.
- The sole failure was `test_model_iv_rejects_invalid_or_out_of_bounds_inputs[kwargs1]`: one zero-premium invalid-input fixture omitted the now-required explicit `dividend_yield`, so Python raised `TypeError` before the expected `ValueError` assertion. This is a test-fixture defect, not evidence of a solver regression.
- Corrected that exact fixture to supply `dividend_yield: 0.0`; the solver API remains explicit and production behavior is unchanged.
- Correction commit: `59e6d7717e5e290e54c7a4cd84543e51db20d365`. Exact-head CI for this new commit is not yet visible; no pass is claimed. The preceding Shared Index Admission Benchmark is still running and cannot certify the new HEAD.
- Batch 3 and Batch 4 remain partial. No scanner wiring, service activation, merge, rebase, VPS deployment, restart, live trading, or Box Spread activation.


## Exact-head verification update — 2026-12-05
- Verified PR #872 HEAD `987b3e00ee49569a201f6920b63909723fcea622` via GitHub Actions.
- Backend Tests run `47416740440`: completed successfully. Fast Broker Safety Gate also passed.
- Integration Tests run `47416740514`: completed successfully; integration, Common Feed Targeted Regression, and Instrument Master Transport Regression jobs passed.
- Shared Index Admission Benchmark run `47416740581`: completed successfully. Compile, shared-index journal regression, spool-backed live-state benchmark, callback-to-state/lane-isolation benchmark, and durable admission contention benchmark steps all completed successfully.
- The benchmark job logs/artifact were not retrievable for numerical stdout in this review; therefore no throughput, p95/p99/p999, or resource numbers are asserted from the green conclusion alone.
- This verifies the listed CI workflows for the exact HEAD above; it does not certify target-VPS cgroup enforcement, real producer identity/network policy, same-host market-session baseline/pressure/recovery, approved operational tolerances, or live scanner continuity.
- Batch 3 remains partial pending owner-approved tolerances, target-host evidence, and final call-site/payload budget review. Existing Linux AF_UNIX saturation and worker failure/recovery regression coverage passed in the Backend Tests workflow, but it is not target-VPS certification.
- Batch 4 remains partial pending independent financial-domain convention review, numerical benchmark output review, replay/error-envelope evidence, and target-host isolation certification.
- No producer wiring, scanner change, service activation, merge, rebase, VPS deployment, restart, live trading, or Box Spread activation.


## Focused continuation — Batch 3 and Batch 4 only — 2026-12-05

### Batch 3 additions on latest continuation
- Hardened AF_UNIX server argument validation: backlog must be a positive integer; receive timeout must be finite and non-negative; socket mode must be a non-boolean integer containing only permission bits.
- Added regression cases for invalid backlog, timeout and socket-mode values.
- Fixed zero-timeout `receive_one()`: nonblocking `accept()` can raise `BlockingIOError`; it is now treated as an empty poll rather than an uncaught service failure.
- Added a zero-timeout nonblocking-poll regression test.
- Latest changes are in the PR branch; no local test execution is claimed.

### Batch 4 benchmark measurement correction
- Model IV benchmark latency is now measured without `tracemalloc` enabled; memory peak is measured in a separate pass to avoid tracing overhead contaminating latency.
- Every benchmark repeat now has its own complete-row and all-contracts-solved accounting gate. Benchmark exits non-zero if any repeat is incomplete or fails to solve all rows.
- This improves measurement integrity; no benchmark output has been generated in this remote GitHub-only session.

### Exact-head status for this continuation
- Latest HEAD: `0a8bffe7eab5173bf65dd54508a2d7bfd3b8883c`.
- Workflow query currently returns no runs for this exact HEAD. Earlier workflows on HEAD `56ad469d929601dc350f99b810cd12ae11640745` showed Backend Tests and Shared Index Admission Benchmark in progress, while Integration Tests passed. Those runs do not certify the newer commits.
- Batch 3 remains not complete: exact-head CI, Linux saturation/failure evidence, owner-approved producer latency/resource limits, and target-VPS baseline/pressure/recovery certification remain.
- Batch 4 remains not complete: exact-head CI, full Model IV benchmark execution/output review, independent financial-domain convention review, replay/error-envelope evidence, and target-VPS process CPU/memory/isolation certification remain.
- Only Batches 3 and 4 are in scope for this continuation. No Batch 5+ work, producer wiring, scanner changes, merge, rebase, service activation, VPS deployment, restart, live trading or Box Spread activation.


## Focused Batch 3/4 continuation — 2026-12-05

### Batch 3 — isolation benchmark argument hardening
- Audited the supervisor-process benchmark CLI and found non-finite floating-point arguments (`nan`/`inf`) could pass the prior sign-only validation for duration, rate and timeout fields.
- Added explicit `math.isfinite` validation for duration, rate, startup timeout, shutdown timeout and drain timeout.
- Added parameterized parser regression tests for NaN/infinity across those inputs.
- This protects benchmark execution/report integrity; it does not substitute for executing the benchmark or target-host certification.

### Batch 4 — Model IV benchmark
- The previously committed benchmark now measures handler latency without allocation tracing, then measures Python allocation peak in a separate pass.
- Every timed repeat is checked for complete row accounting and successful solve of all contracts.
- Full benchmark execution/output review remains pending; no performance values are asserted.

### Latest evidence boundary
- Latest previously inspected CI on HEAD `d09ee15a57f764e605ced7dfee23bfedc243adf0`: Integration Tests PASS, Fast Broker Safety Gate PASS, Backend Tests and Shared Index Admission Benchmark RUNNING.
- The current continuation adds new commits after that HEAD; those prior workflow results do not certify the new changes.
- Batch 3 remains pending exact-head CI, real Linux saturation/failure tests, approved producer latency/resource budgets and target-VPS baseline/pressure/recovery certification.
- Batch 4 remains pending exact-head CI, full Model IV benchmark output, independent rate/dividend/expiry convention review, replay/error-envelope validation and target-VPS worker CPU/memory isolation certification.
- Only Batches 3 and 4 are in scope. No scanner wiring, producer integration, merge, rebase, service activation, VPS deployment, restart, live trading or Box Spread activation.



## Master roadmap status — 0 through 10 — 2026-12-05

This is a status index only. The active implementation scope remains Batch 3 and Batch 4.

| Batch | User roadmap | Status | Remaining acceptance evidence |
|---|---|---|---|
| 0 | Deep audit and market-hours baseline | Audit documented; market-hours baseline not evidenced | Capture same-host market-session baseline with raw artifacts |
| 1 | Performance isolation foundation | Core code implemented; host enforcement not certified | Exact-head CI; target-host cgroup/resource enforcement and pressure evidence |
| 2 | Canonical event and provenance | Not certified by the current Batch 3/4 work | Complete event identity/provenance audit and replay/ordering evidence |
| 3 | Durable admission and recovery | Partial: bounded admission, reject-only degradation, recovery and unknown-outcome fencing exist; current continuation hardens benchmark stress-worker cleanup | Decide/verify durable persistence semantics (the analytics supervisor queue itself is in-memory); exact-head CI; real Linux saturation/crash evidence; target-host recovery evidence and approved limits |
| 4 | Model IV engine | Core European Black-Scholes IV solver, spawned handler, numerical tests and benchmark harness implemented; current continuation adds repeated memory-pass accounting | Exact-head CI; run/review benchmark output; independent market-convention review; replay/error-envelope parity; target-host isolation evidence |
| 5 | Advanced Greeks and volatility surface | Not started / not certified in this focused scope | Separate design, implementation and numerical validation |
| 6 | Early Move / Gamma Blast integrity | Not started / not certified in this focused scope | Separate source audit and strategy-integrity validation |
| 7 | Reusable analytics framework | Partial foundation only (generic isolated worker/IPC boundary); not certified as a reusable product framework | Schema/versioning, lifecycle, handler contract and compatibility tests |
| 8 | Research and strategy validation | Not started / not certified in this focused scope | Research methodology, independent datasets, replay and out-of-sample validation |
| 9 | Observability and fault recovery | Partial: service/supervisor counters, bounded recovery and host verifier exist | End-to-end metrics, alerts, runbooks and target-host fault drills |
| 10 | Full production certification | Not started | Owner-approved limits, host security verification, 15-minute baseline/pressure/recovery artifacts, scanner continuity and independent sign-off |

### Latest focused implementation commits
- `bc336145e0d0e05780bc2ddfee55ffbc253cbffc`: benchmark-only CPU stress workers now receive graceful join, TERM, KILL escalation and a hard reaping check. This prevents an ingress benchmark from silently leaving a CPU stress child alive.
- `53e290634f425b3b9def7ee9975cf7fb29a7f515`: regression tests cover graceful cleanup and an unreapable stress-worker failure.
- `79f1c51a781100dbf8da624476258a6da5e865e3`: Model IV benchmark memory measurement is repeated independently from timed passes, and each memory pass has complete-row/all-solved accounting.
- `9e2f8efe6d9cbad4c22981bfcae2a0e8cabdf127`: benchmark regression test asserts the memory-pass accounting gate.

### Exact-head verification boundary
- Latest PR head at this report: `9e2f8efe6d9cbad4c22981bfcae2a0e8cabdf127`.
- GitHub returned no workflow runs for this exact head at the time of inspection. Therefore none of the new commits are CI-certified yet.
- PR #872 remains open and unmerged. GitHub currently reports `mergeable=false`; this must be reconciled against the base branch before any future merge request. No rebase/merge was performed.
- No local benchmark execution, target-VPS verification, market-session baseline, deployment, service restart, scanner wiring, live trading, or Box Spread activation is claimed.


## Long implementation continuation — Batch 3 and Batch 4 — 2026-12-05

### Batch 3 — durable admission/recovery edge coverage
- Added a regression test for append-worker startup failure. The failed request is removed from the bounded queue, no in-flight slot is leaked, and a subsequent append can safely start the writer and persist exactly one frame.
- Existing recovery coverage includes fsynced-spool replay after process restart, SQLite commit-before-checkpoint idempotency, checkpoint replacement boundaries, torn-tail recovery, append-worker unexpected exception fan-out, bounded queue overflow, capacity rejection, and close while append/fsync is in flight.
- Important boundary retained: callback admission still waits for the durable fsync acknowledgement. The dedicated append worker removes spool serialization/fsync execution from the caller thread, but it does not make durable acknowledgement asynchronous or guarantee a bounded acknowledgement time during a stalled filesystem. No timeout was added that could falsely acknowledge/reject an outcome while an fsync is unresolved.
- Remaining: exact-head CI; re-run 1/2/4 producer contention benchmark; target-host disk-full/I/O failure and filesystem recovery evidence; owner-approved latency/resource tolerances. End-to-end callback wait remains a measured design cost, not claimed eliminated.

### Batch 4 — Model IV numerical-domain hardening
- Replaced log(spot / strike) with log(spot) - log(strike) to avoid ratio overflow for individually finite positive inputs.
- Added finite-domain checks for volatility-time intermediates and d1/d2.
- Discounted spot/strike calculations now convert exponential overflow and non-finite discounted values into explicit validation errors in both pricing and implied-volatility no-arbitrage-bound calculation.
- Model price output is checked for finiteness and tiny negative cancellation artifacts are clamped to the valid non-negative option-price domain.
- Added regression coverage for extreme finite spot/strike ratios and discount-factor overflow through both pricing and IV inversion.
- Existing worker isolation, CE/PE round-trip, moneyness, put-call parity, negative-rate/carry, deep-OTM, per-row validation and benchmark accounting tests remain unchanged.

### New commits in this long pass
- 44be4d170e24da23ffbc0f22695322e3ac800f6b — stable log-moneyness and finite-domain guards.
- 8f902f67262531743952a9806eee65591c1fb2d7 — no-arbitrage discounted-bound overflow guard.
- 828613c5c9819da21652c15defb85ea795046338 — Model IV numerical boundary regression tests.
- 843aff49182d909066f82c6324ec30e4a88a8c6d — durable spool append-worker startup recovery regression test.

### Completion decision
- Batch 3 remains PARTIAL: durable spool and replay mechanisms are implemented, but callback acknowledgement still synchronously waits for fsync; contention/target-host failure evidence and exact-head CI remain mandatory.
- Batch 4 remains PARTIAL: numerical input/output hardening and tests are implemented, but exact-head CI, full benchmark output review, independent financial convention review, replay/error-envelope evidence and target-VPS resource/isolation certification remain mandatory.


## Extended implementation batch — Batch 3 + Batch 4 — 2026-12-05

This continuation deliberately groups multiple remaining code-level items rather than treating each regression as a separate batch. Scope remains limited to Batch 3 and Batch 4.

### Batch 3 — durable append failure atomicity and recovery

- Added direct durable-spool regression coverage for a partial frame write followed by an I/O error. The expected contract is rollback to the pre-append file offset, durable rollback fsync, zero visible frames, and successful subsequent append.
- Added direct regression coverage for the first group fsync failing after the write. The expected contract is truncate + rollback fsync before a later retry can append.
- Added rollback-failure coverage: when the partial append cannot be durably rolled back, the spool records a fenced/unknown state and rejects subsequent appends. This is essential because the outcome cannot safely be treated as either committed or absent.
- Existing recorder-level I/O failure test verifies waiter release and recorder admission fencing.
- Existing process-crash tests cover crash after append fsync, SQLite commit before checkpoint, checkpoint temp fsync, checkpoint replace, compaction replace, and torn-tail recovery.
- These are authored regression tests only; they have not been executed in this environment.

### Batch 4 — solver convergence and worker row-accounting integrity

- Tightened the bisection solver's post-iteration acceptance: it now raises if the configured absolute price-error tolerance was not achieved, instead of accepting a relaxed 10x/1e-7 fallback.
- Added CE and PE regression tests proving an intentionally insufficient iteration budget raises rather than returning a result outside the configured tolerance.
- Added mixed-batch worker regression coverage: an unrepresentable numeric value in one row is classified invalid while a later valid row still succeeds, with stable indexes and accepted = succeeded + failed accounting.
- Worker numeric conversion now normalizes integer-to-float overflow into a row-level ValueError for contract inputs and a clear request-level ValueError for top-level rates.

### Acceptance status and limits

- Batch 3 remains PARTIAL pending exact-head CI, execution of the 1/2/4 producer contention benchmark, real target-host disk-full/filesystem fault drills, and owner-approved operational limits. A filesystem failure drill must be performed on a disposable test filesystem, never the production spool.
- Batch 4 remains PARTIAL pending exact-head CI, execution/review of handler and spawned-process benchmarks, independent confirmation of market convention inputs (European exercise, continuous carry, expiry/day-count conversion supplied by caller), replay/error-envelope parity, and target-host CPU/memory isolation evidence.
- No callback fsync timeout was introduced. The durable append caller still waits for the fsync acknowledgement; a stalled filesystem can therefore delay that caller. Changing this requires a separately specified unknown-outcome contract.
- No scanner wiring, broker subscription change, formula/threshold/cadence change, merge/rebase, VPS deployment, service restart, live trading, or Box Spread activation was performed.


## Large engineering continuation — durable checkpoint contract — 2026-12-05

### Batch 3 — checkpoint format and cursor integrity
- Audit found the spool checkpoint reader validated only the offset and silently accepted missing, unknown, boolean, or floating-point versions. This could make a future/incompatible checkpoint format appear readable as version 1.
- The reader now requires an exact object schema containing only `version` and `offset`, requires a non-boolean integer version equal to 1, and requires a non-boolean non-negative integer offset. Corrupt/unsupported checkpoints fail closed with `SpoolRecorderError`.
- Checkpoint writes now reject booleans, negative values, floats, strings and null before touching the checkpoint path.
- Added parameterized regression coverage for malformed JSON, non-object JSON, missing/unsupported/boolean/float versions, invalid offsets, unexpected fields, and a valid version-1 checkpoint.
- This is a format-integrity improvement; spool replay still separately verifies that the loaded offset is within the spool and on a frame boundary before accepting new admission.

### Batch 4 — unchanged numerical contract
- Model IV solver/worker numerical and row-accounting behavior was re-reviewed during this pass. No financial convention, solver threshold, IV scanner formula, or caller-provided expiry/day-count behavior was changed.
- Existing strict convergence, finite-domain, CE/PE, and mixed-row accounting tests remain the relevant coverage. Exact-head CI is still required before treating these changes as verified.

### Commits in this continuation
- `4d212daa8378da4a185ce83cebff29278e935976` — reject unsupported or malformed spool checkpoint formats.
- `3f51316774052e14ab17fff262fe46dd967876f0` — validate checkpoint offsets before durable writes.
- `4717567b934ff0915b686f2047ba3a604c1b7421` — add checkpoint schema/version regression coverage.
- `f67cd0999d028bd743a622338e644ebe20a4319a` — add invalid checkpoint-write offset regression coverage.

### Verification boundary
- Exact current HEAD at the time of this note: `f67cd0999d028bd743a622338e644ebe20a4319a`.
- Backend Tests, Integration Tests and Shared Index Admission Benchmark have been triggered for this exact head and are pending/queued at the time of writing.
- No local test execution or benchmark output is claimed. Batch 3 and Batch 4 remain partial pending exact-head CI completion, benchmark artifact/output review, target-host and financial-domain evidence described above.
- No scanner wiring, producer integration, merge/rebase, VPS deployment, service restart, live trading or Box Spread activation.


## Consolidated engineering continuation — frame integrity, replay cursors and spawned Model IV — 2026-12-05

### Batch 3 — strict durable frame decoding
- A source audit found Python's `True == 1` behavior allowed a JSON frame with boolean `version: true` to pass the previous `version != 1` check.
- The frame decoder now requires the exact envelope keys `body` and `sha256`, exact body keys `version` and `payload`, and a non-boolean integer version exactly equal to the supported frame version.
- Payload must remain an object and the SHA-256 digest must match the canonical body. Complete malformed frames fail closed as spool corruption.
- Added tests for boolean/float versions, extra body/envelope fields, non-object payloads, checksum mismatch, and acceptance of a valid canonical frame.
- Added replay cursor tests for a valid frame boundary, end-of-log cursor, cursor inside a frame, and cursor beyond spool size.
- Added compaction boundary regression proving an invalid cursor does not mutate the log.

### Batch 4 — actual spawned Model IV process benchmark
- Added `backend/scripts/benchmark_model_iv_process.py`, which invokes the actual `run_model_iv` handler through `IsolatedAnalyticsProcessSupervisor` using the spawn process context.
- The report separates worker startup, submit-to-result end-to-end latency (including IPC), and worker handler duration; it checks every result for complete accepted/succeeded/failed row accounting.
- The harness uses bounded queue/result capacity, finite startup/result/shutdown deadlines, child memory/CPU rlimits, and explicit accepted/successful/failed/unknown job accounting.
- The output explicitly classifies itself as a spawned-process benchmark, not cgroup enforcement or production certification. It does not claim Shared Runner or IV Scanner latency.
- Added a spawned-process benchmark smoke test and invalid-control tests.

### Commits in this continuation
- `ed172a195b1de0916af3dfbf2e67c2b599bffe50` — strict spool frame envelope/body/version validation.
- `214895a61f2104a5f04609cb2d15c0b227780f48` — frame decoder schema/checksum regression coverage.
- `ae75e3d4ece77fb1301b6e7c7fd4416eab54c296` — correct canonical frame newline fixture.
- `6038e43287f1f8ff3dcfb6c3051bbd6595683e95` — replay/compaction cursor boundary tests.
- `7cab7291b8d8786c96f84f9ff176eadb545c0e9d` — spawned Model IV process benchmark harness.
- `805eb43dcaf229ee783c80af658e71aa5ea9ebea` — process benchmark result envelope validation.
- `d25ce905bdc2ada74358d986f7dc38e7efda373b` — spawned-process benchmark regression tests.

### Verification boundary
- These tests and the process benchmark have been authored but not executed in this GitHub-only implementation session.
- Exact-head CI is required for all new code. The process benchmark's CI smoke test is not a substitute for collecting repeatable target-host latency, CPU, memory, cgroup and live-feed isolation evidence.
- Batch 3 remains partial pending exact-head CI, contention benchmark output, Linux I/O fault drill on a disposable filesystem, and approved target-host operational tolerances.
- Batch 4 remains partial pending exact-head CI, handler/process benchmark output review, independent financial convention review, replay/error-envelope parity, and target-host CPU/memory isolation evidence.
- No scanner wiring, producer integration, formula/cadence changes, merge/rebase, VPS deployment, service restart, live trading, or Box Spread activation.

## Consolidated continuation — concurrent append crash recovery and process benchmark evidence — 2026-12-05

### Batch 3 — concurrent append crash window
- Added a subprocess crash regression that releases 12 concurrent producers through a barrier, then terminates the process immediately after the append worker has completed a durable append group but before waiting producers receive their acknowledgements.
- Recovery reopens the same SQLite journal and spool, replays the complete fsynced group, and checks stable receive identities are unique and ordered, recovered event count matches the durable frame count, pending bytes drain to zero, and the recorder does not remain failed.
- The test is included in the Shared Index Admission Benchmark workflow regression suite and its pull-request path filters.
- This is a deterministic process-crash test, not a substitute for an actual filesystem ENOSPC/EIO drill. The latter must remain on a disposable filesystem.

### Batch 4 — spawned Model IV benchmark evidence
- The GitHub Actions artifact from run `47459493550` on commit `475c0dbf6e81d8d51811e8c7b4d0be973fa89c92` was downloaded and inspected.
- Configuration: 5 repetitions per batch size, 20 accepted jobs total, bounded spawned worker, 20-second result timeout.
- Result accounting: 20 accepted, 20 successful, 0 failed, 0 unknown; all contract rows solved; no benchmark errors.
- Worker startup: 109.071 ms.
- Submit-to-result latency (median / p95 / max):
  - 1 contract: 2.291 / 2.583 / 2.583 ms.
  - 32 contracts: 4.475 / 6.855 / 6.855 ms.
  - 128 contracts: 17.404 / 17.471 / 17.471 ms.
  - 256 contracts: 32.506 / 34.654 / 34.654 ms.
- Worker handler median / max:
  - 1 contract: 0.155 / 0.266 ms.
  - 32 contracts: 3.801 / 3.912 ms.
  - 128 contracts: 14.815 / 15.267 ms.
  - 256 contracts: 29.841 / 30.152 ms.
- These numbers are the CI runner's synthetic European Black-Scholes workload, not production market-data latency, scanner cadence, cgroup isolation, or target-VPS performance. No production performance threshold is inferred from them.

### Exact-head CI status at the time of evidence collection
- Backend Tests: PASS.
- Integration Tests: PASS, including Common Feed Targeted Regression and Instrument Master Transport Regression.
- Fast Broker Safety Gate: PASS.
- Shared Index Admission Benchmark: journal regression, spool-backed live-state benchmark, callback-to-state/lane-isolation benchmark, and spawned Model IV process benchmark all completed successfully; durable admission contention benchmark was still running when inspected.
- The concurrent append crash regression was added after this run, so it still requires a fresh exact-head CI execution.

### Commits in this continuation
- `7dc670aef1d8d66e5b7a455fe7fa96630e4d107c` — add concurrent append group process-crash recovery regression.
- `0b8bb64e69bfd0e009673d69c3dd9f29007a856b` — assert replay completeness and unique stable identities after recovery.
- `6ee3f65cd6f68c735d2a29fd2d27b0fbc3946d7f` — include process-crash regression in admission benchmark workflow.

### Remaining acceptance gates
- Batch 3: exact-head CI for the new concurrent crash test, final contention benchmark report, disposable-filesystem ENOSPC/EIO drill, and target-VPS recovery evidence.
- Batch 4: independent financial convention sign-off, scanner replay/error-envelope parity review, and target-VPS CPU/memory/cgroup isolation evidence.
- Both batches remain PARTIAL until these gates are evidenced. No callback fsync timeout, unsafe acknowledgement shortcut, scanner wiring/formula/cadence change, broker socket change, merge, VPS deployment, service restart, live trading, or Box Spread activation.

- Follow-up hardening commit `94ea8bb17d316153793c3339f89a06d4f762586e` makes the concurrent crash test hold the append batch window open long enough to collect simultaneous producers and asserts that recovery contains more than one complete frame. The exact-head run must validate this deterministic multi-producer condition.

## Consolidated Batch 3/4 continuation — 2026-12-05

### Batch 3 — WAL contention failure path
- Added deterministic regression coverage for bounded SQLite WAL initialization: transient lock retry, immediate propagation of non-lock I/O errors, zero-deadline fail-closed behavior, and refusal of a non-WAL mode.
- Test commit: `8e62b5354c7d1b3d369f03813bbfd8ab6407d145`.
- These helper tests complement, but do not replace, the multi-process four-producer admission benchmark. No disk-full/EIO filesystem drill or VPS certification was run.

### Batch 4 — per-row result contract
- Added a mixed-batch contract test with valid CE and PE rows interleaved with malformed and invalid-premium rows.
- The test requires stable input ordering/indexes, exact accepted = succeeded + failed accounting, successful rows to remain solvable despite invalid neighbors, and bounded per-row error text.
- Test commit: `a9b8b0177221d24b30f3760e8a7e3706bcc3df48`.
- This strengthens the worker response envelope; it is not an exchange replay-parity or financial convention sign-off.

### Verification boundary at this update
- Latest PR head after these test/documentation commits: pending exact-head CI; no workflow run was returned for the preceding documentation head, and the Model IV mixed-batch test is newer still.
- The previous Shared Index Admission Benchmark run `47460201869` had passed compile, journal regression, spool-backed live-state benchmark, callback/lane benchmark, spawned Model IV process benchmark and artifact upload; durable-admission contention remained in progress when last inspected. Its job logs were not retrievable, so no final 4-worker result is claimed.
- PR #872 remains open/unmerged. GitHub currently reports `mergeable=false`; do not rebase or merge without explicit approval.
- Batch 3 and Batch 4 remain PARTIAL. No analytics service activation, producer wiring, scanner change, VPS deployment/restart, live trading or Box Spread activation.

## Close-timeout recovery continuation — 2026-12-05

### Batch 3 — retryable shutdown after an in-flight durable append
- Added a regression that blocks the append worker inside the durable spool append, calls journal close with a short positive deadline, and requires a bounded `TimeoutError` without closing the spool underneath the in-flight append.
- The test then verifies admission remains fenced while closing, releases the blocked append, checks the caller receives its durable acknowledgement, retries close, and requires both recorder and spool to report closed.
- Commits: `5f39b49eb5cb7a0007b45af20a9eab4488405e2e` (test) and `075b0fe2f1224c021c03de2f046a82f8f5d5e7a2` (assert the recorder's nested spool state).
- This is deterministic thread/shutdown coverage; it does not certify OS-level power-loss behavior or target filesystem failure semantics.

### Verification
- This test was added after the previously observed CI head. It has not been executed locally in this remote GitHub editing session; exact-head Backend Tests and the admission regression workflow must run it.
- Batch 3 remains PARTIAL pending exact-head CI, final four-producer contention report, disposable-filesystem I/O fault drill and VPS evidence. Batch 4 remains PARTIAL pending exact-head numerical tests, independent financial conventions, replay parity and VPS process isolation evidence.

### Batch 4 — deterministic snapshot replay
- Added a repeatability regression using the same immutable CE/PE contract snapshot twice. It requires identical result envelopes, stable input row indexes, complete accounting, expected volatility round-trip values, and no mutation of the caller-supplied snapshot.
- Test commit: `24b8f40e976fce7a7b3be9d487d6caf1ddade27f`.
- This verifies deterministic calculation for identical supplied inputs only. It does not establish broker-feed replay parity, exchange expiry/day-count conventions, or scanner equivalence.
- Exact-head CI for this test is pending.


## Independent Model IV reference-price continuation — 2026-12-05

### Batch 4 — fixed numerical oracle
- Added fixed European Black-Scholes reference cases for both calls and puts: spot/strike 100, one-year expiry, 20% volatility, 5% continuously compounded risk-free rate, and zero dividend yield.
- The tests assert independently fixed prices (call 10.450583572185565; put 5.573526022256971) rather than generating premiums with the same implementation under test.
- Added inverse checks that solve the fixed reference premiums back to 20% volatility with the configured price-error tolerance.
- These cases strengthen the numerical oracle but do not constitute an independent financial convention sign-off for Indian index options, exchange expiry timestamps, day-count policy, or dividends.

### Commit and verification boundary
- `9e6057b732d271eeb9f7977a71af3fb3c777c4fd` — independent Black-Scholes reference-price and inversion tests.
- Tests are authored but not locally executed in this GitHub-only session. Exact-head Backend Tests and the admission benchmark workflow must validate the new commit.
- Batch 4 remains PARTIAL pending exact-head CI, financial convention review, broker replay/error-envelope parity and target-VPS isolation evidence. Batch 3 remains PARTIAL pending exact-head CI, final producer-contention artifact, disposable-filesystem fault drill and target-host recovery evidence.
- No scanner wiring/formula/cadence change, broker socket change, merge/rebase, VPS deployment, service restart, live trading or Box Spread activation.


## Consolidated durability and numerical-oracle continuation — 2026-12-05

### Batch 3 — compaction directory-entry durability
- Audit found a post-replacement failure window: compaction could atomically replace the spool path, then fail while fsyncing the parent directory. The operation raised, but the in-memory spool did not fence subsequent appends even though crash durability of the replacement directory entry was unknown.
- The spool now records a fenced error after any failure once the replacement has been published. The new descriptor remains available for safe read/close, while append admission is rejected until process restart/recovery.
- Added a fault-injection regression that fails only the parent-directory fsync after replacement, verifies the retained suffix remains readable, and verifies subsequent append is fenced.
- This is deterministic injected failure coverage, not a real ENOSPC/EIO or power-loss test on the target filesystem.

### Batch 4 — continuous-carry numerical oracle
- Added fixed European call/put reference prices with non-zero continuous dividend yield and non-ATM strike: S=100, K=105, T=0.5, volatility=25%, risk-free rate=4%, dividend yield=1.5%.
- Expected reference prices: call 5.434808488926656 and put 9.102863704222130.
- Combined with the prior zero-dividend reference case, this checks both discount legs against fixed values rather than a self-generated round-trip only.
- These remain mathematical European-model fixtures; they do not determine the correct exchange expiry timestamp, day-count basis, or dividend/rate source for Indian index options.

### Commits
- `b58260914a22c919cb80b2d83e529a3a10e5a35b` — fence spool after uncertain compaction directory durability.
- `776df38276a622ecc1706d42980eb8a199c9b6f7` — post-replacement directory-fsync failure regression.
- `7b78a221ec4f9b76f881cde81d97fadc28acb847` — continuous-carry independent Model IV reference-price tests.

### Verification boundary and acceptance
- New tests are authored but have not been executed locally in this GitHub-only session. Exact-head Backend Tests and Shared Index Admission Benchmark are required.
- Batch 3 remains PARTIAL pending exact-head CI, completed producer-contention artifact review, disposable-filesystem ENOSPC/EIO drill and target-VPS recovery evidence.
- Batch 4 remains PARTIAL pending exact-head CI, independent market-convention sign-off, scanner replay/error-envelope parity and target-VPS CPU/memory/cgroup isolation evidence.
- No scanner wiring, formula/threshold/cadence change, broker socket change, merge/rebase, VPS deployment, service restart, live trading or Box Spread activation.


## Focused Batch 3/4 continuation — 2026-12-05 (durability and Model IV contract)

### Batch 3 — durable admission/recovery status
- Re-reviewed the journal admission path, append worker, spool recorder, stable receive identity allocator, checkpoint ordering, replay idempotency, and compaction path.
- Existing tests on this branch cover concurrent producer admission, durable append acknowledgement, restart replay, SQLite commit-before-checkpoint idempotency, WAL lock retry/fail-closed behavior, writer startup/retry/shutdown failures, queue/capacity rejection, spool frame integrity, and compaction directory-fsync failure fencing.
- The ordering invariant remains: durable spool append/fsync acknowledgement precedes callback acceptance; SQLite commit precedes checkpoint advancement; compaction resets the durable checkpoint to zero before replacing the prefix; stable receive identities make prefix replay idempotent.
- The admission workflow currently completes the journal regression, spool-backed live-state, callback/lane-isolation, and spawned Model IV benchmark steps, but the durable admission contention benchmark step remains in progress. No final contention throughput or latency values are claimed.
- Remaining external acceptance evidence: exact-head CI, completed/reviewed 1/2/4 producer contention artifact, disposable-filesystem ENOSPC/EIO drill, same-host market-session baseline/pressure/recovery, and owner-approved callback latency/resource tolerances.

### Batch 4 — Model IV numerical and input-contract hardening
- Added explicit result metadata to the spawned Model IV worker: continuously compounded risk-free rate, continuous dividend yield, and a declared time-to-expiry contract.
- The response now states that `years_to_expiry` is a caller-supplied year fraction and that expiry timestamp timezone and day-count convention are caller-owned and are not inferred by the engine.
- Added a regression test requiring that metadata and complete result accounting.
- The solver continues to use bounded European Black-Scholes bisection with explicit caller-supplied rates/yield, strict no-arbitrage bounds, stable log-moneyness, finite-domain checks, and per-row error envelopes.
- Existing independent numerical fixtures cover zero-carry and non-zero continuous-carry call/put prices, put-call parity, negative rates, moneyness, deep OTM tails, and inverse-volatility recovery.
- Remaining acceptance evidence: exact-head Backend Tests, review of the spawned-process benchmark artifact and repeat accounting, independent domain sign-off for the actual index-option expiry/day-count/rate/dividend conventions, comparison against a trusted broker/exchange replay dataset, and target-VPS CPU/memory/cgroup isolation evidence.

### Commits in this continuation
- `7f21b7a8da692ec289e9fe8b4f72973aad853780` — expose explicit financial convention and expiry-basis metadata in Model IV results.
- `ebcc1ccae3b76be031ff08a313936295a758bd28` — test Model IV convention metadata and complete accounting.

### Exact-head CI boundary
- Latest PR HEAD: `ebcc1ccae3b76be031ff08a313936295a758bd28`.
- No pull-request workflow runs were returned for this exact HEAD at the time of inspection.
- On preceding HEAD `bda0902184456e92cf6f68646f0fe34479c87e52`, Integration Tests, Common Feed Targeted Regression, and Instrument Master Transport Regression passed; Fast Broker Safety Gate passed. Backend Tests and Shared Index Admission Benchmark were still running, with the contention benchmark step specifically still in progress.
- Those preceding-head results do not certify the two newer Model IV metadata commits.
- Batch 3 and Batch 4 therefore remain PARTIAL, not complete or production-certified. No local test execution, target-VPS certification, financial-domain sign-off, or final contention benchmark result is claimed.

### Safety boundary
- No Shared Runner/IV Scanner producer wiring, broker socket ownership change, formula/threshold/expiry-selection/freshness/cadence change, scanner lock or critical DB-pool integration, live trading, or Box Spread activation.
- No merge, rebase, VPS deployment, service restart, or analytics service activation.


## Follow-up engineering batch — fenced spool restart and Model IV contract — 2026-12-05

### Batch 3 — prevent false recovery over a fenced spool
- Re-audit of the compaction failure path found a second-order recovery hazard: the spool correctly fences appends when post-replacement parent-directory fsync fails, but `retry_after_failure()` previously cleared only the recorder's error and restarted its worker without checking the underlying spool's failed state.
- That could make the recorder worker appear recovered even though its durable append device remained fenced and future admissions would still fail.
- `retry_after_failure()` now checks the underlying spool snapshot before clearing recorder failure. If the spool is fenced, it raises `SpoolRecorderError` and preserves the recorder's failed state. Transient SQLite recorder failures remain eligible for the existing retry path when the spool itself is healthy.
- Added a regression that injects a real post-replacement directory-fsync failure into the durable spool, mirrors the recorder's normal worker failure state, and asserts that recorder restart is refused and both failure states remain visible.
- Commits: `9013d2057417c26f366b583eeee6d0c62fda97d8` (guard) and `42c53f5c22737a9df9478cad1a08b7155356fcee` (regression).

### Batch 4 — acceptance state
- Re-reviewed the Model IV worker contract and numerical test inventory. The worker now explicitly reports continuous-compounding/continuous-yield conventions and that expiry timezone/day-count are caller-owned; numerical fixtures cover independent zero/non-zero carry references, parity, negative rates, moneyness and tail stability.
- No new market convention has been silently assumed. The next required step is an independent domain decision for the actual index-option expiry instant, timezone, day-count basis and rate/dividend inputs, followed by trusted replay parity. The engine must not infer these from incomplete option snapshots.

### Verification boundary
- Latest implementation commits are newer than the active workflow run for HEAD `39833028a3d08b7ff5046c53b9b5f0b62c846c90`; they have not yet been covered by CI.
- At the time of this edit, the prior HEAD's Backend Tests, Integration Tests and Shared Index Admission Benchmark were still in progress; the benchmark's durable admission contention step remained in progress. Fast Broker Safety Gate had passed.
- No local test execution or target-VPS filesystem/resource certification is claimed.
- Batch 3 and Batch 4 remain PARTIAL pending exact-head CI, contention artifact review, filesystem fault drill, independent financial convention/replay sign-off and target-VPS isolation evidence.
- No broker socket change, scanner formula/threshold/cadence change, producer activation, merge/rebase, deployment, service restart, live trading or Box Spread activation.


## Model IV invalid-number boundary continuation — 2026-12-05

### Batch 4 — per-contract and batch-level numeric validation
- Added parameterized worker-contract tests for NaN, positive/negative infinity, and boolean values across spot, strike, time-to-expiry and premium.
- Each invalid contract is required to produce a bounded row-level error while the following valid contract still solves; accepted = succeeded + failed and stable input indexes are asserted.
- Added top-level risk-free-rate and dividend-yield tests requiring NaN, infinities and booleans to fail the whole batch before any contract is processed.
- No model formula, financial convention, expiry interpretation, scanner behavior or producer wiring changed.
- Test commit: `48116a9d8f17f65fa824a763b7bc19ceec01d142`.
- The tests are authored through the GitHub repository API; they have not been run locally in this session. Exact-head Backend Tests and Shared Index Admission Benchmark must execute them before acceptance.

### Verification boundary
- At HEAD `023c5c66b503fa427a2b0e22065d38996277812e`, Integration Tests passed all three jobs and Fast Broker Safety Gate passed. Backend Tests and Shared Index Admission Benchmark were still in progress; the contention benchmark step was still running.
- The new test commit is newer than those workflow runs, so none of those results certify this addition.
- Batch 4 remains PARTIAL pending exact-head CI, independent market-convention sign-off, trusted broker/exchange replay parity and target-VPS resource/isolation evidence. Batch 3 remains PARTIAL pending exact-head CI, completed contention artifact review, disposable-filesystem I/O fault drills and target-host recovery evidence.


## Bounded admission benchmark execution — 2026-12-05

### Batch 3 — prevent unbounded benchmark worker hangs
- Review of the active Shared Index Admission Benchmark found that the multi-process contention harness called `Process.join()` without a deadline. If a worker deadlocked in journal/SQLite/filesystem work, the benchmark step could consume the full workflow timeout and leave worker processes alive until runner teardown.
- Added a finite, configurable per-scenario worker deadline (default 900 seconds). On expiry, the harness terminates remaining workers, escalates to kill after a bounded grace period, joins them, and reports timed-out and unreaped PIDs. A timeout is a benchmark failure, never a partial PASS.
- Added strict rejection of zero, negative, NaN and infinite timeout values.
- CI passes the explicit 900-second bound to both contention scenarios and runs the CLI validation regression in the admission benchmark workflow.
- Commits:
  - `68ef327cf2f4eb826d1d52aeafbe7c98934539bc` — bounded worker join and TERM/KILL cleanup.
  - `9eb4bdd9ff7e04e1f94c13853e2f8fe9c9ccbaff` — configure finite CI benchmark deadlines.
  - `b88e178cce25f99f1946058e2ed4cf64bac39946` — timeout input validation tests.
  - `eb7e2bc35aefdb16887773510023d3945da90524` — run the guard regression in admission CI.
- This changes benchmark harness failure containment only; it does not change Shared Runner callback admission or production runtime behavior.

### Batch 4 — invalid-number boundary coverage
- Added tests for non-finite and boolean contract fields and top-level rates. These verify row-level isolation for malformed contracts and whole-batch rejection for invalid global financial inputs.
- Commit: `48116a9d8f17f65fa824a763b7bc19ceec01d142`.

### Exact-head verification boundary
- Before these commits, HEAD `88751592d89a08300008dc0701b69326b1ebb74e` had Integration Tests PASS (all 3 jobs) and Fast Broker Safety Gate PASS; Backend Tests and Shared Index Admission Benchmark were still running.
- The active admission workflow was stuck at its unbounded durable contention step; no throughput/latency report had been emitted. This prompted the bounded-worker change.
- All commits in this continuation are newer than those workflow runs. Exact-head CI is required; no local test execution is claimed.
- Batch 3 remains PARTIAL pending exact-head CI, successful completed contention measurements, disposable-filesystem ENOSPC/EIO drills, and target-VPS baseline/pressure/recovery certification.
- Batch 4 remains PARTIAL pending exact-head CI, independent Indian index-option convention sign-off, trusted broker/exchange replay parity and target-VPS process/cgroup isolation evidence.
- No production producer wiring, scanner behavior changes, service activation, merge/rebase, VPS deployment/restart, live trading or Box Spread activation.


## CI failure correction — benchmark timeout validation — 2026-12-05

- Exact PR merge-result benchmark run `47462882177` failed in the journal regression step: 137 passed, 1 failed. The failing `-inf` case was parsed by argparse as an option rather than the value for `--worker-timeout-seconds`, so the intended finite-positive validation was never reached.
- Corrected the test invocation to pass negative values as a single `--worker-timeout-seconds=-inf` argument. This preserves the negative-infinity validation case instead of dropping it.
- Also corrected the workflow budget: two sequential benchmark invocations each run worker scenarios 1, 2 and 4. A 900-second per-scenario deadline could allow up to 90 minutes of worker time against a 40-minute step timeout. Reduced the per-scenario cap to 300 seconds, leaving approximately 10 minutes for startup, replay verification and cleanup within the step budget. A timeout remains a hard benchmark failure.
- These changes address the observed test failure and the benchmark's worst-case timeout arithmetic. They do not claim that contention performance passed; the failed run skipped all benchmark measurement steps.
- Exact-head CI must rerun before acceptance. Batch 3/4 remain PARTIAL; no production wiring, merge, rebase, deployment or service activation.


## Benchmark worker lifecycle hardening — 2026-12-05

### Batch 3 — bounded cleanup and startup-failure containment
- Extracted benchmark worker cleanup into a single TERM → bounded join → KILL → bounded join helper.
- Handles the process-exit race where is_alive() is true immediately before terminate() or kill() raises ProcessLookupError.
- Returns any PIDs still alive after escalation; a timeout remains a hard failure and reports unreaped PIDs.
- Handles partial process startup: if a later Process.start() fails, the shared start gate is released, already-started workers are terminated/reaped, and the queue endpoint is closed before propagating the startup error.
- Parent result-queue cleanup now occurs on timeout, non-zero worker exit, and after successful result collection. cancel_join_thread() prevents cleanup from waiting indefinitely on a feeder thread.
- Added deterministic fake-process tests for TERM race, KILL escalation and unreaped-process reporting.
- Commits: 36f9667bf5057008e27f25398ec9da13e8dc9613 (implementation); da35446c817358ff2f981cd58a18e4ce5a4ea39d (tests).

### Verification boundary
- The preceding exact-head CI for HEAD 6d497fe5a95ed035214af6551f15d17a291169ff was running Backend Tests, Integration Tests and Shared Index Admission Benchmark. It does not certify these new commits.
- The preceding benchmark failure was isolated to the -inf CLI test argument. The correction and 300-second per-scenario cap are in HEAD 6d497fe5; a rerun for that head was in progress at inspection.
- No local test execution is claimed. Exact-head CI must execute the new fake-process tests and benchmark workflow.
- Batch 3 remains PARTIAL pending successful contention results, filesystem ENOSPC/EIO fault drills and target-VPS baseline/pressure/recovery evidence. Batch 4 remains PARTIAL pending exact-head numerical tests, independent Indian index-option convention review, trusted replay parity and target-VPS isolation evidence.
- No producer wiring, scanner behavior change, broker socket change, merge/rebase, VPS deployment/restart, analytics service activation, live trading or Box Spread activation.



## Engineering continuation — benchmark startup and result-channel failure containment — 2026-12-05

### Batch 3 implementation
- Extracted partial worker startup into `_start_processes_or_cleanup`: if a later spawned worker fails to start, the shared gate is released, already-started workers are reaped, and the result queue is closed.
- Preserves the original spawn exception when cleanup succeeds; if a worker survives bounded reaping, raises an explicit cleanup error chained from the startup exception.
- Added regression tests for successful partial-start cleanup and the unreaped-worker/error-chain path.
- Extracted exact-count result collection into `_collect_worker_results`; the result queue is closed in a `finally` path whether all worker reports arrive or a missing report raises `queue.Empty`.
- Added regression tests for successful result accounting and missing-result cleanup.
- Commits:
  - `1ce035bed6d2f5f73acbaef5fb053f680ee4d7c1` — startup cleanup helper and exception preservation.
  - `145f2c07151cd76e04091625ed7807d7155bd515` — partial-start failure tests.
  - `181da46885bc404415f2c7960411ec4a01b6b70f` — explicit result collection/queue cleanup.
  - `0d7cd09c91d171a39c978a2f214fa4b7c032a2a5` — result-queue success/missing-report tests.

### Verification boundary
- On the preceding HEAD `145f2c07151cd76e04091625ed7807d7155bd515`, Integration Tests passed all three jobs and Fast Broker Safety Gate passed. Backend Tests and the durable admission contention benchmark were still running at inspection.
- The latest implementation commits are newer than that HEAD. No workflow run was returned yet for the current HEAD, so none of these new changes are CI-verified.
- No local tests were run in this GitHub-API-only continuation. No benchmark throughput/latency values are claimed.
- Batch 3 remains PARTIAL pending exact-head CI, completed contention artifact review, disposable-filesystem ENOSPC/EIO drills, owner-approved limits, and target-VPS baseline/pressure/recovery evidence.
- Batch 4 remains PARTIAL pending exact-head CI, independent Indian index-option financial-convention review, trusted replay/error-envelope parity, and target-VPS worker isolation evidence.
- No producer wiring, scanner behavior or socket-allocation changes, service activation, merge/rebase, VPS deployment/restart, live trading or Box Spread activation.

### Locked master roadmap status index
| Batch | Scope | Implementation status | CI / production status |
|---|---|---|---|
| 0 | Deep audit and market-hours baseline | Source audit complete | VPS baseline pending |
| 1 | Performance isolation foundation | Partial | End-to-end isolation pending |
| 2 | Canonical event and provenance | Implemented | Acceptance review pending |
| 3 | Durable admission and recovery | Partial; benchmark startup/reaping/result-channel cleanup hardened | Exact-head CI and external durability/pressure evidence pending |
| 4 | Model IV engine | Partial; numerical/input validation and benchmark harness implemented | Exact-head CI, convention review, replay parity and VPS isolation pending |
| 5 | Advanced Greeks and volatility surface | Not started | Pending |
| 6 | Early Move / Gamma Blast integrity | Partial review | Acceptance pending |
| 7 | Reusable analytics framework | Partial | Acceptance pending |
| 8 | Research and strategy validation | Not started | Pending |
| 9 | Observability and fault recovery | Partial | Acceptance pending |
| 10 | Full production certification | Not started | Pending |

Status meanings are fixed: **Implemented** means code exists; **CI verified** means the exact current commit passed the relevant workflow; **Production certified** means target-VPS baseline, isolation, pressure and recovery evidence passed. These statuses are not interchangeable.


## Consolidated engineering batch — Batch 3 durability matrix + Batch 4 Model IV scale validation — 2026-12-05

### Batch 3 — complete-frame corruption recovery
- Added a spool recovery regression that writes three complete frames, corrupts the middle frame while preserving its newline delimiter, and verifies constructor recovery raises `SpoolCorruptionError`.
- The test also asserts the original spool bytes are unchanged after the failed recovery. This distinguishes complete-frame corruption from an incomplete/torn tail: a valid prefix must not be silently retained while corrupted middle/suffix data is truncated away.
- Existing coverage in the same suite already exercises partial append rollback, fsync rollback, rollback failure fencing, post-replace directory-fsync fencing, crash/restart replay, checkpoint ordering, and concurrent fsync-group crash recovery.

### Batch 4 — numerical stress and maximum contract batch
- Added a deterministic 108-case Model IV round-trip matrix across CE/PE, ITM/ATM/OTM strikes, short/medium maturities, three volatility levels, negative/positive rates and zero/positive continuous carry.
- Each case checks recovered volatility within tolerance and absolute model-price error.
- Added a full 256-contract worker-batch test with alternating CE/PE, varied moneyness and volatility, stable output indexes, and complete accepted/succeeded/failed accounting.
- Added explicit rejection of 257 contracts, preserving the hard worker contract limit.
- These tests validate the declared European Black-Scholes mathematical contract only. They do not establish exchange settlement, expiry timestamp, day-count, market-rate/dividend conventions, or broker replay parity.

### Commits
- `aa471267dabd17186396daac0e2547a064598ba4` — Model IV 108-case numerical stress grid and maximum-batch tests.
- `2eae0bed0022ced8dabaf224586efc16c31a1a27` — complete-frame spool corruption recovery test.

### Verification boundary
- These changes are newer than the currently inspected CI head. They are not yet CI-verified; no local test execution is claimed.
- The immediately preceding HEAD `ee1b8a094e82103baa547094848e73c2e4ca80a4` had Integration Tests, Common Feed Targeted Regression, Instrument Master Transport Regression, and Fast Broker Safety Gate completed successfully. Backend Tests and the durable admission contention benchmark were still running at inspection.
- Batch 3 remains PARTIAL pending exact-head CI, final contention artifact review, real disposable-filesystem ENOSPC/EIO drills, approved latency/resource budgets, and target-VPS baseline/pressure/recovery evidence.
- Batch 4 remains PARTIAL pending exact-head CI, independent Indian index-option convention review, trusted broker/exchange replay parity, and target-VPS worker CPU/memory/cgroup isolation evidence.
- No producer wiring, scanner behavior/socket-allocation change, service activation, merge/rebase, VPS deployment/restart, live trading or Box Spread activation.

### Locked 11-batch roadmap
| Batch | Scope | Implementation | CI / production |
|---|---|---|---|
| 0 | Deep audit and market-hours baseline | Source audit complete | VPS baseline pending |
| 1 | Performance isolation foundation | Partial | End-to-end isolation pending |
| 2 | Canonical event and provenance | Implemented | Acceptance review pending |
| 3 | Durable admission and recovery | Partial; benchmark cleanup, startup/result handling and spool corruption coverage expanded | Exact-head CI and external durability/pressure evidence pending |
| 4 | Model IV engine | Partial; numerical stress grid and 256-row contract coverage added | Exact-head CI, financial convention review, replay parity and VPS isolation pending |
| 5 | Advanced Greeks and volatility surface | Not started | Pending |
| 6 | Early Move / Gamma Blast integrity | Partial review | Acceptance pending |
| 7 | Reusable analytics framework | Partial | Acceptance pending |
| 8 | Research and strategy validation | Not started | Pending |
| 9 | Observability and fault recovery | Partial | Acceptance pending |
| 10 | Full production certification | Not started | Pending |

Status definitions remain fixed: Implemented = code exists; CI verified = relevant workflow passed on the exact current commit; Production certified = target-VPS baseline, isolation, pressure and recovery evidence passed.


## Consolidated engineering batch — Greeks and surface foundation

- Added `backend/app/analytics/model_greeks.py`: standalone European Black-Scholes delta, gamma, vega, theta and rho with explicit units (vega/rho per 1.00 decimal change; theta per year).
- Added deterministic point-surface assembly keyed by expiry/strike/option type. Duplicate points and invalid marks fail closed. The output explicitly declares that interpolation and arbitrage repair are not performed.
- Added finite-difference delta/gamma checks, sign/domain checks and surface ordering/duplicate validation in `backend/tests/market_data/test_analytics_model_greeks.py`.
- This is an isolated calculation foundation only: it does not connect to live feeds, scanners, process supervisor, persistence, or trading. It does not establish an exchange-specific day-count convention, market calendar, volatility interpolation, or arbitrage-free surface.
- GitHub API writes completed; tests have not been executed in this session. Exact-HEAD CI is pending.


## Greeks acceptance expansion

- Extended finite-difference regression coverage to Vega (per 1.00 volatility change), Theta (per year, defined as negative time derivative), and Rho (per 1.00 continuously compounded rate change), for both CE and PE.
- Added the empty point-surface contract: zero observations yields a valid empty surface with zero expiries and no fabricated points.
- These tests strengthen numerical acceptance only; no tests were executed in this GitHub-only session.


## Durable journal shutdown lifecycle hardening

- Journal shutdown now serializes concurrent close callers with a dedicated close lock, preventing duplicate worker drains and double-closing shared SQLite handles.
- One monotonic deadline is shared across spool drain, synchronous admission worker drain, ingestor drain, repository checkpoint/close and consumer-checkpoint close. Each stage receives only the remaining budget rather than a fresh full timeout.
- Shutdown timeout validation rejects booleans, non-numeric values, NaN, infinity, zero and negative values before transitioning the journal into closing state.
- Added regression coverage for concurrent close idempotency and invalid timeout controls.
- This is source/test implementation only. No local tests were executed in this GitHub API session; exact-HEAD CI is required before marking the change verified.


## CI-driven validation correction and shutdown fix

- Reviewed Backend Tests failure from exact preceding HEAD `5bc4dc2`: six Model IV worker tests failed because non-finite top-level rate values were reported with the positive-number message, while the tests require numeric validation wording. Boolean rates are rejected by the same numeric-type guard.
- Corrected `model_iv_worker._number()` to distinguish non-finite numeric inputs from finite-but-nonpositive contract inputs. This preserves negative/zero rate acceptance while rejecting NaN/infinity.
- Added `test_shared_index_journal_shutdown.py` to verify concurrent close serialization/idempotency and reject invalid shutdown timeout controls.
- Current HEAD is `6992bce128cff8fbd0e0207863d7ecee2fb3966a`; no workflow run is yet associated with this exact SHA. The previous HEAD's backend failure remains a historical result and is not treated as current verification.


- Follow-up hardening: the journal close-lock acquisition itself now consumes the same timeout budget. A concurrent close caller that cannot acquire the lifecycle lock before its deadline receives a bounded `TimeoutError` instead of waiting outside the shutdown budget.
