# VPT-X performance audit — 2026-12-07

Scope: the live VPT-X page, read-only Shared Runner mailbox, isolated worker and existing Telegram delivery. No order routing, subscription, pattern, risk geometry, time gate, or other scanner logic changes.

## Findings and changes

- The optional tape sampler previously swept every live instrument (including unrelated option instruments) during a shared-state lock acquisition. It now reads the existing VPT-X arrival index and copies only relevant bounded references, preserving ambiguity detection and generation fencing. The lock remains nonblocking; shared admission is unchanged.
- Previously the publisher populated a new nested dictionary and serialized all source/arrival rows every sampled update, even when nearly everything was identical. The publisher now caches the normalized JSON for immutable record identities, reused between the two representations. The current bounded rings own the lifetime of the cache; rollover/eviction releases stale references. A heartbeat only regenerates metadata. The V1 wire structure, atomic rename, size limit, sample cadence, and failure containment are unchanged.
- The worker previously computed seven dashboard diagnostic layers, full-window classified coverage and whole-window summary flow after every futures observation. They are now projected from the final source-ordered tape once per changed symbol frame. All newly delivered futures observations still execute the independent six causal pattern gates and lifecycle in accepted arrival order; spot arrivals still update the spot tape and count; delayed observations still revise evidence. No signal transitions are coalesced, and historical recovery does not create retrospective Telegram alerts. No clock-age filtering.
- Existing independently enforced worker resource ceilings remain 20% of one CPU and 128 MiB memory; Telegram remains a separate 5% CPU/64 MiB sender. Worker network remains disabled; no new broker connection, DB query, timer, queue or network call on shared feed admission. Existing latest-only per-client WebSocket fan-out and bounded throughput continue.
- Mobile and desktop UI now put grouped PRE-ARM/EARLY ENTRY above the six compact candidate cards. Frozen pivot, entry reference, invalidation and no-chase limit are immediately visible. Detailed evidence/calibration, recent history, coverage/health, Telegram and methodology are mounted on demand. Numeric/time formatters are reused, candidate keys are stable, and the redundant clock render stops during healthy push and while the tab is hidden. Connection status and last-calculated labeling stay visible.

## Reproducible synthetic measurements

Run from repository root, with Python dependencies for the scanner installed:

```sh
PYTHONPATH=backend python backend/benchmarks/benchmark_vptx_publisher.py --rounds 20
PYTHONPATH=backend python backend/benchmarks/benchmark_vptx_incremental.py --rounds 5
```

| Metric | Original path | Optimized path |
| --- | ---: | ---: |
| Full 819,252-byte V1 frame, 4 new records, median encoding CPU | 8.430 ms | 2.636 ms |
| Unchanged heartbeat median encoding CPU | full encode | 0.309 ms |
| 2,048 accepted arrivals, median worker CPU | 249.026 ms (eager incremental) | 196.143 ms |
| Full tape rebuild reference, median worker CPU | 907.093 ms | 196.143 ms |

Measurements in a local synthetic workload, not production latency targets. Exact V1 bytes and full scanner semantic result (including notification transitions) matched the original/reference paths. No missed arrivals in this controlled burst. At the fixed service CPU ceiling, wall time on VPS can differ significantly. A bounded ring can still overrun under a sustained extreme workload; existing ordinal-gap/recovery counters must remain visible and honest. Production soak and comparison of live feed p95/p99 callback latency, scanner processing time, ring gap counters, RSS, CPU throttling, page connection health and Telegram delivery are still required. No live market or production performance result is asserted.
