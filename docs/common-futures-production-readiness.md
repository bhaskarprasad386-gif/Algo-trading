# Batch 9 — readiness gates, not production certification

The concurrent enabled benchmark runs three real calculation paths in spawned
offline processes, both indices, changing quotes and counters, generation
handover, bounded histories, and mailbox disable. It reports per-process CPU,
wall time, peak RSS and observation/notification diagnostics. No Telegram,
broker, live VPS, actual cgroup enforcement or production hub backpressure
is exercised. Impulse's production integration still resides in FastAPI.

Runtime snapshots expose futures_intelligence_enabled; Impulse also exposes
pressure status and basis recomputation count. These are configuration and
calculation diagnostics, not market quality or proof of runtime source SHA.

## Activation gates (manual, fail closed)
1. Verify all relevant CI checks at the exact PR HEAD, including enabled
   benchmarks; compare CPU/RSS against measured baseline, not an assumed gain.
2. Run detached recorded OFF/ON comparisons on NIFTY and BANKNIFTY. Predeclare
   outcome/lead/coverage thresholds and chronological holdout. Require valid
   OI proof, no look-ahead, no duplicate historical notification. Do not
   promote on synthetic outcomes.
3. Finish independent Early Impulse process isolation and durable alert
   queue migration. Demonstrate equivalent owner/session fences and bounded
   recovery before replacing the current path.
4. Obtain explicit deployment authorization. Keep all six new flags OFF on
   initial code deployment, orders OFF and the single Angel Shared Runner
   owner unchanged. Verify deployed runtime identity, not only checkout SHA.
5. Use a controlled activation, one scanner at a time, only after gates above.
   Calculation flags and warning flags are separate. Check sender configured,
   stream cursor, queue saturation, duplicate/superseded alerts, and API ACK
   latency. Do not claim device receipt.
6. During a market session capture paired baseline/activated resource usage,
   main backend liveness, three socket groups, arrival gaps, IV and peer
   scanner health, p95/p99 processing delay and actual alerts. Revert a
   candidate if any integrity or resource gate regresses. No automatic
   service restarts, order enablement or flag changes from this repository test.

All flags default OFF: EARLY_IMPULSE_FUTURES_INTELLIGENCE,
VPTX_FUTURES_INTELLIGENCE, POSITIONING_FUTURES_INTELLIGENCE,
EARLY_IMPULSE_EARLY_WARNINGS, VPTX_EARLY_WARNINGS, POSITIONING_EARLY_WARNINGS.
This batch supplies evidence infrastructure; certification remains blocked
until actual recorded corpus, isolation/durability, CI and VPS evidence exist.
