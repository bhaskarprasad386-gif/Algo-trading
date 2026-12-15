# Sustained admission failure evidence — PR 919

Exact head 7bfd983645f861017057dc20241b2142675ac775, benchmark run 48205264933 attempt 2.
The 2-core 2,000 events/s, 30-second, 250 ms p99 gates are unchanged.

* Embedded: 60,000 accepted and durable, options p99 383.397 ms, futures 305.006 ms.
* Blocking IPC recorder: 41,965 state/durable events at final observation, 15,987 producer rejections and 2,048 discarded accepted options events; options lane DEGRADED_OVERFLOW. Total local loss 18,035.
* Nonblocking receipts, per-instrument microbatch, sealed segments and extended endurance steps passed. This is synthetic benchmark evidence; no live host certification. The failed modes remain failed.

The benchmark now emits bounded structured evidence and does not wait for an impossible full drain after a recorded rejection. The existing read-only VPS probe emits actual admission mode and per-lane queue/loss counters from the already fetched IV status. Missing fields report UNKNOWN; mode alone cannot prove isolation or segmented format.

Do not turn on the qualification flags on the embedded owner. The runtime factory requires a dedicated owner plus external replay for isolated recorder, continuation requires that recorder, and microbatch requires continuation. Segmented spool requires explicit migration/qualification. No configuration or storage migration performed in this PR. The observed failing paths need reproducible profiling or an independently approved migration to a qualified topology, not a larger queue, relaxed p99 gate, or hidden CI failure.
