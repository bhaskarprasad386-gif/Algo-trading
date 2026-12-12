# Batch 7 — bounded hot-path optimization
No strategy thresholds or activation changes. VPT-X computes one read-only
pressure projection per forward event, reused across pattern candidates.
Scalar projection must match dataclasses.asdict. Compact adapter reuses
validated identity and caches up to eight IST dates. Impulse caches one
causal basis series across unchanged spot/future append-only histories;
all history resets clear the cache; outputs are independent lists.
A changed spot or future forces bounded recomputation. No additional broker
requests, timers or queues.

Existing VPT-X and positioning CI benchmarks now exercise enabled futures
intelligence. VPT-X compares incremental, eager and reference output;
positioning checks admitted arrivals, bounded rings, idle evaluations and
result publication under bursts/soak. Synthetic CPU/latency measurements
are not VPS acceptance. Early Impulse remains in the backend process;
full combined stress/replay, independent process isolation and market
accuracy remain open.
