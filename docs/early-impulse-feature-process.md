# Opt-in Early Impulse feature subprocess isolation

EARLY_IMPULSE_FEATURE_PROCESS=1 in the existing backend environment selects
one lazily started independent scoring process per index. Default OFF.
The child only executes the deterministic evaluate_market_features function.
Parent retains history, pressure lane, feature preparation, option provenance,
lifecycle and final owner-guarded alert admission. No broker subscription,
network delivery, or runtime service deployment change.

One length-prefixed bounded JSON request/response at a time on a local
socketpair. No unbounded pending queue. Request ID and output schema checked.
Child exec uses limited environment and closes unrelated descriptors.
Linux address-space cap 256 MiB, core dumps disabled, nice +10. These are
not systemd CPU/memory cgroup guarantees or a security sandbox.

Deadline 250 ms steady, 2 s cold startup; failure clears actionable result
and fences local lifecycle without discarding accepted history. No in-process
fallback or retroactive alerts. Retry after 5 seconds is worker recovery
backoff, not a quote freshness rule. Child retirement is outside the owner
guard after hub unregister. No new tick filtering by age.

The hub consumer thread still waits for the synchronous bounded scoring RPC;
its local lock and history/pressure calculation remain in FastAPI. IPC and
local queue lag need measurement before activation. Tests exercise actual
subprocess parity, failure recovery and message-size bounds. Full detached
history processing, independent cgroup/service isolation and market-hours
peer/backpressure verification are still required. Do not claim full
production isolation or activate automatically.
