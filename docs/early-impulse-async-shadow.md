# Early Impulse asynchronous core shadow integration

EARLY_IMPULSE_HISTORY_SHADOW=1 (default off) adds a non-authoritative
shadow pump per existing Early Impulse hub adapter. No new broker or
hub subscription. After the existing identity and provider-session
fences, accepted core observations enter a bounded 256-record queue
(including in-flight). No serialization or RPC on this added ingress
path. A pump thread owns subprocess creation, bounded batches of up
to 16 and responses. The local live runner remains authoritative,
still computes and sends existing alerts; shadow sends none.

Provider generation change clears shadow generation counters and
suppresses prior-generation in-flight results. Plan retirement fences
the queue, drops pending work, and requests child retirement without
joining under the adapter lock. A rebind overlapping unconfirmed
retirement skips shadow for that entire plan rather than spawn a
second child or silently start at a missing prefix. Fault/overflow
fences only shadow; no silent restart. Generation tokens may jump
across option-only transitions; event sequence remains contiguous.

Core spot/future/cross only. Option parity, full live calculation
replacement, durable recovery bootstrap, independent systemd/cgroup
limits and final owner-guarded alert admission remain unresolved.
This opt-in shadow increases total work and is not a production
performance optimization; do not activate until resource evidence
and explicit authorization. No deploy or configuration changes.
