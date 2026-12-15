# Detached publication state components

Versioned explicit codecs for ImpulseLifecycle and EarlyImpulseSignalStore.
Lifecycle preserves active geometry, candidate and observation serial,
rearm/terminal history, exhaustion evidence, warning corridor, suppression
and outcome counters. Restore a new component only; no live owner or
publication authority. Exact spot identity required.

Signal store checkpoint captures audit deque AND independent cooldown
ledger under the store lock. Restore preserves tuple/list/dict payload
types, epoch, bounded capacities and suppression count, without calling
publish or pruning on the current wall clock. Cooldowns can outlive TTL
or deque eviction. The caller must supply the same replay clock domain
for continuation. 4 MiB maximum envelope, maximum 300 history records,
bounded nesting; oversize fails rather than truncating cooldown evidence.
This is private trusted state validation, not authentication, not
Telegram delivery deduplication. Existing durable delivery ledger remains
a separate contract.

Tests exercise continuation across lifecycle boundaries, warning,
exhaustion, rearm, reconnect, malformed state, store epoch and cooldown
continuity after history eviction/expiration. No formula, runtime path,
deployment, broker or order changes. Full runner atomic snapshot, last
result, latest pressure projection and provider fence still needed.
Exact-head CI and production certification pending.
