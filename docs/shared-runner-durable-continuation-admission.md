# Main feed engine: bounded durable-admission continuations

## Scope and qualification flags

The dedicated Shared Runner remains the only feed owner. Angel groups, strategies, live-order gates, age acceptance, and broker normalization are unchanged. The embedded owner and the isolated-recorder blocking path are still available for comparison.

The new mode requires both `SHARED_INDEX_RECORDER_PROCESS_ENABLED=true` and `SHARED_INDEX_CONTINUATION_ADMISSION_ENABLED=true` **in the dedicated data-only feed owner** with external replay. Both defaults are false. Do not enable in production based on this document: the sustained local latency gate remains unmet.

## Ownership and correctness

1. Transport ingress allocates a bounded pending slot in its lane and verifies provider identity/sequence. The ready-key queue claims one observation per instrument.
2. On a lane worker, state preflight rejects invalid future times, retired instruments, known duplicates and exhausted instrument capacity. Old/delayed observations are still accepted under the existing contract.
3. Submit a read-only, non-cancellable receipt to the exclusive recorder IPC owner. Submission is not durable admission. The worker may take another eligible key; the original key remains claimed.
4. The child validates the group and replies after the spool fsync. The deadline watchdog fences unresolved receipts even with no synchronous callers or health polling. Unsent and uncertain submissions are counted separately, and late replies cannot convert a failed receipt into success.
5. The terminal receipt notifies the lane queue, not the state, cache, observer or consumer. Lane workers prioritize completion, revalidate lane and provider-epoch fences, and reconcile the durable receipt. State revalidates its universe, capacity and duplicates before live mutation. A fenced but durable observation is counted as journaled-not-live, not silently erased.
6. Only the lane worker publishes accepted state, hub events and sequence observations. The claim is released after those callbacks, preserving FIFO within a key. Independent keys need not finish in ingress order.
7. OFF and recovery retain outstanding claims until terminal receipt processing and callback retirement. A timeout cannot create an overlapping lane generation or clear state under an old handler. Reconnection/provider generation fences are rechecked when resuming.

The IPC callback takes only the queue condition; it never runs business logic. The scheduler does not invoke the recorder under that queue condition. Receipts clear their retained wakeup after completion to avoid an accumulation of reference cycles. There is one deadline watchdog per recorder generation, not one timer or thread per record.

## Fixed resource budgets

| Lane | Existing workers | Pending queue limit | Maximum active claims in new mode |
|---|---:|---:|---:|
| Spot | 4 | 2,048 | 4 |
| Options | 12 | 2,048 | 64 |
| Futures | 4 | 2,048 | 4 |
| Total | 20 | 6,144 | 72 |

Each active claim occupies at most one completion slot. The recorder's existing 4,096 IPC capacity and 64-record frame cap remain unchanged. The continuation mode does not increase queue capacity or worker count; it increases the explicitly bounded number of simultaneous key claims.

Transport metrics include `deferred_admissions`, `deferred_resumed`, `deferred_in_flight`, `deferred_highwater`, `deferred_fenced`, `deferred_wait_max_ns`, `active_key_capacity` and `ready_completions`. Existing service time is claim-to-completion residence, including durable wait, **not** pure CPU time. Health still accounts for oldest in-flight residence across all claims. Recorder metrics preserve the existing ACK, timeout, cancellation and uncertain-write accounting.

## Synthetic qualification

The existing mandatory 2-core 2,000 ticks/s x 30s embedded and blocking isolated gates remain intact. A third mandatory gate uses the continuation configuration with identical 250ms per-lane P99 budget, two budgeted external replay consumers, API pressure, and 5ms injected background checkpoint delay. It additionally requires every claim to reach exactly one resumption, zero unresolved or fenced claims, and the active-key budget to be respected. The workflow gathers subsequent evidence even if an earlier sustained gate fails; no gate is marked continue-on-error.

Local trials during implementation:
- Initial 4,000/4,000 smoke: zero rejects, exact healthy and both external deliveries, 250ms gate passed; spot/options/futures P99 = 19.441/14.383/21.019ms.
- First 60,000/60,000 sustained trial: zero rejects, all three readers exact, 0 uncertain writes and 0 ACK timeouts; P99 spot/options/futures = 667.792/656.555/3558.269ms. **Latency gate FAILED.**
- After removing per-record watchdog wakeups, repeated 60,000/60,000: same exact reconciliation, 0 rejects, 0 uncertain writes, 0 ACK timeouts, 2,596 successful API requests; P99 = 342.912/256.142/2248.860ms. Options queue high-water 620 (previous 1,768); 48 Options claims outstanding at peak despite 12 workers. **Latency gate FAILED.**

These two sustained runs establish exact delivery in those trials, not production throughput certification. Cross-run timing differences are observations, not a controlled causal attribution. With only two futures keys and one claim per key, dispatch P99 of 2238.764ms remained much larger than claim-to-completion P99 of 41.105ms on the repeat; hot-key serial durable round trips remain a critical qualification concern.

## Next engineering target

Bounded per-key ordered microbatch admission/ACK: audit how to admit multiple adjacent observations for one hot instrument per recorder group without bypassing duplicate preflight or exposing speculative state, preserving exact per-key apply/consumer sequence, generation fencing, and explicit durable-but-not-live accounting. Separately measure recorder status sampling, ACK queue residence, and scheduler overhead. Do not enlarge pending queues or weaken durable ACK / latency thresholds simply to hide a backlog.

VPS cgroup/disk and market-session stress certification, deployed-strategy parity, and separately authorized cutover remain required.
