# Late successful handshake regression audit

Exact head abc5c1f, admission run 49061586905 / job 150914209612:
653 passed, 1 failed, 20 subtests passed. The failure was two callback
wrapper invocations, not zero. Captured logs show stale_recovery and
late_connect_success physical close requests for generation 1.
Production _reconcile_after_retirement already deduplicates actual
_reconcile execution by generation. The prior test counted calls
before that deduplication, and could pass before the late close even
finished. Change instrumentation to count effective reconciliation
within retirement callback context, require explicit second physical
close after the late handshake, and a completed retirement handoff.
Keep exact one effective reconciliation, original closed and
replacement connected, one remaining socket, same time bounds.

No production websocket code change. This audit does not establish
that all overlapping close/handshake cases are safe; live production
evidence and broader concurrency testing are still required. A test
failure after the correction must be investigated, not suppressed.
Compact engine-state checkpoint work deferred to avoid mixing a
shared-feed qualification failure with a new state format. No merge,
deployment or activation.
