# Model IV per-stream completion evidence

Production probe 48238969597 (2026-12-09 11:19 IST): aggregate 46 completed / 47 submitted, zero failures or backoffs, native IV 26/26 and 22/22, NIFTY model LIVE 26/26, BANKNIFTY CALCULATING at the sample. This is not proof of a BANKNIFTY calculation defect or full coverage. A new input deliberately replaces current readiness with CALCULATING.

Add two bounded counters and one metadata-only last full completed frame per stream, updated solely after validated, generation-current publication with full coverage and ready signal. No prior result can authorize a current signal; historical evidence survives invalidation and shared transport backoff and is clearly labelled process-lifetime, not current readiness. Lock contention returns unavailable evidence without blocking. The probe separately reports same-IST-day historical full coverage while leaving existing strict current-frame coverage unchanged. No history persistence, new polling, solver, broker, trading, or subscription changes.

The same probe observed synchronous admission with max queue lag spot 969.76 ms, options 940.81 ms, futures 254.38 ms, no overflow or local loss. Maxima are not p99. No causal attribution to Model IV and no production mode switch. Dedicated owner, external replay and recorder topology must be qualified before any microbatch/segmented activation. Full-session production certification remains pending.

Regression tests cover both streams, superseded completion, invalidation, transport failure, snapshot mutation isolation, contention and partial coverage. CI required before merge; production deployment not part of this change.
