# Shared Runner: bounded per-instrument durable microbatch admission

## Audit and implementation

Single-event continuation frees a lane worker while a durable receipt is pending,
but a hot instrument must still wait for one IPC/FSYNC acknowledgement per tick.
Ready same-key FIFO prefixes can instead share one receipt without speculative
publication or intentional collection delay. The opt-in microbatch path uses
Spot 8, Options 4, Futures 8 maximum group sizes. It does not change provider
subscriptions, strategy formulas, timestamp-age policy, or live order settings.

- One Shared Runner; existing three Angel groups and NIFTY/BANKNIFTY universe.
- Existing 4/12/4 workers and 4/64/4 active instrument limits. The new active
  record maxima are 32/256/32 (320 total); the per-lane pending capacity remains
  2,048. Recorder pending plus active capacity is still 4,096 **records**.
- Claim only ready same-key FIFO prefixes, never crossing provider session or
  feed-owner generation. No tick coalescing or collection timer.
- A private bounded preflight view applies the same duplicate/source history
  rules as sequential admission. History is copied lazily only when a delayed
  or ambiguous same-time tick actually needs a lookup; ordinary advancing
  quotes or same-time advancing provider sequences do not copy history.
  Neither actual state nor consumer callbacks advance before durable ACK.
- Admission masks exclude invalid/duplicate/fenced items; delayed source times
  alone are not rejected. The recorder reserves the accepted group atomically
  by record count and does not split it across 64-record IPC frames.
- One durable receipt per group; resume accepted events individually in FIFO,
  exactly once, with current fence revalidation. Mid-group generation changes,
  recovery and callback failures fence publication but still reconcile receipts
  for all durable records. Durable-but-not-live is accounted separately.
- Metrics expose groups, maximum group size, active records, record capacity,
  record-weighted cancellation/timeout/uncertainty/rejection, and orphan
  retirement. Single-event and blocking configurations remain available.

## Configuration and release constraints

`SHARED_INDEX_MICROBATCH_ADMISSION_ENABLED=false` by default. Requires
continuation admission, isolated recorder, dedicated feed, and external replay.
Both runtime factory and dedicated-feed startup reject incompatible settings.
No production flag activation, live order change, merge, or deployment in
this batch. Keep all existing release gates and obtain separate activation
authorization after reproducible qualification.

## Local qualification, 2026-12-08

The paced synthetic workload uses two CPU cores, 5 ms external checkpoint delay,
two independent durable replay consumers, bounded consumer/API CPU pressure,
and a 250 ms P99 limit for each lane. It asserts actual ordered tick identities
(source time, provider session/sequence, quote, OI and volume) per instrument
for both live publication and committed external replay, not merely counts.

| Trial | Tick counts (live / durable / offered) | Spot P99 ms | Options P99 ms | Futures P99 ms | Gate |
| --- | --- | ---: | ---: | ---: | --- |
| Normal smoke, 1k/s × 4s | 4,000 / 4,000 / 4,000 | 23.138 | 22.378 | 29.989 | PASS |
| Coarse source time smoke, 1k/s × 4s | 4,000 / 4,000 / 4,000 | 26.560 | 38.790 | 22.266 | PASS |
| Sustained initial, 2k/s × 30s | 60,000 / 60,000 / 60,000 | 115.352 | 189.552 | 287.676 | FAIL latency |
| Sustained repeat before lazy-history optimization | 44,896 / 45,088 / 60,000 | — | — | — | FAIL capacity |
| Sustained final, 2k/s × 30s | 60,000 / 60,000 / 60,000 | 127.784 | 303.175 | 168.786 | FAIL latency |

Both complete sustained trials retained exact per-key live/durable FIFO, zero
ingress/recorder rejects or uncertain receipts, two replay consumers each
delivering 60,000, and projection checkpoint 60,000. Final maximum claims
reached 8/4/8, recorder 48,764 groups in 4,834 IPC frames, API 2,531 successful
requests. Options pending highwater 654. Final recorder maxima: append FSYNC
65.393 ms, append ACK 92.580 ms, SQLite commit 90.777 ms, replay page read
107.553 ms. Intermediate repeat saturated Options pending at 2,048 with
12,864 ingress rejects, 2,048 queued discards and 192 durable-but-not-live
after fencing. Two spool compactions, max append FSYNC 108.881 ms and max
SQLite commit 159.329 ms were observed. These are correlations, not a
controlled demonstration of the source of the overload.

Keep the prior embedded, isolated blocking and isolated continuation sustained
gates; add coarse-time smoke and isolated microbatch sustained gates with
unchanged 250 ms limit. All are mandatory. Healthy-lane fault qualification
runs even when the preceding paced gate fails.

The previous PR head c9393e2 also failed its sustained workflow: embedded
passed, isolated blocking overflowed, and isolated continuation delivered all
60,000 but exceeded latency in all lanes; recorder FSYNC and SQLite maxima
approached/exceeded one second. Neither those separate observations nor the
local microbatch samples establish a stable speedup under all loads.

## Remaining critical target

Instrument the recorder critical path (queue wait, IPC handoff, serialization,
append/fsync, receipt return, scheduler resume, spool lifecycle/compaction,
SQLite and replay interference). Audit bounded segmented spool lifecycle and
isolate maintenance from append/ACK latency while preserving crash recovery,
ordered replay, hard record budgets and owner fencing. Do not weaken FSYNC or
the safety gates. Repeat sustained tests under representative storage
contention and measure longer-run saturation, including coarse provider time.
Do not claim unlimited strategy capacity or production readiness from smoke
tests or a favorable single run.
