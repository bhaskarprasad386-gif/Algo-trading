# Detached Early Impulse core-history isolation

Restore the existing recorder collection-deadline helper contract; the
early dispatch policy uses its own helper, and both tests remain.

The new detached core-history process executes the actual runner history,
pressure, basis, scoring and shadow lifecycle using ordered canonical
spot/future/cross observations and explicit replay clocks. One bounded
request of at most 16 observations; length-prefixed JSON, exact request
and per-observation sequence, explicit generation transition, bounded
address space and relative scheduling priority. All outputs are shadow
only. No live hub integration, broker ownership, order routing, option
pair processing, Telegram delivery, or independent cgroup is introduced.
A discontinuity or process fault permanently fences the instance, with
no silent restart or reused history. A new instance requires explicit
bootstrap. A partially executed failed batch is not retried for alerts.

Test local vs detached runner decision and history parity over generation
handover. The parent still waits for RPC; bounded batch transport is a
foundation, not production asynchronous backpressure or live admission.
Owner guard, provider/session fencing, option parity, durable replay
bootstrap and independent service resource enforcement remain open.
No production configuration changes or performance claims.
