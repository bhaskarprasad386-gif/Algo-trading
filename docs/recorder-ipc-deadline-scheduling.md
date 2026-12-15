# Recorder IPC scheduling — deadline-aware collection

Previous exact head 0e29353: all nine CI runs passed, including both
admission runs and streaming 1M/10M. PR coarse qualification committed
4000/4000 in each of three attempts, worst lane p99 14.422 ms. Queue
high-watermarks 23, 20, 32; post-ACK status wait maxima 1.720, 3.130,
0.933 ms. This is CI evidence only, not proof of a permanent fix.

Keep the original maximum 2 ms collection window and existing absolute
ACK deadline. If the remaining ACK budget is at most 2 ms, stop optional
collection and dispatch a complete FIFO group immediately, subject to
the existing deadline fence. Do not extend the deadline, split a group,
increase capacity, or acknowledge before fsync. This provides scheduling
headroom, not a guarantee of filesystem completion or an age filter.

Expose fixed counters for ready/closing/window/deadline collection exits,
unused IPC frame slots and whole-group boundary limitation. Snapshot
reports remaining queue capacity, oldest outstanding age and remaining
ACK budget without querying storage. These diagnostics allow future
batch-size tuning based on evidence rather than changing thresholds
blindly. Unit cases and actual recorder drain accounting cover behavior.

No strategy formula, broker, production flags, restart or deployment
change. Exact-head CI, measured improvement, full independent process
isolation and real market replay remain pending.
