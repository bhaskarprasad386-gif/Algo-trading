# Durable recorder I/O: bounded replay cleanup

This batch avoids one redundant replay-page read at the end of a background
commit collection window when the previously verified frame end is still
the published durable end. Both legacy and segmented spool formats validate
their read fence before returning the hint. Public replay validation is
unchanged. If a durable append races after the check, the next recorder
pass drains it; the recorder never advances the checkpoint past committed
frames. Counter commit_empty_tail_read_skips measures avoided read attempts,
not measured fsync or CPU savings.

Segmented replay uses one scan cursor and a single consumed-prefix deletion
per read chunk, matching the existing legacy reader algorithm. Exact
physical offsets, checksum decoding, short reads, and incomplete-frame
handling are retained. Added tests cover both spool modes, append races and
short reads.

No changes to fsync frequency, acknowledgement ordering, SQLite durability,
checkpoint persistence, buffer capacity, workload rate or acceptance gates.
Prior repeat qualification is still running at time of change; permanent
tail latency/root-cause resolution is not established. Obtain exact-head
CI and production-like measurements before claiming performance gains.
