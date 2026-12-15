# Bounded checkpoint recovery supervisor (shadow)

Caller-driven step() starts/reconstructs one worker or processes one
committed page. Explicit transport interruptions (EOF, timeout, selected
connection errors) may retry only after confirmed retirement. Application
errors, provenance mismatch, invalid receipt, failed checkpoint and
uncertain service retirement are terminal. Default two recovery attempts
over the supervisor lifetime, 1s/2s backoff, no sleeping in step().
Each new worker must rebuild and verify the existing private atomic
recipe; stream and acknowledged cursor may not regress. No fallback,
parallel worker, or historical notification. Tests kill a real child
after a committed page, reopen actual SQLite and continue, plus exercise
retry exhaustion and uncertain retirement.

This is a callable supervisor, not a production timer or main-app
registration. No systemd startup or live cutover. Remote socket failure
without a retirement ACK remains fenced, even if the service might have
exited. Local confirmed subprocess retirement can retry. The checkpoint
still supports only start-zero bounded retained input.

## Reserved sequence gap audit

The arrival coordinator explicitly allows unused reserved sequence numbers
after a crash. The existing ExternalFeedReplayReader has per-shard receipt
successor verification (_proof_candidate_keys), but _candidate_keys also
allows legacy rows where no receipt coverage exists. A generic returned
page is not itself an explicit whole-prefix hole proof. Do not relax the
Impulse gate based on an increasing sequence alone. Future proof-aware
reader must bind verified roster, all relevant shard receipt coverage,
page boundaries and exact committed prefix, and reject legacy/unknown
coverage before accepting reserved gaps. No gap policy changed here.

No merge/deployment or activation changes; prior backend, integration
and scanner workflows passed, shared admission still running at check.
New exact-head CI and actual VPS evidence remain required.
