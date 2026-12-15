# Committed history consumer — explicit shadow continuation

The same detached worker consumes a fixed replay range and subsequent
committed pages without resetting its history, pressure or option state.
Existing read-only ExternalFeedReplayReader contract supplies pages.
A single caller pumps consume_once; no background runtime registration.
At most 256 source observations per page, 16 selected observations per
IPC, one staged prefix. New consume_sequenced command validates strictly
increasing journal identity and echoes it only after runner processing.
Parent validates exact worker receipts before advancing the in-memory gate.
Failure discards the entire worker and keeps the last acknowledged cursor;
that cursor is diagnostics only and cannot resume a fresh worker.
No persistent checkpoint until engine state and cursor can be committed
atomically. No live callback handoff, alert authority or automatic restart.

The conservative gate still rejects numeric reservation holes and missing
roster stamps. Selected provider-session/receive-order rejection also
fences rather than claiming a processed receipt for an unprocessed row.
The budget is a cooperative computation limit, not a quote freshness rule.
Tests exercise actual detached worker, continuation, wrong receipt and
duplicate journal sequence. Existing ordinary IPC remains supported.
No production config or resource change, no merge/deploy. Prior exact
head backend, integration and scanner checks passed; admission pending.
