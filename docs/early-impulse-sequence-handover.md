# Sequence handover gate — detached foundation only

The ordinary hub callback has no journal cursor. This batch adds an
independent in-memory stage/acknowledge gate for the existing
SequencedProjectionPrefix contract. One pending prefix, exact stream,
monotonic committed watermark, stable descriptor-bearing roster and
selected instrument identity. Validate before processing; advance the
in-memory cursor only after the exact selected-sequence receipt.
Replay and continuation prefixes may not cross the explicit boundary.
Faults permanently fence the instance; discard any partially mutated
worker. No automatic retries or timestamp-based inference.

This gate requires an unfiltered, numerically contiguous prefix of at
most 256 observations. It rejects legitimate reservation holes or
filtered prefixes until their completeness can be separately proven.
The projection producer contract by itself does not prove those gaps.
Receipt construction and worker/owner integration are still required.
No durable checkpoint, live owner attachment, live cutover, or signal
authority. No change to existing shared feed, strategy, deployment or
systemd activation. Prior corrective head integration and three scanner
checks passed, backend and admission checks were still in progress
when this isolated foundation was authored. Exact-head CI is required.
