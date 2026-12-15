# Batch 5B.1 — ordered IV shadow replay evidence

Reuse ExternalFeedReplayReader and ExternalProjectionConsumer with a versioned private checkpoint. The reducer produces bounded per-index accepted option counts and deterministic rolling normalized-event digests, including changes sharing one source timestamp, plus a global cursor and count of other records. It is independent of page size and preserves allocator gaps; it never filters older events against today's roster. Pure materialization and atomic cursor/state commit allow retry from the last committed state. No broker access, new service, sampler writes, signal authority or production wiring.

This is audit groundwork, not full sampler parity. The historical journal does not in itself prove the exact attachment roster/generation at each acceptance boundary. Before production use, persist/reconstruct that timeline and qualify the actual sampler transaction/ack protocol, crash after sampler commit before cursor ACK, rollover and owner handover. A real target-VPS shadow comparison and bounded resource benchmark remain mandatory. Existing IV and Shared Runner remain unchanged.

Regression tests cover page boundary independence, identical exchange timestamp with changed quote, mixed instruments and allocator gaps, invalid sequence/identity and atomic checkpoint retry/reopen. CI pending.
