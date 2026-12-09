# Batch 5A — IV external shadow frame adapter

The embedded IV runtime still owns its existing consumer attachment lifecycle. The dedicated owner export is latest-only and can omit intermediate accepted events. Do not substitute it as a live runner or use it to advance the durable projection cursor.

This increment projects both locked IV rosters from one validated mailbox frame; carries spot/future/options with source timestamps unchanged; explicitly reports missing records; fences regressing publication identity, sequence, monotonic capture and run generation; and never caches a prior view on read failure. No new owner, network, API, DB writes, scanner formula or service setting. The adapter is deliberately not wired to production. It cannot authorize alerts/orders or claim ordered replay readiness. A valid owner heartbeat is not proof of exchange tick health.

Remaining Batch 5B: external ordered replay with exact sampler transaction/ack parity, stream/roster/lane-generation fencing, IV consumer lifecycle and crash recovery; contract-master metadata and broker-native IV ownership parity; synthetic and target-VPS shadow comparison before any controlled cutover. Existing VPT-X/positioning publishers, dashboard and other consumers require their own parity gates.

Tests cover both complete rosters, old source timestamps, missing records, incomplete roster, durable failure, unready lifecycle, owner handover and missing owner. CI must pass before merge; no production action.
