# Impulse atomic handover audit

Head 73df89b overwrote the existing early_impulse_recovery module and
its tests. Restore both exact blobs from 6a61f38; move the detached
bootstrap into early_impulse_durable_bootstrap and its tests into a
distinct test module. No existing cancellation or import contract changes.

## Live cutover blocker

The existing SharedIndexConsumerHub publishes a tuple containing the
optional journal sequence, but its ordinary queue worker invokes
consumer.callback(record) and does not pass that sequence. The Impulse
adapter registers through that ordinary API. Therefore a replay cursor
cannot be matched exactly to the existing callback, and receive/exchange
timestamps cannot prove a gap-free or duplicate-free cutover. In particular
multiple callbacks can have equal source times, and reserved or rejected
arrivals need not imply contiguous numeric sequences.

There is already a separate sequenced durable projection contract
(SequencedProjectionPrefix and SequencedProjectionObservation). Its
prefix end includes filtered rows, it binds the committed stream, and
it does not promise that every numeric sequence was an observation.
Prefer that existing durable plane for a future isolated consumer;
validate actual prefix proof, roster and owner generation/session before
making any authoritative decision. Do not change shared publication or
live admission solely to hide this mismatch.

## Release gate

No live handover, automatic worker recovery, order or Telegram changes
in this corrective batch. No flag activation. Require exact-head
backend, integration and both admission runs, including existing restored
cancellation tests and renamed bootstrap tests. A failed or ambiguous
rebuild stays shadow-only. Production cutover remains blocked until
owner attachment and the replay/live sequence boundary are proven.
