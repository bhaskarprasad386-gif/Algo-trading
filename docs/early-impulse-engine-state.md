# Detached engine checkpoint composition and provider fence

Separate provider codec retains exact selected keys, current/retired
provider IDs, receive watermark, global transition floor and exhaustion
latch. Private state only: never expose raw provider IDs in health UI.
Restores a fresh fence, not a live adapter.

Compose existing pressure, quote window/basis/options, lifecycle and
signal-store codecs with the latest pressure projection, last result,
clocks, sequence/journal watermark, generation and counters. The
in-process HistoryEngine restoration creates a fresh engine without
replaying a prefix or publishing historical entries. Config fingerprint
binds setup including role ordering. Byte budget is 5 MiB, not a
production measurement or a promise that all possible history payloads
fit. Restore rejects oversize instead of truncating state. Tests compare
continuation at ten splits of the existing synthetic core trace and
malformed state, plus provider transitions/exhaustion.

This is not yet an atomic persistent checkpoint. Provider state is a
separate parent component; it must be bound to the same acknowledged
journal cursor as the worker snapshot. No RPC export/restore command,
IPC chunking, persisted compact format, crash recovery switch or
production runtime registration is introduced. Existing 128 KiB RPC
frame and bounded replay recipe remain unchanged. Further option-heavy,
active-entry and long-session parity qualification is needed. No live
alert authority, no broker/strategy changes, no merge/deploy.
