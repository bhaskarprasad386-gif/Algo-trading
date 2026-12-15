# Opt-in Early Impulse durable delivery integration

EARLY_IMPULSE_DURABLE_DELIVERY=1 selects the new worker in main.py.
EARLY_IMPULSE_OUTBOX_PATH must be an absolute file path in an existing,
service-owned private persistent directory. No directory creation or
automatic migration. Missing configuration fails closed; no legacy
fallback. Default remains legacy sender. Never run both for one stream.

The scanner offers only bounded in-memory ingress after owner locks.
SQLite owner and network sender are distinct threads. The owner can commit
pending events while a Telegram request blocks. Source timestamp here is
the scanner observed timestamp, not exchange-time provenance. Delivery
identity includes current epoch/generation, receipt and instrument/provider.
Same-session pending entries survive a committed restart; pending warnings
retire; ambiguous in-flight requests become UNKNOWN. Session closure
prevents new trade-alert sends; new session cancels old pending events.
Network false/exception is conservatively UNKNOWN. No automatic retry.
Health messages remain bounded and non-durable.

Precommit memory admission can be lost on crash, queue overflow or owner
failure; counters distinguish queued from committed. Session closure is
not quote-age rejection. No device receipt guarantee. The worker still
runs inside the backend process, not an independently resource-limited
systemd service. Full calculation process isolation, secure state directory
provisioning and live activation remain pending. No deployment or flag
changes are made by this implementation.
