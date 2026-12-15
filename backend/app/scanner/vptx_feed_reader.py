"""Private single-frame decode cache for the isolated scanner worker.

Read the bounded atomic mailbox every cycle. Reuse only byte-identical JSON
payloads (not timestamps, sequence tips, or an untrusted content hash).
The producer's compact V1 layout allows heartbeat metadata to be decoded
separately. Legacy/alternate JSON layouts fall back to complete validation.
"""
import json

from app.scanner.vptx_live_mailbox import MAX_FEED_BYTES

HEADER_KEYS = {"version", "source", "enabled", "generation", "published_at_ms", "journal_path"}
PAYLOAD_KEYS = {"tapes", "arrivals"}
BODY_MARKER = b',"tapes":'


class FeedSnapshotReader:
    def __init__(self):
        self.clear()
        self.bytes_read = 0

    def clear(self):
        self.raw = None
        self.body = None
        self.header = None
        self.frame = None

    def read(self, path):
        try:
            with path.open("rb") as stream:
                raw = stream.read(MAX_FEED_BYTES + 1)
            self.bytes_read = len(raw)
            if len(raw) > MAX_FEED_BYTES:
                raise ValueError("mailbox limit exceeded")
            return self.decode(raw)
        except (OSError, ValueError, RecursionError):
            # No stale cached frame is returned through a failed read.
            self.clear()
            raise

    def decode(self, raw):
        if raw == self.raw and self.frame is not None:
            return self.frame, True
        # A bounded short prefix is enough to recognize the publisher layout.
        # Decode both JSON objects independently on changed payloads so a
        # duplicate metadata key in the body can never be silently ignored.
        split = raw.find(BODY_MARKER, 0, 4096)
        if split > 0:
            try:
                header = json.loads(raw[:split] + b"}")
                if isinstance(header, dict) and set(header) == HEADER_KEYS:
                    body = raw[split:]
                    matched = self.body == body and self.frame is not None and self.header is not None
                    if matched:
                        payload = {k: self.frame[k] for k in PAYLOAD_KEYS}
                    else:
                        payload = json.loads(b"{" + body[1:])
                    if isinstance(payload, dict) and set(payload) == PAYLOAD_KEYS:
                        unchanged = matched and all(header[k] == self.header[k]
                                                    and type(header[k]) is type(self.header[k])
                                                    for k in HEADER_KEYS - {"published_at_ms"})
                        # A change to generation, enablement or journal path
                        # still invokes the normal scanner step.
                        frame = {**header, **payload}
                        self.raw, self.body, self.header, self.frame = raw, body, header, frame
                        return frame, unchanged
            except (ValueError, TypeError, RecursionError):
                pass
        frame = json.loads(raw)
        if not isinstance(frame, dict):
            raise ValueError("invalid mailbox")
        self.clear()
        self.raw, self.frame = raw, frame
        return frame, False
