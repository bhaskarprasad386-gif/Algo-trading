"""Opt-in durable state-preflight membership evidence, not live readiness.

A compact producer stamp accompanies a journal-only record copy. The stamp
identifies the allowed-key set at the actual state preflight lock boundary.
It does not claim subscription health, full descriptor history, or scanner
attachment authority. Legacy records without a stamp stay explicitly unknown.
"""
from dataclasses import dataclass, replace
from hashlib import sha256
import json
import re

FIELD = "_shared_index_preflight_roster_v1"


@dataclass(frozen=True)
class AdmissionRosterStamp:
    epoch: str
    revision: int
    keys_sha256: str
    key_count: int
    descriptor_sha256: str | None = None

    def __post_init__(self):
        if (not isinstance(self.epoch, str) or not re.fullmatch(r"[0-9a-f]{32}", self.epoch)
                or type(self.revision) is not int or not 1 <= self.revision < 2**63
                or not isinstance(self.keys_sha256, str)
                or not re.fullmatch(r"[0-9a-f]{64}", self.keys_sha256)
                or type(self.key_count) is not int or not 0 <= self.key_count <= 128):
            raise ValueError("invalid preflight roster stamp")
        if self.descriptor_sha256 is not None and (not isinstance(self.descriptor_sha256, str)
                or not re.fullmatch(r"[0-9a-f]{64}", self.descriptor_sha256)):
            raise ValueError("invalid preflight descriptor reference")

    @classmethod
    def for_keys(cls, epoch, revision, keys, *, descriptor_sha256=None):
        canonical = sorted(set(keys))
        if any(not isinstance(key, str) or not key or len(key) > 256 for key in canonical):
            raise ValueError("invalid preflight roster key")
        encoded = json.dumps(canonical, ensure_ascii=True, separators=(",", ":")).encode("ascii")
        return cls(epoch, revision, sha256(encoded).hexdigest(), len(canonical), descriptor_sha256)

    def tag(self, record):
        # Do not mutate the canonical live record or its source-dedup payload.
        # A reserved SDK field is overwritten by the trusted preflight producer.
        return replace(record, payload={**record.payload, FIELD: {
            "epoch": self.epoch, "revision": self.revision,
            "keys_sha256": self.keys_sha256, "key_count": self.key_count,
            **({"descriptor_sha256": self.descriptor_sha256} if self.descriptor_sha256 else {}),
        }})


def extract_preflight_roster(payload):
    raw = payload.get("payload")
    if not isinstance(raw, dict) or FIELD not in raw:
        return None
    stamp = raw[FIELD]
    required = {"epoch", "revision", "keys_sha256", "key_count"}
    if type(stamp) is not dict or set(stamp) not in (required, required | {"descriptor_sha256"}):
        raise ValueError("invalid preflight roster evidence")
    return AdmissionRosterStamp(**stamp)
