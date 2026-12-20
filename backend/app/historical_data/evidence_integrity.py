"""Verify acceptance evidence bytes, not merely operator-entered SHA256 strings.

Reads only files below an explicit offline evidence directory. Does not touch
VPS services, Drive, live data, broker, or execute strategies.
"""
import argparse
import hashlib
import json
from pathlib import Path

from .acceptance_gate import GATES, evaluate


def verify(evidence, root):
    root = Path(root).resolve(strict=True)
    if not root.is_dir():
        raise ValueError("evidence root must be a directory")
    result = evaluate(evidence)
    failures = {}
    for gate in GATES:
        item = evidence["gates"].get(gate)
        if not isinstance(item, dict) or item.get("status") != "PASS":
            continue
        name = item["evidence"]
        rel = Path(name)
        if rel.is_absolute() or not rel.parts or any(p in (".", "..") for p in rel.parts):
            failures[gate] = "unsafe evidence path"
            continue
        candidate = root / rel
        try:
            # Disallow symlinks in any component, even when they resolve inside root.
            if any(p.is_symlink() for p in (candidate, *candidate.parents) if p != root and root in p.parents):
                raise ValueError("symlink evidence path")
            target = candidate.resolve(strict=True)
            if not target.is_relative_to(root) or not target.is_file():
                raise ValueError("evidence not a regular file inside root")
            digest = hashlib.sha256()
            with target.open("rb") as stream:
                for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                    digest.update(chunk)
            if digest.hexdigest() != item["sha256"]:
                raise ValueError("evidence SHA256 mismatch")
        except (OSError, ValueError) as exc:
            failures[gate] = str(exc)
    if failures:
        result["status"] = "NOT_READY"
    result["evidence_integrity"] = "PASS" if not failures else "FAIL"
    result["evidence_failures"] = failures
    return result


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--evidence", type=Path, required=True)
    parser.add_argument("--root", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        report = verify(json.loads(args.evidence.read_text(encoding="utf-8")), args.root)
    except (OSError, ValueError, TypeError) as exc:
        print(json.dumps({"status": "INVALID_EVIDENCE", "error": str(exc)}))
        return 1
    print(json.dumps(report, sort_keys=True))
    return 0 if report["status"] == "READY" else 2


if __name__ == "__main__":
    raise SystemExit(main())
