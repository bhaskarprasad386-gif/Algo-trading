"""Read-only catalog for locally staged verified historical archive manifests.

No implicit downloads, broker calls, live journal reads, or backtests.
"""
import argparse
import json
from datetime import date as calendar_date
from pathlib import Path


def catalog(manifest_dir: Path) -> dict:
    if not manifest_dir.is_dir():
        raise ValueError("manifest directory does not exist")
    entries = []
    seen = set()
    for path in sorted(manifest_dir.glob("*.json")):
        if path.is_symlink() or not path.is_file():
            raise ValueError("symlink/non-file manifest is not accepted")
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as exc:
            raise ValueError(f"invalid manifest: {path.name}") from exc
        if not isinstance(data, dict):
            raise ValueError(f"manifest must be object: {path.name}")
        date = data.get("session_date")
        sha = data.get("sha256")
        if (not isinstance(date, str) or len(date) != 10 or
                date[4] != "-" or date[7] != "-" or
                not (date[:4] + date[5:7] + date[8:]).isdigit()):
            raise ValueError(f"invalid session date: {path.name}")
        try:
            calendar_date.fromisoformat(date)
        except ValueError as exc:
            raise ValueError(f"invalid calendar date: {path.name}") from exc
        if (not isinstance(sha, str) or len(sha) != 64 or
                any(c not in "0123456789abcdef" for c in sha)):
            raise ValueError(f"invalid digest: {path.name}")
        if date in seen:
            raise ValueError(f"duplicate session date: {date}")
        seen.add(date)
        entries.append({"session_date": date, "sha256": sha,
                        "manifest": path.name, "verified": False})
    return {"source": "LOCAL_MANIFEST_METADATA_ONLY",
            "sessions": sorted(entries, key=lambda x: x["session_date"]),
            "count": len(entries), "data_integrity_verified": False}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        report = catalog(args.manifest_dir)
    except ValueError as exc:
        parser.error(str(exc))
    print(json.dumps(report, sort_keys=True))


if __name__ == "__main__":
    main()
