"""Provision an owner-only allowlisted configuration from backend/.env."""
from pathlib import Path
import json
import os
import sys
import tempfile

from dotenv import dotenv_values


def main(source: Path, destination: Path):
    values = dotenv_values(source) if source.is_file() else {}
    allowed = {"GEMINI_API_KEY", "GEMINI_VISION_MODEL", "SECRET_KEY",
               "REAL_TRADING_OWNER_PASSWORD", "BOX_SPREAD_REAL_OWNER_PASSWORD"}
    selected = {key.upper(): value for key, value in values.items()
                if value is not None and (key.upper().startswith("VMI_") or key.upper() in allowed)}
    destination.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    fd, temp = tempfile.mkstemp(prefix=".vmi-config-", dir=destination.parent)
    try:
        with os.fdopen(fd, "w") as stream:
            json.dump(selected, stream)
        os.chmod(temp, 0o600)
        os.replace(temp, destination)
    finally:
        Path(temp).unlink(missing_ok=True)
    print("VMI isolated configuration provisioned; Gemini key " +
          ("configured" if selected.get("GEMINI_API_KEY") else "not configured"))


if __name__ == "__main__":
    main(Path(sys.argv[1]), Path(sys.argv[2]))
