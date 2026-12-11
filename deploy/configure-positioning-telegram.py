"""Extract only Positioning Telegram credentials from the existing deployment env.

Invoked by root during bootstrap; never prints credentials or modifies .env.
The systemd sender receives just this file as a service-scoped credential.
"""
import json
import os
from pathlib import Path
import sys
import tempfile

from dotenv import dotenv_values


def configured_values(source):
    values = dotenv_values(source, interpolate=False) if source.is_file() else {}
    def enabled(name):
        return str(values.get(name, "true")).strip().lower() in {"true", "1", "yes", "on"}
    explicit = str(values.get("TELEGRAM_CHAT_ID") or "").strip()
    admins = str(values.get("TELEGRAM_ADMIN_CHAT_IDS") or "").split(",")
    active = enabled("TELEGRAM_ENABLED") and enabled("POSITIONING_TELEGRAM_ENABLED")
    return {"enabled": active, "token": str(values.get("TELEGRAM_BOT_TOKEN") or "").strip() if active else "",
            "chat_id": (explicit or next((x.strip() for x in admins if x.strip()), "")) if active else ""}


def install(source, target):
    target.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    fd, temp = tempfile.mkstemp(prefix=".positioning-telegram-", dir=target.parent)
    try:
        with os.fdopen(fd, "w") as out:
            json.dump(configured_values(source), out)
            out.flush()
            os.fsync(out.fileno())
        os.chmod(temp, 0o600)
        os.replace(temp, target)
    finally:
        Path(temp).unlink(missing_ok=True)


if __name__ == "__main__":
    install(Path(sys.argv[1]), Path(sys.argv[2]))
