"""Telegram Bot API alert delivery with safe no-op behavior when not configured."""

from __future__ import annotations

import http.client
import json
from dataclasses import dataclass
from urllib import error, request


@dataclass(frozen=True)
class TelegramConfig:
    bot_token: str = ""
    enabled: bool = False


@dataclass(frozen=True)
class TelegramSendResult:
    ok: bool
    status: str  # "SENT" | "RETRY" | "REJECTED" | "UNKNOWN"
    http_status: int | None = None
    error: str = ""
    retry_after_seconds: float | None = None


class TelegramNotifier:
    """Small provider adapter; credentials stay server-side and delivery is opt-in."""

    def __init__(self, config: TelegramConfig, *, timeout_seconds: float = 5.0) -> None:
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be positive")
        self.config = config
        self.timeout_seconds = timeout_seconds

    @property
    def configured(self) -> bool:
        return bool(self.config.enabled and self.config.bot_token.strip())

    def send_result(self, chat_id: str | None, message: str) -> TelegramSendResult:
        chat_id = (chat_id or "").strip()
        message = (message or "").strip()
        if not chat_id or not message or not self.configured:
            return TelegramSendResult(ok=False, status="REJECTED", error="TELEGRAM_CONFIGURATION_MISSING")
        payload = json.dumps({
            "chat_id": chat_id,
            "text": message,
            "disable_web_page_preview": True,
        }).encode("utf-8")
        url = f"https://api.telegram.org/bot{self.config.bot_token.strip()}/sendMessage"
        req = request.Request(
            url,
            data=payload,
            method="POST",
            headers={"Content-Type": "application/json"},
        )
        try:
            with request.urlopen(req, timeout=self.timeout_seconds) as response:
                http_status = int(response.status)
                raw_body = response.read()
        except error.HTTPError as exc:
            retry_after: float | None = None
            try:
                err_body = exc.read()
                parsed_err = json.loads(err_body.decode("utf-8")) if err_body else {}
                if isinstance(parsed_err, dict):
                    raw_retry = (parsed_err.get("parameters") or {}).get("retry_after")
                    if raw_retry is not None:
                        retry_after = float(raw_retry)
            except (OSError, ValueError, TypeError):
                retry_after = None
            code = int(getattr(exc, "code", 0) or 0)
            if code == 429:
                return TelegramSendResult(
                    ok=False, status="RETRY", http_status=code,
                    error="TELEGRAM_RATE_LIMITED", retry_after_seconds=retry_after,
                )
            if 400 <= code < 500:
                return TelegramSendResult(
                    ok=False, status="REJECTED", http_status=code,
                    error=f"TELEGRAM_HTTP_{code}",
                )
            return TelegramSendResult(
                ok=False, status="UNKNOWN", http_status=code or None,
                error=f"TELEGRAM_HTTP_{code}" if code else "TELEGRAM_HTTP_ERROR",
            )
        except (error.URLError, TimeoutError, http.client.HTTPException, OSError, ValueError):
            return TelegramSendResult(ok=False, status="UNKNOWN", error="TELEGRAM_TRANSPORT_ERROR")

        if not 200 <= http_status < 300:
            return TelegramSendResult(ok=False, status="UNKNOWN", http_status=http_status, error=f"TELEGRAM_HTTP_{http_status}")
        try:
            parsed = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return TelegramSendResult(ok=False, status="UNKNOWN", http_status=http_status, error="TELEGRAM_INVALID_JSON")
        if isinstance(parsed, dict) and parsed.get("ok") is True:
            return TelegramSendResult(ok=True, status="SENT", http_status=http_status)
        error_code = parsed.get("error_code") if isinstance(parsed, dict) else None
        status = "REJECTED" if isinstance(error_code, int) and 400 <= error_code < 500 and error_code != 429 else "UNKNOWN"
        return TelegramSendResult(
            ok=False, status=status, http_status=http_status,
            error="TELEGRAM_API_ERROR",
        )

    def send_text(self, chat_id: str | None, message: str) -> bool:
        return self.send_result(chat_id, message).ok
