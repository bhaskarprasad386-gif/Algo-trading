import json

import pytest
from urllib.error import HTTPError

from app.core.config import settings
from app.scanner.iv_skew_flip.runtime import IVSkewFlipRuntime
from app.scanner.iv_skew_flip.alerts.notifications import TelegramRejectedError


class FakeResponse:
    def __enter__(self):
        return self

    def __exit__(self, *_args):
        return False

    def read(self):
        return b'{"ok": true, "result": {"message_id": 123}}'


def test_telegram_sender_posts_html_message_without_exposing_token(monkeypatch):
    captured = {}
    monkeypatch.setattr(settings, "TELEGRAM_ENABLED", True)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", "test-secret-token")
    monkeypatch.setattr(settings, "TELEGRAM_CHAT_ID", "-100123")
    def fake_urlopen(request, timeout):
        captured["url"] = request.full_url
        captured["timeout"] = timeout
        captured["body"] = json.loads(request.data.decode("utf-8"))
        return FakeResponse()
    monkeypatch.setattr(
        "app.scanner.iv_skew_flip.runtime.urlopen", fake_urlopen,
    )

    IVSkewFlipRuntime._telegram_sender({
        "event_id": 7, "strategy": "IV_VOLUME_MOMENTUM",
        "underlying": "NIFTY", "expiry": "2026-11-19",
        "strike": 25000, "direction": "BULLISH", "option_type": "CE",
        "state": "EARLY_ENTRY", "spot": 25001, "premium": 105.5,
        "iv_change_points": 0.25, "volume_ratio": 3.0,
        "reason": "IV + volume <confirmed>",
        "observed_at_ns": 1_794_000_000_000_000_000,
        "metadata": {"checks": {
            "change_timestamps_ns": {
                "ce_quote": 1_794_000_000_000_000_000,
                "target_oi": 1_794_000_001_000_000_000,
            },
            "history_timestamps_ns": {
                "ce": [{"quote": 1_793_999_900_000_000_000}],
            },
        }},
    })

    assert captured["url"].endswith("/sendMessage")
    assert "test-secret-token" in captured["url"]
    assert captured["timeout"] == 5
    assert captured["body"]["chat_id"] == "-100123"
    assert captured["body"]["parse_mode"] == "HTML"
    assert captured["body"]["text"].startswith("<b>VOLATILITY PULSE PRO</b>\n")
    assert "<b>🟢 BULLISH</b>" in captured["body"]["text"]
    assert "&lt;confirmed&gt;" in captured["body"]["text"]
    assert "no order placed" in captured["body"]["text"]
    assert "Change times (IST)" in captured["body"]["text"]
    assert "CE 02:50:00" in captured["body"]["text"]
    assert "CE history 02:48:20" in captured["body"]["text"]


def test_telegram_sender_fails_closed_without_credentials(monkeypatch):
    monkeypatch.setattr(settings, "TELEGRAM_ENABLED", False)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", "")
    monkeypatch.setattr(settings, "TELEGRAM_CHAT_ID", "")
    try:
        IVSkewFlipRuntime._telegram_sender({"event_id": 1})
    except RuntimeError as exc:
        assert str(exc) == "TELEGRAM_CONFIGURATION_MISSING"
    else:
        raise AssertionError("Telegram sender must reject missing configuration")


def test_telegram_sender_never_exposes_bot_token_in_transport_error(monkeypatch):
    monkeypatch.setattr(settings, "TELEGRAM_ENABLED", True)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", "sensitive-token")
    monkeypatch.setattr(settings, "TELEGRAM_CHAT_ID", "123")
    def failed_request(_request, timeout):
        raise OSError("request failed for https://api.telegram.org/bot/sensitive-token/sendMessage")
    monkeypatch.setattr(
        "app.scanner.iv_skew_flip.runtime.urlopen", failed_request,
    )
    try:
        IVSkewFlipRuntime._telegram_sender({"event_id": 9})
    except RuntimeError as exc:
        assert str(exc) == "TELEGRAM_DELIVERY_OUTCOME_UNKNOWN"
        assert "sensitive-token" not in str(exc)
    else:
        raise AssertionError("transport failure must be reported safely")



def test_telegram_sender_rejects_http_200_with_provider_ok_false(monkeypatch):
    monkeypatch.setattr(settings, "TELEGRAM_ENABLED", True)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setattr(settings, "TELEGRAM_CHAT_ID", "123")

    class RejectedResponse(FakeResponse):
        def read(self):
            return b'{"ok": false, "description": "chat not found"}'

    monkeypatch.setattr(
        "app.scanner.iv_skew_flip.runtime.urlopen",
        lambda _request, timeout: RejectedResponse(),
    )
    try:
        IVSkewFlipRuntime._telegram_sender({"event_id": 12})
    except TelegramRejectedError as exc:
        assert str(exc) == "TELEGRAM_API_REJECTED"
        assert "chat not found" not in str(exc)
    else:
        raise AssertionError("Telegram ok=false must not be marked as sent")


def test_telegram_sender_classifies_client_rejection_as_permanent(monkeypatch):
    from app.scanner.iv_skew_flip.alerts.notifications import TelegramRejectedError

    monkeypatch.setattr(settings, "TELEGRAM_ENABLED", True)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setattr(settings, "TELEGRAM_CHAT_ID", "123")
    monkeypatch.setattr(
        "app.scanner.iv_skew_flip.runtime.urlopen",
        lambda _request, timeout: (_ for _ in ()).throw(HTTPError(
            "https://api.telegram.org/bot/test-token/sendMessage",
            400, "Bad Request", {}, None,
        )),
    )
    try:
        IVSkewFlipRuntime._telegram_sender({"event_id": 15})
    except TelegramRejectedError as exc:
        assert str(exc) == "TELEGRAM_API_REJECTED"
        assert "test-token" not in str(exc)
    else:
        raise AssertionError("Telegram 4xx client error must be terminal")


def test_telegram_sender_classifies_provider_server_error_as_retryable(monkeypatch):
    monkeypatch.setattr(settings, "TELEGRAM_ENABLED", True)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setattr(settings, "TELEGRAM_CHAT_ID", "123")
    monkeypatch.setattr(
        "app.scanner.iv_skew_flip.runtime.urlopen",
        lambda _request, timeout: (_ for _ in ()).throw(HTTPError(
            "https://api.telegram.org/bot/test-token/sendMessage",
            500, "Internal Server Error", {}, None,
        )),
    )
    try:
        IVSkewFlipRuntime._telegram_sender({"event_id": 16})
    except RuntimeError as exc:
        assert str(exc) == "TELEGRAM_PROVIDER_TEMPORARY_FAILURE"
        assert "test-token" not in str(exc)
    else:
        raise AssertionError("Telegram 5xx must remain retryable")


def test_telegram_sender_classifies_429_and_preserves_retry_after(monkeypatch):
    from app.scanner.iv_skew_flip.alerts.notifications import TelegramRateLimitError

    monkeypatch.setattr(settings, "TELEGRAM_ENABLED", True)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setattr(settings, "TELEGRAM_CHAT_ID", "123")

    def rate_limited(_request, timeout):
        raise HTTPError(
            "https://api.telegram.org/bot/test-token/sendMessage",
            429, "Too Many Requests", {"Retry-After": "30"}, None,
        )

    monkeypatch.setattr(
        "app.scanner.iv_skew_flip.runtime.urlopen", rate_limited,
    )
    try:
        IVSkewFlipRuntime._telegram_sender({"event_id": 13})
    except TelegramRateLimitError as exc:
        assert exc.retry_after_seconds == 30
        assert "test-token" not in str(exc)
    else:
        raise AssertionError("HTTP 429 must be classified as retryable rate limit")



def test_telegram_sender_reads_retry_after_from_bot_api_error_parameters(monkeypatch):
    from app.scanner.iv_skew_flip.alerts.notifications import TelegramRateLimitError

    monkeypatch.setattr(settings, "TELEGRAM_ENABLED", True)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setattr(settings, "TELEGRAM_CHAT_ID", "123")

    class ErrorBody:
        def read(self):
            return b'{"ok": false, "parameters": {"retry_after": 42}}'

        def close(self):
            pass

    def rate_limited(_request, timeout):
        raise HTTPError(
            "https://api.telegram.org/bot/test-token/sendMessage",
            429, "Too Many Requests", {}, ErrorBody(),
        )

    monkeypatch.setattr(
        "app.scanner.iv_skew_flip.runtime.urlopen", rate_limited,
    )
    try:
        IVSkewFlipRuntime._telegram_sender({"event_id": 14})
    except TelegramRateLimitError as exc:
        assert exc.retry_after_seconds == 42
    else:
        raise AssertionError("Telegram retry_after response parameter must be honored")



def test_telegram_sender_classifies_http_4xx_as_permanent_rejection(monkeypatch):
    monkeypatch.setattr(settings, "TELEGRAM_ENABLED", True)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setattr(settings, "TELEGRAM_CHAT_ID", "123")

    def rejected(_request, timeout):
        raise HTTPError(
            "https://api.telegram.org/bot/test-token/sendMessage",
            403, "Forbidden", {}, None,
        )

    monkeypatch.setattr(
        "app.scanner.iv_skew_flip.runtime.urlopen", rejected,
    )
    try:
        IVSkewFlipRuntime._telegram_sender({"event_id": 15})
    except TelegramRejectedError as exc:
        assert str(exc) == "TELEGRAM_API_REJECTED"
        assert "test-token" not in str(exc)
    else:
        raise AssertionError("HTTP 403 must be a permanent Telegram rejection")


def test_telegram_sender_keeps_http_5xx_retryable(monkeypatch):
    monkeypatch.setattr(settings, "TELEGRAM_ENABLED", True)
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setattr(settings, "TELEGRAM_CHAT_ID", "123")

    def temporary_failure(_request, timeout):
        raise HTTPError(
            "https://api.telegram.org/bot/test-token/sendMessage",
            503, "Service Unavailable", {}, None,
        )

    monkeypatch.setattr(
        "app.scanner.iv_skew_flip.runtime.urlopen", temporary_failure,
    )
    try:
        IVSkewFlipRuntime._telegram_sender({"event_id": 16})
    except RuntimeError as exc:
        assert str(exc) == "TELEGRAM_PROVIDER_TEMPORARY_FAILURE"
        assert "test-token" not in str(exc)
    else:
        raise AssertionError("HTTP 503 must remain retryable")


def test_telegram_brand_and_http_200_rate_limit_response(monkeypatch):
    from app.scanner.iv_skew_flip.alerts.notifications import TelegramRateLimitError
    from app.scanner.iv_skew_flip.alerts.session_notice import SCANNER_NAME

    monkeypatch.setattr(settings,"TELEGRAM_BOT_TOKEN","test-token")
    monkeypatch.setattr(settings,"TELEGRAM_CHAT_ID","123")
    captured={}
    class Limited(FakeResponse):
        def read(self):
            return b'{"ok":false,"error_code":429,"parameters":{"retry_after":67}}'
    def send(request,timeout):
        captured.update(json.loads(request.data))
        return Limited()
    monkeypatch.setattr("app.scanner.iv_skew_flip.runtime.urlopen",send)
    try:
        IVSkewFlipRuntime._telegram_sender({"event_id":1,"underlying":"NIFTY","reason":"<test>"})
    except TelegramRateLimitError as exc:
        assert exc.retry_after_seconds==67
    else:
        raise AssertionError("provider envelope rate limit must be retryable")
    assert f"<b>{SCANNER_NAME.upper()}</b>" in captured["text"] and "&lt;test&gt;" in captured["text"]


@pytest.mark.parametrize("underlying, direction, badge", [
    (symbol, direction, badge)
    for symbol in ("NIFTY", "BANKNIFTY")
    for direction, badge in (("BULLISH", "🟢"), ("BEARISH", "🔴"), ("UNKNOWN", "⚠️"))
])
def test_scanner_heading_and_direction_badge_on_both_indices(monkeypatch, underlying, direction, badge):
    captured = {}
    monkeypatch.setattr(settings, "TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setattr(settings, "TELEGRAM_CHAT_ID", "-100123")
    def fake_urlopen(request, timeout):
        captured.update(json.loads(request.data))
        return FakeResponse()
    monkeypatch.setattr("app.scanner.iv_skew_flip.runtime.urlopen", fake_urlopen)
    IVSkewFlipRuntime._telegram_sender({"event_id": 1, "underlying": underlying, "direction": direction})
    msg = captured["text"]
    assert msg.startswith("<b>VOLATILITY PULSE PRO</b>\n")
    assert f"<b>{badge} {direction}</b>" in msg
    assert all(other not in msg for other in ("🟢 BULLISH", "🔴 BEARISH") if other != f"{badge} {direction}")
