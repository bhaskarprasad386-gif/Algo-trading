from typing import Optional, Dict, Any, Callable
from threading import Condition, RLock
import random
import re
import time
import pyotp
from SmartApi import SmartConnect

from app.core.config import settings
from app.core.exceptions import TradingAppException
from app.core.logger import app_logger


def classify_angel_error(exc: Any) -> str:
    """Classify an Angel One SDK/network/auth exception into a secret-free category."""
    if isinstance(exc, TradingAppException):
        if exc.name == "AngelAuthCircuitOpen":
            return "AUTH_CIRCUIT_OPEN"
        if exc.name == "ConfigError":
            return "CONFIG_MISSING"
    exc_type = type(exc).__name__.lower()
    text = str(exc or "").strip().lower()
    # Prefer actual HTTP/WebSocket response status, then typed network
    # failures. SDK exception strings may echo request credentials (including
    # a random six-digit TOTP containing "429"); those are not HTTP evidence.
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if status is None:
        status = getattr(exc, "status_code", None)
    if status == 429:
        return "BROKER_RATE_LIMIT_429"
    if "connecttimeout" in exc_type:
        return "NETWORK_CONNECT_TIMEOUT"
    if "timeout" in exc_type:
        return "NETWORK_TIMEOUT"
    if ("broker_rate_limit_429" in text
            or re.search(r"(?:^|\b(?:http(?:/\d(?:\.\d)?)?|status(?:[ _-]code)?)\s*[:=]?\s*)429\b", text)
            or any(term in text for term in ("too many requests", "too many connections", "rate limit",
                                               "connection limit", "maximum connection"))):
        return "BROKER_RATE_LIMIT_429"
    if "connect timeout" in text or ("timed out" in text and "connect" in text):
        return "NETWORK_CONNECT_TIMEOUT"
    if "timed out" in text:
        return "NETWORK_TIMEOUT"
    if "ssl" in exc_type or "tls" in text or "certificate" in text:
        return "TLS_ERROR"
    if "connectionerror" in exc_type or "connection" in exc_type or "name resolution" in text or "dns" in text or "network" in text:
        return "NETWORK_CONNECTION_ERROR"
    if any(tok in text for tok in ("invalid token", "ag8001", "ab1007", "unauthorized", "invalid totp", "invalid password", "401", "403")):
        return "BROKER_AUTH_REJECTED"
    return f"BROKER_SDK_ERROR:{type(exc).__name__}"


def sanitize_angel_error(exc: Any) -> str:
    """Return a sanitized, credential-free summary suitable for logs and API health."""
    category = classify_angel_error(exc)
    if isinstance(exc, TradingAppException) and exc.name in {"AngelAuthCircuitOpen", "ConfigError"}:
        return f"{category}: {exc.message}"
    return f"{category} ({type(exc).__name__})"


def _default_is_market_open() -> bool:
    try:
        from app.scanner.iv_skew_flip.nse_fno_session import NSEFnoSessionPolicy

        return NSEFnoSessionPolicy().evaluate(time.time_ns()).is_open
    except Exception:
        return False


class AngelOneAuth:
    """Angel One SmartAPI authentication and session manager."""

    _instance = None
    _instance_lock = RLock()

    def __new__(cls):
        with cls._instance_lock:
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                cls._instance._initialized = False
        return cls._instance

    def __init__(self):
        with self._instance_lock:
            if self._initialized:
                return
            self.api_key = settings.angel_api_key
            self.client_id = settings.angel_client_id
            self.password = settings.angel_password
            self.totp_secret = settings.angel_totp_secret
            self.smart_api: Optional[SmartConnect] = None
            self.session_data: Optional[Dict[str, Any]] = None
            self.is_logged_in: bool = False
            self._state_lock = RLock()
            self._session_obtained_at = 0.0
            # A broker connection-limit response can invalidate an otherwise young session.
            # Keep this flag set until a full login succeeds; failed logins must not
            # silently fall back to the stale JWT/feedToken pair.
            self._force_fresh_session = False
            self._init_circuit_state()
            self._initialized = True

    def _init_circuit_state(self) -> None:
        self._circuit_lock = RLock()
        self._inflight_cond = Condition(self._circuit_lock)
        self._inflight_op: Optional[str] = None
        self._inflight_result: Optional[Dict[str, Any]] = None
        self._inflight_error: Optional[BaseException] = None
        self._inflight_seq: int = 0
        self._clock: Callable[[], float] = time.monotonic
        self._jitter_fn: Callable[[float, float], float] = random.uniform
        self._is_market_open_fn: Callable[[], bool] = _default_is_market_open
        self._consecutive_failures: int = 0
        self._open_until: Optional[float] = None
        self._network_cooldown_issued_closed = False
        self._probe_in_flight: bool = False
        self._last_error_category: Optional[str] = None
        self._last_failure_at: Optional[float] = None
        self._suppressed_attempts: int = 0
        self._coalesced_waiters: int = 0
        self._login_attempts: int = 0
        self._login_successes: int = 0

    def _ensure_circuit_state(self) -> None:
        # Support test doubles constructed via object.__new__(AngelOneAuth).
        if not hasattr(self, "_circuit_lock"):
            with self._state_lock:
                if not hasattr(self, "_circuit_lock"):
                    self._init_circuit_state()

    def _market_is_open(self) -> bool:
        try:
            return bool(self._is_market_open_fn())
        except Exception:
            return False

    def _cooldown_bounds(self, is_open: Optional[bool] = None) -> tuple[float, float]:
        if is_open is None:
            is_open = self._market_is_open()
        if is_open:
            base = max(1.0, float(getattr(settings, "ANGEL_AUTH_CIRCUIT_BASE_COOLDOWN_SECONDS", 30.0)))
            cap = max(base, float(getattr(settings, "ANGEL_AUTH_CIRCUIT_MAX_COOLDOWN_SECONDS", 900.0)))
        else:
            base = max(1.0, float(getattr(settings, "ANGEL_AUTH_CLOSED_MARKET_BASE_COOLDOWN_SECONDS", 300.0)))
            cap = max(base, float(getattr(settings, "ANGEL_AUTH_CLOSED_MARKET_MAX_COOLDOWN_SECONDS", 1800.0)))
        return base, cap

    def _record_auth_success_locked(self) -> None:
        self._consecutive_failures = 0
        self._open_until = None
        self._network_cooldown_issued_closed = False
        self._probe_in_flight = False
        self._last_error_category = None
        self._login_successes += 1

    def _record_auth_failure_locked(self, exc: BaseException) -> str:
        category = classify_angel_error(exc)
        self._consecutive_failures += 1
        self._probe_in_flight = False
        self._last_error_category = category
        now = self._clock()
        self._last_failure_at = now
        is_open = self._market_is_open()
        base, cap = self._cooldown_bounds(is_open)
        # Saturate the exponent before constructing huge integers on a
        # prolonged outage. The deadline already saturates at the cap.
        raw_delay = min(cap, base * (2 ** min(32, self._consecutive_failures - 1)))
        jitter_ratio = max(0.0, min(0.2, float(self._jitter_fn(0.0, 0.2))))
        delay = min(cap, raw_delay * (1.0 + jitter_ratio))
        self._open_until = now + delay
        self._network_cooldown_issued_closed = (
            not is_open and category in {"NETWORK_CONNECT_TIMEOUT", "NETWORK_TIMEOUT", "NETWORK_CONNECTION_ERROR", "TLS_ERROR"}
        )
        return category

    def _effective_open_until_locked(self, now: float) -> Optional[float]:
        # Closed-session network pacing must not hold the market open hostage
        # for 30 minutes. On a verified session transition permit one probe
        # within the open-session base interval, never immediately force it.
        # Broker 429/auth rejection cooldowns are intentionally NOT shortened.
        if (self._open_until is not None and self._network_cooldown_issued_closed
                and now < self._open_until and self._market_is_open()):
            base, _ = self._cooldown_bounds(True)
            self._open_until = min(self._open_until, now + base)
            self._network_cooldown_issued_closed = False
        return self._open_until

    def connect_cooldown_remaining(self) -> float:
        """Local admission telemetry: no SDK call or credential access."""
        self._ensure_circuit_state()
        with self._circuit_lock:
            now = self._clock()
            deadline = self._effective_open_until_locked(now)
            return max(0.0, deadline - now) if deadline is not None else 0.0

    @classmethod
    def shared_connect_cooldown_remaining(cls) -> float:
        # Do not instantiate auth (or credentials) for an idle manager.
        with cls._instance_lock:
            instance = cls._instance
        if instance is None or not getattr(instance, "_initialized", False):
            return 0.0
        return instance.connect_cooldown_remaining()

    def _admit_or_join_auth(
        self,
        op_name: str,
        fn: Callable[[], Dict[str, Any]],
    ) -> Dict[str, Any]:
        """Coalesce concurrent auth calls and enforce the process-wide circuit breaker."""
        self._ensure_circuit_state()
        with self._inflight_cond:
            if self._inflight_op is not None:
                self._coalesced_waiters += 1
                seq = self._inflight_seq
                while self._inflight_op is not None and self._inflight_seq == seq:
                    self._inflight_cond.wait(timeout=30.0)
                if self._inflight_error is not None:
                    raise self._inflight_error
                if self._inflight_result is not None:
                    return dict(self._inflight_result)

            now = self._clock()
            self._effective_open_until_locked(now)
            if self._open_until is not None:
                if now < self._open_until or self._probe_in_flight:
                    self._suppressed_attempts += 1
                    remaining = max(0.0, self._open_until - now)
                    category = self._last_error_category or "AUTH_OUTAGE"
                    raise TradingAppException(
                        "AngelAuthCircuitOpen",
                        f"Angel One authentication circuit open ({category}); retry in {remaining:.0f}s",
                        503,
                    )
                self._probe_in_flight = True

            self._inflight_seq += 1
            seq = self._inflight_seq
            self._inflight_op = op_name
            self._inflight_result = None
            self._inflight_error = None
            self._login_attempts += 1

        try:
            result = fn()
        except BaseException as exc:
            with self._inflight_cond:
                if isinstance(exc, TradingAppException) and exc.name in {"ConfigError", "AngelAuthCircuitOpen"}:
                    self._probe_in_flight = False
                else:
                    self._record_auth_failure_locked(exc)
                self._inflight_op = None
                self._inflight_error = exc
                self._inflight_cond.notify_all()
            raise
        else:
            with self._inflight_cond:
                self._record_auth_success_locked()
                self._inflight_op = None
                self._inflight_result = dict(result)
                self._inflight_cond.notify_all()
            return result

    def circuit_snapshot(self) -> Dict[str, Any]:
        self._ensure_circuit_state()
        with self._circuit_lock:
            now = self._clock()
            self._effective_open_until_locked(now)
            if self._probe_in_flight:
                state = "HALF_OPEN"
            elif self._open_until is not None and now < self._open_until:
                state = "OPEN"
            elif self._open_until is not None:
                state = "HALF_OPEN_READY"
            else:
                state = "CLOSED"
            remaining = round(max(0.0, self._open_until - now), 3) if self._open_until is not None else 0.0
            return {
                "state": state,
                "consecutive_failures": self._consecutive_failures,
                "cooldown_remaining_seconds": remaining,
                "last_error_category": self._last_error_category,
                "suppressed_attempts": self._suppressed_attempts,
                "coalesced_waiters": self._coalesced_waiters,
                "login_attempts": self._login_attempts,
                "login_successes": self._login_successes,
            }

    def _validate_credentials(self) -> None:
        if not all([self.api_key, self.client_id, self.password, self.totp_secret]):
            raise TradingAppException("ConfigError", "Angel One credentials missing. Set ANGEL_API_KEY, ANGEL_CLIENT_ID, ANGEL_PASSWORD, ANGEL_TOTP_SECRET in .env", 400)

    def _perform_login_locked(self) -> Dict[str, Any]:
        try:
            with self._state_lock:
                self._validate_credentials()
                api_key = self.api_key
                client_id = self.client_id
                password = self.password
                totp_secret = self.totp_secret
            smart_api = SmartConnect(api_key=api_key)
            totp = pyotp.TOTP(totp_secret).now()
            data = smart_api.generateSession(client_id, password, totp)
            if not data or not data.get("status"):
                with self._state_lock:
                    self.is_logged_in = False
                raise TradingAppException("LoginError", "Angel One login rejected by broker", 401)
            session_data = data.get("data", {})
            if not isinstance(session_data, dict) or not session_data.get("jwtToken"):
                with self._state_lock:
                    self.is_logged_in = False
                raise TradingAppException("LoginError", "Angel One login response missing session token", 502)
            with self._state_lock:
                self.smart_api = smart_api
                self.session_data = session_data
                self.is_logged_in = True
                self._session_obtained_at = time.monotonic()
                self._force_fresh_session = False
            app_logger.info("Angel One login successful")
            return {"status": "success", "message": "Login successful", "client_code": session_data.get("clientcode")}
        except TradingAppException:
            raise
        except Exception as e:
            with self._state_lock:
                self.is_logged_in = False
            sanitized = sanitize_angel_error(e)
            app_logger.error("Angel One login failed: %s", sanitized)
            raise TradingAppException("LoginError", f"Angel One login failed: {sanitized}", 500) from e

    def login(self) -> Dict[str, Any]:
        """Login to Angel One and store session tokens server-side."""
        return self._admit_or_join_auth("login", self._perform_login_locked)

    def refresh_session(self) -> Dict[str, Any]:
        """Refresh session using the server-side refresh token."""
        def _run() -> Dict[str, Any]:
            with self._state_lock:
                try:
                    if not self.smart_api or not self.session_data:
                        return self._perform_login_locked()
                    refresh_token = self.session_data.get("refreshToken")
                    if not refresh_token:
                        return self._perform_login_locked()
                    data = self.smart_api.generateToken(refresh_token)
                    if not data or not data.get("status"):
                        app_logger.warning("Angel One session refresh rejected; falling back to full login")
                        return self._perform_login_locked()
                    refreshed = data.get("data", {})
                    if not isinstance(refreshed, dict) or not refreshed.get("jwtToken") or not refreshed.get("feedToken"):
                        app_logger.warning("Angel One refresh response missing tokens; falling back to full login")
                        return self._perform_login_locked()
                    self.session_data.update(refreshed)
                    self.is_logged_in = True
                    self._session_obtained_at = time.monotonic()
                    self._force_fresh_session = False
                    app_logger.info("Angel One session refreshed")
                    return {"status": "success", "message": "Session refreshed"}
                except TradingAppException:
                    raise
                except Exception as e:
                    app_logger.error("Angel One session refresh failed: %s", sanitize_angel_error(e))
                    return self._perform_login_locked()

        return self._admit_or_join_auth("refresh_session", _run)

    def mark_session_stale(self) -> None:
        """Force fresh JWT/feed-token generation before the next WebSocket handshake.

        Use this after broker connection-limit/handshake failures. Do not log in
        here: the caller may still be inside the shared cooldown, and multiple
        socket failures must coalesce into one refresh on the next admitted connect.
        """
        with self._state_lock:
            self._force_fresh_session = True

    def ensure_session_fresh(self, max_age_seconds: float) -> Dict[str, Any]:
        """Refresh the Angel session before using a potentially stale JWT/feed token."""
        try:
            max_age = float(max_age_seconds)
        except (TypeError, ValueError):
            raise ValueError("max_age_seconds must be numeric")
        if max_age <= 0:
            raise ValueError("max_age_seconds must be positive")
        action = None
        with self._state_lock:
            # A 429/connection-limit failure forces a fresh session refresh/login
            # even when the current session is younger than the normal age limit.
            # The flag is cleared only by a successful auth, so failure cannot
            # silently reuse stale credentials on the next reconnect attempt.
            if self._force_fresh_session:
                action = "refresh"
            elif not self.is_logged_in or self.smart_api is None or not self.session_data:
                action = "login"
            else:
                age = time.monotonic() - self._session_obtained_at
                if age >= max_age:
                    action = "refresh"
        if action == "refresh":
            return self.refresh_session()
        if action == "login":
            return self.login()
        return {"status": "success", "message": "Session still fresh"}

    def get_client(self) -> SmartConnect:
        """Return authenticated SmartAPI client. Auto-login if needed."""
        with self._state_lock:
            needs_login = not self.is_logged_in or self.smart_api is None or self.session_data is None
        if needs_login:
            self.login()
        with self._state_lock:
            return self.smart_api

    def get_existing_client(self) -> SmartConnect:
        """Read-only session access: enrichment must never initiate login/refresh."""
        with self._state_lock:
            if (not self.is_logged_in or self.smart_api is None
                    or not self.session_data or self._force_fresh_session):
                raise TradingAppException("OptionGreeksSessionUnavailable",
                    "Existing Angel One session unavailable", 503)
            return self.smart_api

    def get_session_data(self) -> Dict[str, Any]:
        """Return a copy of current server-side session data."""
        with self._state_lock:
            needs_login = not self.session_data
        if needs_login:
            self.login()
        with self._state_lock:
            return dict(self.session_data or {})

    def get_feed_token(self) -> Optional[str]:
        return self.get_session_data().get("feedToken")

    def get_jwt_token(self) -> Optional[str]:
        return self.get_session_data().get("jwtToken")

    def status(self) -> Dict[str, Any]:
        with self._state_lock:
            return {
                "is_logged_in": self.is_logged_in,
                "client_code": (self.session_data or {}).get("clientcode"),
                "has_jwt": bool((self.session_data or {}).get("jwtToken")),
                "has_feed_token": bool((self.session_data or {}).get("feedToken")),
                "has_refresh_token": bool((self.session_data or {}).get("refreshToken")),
                "circuit": self.circuit_snapshot(),
            }

    def logout(self) -> Dict[str, Any]:
        """Clear the local server-side session."""
        with self._state_lock:
            self.smart_api = None
            self.session_data = None
            self.is_logged_in = False
            self._session_obtained_at = 0.0
            app_logger.info("Angel One session cleared")
            return {"status": "success", "message": "Logged out"}
