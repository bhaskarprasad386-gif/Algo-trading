from __future__ import annotations

import math
import time
from typing import Any, Callable, Dict, Optional, TypeVar

from app.algo.auth import AngelOneAuth, sanitize_angel_error
from app.core.exceptions import TradingAppException
from app.core.logger import app_logger
from app.market_data.rest_circuit import RestCircuit, network_failure, shared_market_rest_circuit
from app.market_data.option_greeks_route import (
    OptionGreeksRouteGate, ROUTE_COOLDOWN, ROUTE_ERROR, normalize_expiry,
    route_rejected, shared_option_greeks_route_gate,
)

T = TypeVar("T")


class MarketDataClient:
    """Uses shared AngelOneAuth session for market data and broker calculations."""

    def __init__(
        self,
        auth: Optional[AngelOneAuth] = None,
        max_retries: int = 2,
        retry_backoff_seconds: float = 0.25,
        rest_circuit: Optional[RestCircuit] = None,
        option_greeks_route_gate: Optional[OptionGreeksRouteGate] = None,
    ):
        if isinstance(max_retries, bool) or not isinstance(max_retries, int) or max_retries < 0:
            raise ValueError("max_retries must be a non-negative integer")
        if not math.isfinite(float(retry_backoff_seconds)) or retry_backoff_seconds < 0:
            raise ValueError("retry_backoff_seconds must be finite and non-negative")
        self.auth = auth or AngelOneAuth()
        self.max_retries = max_retries
        self.retry_backoff_seconds = retry_backoff_seconds
        self.rest_circuit = (rest_circuit if rest_circuit is not None else
                             shared_market_rest_circuit if isinstance(self.auth, AngelOneAuth) else None)

        self.option_greeks_route_gate = (
            option_greeks_route_gate if option_greeks_route_gate is not None else
            shared_option_greeks_route_gate if isinstance(self.auth, AngelOneAuth) else
            OptionGreeksRouteGate()
        )

    def get_client(self):
        return self.auth.get_client()

    def _request_with_retry(self, operation: str, call: Callable[[], T], *, market_read=False) -> T:
        """Retry transient broker/network exceptions with bounded exponential backoff."""
        circuit = self.rest_circuit if market_read else None
        attempts = self.max_retries + 1
        for attempt in range(attempts):
            ticket = circuit.admit() if circuit is not None else None
            try:
                result = call()
            except TradingAppException as exc:
                if circuit is not None:
                    circuit.finish(ticket, "response" if exc.name == ROUTE_ERROR else "neutral")
                raise
            except Exception as exc:
                if circuit is not None:
                    circuit.finish(ticket, "network" if network_failure(exc) else "neutral")
                if attempt >= self.max_retries:
                    raise
                delay = self.retry_backoff_seconds * (2**attempt)
                app_logger.warning(
                    f"{operation} transient failure; retry {attempt + 1}/{self.max_retries} "
                    f"after {delay:g}s: {sanitize_angel_error(exc)}"
                )
                if delay:
                    time.sleep(delay)
            except BaseException:
                if circuit is not None:
                    circuit.finish(ticket, "neutral")
                raise
            else:
                if circuit is not None:
                    circuit.finish(ticket, "response" if isinstance(result, dict) else "neutral")
                return result
        raise RuntimeError(f"{operation} request retry loop exhausted")

    def ltp(self, exchange: str, tradingsymbol: str, symboltoken: str) -> Dict[str, Any]:
        """Fetch latest traded price."""
        try:
            response = self._request_with_retry(
                f"LTP {tradingsymbol}",
                lambda: self.get_client().ltpData(exchange, tradingsymbol, symboltoken),
                market_read=True,
            )
            if response and response.get("status"):
                return response
            message = response.get("message", "Unknown LTP error") if response else "Empty response from Angel One"
            raise TradingAppException("LTPRequestFailed", message, 502)
        except TradingAppException:
            raise
        except Exception as e:
            app_logger.error(f"LTP request failed for {tradingsymbol}: {str(e)}")
            raise TradingAppException("LTPRequestError", "Market data provider request failed", 502) from e

    def quote(self, exchange: str, tradingsymbol: str, symboltoken: str) -> Dict[str, Any]:
        """Fetch Angel One FULL quote including volume/OI/depth when available."""
        try:
            response = self._request_with_retry(
                f"Quote {tradingsymbol}",
                lambda: self.get_client().getMarketData("FULL", {exchange.upper(): [str(symboltoken)]}),
                market_read=True,
            )
            if response and response.get("status"):
                return response
            message = response.get("message", "Unknown market-data error") if response else "Empty response from Angel One"
            raise TradingAppException("QuoteRequestFailed", message, 502)
        except TradingAppException:
            raise
        except Exception as e:
            app_logger.error(f"Quote request failed for {tradingsymbol}: {str(e)}")
            raise TradingAppException("QuoteRequestError", "Market data provider request failed", 502) from e

    def quote_many(self, exchange: str, instruments: list[dict[str, str]]) -> Dict[str, Any]:
        """Fetch one FULL quote request for a bounded list of instruments."""
        if not instruments:
            raise ValueError("instruments must not be empty")
        tokens = [str(item["symboltoken"]) for item in instruments if str(item.get("symboltoken", "")).strip()]
        if not tokens:
            raise ValueError("instruments must contain symboltoken values")
        try:
            response = self._request_with_retry(
                f"Quote batch {exchange}",
                lambda: self.get_client().getMarketData("FULL", {exchange.upper(): tokens}),
                market_read=True,
            )
            if response and response.get("status"):
                return response
            message = response.get("message", "Unknown market-data error") if response else "Empty response from Angel One"
            raise TradingAppException("QuoteBatchRequestFailed", message, 502)
        except TradingAppException:
            raise
        except Exception as e:
            app_logger.error(f"Quote batch request failed for {exchange}: {str(e)}")
            raise TradingAppException("QuoteBatchRequestError", "Market data provider request failed", 502) from e

    def option_greeks(self, underlying: str, expirydate: str) -> Dict[str, Any]:
        """Fetch broker IV using the existing session and endpoint-local protection."""
        name = str(underlying or "").strip().upper()
        expiry = normalize_expiry(expirydate)
        if not name:
            raise ValueError("underlying is required")
        gate = self.option_greeks_route_gate
        ticket = gate.admit()
        if ticket is None:
            raise TradingAppException(ROUTE_COOLDOWN,
                "Angel One Option Greeks route recovery cooldown", 503)
        outcome = "neutral"

        def fetch():
            try:
                return sdk.optionGreek({"name": name, "expirydate": expiry})
            except Exception as exc:
                if route_rejected(exc):
                    # Stop the generic transient retry loop immediately.
                    raise TradingAppException(ROUTE_ERROR,
                        "Angel One Option Greeks gateway route unavailable", 502) from exc
                raise

        try:
            # The production session lifecycle is owned by the shared feed.
            # Do not put missing-session failures into the network circuit.
            sdk = (self.auth.get_existing_client() if isinstance(self.auth, AngelOneAuth)
                   else self.get_client())
            response = self._request_with_retry(
                f"Option Greeks {name} {expiry}", fetch, market_read=True,
            )
            if route_rejected(response):
                raise TradingAppException(ROUTE_ERROR,
                    "Angel One Option Greeks gateway route unavailable", 502)
            if isinstance(response, dict):
                if isinstance(response.get("status"), bool):
                    outcome = "response"
                if response.get("status") is True:
                    return response
                message = str(response.get("message", "Unknown option-Greeks error"))
                error_code = str(response.get("errorcode") or response.get("errorCode") or "").strip()
                if error_code:
                    message = f"{error_code}: {message}"
            else:
                message = "Empty or malformed response from Angel One"
            raise TradingAppException("OptionGreeksRequestFailed", message, 502)
        except TradingAppException as exc:
            if exc.name == ROUTE_ERROR:
                outcome = "route_rejected"
                app_logger.warning("Angel One Option Greeks route unavailable; endpoint cooldown activated")
            raise
        except Exception as exc:
            app_logger.error(f"Option Greeks request failed for {name} {expiry}: {sanitize_angel_error(exc)}")
            raise TradingAppException("OptionGreeksRequestError", "Angel One option-Greeks request failed", 502) from exc
        finally:
            gate.finish(ticket, outcome)

    def margin(self, positions: list[dict[str, Any]]) -> Dict[str, Any]:
        """Fetch Angel One's real-time margin requirement for a position basket."""
        if not positions:
            raise ValueError("positions must not be empty")
        try:
            response = self._request_with_retry(
                "Margin calculation",
                lambda: self.get_client().getMarginApi({"positions": positions}),
            )
            if response and response.get("status"):
                return response
            message = response.get("message", "Unknown margin calculation error") if response else "Empty response from Angel One"
            raise TradingAppException("MarginRequestFailed", message, 502)
        except TradingAppException:
            raise
        except Exception as e:
            app_logger.error(f"Margin calculation failed: {str(e)}")
            raise TradingAppException("MarginRequestError", "Market margin provider request failed", 502) from e

    def profile(self) -> Dict[str, Any]:
        """Fetch user profile (auth test)."""
        try:
            response = self._request_with_retry(
                "Profile request",
                lambda: self.get_client().getProfile(self.auth.get_jwt_token()),
            )
            if response and response.get("status"):
                return response
            message = response.get("message", "Profile fetch failed") if response else "Empty response"
            raise TradingAppException("ProfileError", message, 502)
        except TradingAppException:
            raise
        except Exception as e:
            app_logger.error(f"Profile request failed: {str(e)}")
            raise TradingAppException("ProfileError", "Market profile provider request failed", 502) from e
