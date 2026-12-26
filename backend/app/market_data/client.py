from __future__ import annotations

import math
import time
from typing import Any, Callable, Dict, Optional, TypeVar

from app.algo.auth import AngelOneAuth, sanitize_angel_error
from app.core.exceptions import TradingAppException
from app.core.logger import app_logger
from app.market_data.rest_circuit import RestCircuit, network_failure, shared_market_rest_circuit

T = TypeVar("T")


class MarketDataClient:
    """Uses shared AngelOneAuth session for market data and broker calculations."""

    def __init__(
        self,
        auth: Optional[AngelOneAuth] = None,
        max_retries: int = 2,
        retry_backoff_seconds: float = 0.25,
        rest_circuit: Optional[RestCircuit] = None,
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
            except TradingAppException:
                if circuit is not None:
                    circuit.finish(ticket, "neutral")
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
        """Fetch Angel One's broker-calculated IV and option Greeks for one NSE expiry."""
        name = str(underlying or "").strip().upper()
        expiry = str(expirydate or "").strip().upper()
        if not name or not expiry:
            raise ValueError("underlying and expirydate are required")
        try:
            response = self._request_with_retry(
                f"Option Greeks {name} {expiry}",
                lambda: self.get_client().optionGreek({"name": name, "expirydate": expiry}),
                market_read=True,
            )
            if response and response.get("status"):
                return response
            if response:
                message = str(response.get("message", "Unknown option-Greeks error"))
                error_code = str(response.get("errorcode") or response.get("errorCode") or "").strip()
                if error_code:
                    message = f"{error_code}: {message}"
            else:
                message = "Empty response from Angel One"
            raise TradingAppException("OptionGreeksRequestFailed", message, 502)
        except TradingAppException:
            raise
        except Exception as exc:
            app_logger.error(f"Option Greeks request failed for {name} {expiry}: {exc}")
            raise TradingAppException("OptionGreeksRequestError", "Angel One option-Greeks request failed", 502) from exc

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
