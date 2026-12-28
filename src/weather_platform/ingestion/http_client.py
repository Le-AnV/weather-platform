"""Resilient HTTP client with Tenacity retry backoff and optional rate-limit pacing."""

from __future__ import annotations

import inspect
import threading
import time
from collections.abc import Callable, Mapping
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx
from tenacity import (
    RetryCallState,
    Retrying,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential_jitter,
)

from weather_platform.logging import get_logger

logger = get_logger(__name__)

DEFAULT_USER_AGENT = "weather-platform/0.1.0"
SENSITIVE_QUERY_KEYS: frozenset[str] = frozenset(
    {
        "key",
        "api_key",
        "apikey",
        "token",
        "access_token",
        "secret",
        "password",
    }
)

_WAIT_SUPPORTS_MULTIPLIER = (
    "multiplier" in inspect.signature(wait_exponential_jitter.__init__).parameters
)


def sanitize_url_for_logging(url: str) -> str:
    """Mask sensitive query parameters in a URL so secrets never appear in logs or metadata."""
    parts = urlsplit(url)
    if not parts.query:
        return url

    sanitized_pairs = [
        (key, "***" if key.lower() in SENSITIVE_QUERY_KEYS else value)
        for key, value in parse_qsl(parts.query, keep_blank_values=True)
    ]
    return urlunsplit(parts._replace(query=urlencode(sanitized_pairs, doseq=True)))


def is_retryable_status(status_code: int) -> bool:
    """Return True if an HTTP status code warrants retry (429 or 5xx)."""
    return status_code == 429 or 500 <= status_code <= 599


def is_retryable_exception(exc: BaseException) -> bool:
    """Return True for transient network/timeout errors and retryable HTTP responses."""
    if isinstance(exc, (httpx.TimeoutException, httpx.TransportError)):
        return True
    if isinstance(exc, httpx.HTTPStatusError) and exc.response is not None:
        return is_retryable_status(exc.response.status_code)
    return False


def _build_wait_strategy(
    wait_min: float,
    wait_max: float,
    wait_jitter: float,
) -> wait_exponential_jitter:
    if _WAIT_SUPPORTS_MULTIPLIER:
        return wait_exponential_jitter(
            multiplier=wait_min,
            min=wait_min,
            max=wait_max,
            jitter=wait_jitter,
        )
    return wait_exponential_jitter(
        initial=wait_min,
        max=wait_max,
        jitter=wait_jitter,
    )


class ResilientHttpClient:
    """Wrapper around httpx.Client with exponential-jitter retries and request pacing.

    Retries are strictly limited to HTTP 429, HTTP 5xx, ``httpx.TimeoutException``,
    and ``httpx.TransportError``. Non-retryable 4xx client errors (400, 401, 403, 404,
    etc.) fail fast without retrying.
    """

    def __init__(
        self,
        *,
        timeout: float = 30.0,
        max_attempts: int = 5,
        wait_min: float = 0.5,
        wait_max: float = 10.0,
        wait_jitter: float | None = None,
        min_interval_seconds: float = 0.0,
        headers: Mapping[str, str] | None = None,
        transport: httpx.BaseTransport | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
        clock_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        if timeout <= 0:
            raise ValueError(f"timeout must be > 0, got {timeout}.")
        if max_attempts < 1:
            raise ValueError(f"max_attempts must be >= 1, got {max_attempts}.")
        if wait_min < 0 or wait_max < 0:
            raise ValueError("wait_min and wait_max must be >= 0.")
        if wait_min > wait_max:
            raise ValueError(f"wait_min ({wait_min}) must be <= wait_max ({wait_max}).")
        if min_interval_seconds < 0:
            raise ValueError(f"min_interval_seconds must be >= 0, got {min_interval_seconds}.")

        resolved_jitter = (
            0.0 if wait_max == 0.0 else min(1.0, wait_max) if wait_jitter is None else wait_jitter
        )
        if resolved_jitter < 0:
            raise ValueError(f"wait_jitter must be >= 0, got {resolved_jitter}.")

        self._timeout = timeout
        self._max_attempts = max_attempts
        self._wait_min = wait_min
        self._wait_max = wait_max
        self._wait_jitter = resolved_jitter
        self._min_interval_seconds = min_interval_seconds
        self._sleep_fn = sleep_fn
        self._clock_fn = clock_fn
        self._pace_lock = threading.Lock()
        self._last_request_ts: float | None = None

        merged_headers: dict[str, str] = {"User-Agent": DEFAULT_USER_AGENT}
        if headers:
            merged_headers.update(headers)

        client_kwargs: dict[str, Any] = {
            "timeout": httpx.Timeout(timeout),
            "headers": merged_headers,
            "follow_redirects": True,
        }
        if transport is not None:
            client_kwargs["transport"] = transport

        self._client = httpx.Client(**client_kwargs)

    @property
    def timeout(self) -> float:
        """Configured default HTTP timeout in seconds."""
        return self._timeout

    @property
    def max_attempts(self) -> int:
        """Maximum number of request attempts including retries."""
        return self._max_attempts

    @property
    def wait_min(self) -> float:
        """Minimum exponential backoff wait in seconds."""
        return self._wait_min

    @property
    def wait_max(self) -> float:
        """Maximum exponential backoff wait in seconds."""
        return self._wait_max

    @property
    def min_interval_seconds(self) -> float:
        """Minimum pacing interval enforced between outgoing requests."""
        return self._min_interval_seconds

    def close(self) -> None:
        """Close the underlying httpx.Client connection pool."""
        self._client.close()

    def __enter__(self) -> ResilientHttpClient:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def _pace_request(self) -> None:
        if self._min_interval_seconds <= 0:
            return
        with self._pace_lock:
            now = self._clock_fn()
            if self._last_request_ts is not None:
                elapsed = now - self._last_request_ts
                remaining = self._min_interval_seconds - elapsed
                if remaining > 0:
                    self._sleep_fn(remaining)
                    now = self._clock_fn()
            self._last_request_ts = now

    def _make_before_sleep_logger(self, safe_url: str) -> Callable[[RetryCallState], None]:
        def _log_retry(retry_state: RetryCallState) -> None:
            outcome = retry_state.outcome
            exc = outcome.exception() if outcome is not None else None
            status_code: int | None = None
            if isinstance(exc, httpx.HTTPStatusError) and exc.response is not None:
                status_code = exc.response.status_code

            sleep_seconds = (
                round(retry_state.next_action.sleep, 3)
                if retry_state.next_action is not None
                else 0.0
            )
            logger.warning(
                "Retrying HTTP request after transient failure",
                extra={
                    "url": safe_url,
                    "attempt": retry_state.attempt_number,
                    "max_attempts": self._max_attempts,
                    "status_code": status_code,
                    "error_type": type(exc).__name__ if exc is not None else None,
                    "sleep_seconds": sleep_seconds,
                },
            )

        return _log_retry

    def request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float | httpx.Timeout | None = None,
    ) -> httpx.Response:
        """Execute an HTTP request with retry and rate-limit pacing."""
        safe_url = sanitize_url_for_logging(url)
        retrying = Retrying(
            stop=stop_after_attempt(self._max_attempts),
            wait=_build_wait_strategy(self._wait_min, self._wait_max, self._wait_jitter),
            retry=retry_if_exception(is_retryable_exception),
            sleep=self._sleep_fn,
            before_sleep=self._make_before_sleep_logger(safe_url),
            reraise=True,
        )

        request_kwargs: dict[str, Any] = {}
        if params is not None:
            request_kwargs["params"] = params
        if headers is not None:
            request_kwargs["headers"] = headers
        if timeout is not None:
            request_kwargs["timeout"] = timeout

        def _send_once() -> httpx.Response:
            self._pace_request()
            response = self._client.request(method=method, url=url, **request_kwargs)
            response.raise_for_status()
            return response

        return retrying(_send_once)

    def get(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float | httpx.Timeout | None = None,
    ) -> httpx.Response:
        """Execute an HTTP GET request with retry and rate-limit pacing."""
        return self.request("GET", url, params=params, headers=headers, timeout=timeout)

    def get_json(
        self,
        url: str,
        *,
        params: Mapping[str, Any] | None = None,
        headers: Mapping[str, str] | None = None,
        timeout: float | httpx.Timeout | None = None,
    ) -> dict[str, Any]:
        """Execute an HTTP GET request and decode a JSON object response."""
        response = self.get(url, params=params, headers=headers, timeout=timeout)
        payload = response.json()
        if not isinstance(payload, dict):
            safe_url = sanitize_url_for_logging(url)
            raise ValueError(f"Expected JSON object from {safe_url}, got {type(payload).__name__}.")
        return payload
