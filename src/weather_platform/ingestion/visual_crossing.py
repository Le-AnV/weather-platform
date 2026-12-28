"""Optional Visual Crossing Timeline API extractor for cross-source reconciliation."""

from __future__ import annotations

import time
from datetime import date
from typing import Any

from weather_platform.config import ExternalAPISettings, Settings, get_settings
from weather_platform.ingestion.http_client import ResilientHttpClient
from weather_platform.locations import Location
from weather_platform.logging import get_logger

logger = get_logger(__name__)

VISUAL_CROSSING_SOURCE = "visual_crossing"


class VisualCrossingNotConfiguredError(RuntimeError):
    """Raised when Visual Crossing extraction is invoked without an API key."""


def _resolve_api_settings(
    settings: Settings | ExternalAPISettings | None,
) -> ExternalAPISettings:
    if settings is None:
        return get_settings().external_apis
    if isinstance(settings, Settings):
        return settings.external_apis
    return settings


class VisualCrossingClient:
    """Client for the Visual Crossing Timeline REST API.

    API keys are passed exclusively in request query parameters and are never
    written to structured logs or Bronze metadata envelopes.
    """

    def __init__(
        self,
        http_client: ResilientHttpClient | None = None,
        settings: Settings | ExternalAPISettings | None = None,
    ) -> None:
        self._owns_http_client = http_client is None
        self._http_client = http_client if http_client is not None else ResilientHttpClient()
        self._settings = _resolve_api_settings(settings)

    @property
    def http_client(self) -> ResilientHttpClient:
        """Return the underlying ResilientHttpClient."""
        return self._http_client

    @property
    def settings(self) -> ExternalAPISettings:
        """Return the resolved ExternalAPISettings."""
        return self._settings

    @property
    def base_url(self) -> str:
        """Return the Visual Crossing Timeline base URL without trailing slash."""
        return self._settings.visualcrossing_base_url.rstrip("/")

    @property
    def is_configured(self) -> bool:
        """Return True when a non-empty VISUALCROSSING_API_KEY is configured."""
        api_key = self._settings.visualcrossing_api_key
        return bool(api_key and api_key.strip())

    def close(self) -> None:
        """Close the HTTP client if owned by this instance."""
        if self._owns_http_client:
            self._http_client.close()

    def __enter__(self) -> VisualCrossingClient:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    def build_endpoint_url(
        self,
        location: Location,
        start_date: date,
        end_date: date,
    ) -> str:
        """Build the credential-free Visual Crossing endpoint URL for a date range."""
        if start_date > end_date:
            raise ValueError(
                f"start_date ({start_date.isoformat()}) must be <= end_date "
                f"({end_date.isoformat()})."
            )
        return (
            f"{self.base_url}/{location.latitude},{location.longitude}/"
            f"{start_date.isoformat()}/{end_date.isoformat()}"
        )

    def fetch_weather(
        self,
        location: Location,
        start_date: date,
        end_date: date,
    ) -> dict[str, Any]:
        """Fetch Visual Crossing timeline weather data, raising if API key is missing."""
        endpoint_url = self.build_endpoint_url(location, start_date, end_date)
        if not self.is_configured:
            raise VisualCrossingNotConfiguredError(
                "VISUALCROSSING_API_KEY is not configured; cannot fetch Visual Crossing weather."
            )

        api_key = self._settings.visualcrossing_api_key
        assert api_key is not None  # Guarded by is_configured

        params: dict[str, Any] = {
            "unitGroup": "metric",
            "include": "days,hours",
            "contentType": "json",
            "key": api_key.strip(),
        }

        started = time.monotonic()
        payload = self._http_client.get_json(endpoint_url, params=params)
        duration_ms = int((time.monotonic() - started) * 1000)

        logger.info(
            "Fetched Visual Crossing weather payload",
            extra={
                "source": VISUAL_CROSSING_SOURCE,
                "dataset_source": "visual_crossing_weather",
                "location_slug": location.slug,
                "start_date": start_date.isoformat(),
                "end_date": end_date.isoformat(),
                "endpoint_url": endpoint_url,
                "duration_ms": duration_ms,
            },
        )
        return payload

    def fetch_weather_if_configured(
        self,
        location: Location,
        start_date: date,
        end_date: date,
    ) -> dict[str, Any] | None:
        """Fetch Visual Crossing weather data, or log a warning and return None if unconfigured."""
        self.build_endpoint_url(location, start_date, end_date)
        if not self.is_configured:
            logger.warning(
                "Skipping Visual Crossing fetch because VISUALCROSSING_API_KEY is not configured",
                extra={
                    "source": VISUAL_CROSSING_SOURCE,
                    "dataset_source": "visual_crossing_weather",
                    "location_slug": location.slug,
                    "start_date": start_date.isoformat(),
                    "end_date": end_date.isoformat(),
                },
            )
            return None

        return self.fetch_weather(location, start_date, end_date)
