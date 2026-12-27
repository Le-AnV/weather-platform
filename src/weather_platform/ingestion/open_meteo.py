"""Open-Meteo HTTP extractors for historical weather, 7-day forecast, and air quality."""

from __future__ import annotations

import calendar
import time
from datetime import date, timedelta
from typing import Any

from weather_platform.config import ExternalAPISettings, Settings, get_settings
from weather_platform.ingestion.http_client import ResilientHttpClient
from weather_platform.locations import Location
from weather_platform.logging import get_logger

logger = get_logger(__name__)

OPEN_METEO_SOURCE = "open_meteo"

OPEN_METEO_HISTORICAL_DAILY_VARS: tuple[str, ...] = (
    "weather_code",
    "temperature_2m_max",
    "temperature_2m_min",
    "temperature_2m_mean",
    "apparent_temperature_max",
    "apparent_temperature_min",
    "apparent_temperature_mean",
    "sunrise",
    "sunset",
    "daylight_duration",
    "sunshine_duration",
    "uv_index_max",
    "precipitation_sum",
    "rain_sum",
    "snowfall_sum",
    "precipitation_hours",
    "wind_speed_10m_max",
    "wind_gusts_10m_max",
    "wind_direction_10m_dominant",
    "shortwave_radiation_sum",
)

OPEN_METEO_HISTORICAL_HOURLY_VARS: tuple[str, ...] = (
    "temperature_2m",
    "relative_humidity_2m",
    "dew_point_2m",
    "apparent_temperature",
    "precipitation",
    "rain",
    "snowfall",
    "snow_depth",
    "weather_code",
    "pressure_msl",
    "surface_pressure",
    "cloud_cover",
    "wind_speed_10m",
    "wind_direction_10m",
    "wind_gusts_10m",
    "shortwave_radiation",
)

OPEN_METEO_FORECAST_HOURLY_VARS: tuple[str, ...] = (
    "temperature_2m",
    "relative_humidity_2m",
    "apparent_temperature",
    "precipitation_probability",
    "precipitation",
    "rain",
    "weather_code",
    "pressure_msl",
    "cloud_cover",
    "wind_speed_10m",
    "wind_direction_10m",
)

OPEN_METEO_AIR_QUALITY_HOURLY_VARS: tuple[str, ...] = (
    "pm2_5",
    "pm10",
    "carbon_monoxide",
    "nitrogen_dioxide",
    "sulphur_dioxide",
    "ozone",
    "uv_index",
    "us_aqi",
    "european_aqi",
)


class OpenMeteoAPIError(RuntimeError):
    """Raised when Open-Meteo returns an explicit error payload."""


def _resolve_api_settings(
    settings: Settings | ExternalAPISettings | None,
) -> ExternalAPISettings:
    if settings is None:
        return get_settings().external_apis
    if isinstance(settings, Settings):
        return settings.external_apis
    return settings


def _validate_date_range(start_date: date, end_date: date) -> None:
    if start_date > end_date:
        raise ValueError(
            f"start_date ({start_date.isoformat()}) must be <= end_date ({end_date.isoformat()})."
        )


def chunk_date_range(
    start_date: date,
    end_date: date,
    max_days: int = 31,
    *,
    align_month: bool = True,
) -> list[tuple[date, date]]:
    """Split an inclusive ``[start_date, end_date]`` interval into safe backfill chunks.

    When ``align_month=True`` and ``max_days <= 31``, chunks never cross calendar month
    boundaries so each Bronze chunk maps cleanly to a single Silver ``year/month``
    partition while still respecting ``max_days``.
    """
    _validate_date_range(start_date, end_date)
    if max_days < 1:
        raise ValueError(f"max_days must be >= 1, got {max_days}.")

    chunks: list[tuple[date, date]] = []
    cursor = start_date
    use_month_boundary = align_month and max_days <= 31

    while cursor <= end_date:
        window_end = cursor + timedelta(days=max_days - 1)
        if use_month_boundary:
            last_day_of_month = calendar.monthrange(cursor.year, cursor.month)[1]
            month_end = date(cursor.year, cursor.month, last_day_of_month)
            chunk_end = min(end_date, window_end, month_end)
        else:
            chunk_end = min(end_date, window_end)

        chunks.append((cursor, chunk_end))
        cursor = chunk_end + timedelta(days=1)

    return chunks


class OpenMeteoClient:
    """Client for Open-Meteo Historical Archive, Forecast, and Air Quality APIs."""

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
    def weather_url(self) -> str:
        """Configured Open-Meteo historical weather archive endpoint URL."""
        return self._settings.open_meteo_weather_url

    @property
    def forecast_url(self) -> str:
        """Configured Open-Meteo forecast endpoint URL."""
        return self._settings.open_meteo_forecast_url

    @property
    def air_quality_url(self) -> str:
        """Configured Open-Meteo air quality endpoint URL."""
        return self._settings.open_meteo_air_quality_url

    def close(self) -> None:
        """Close the HTTP client if owned by this instance."""
        if self._owns_http_client:
            self._http_client.close()

    def __enter__(self) -> OpenMeteoClient:
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self.close()

    @staticmethod
    def _check_error_payload(payload: dict[str, Any], endpoint_name: str) -> dict[str, Any]:
        if payload.get("error") is True:
            reason = str(payload.get("reason", "Unknown Open-Meteo API error"))
            raise OpenMeteoAPIError(f"Open-Meteo {endpoint_name} API error: {reason}")
        return payload

    def fetch_historical_weather(
        self,
        location: Location,
        start_date: date,
        end_date: date,
    ) -> dict[str, Any]:
        """Fetch historical daily and hourly weather data from Open-Meteo Archive API."""
        _validate_date_range(start_date, end_date)

        params: dict[str, Any] = {
            "latitude": location.latitude,
            "longitude": location.longitude,
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "timezone": location.timezone,
            "temperature_unit": "celsius",
            "wind_speed_unit": "kmh",
            "precipitation_unit": "mm",
            "daily": ",".join(OPEN_METEO_HISTORICAL_DAILY_VARS),
            "hourly": ",".join(OPEN_METEO_HISTORICAL_HOURLY_VARS),
        }

        started = time.monotonic()
        payload = self._http_client.get_json(self.weather_url, params=params)
        self._check_error_payload(payload, "historical_weather")
        duration_ms = int((time.monotonic() - started) * 1000)

        logger.info(
            "Fetched Open-Meteo historical weather payload",
            extra={
                "source": OPEN_METEO_SOURCE,
                "dataset_source": "open_meteo_weather",
                "location_slug": location.slug,
                "start_date": start_date.isoformat(),
                "end_date": end_date.isoformat(),
                "duration_ms": duration_ms,
            },
        )
        return payload

    def fetch_forecast(
        self,
        location: Location,
        forecast_days: int = 7,
    ) -> dict[str, Any]:
        """Fetch multi-day hourly weather forecast data from Open-Meteo Forecast API."""
        if not 1 <= forecast_days <= 16:
            raise ValueError(f"forecast_days must be between 1 and 16, got {forecast_days}.")

        params: dict[str, Any] = {
            "latitude": location.latitude,
            "longitude": location.longitude,
            "forecast_days": forecast_days,
            "timezone": location.timezone,
            "temperature_unit": "celsius",
            "wind_speed_unit": "kmh",
            "precipitation_unit": "mm",
            "hourly": ",".join(OPEN_METEO_FORECAST_HOURLY_VARS),
        }

        started = time.monotonic()
        payload = self._http_client.get_json(self.forecast_url, params=params)
        self._check_error_payload(payload, "forecast")
        duration_ms = int((time.monotonic() - started) * 1000)

        logger.info(
            "Fetched Open-Meteo forecast payload",
            extra={
                "source": OPEN_METEO_SOURCE,
                "dataset_source": "open_meteo_forecast",
                "location_slug": location.slug,
                "forecast_days": forecast_days,
                "duration_ms": duration_ms,
            },
        )
        return payload

    def fetch_air_quality(
        self,
        location: Location,
        start_date: date,
        end_date: date,
    ) -> dict[str, Any]:
        """Fetch hourly air quality and UV data from Open-Meteo Air Quality API."""
        _validate_date_range(start_date, end_date)

        params: dict[str, Any] = {
            "latitude": location.latitude,
            "longitude": location.longitude,
            "start_date": start_date.isoformat(),
            "end_date": end_date.isoformat(),
            "timezone": location.timezone,
            "hourly": ",".join(OPEN_METEO_AIR_QUALITY_HOURLY_VARS),
        }

        started = time.monotonic()
        payload = self._http_client.get_json(self.air_quality_url, params=params)
        self._check_error_payload(payload, "air_quality")
        duration_ms = int((time.monotonic() - started) * 1000)

        logger.info(
            "Fetched Open-Meteo air quality payload",
            extra={
                "source": OPEN_METEO_SOURCE,
                "dataset_source": "open_meteo_air_quality",
                "location_slug": location.slug,
                "start_date": start_date.isoformat(),
                "end_date": end_date.isoformat(),
                "duration_ms": duration_ms,
            },
        )
        return payload
