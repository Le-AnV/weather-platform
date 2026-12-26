"""Shared pytest fixtures for weather_platform unit tests."""

from __future__ import annotations

from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from weather_platform.config import get_settings

CONFIG_ENV_VARS: tuple[str, ...] = (
    "POSTGRES_USER",
    "POSTGRES_PASSWORD",
    "POSTGRES_DB",
    "POSTGRES_HOST",
    "POSTGRES_PORT",
    "AIRFLOW_DB_NAME",
    "DB_USER",
    "DB_PASSWORD",
    "DB_NAME",
    "DB_HOST",
    "DB_PORT",
    "S3_ENDPOINT_URL",
    "S3_ACCESS_KEY",
    "S3_SECRET_KEY",
    "S3_REGION",
    "S3_BUCKET_BRONZE",
    "S3_BUCKET_SILVER",
    "S3_BUCKET_QUARANTINE",
    "OPEN_METEO_WEATHER_URL",
    "OPEN_METEO_FORECAST_URL",
    "OPEN_METEO_AIR_QUALITY_URL",
    "VISUALCROSSING_API_KEY",
    "VISUALCROSSING_BASE_URL",
    "LOG_LEVEL",
    "LOCATIONS_CONFIG_PATH",
)


@pytest.fixture(autouse=True)
def _reset_settings_cache() -> Iterator[None]:
    """Ensure cached Settings never leaks between tests."""
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture
def clean_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Clear all platform environment variables and isolate cwd from local .env files."""
    for var in CONFIG_ENV_VARS:
        monkeypatch.delenv(var, raising=False)
    monkeypatch.chdir(tmp_path)
    return tmp_path


@pytest.fixture
def sample_visual_crossing_payload() -> dict[str, Any]:
    """Return a realistic Visual Crossing Timeline API response payload."""
    return {
        "queryCost": 1,
        "latitude": 10.7769,
        "longitude": 106.7009,
        "resolvedAddress": "Ho Chi Minh City, Vietnam",
        "address": "Ho Chi Minh",
        "timezone": "Asia/Ho_Chi_Minh",
        "tzoffset": 7.0,
        "days": [
            {
                "datetime": "2026-04-19",
                "tempmax": 35.2,
                "tempmin": 26.1,
                "temp": 30.5,
                "feelslikemax": 40.0,
                "feelslikemin": 27.5,
                "feelslike": 34.1,
                "dew": 24.3,
                "humidity": 73.0,
                "precip": 2.4,
                "precipprob": 60.0,
                "precipcover": 16.67,
                "snow": 0.0,
                "snowdepth": 0.0,
                "windgust": 24.5,
                "windspeed": 11.8,
                "winddir": 185.0,
                "pressure": 1009.4,
                "cloudcover": 52.0,
                "visibility": 10.0,
                "solarradiation": 215.3,
                "solarenergy": 18.6,
                "uvindex": 9.0,
                "severerisk": 15.0,
                "sunrise": "05:42:10",
                "sunset": "2026-04-19T18:05:30+07:00",
                "moonphase": 0.25,
                "conditions": "Rain,   Partially cloudy",
                "description": "  Partly cloudy with afternoon showers. ",
                "icon": "rain ",
                "hours": [
                    {
                        "datetime": "03:00:00",
                        "temp": 26.5,
                        "feelslike": 28.0,
                        "humidity": 84.0,
                        "dew": 23.5,
                        "precip": 0.0,
                        "precipprob": 10.0,
                        "snow": None,
                        "snowdepth": "",
                        "windgust": "nan",
                        "windspeed": 7.2,
                        "winddir": 170.0,
                        "pressure": 1010.1,
                        "visibility": 10.0,
                        "cloudcover": 35.0,
                        "solarradiation": 0.0,
                        "solarenergy": 0.0,
                        "uvindex": 0.0,
                        "severerisk": 10.0,
                        "conditions": "Partially cloudy",
                        "icon": "partly-cloudy-night",
                    },
                    {
                        "datetime": "14:00:00",
                        "temp": 34.8,
                        "feelslike": 39.2,
                        "humidity": 65.0,
                        "dew": 25.0,
                        "precip": 1.8,
                        "precipprob": 70.0,
                        "windspeed": 14.0,
                        "conditions": "Rain, Overcast",
                        "icon": "rain",
                    },
                ],
            }
        ],
    }
