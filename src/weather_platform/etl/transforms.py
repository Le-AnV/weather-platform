"""Pure Polars Bronze-to-Silver transformers with IANA timezone normalization."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, date, datetime
from typing import Any
from zoneinfo import ZoneInfo

import polars as pl

from weather_platform.contracts.validators import unwrap_bronze_payload
from weather_platform.etl.normalizers import (
    normalize_time_only,
    parse_visual_crossing_payload,
    safe_float,
)
from weather_platform.locations import Location

WMO_WEATHER_CODE_MAP: dict[int, tuple[str, str]] = {
    0: ("Clear sky", "clear-day"),
    1: ("Mainly clear", "partly-cloudy-day"),
    2: ("Partly cloudy", "partly-cloudy-day"),
    3: ("Overcast", "cloudy"),
    45: ("Fog", "fog"),
    48: ("Depositing rime fog", "fog"),
    51: ("Light drizzle", "rain"),
    53: ("Moderate drizzle", "rain"),
    55: ("Dense drizzle", "rain"),
    56: ("Light freezing drizzle", "sleet"),
    57: ("Dense freezing drizzle", "sleet"),
    61: ("Slight rain", "rain"),
    63: ("Moderate rain", "rain"),
    65: ("Heavy rain", "rain"),
    66: ("Light freezing rain", "sleet"),
    67: ("Heavy freezing rain", "sleet"),
    71: ("Slight snow fall", "snow"),
    73: ("Moderate snow fall", "snow"),
    75: ("Heavy snow fall", "snow"),
    77: ("Snow grains", "snow"),
    80: ("Slight rain showers", "showers-day"),
    81: ("Moderate rain showers", "showers-day"),
    82: ("Violent rain showers", "showers-day"),
    85: ("Slight snow showers", "snow-showers-day"),
    86: ("Heavy snow showers", "snow-showers-day"),
    95: ("Thunderstorm", "thunder-rain"),
    96: ("Thunderstorm with slight hail", "thunder-rain"),
    99: ("Thunderstorm with heavy hail", "thunder-rain"),
}

WEATHER_DAILY_SCHEMA: dict[str, pl.DataType] = {
    "source": pl.String,
    "location_slug": pl.String,
    "obs_date": pl.Date,
    "conditions": pl.String,
    "icon": pl.String,
    "description": pl.String,
    "weather_code": pl.Int16,
    "tempmax": pl.Float64,
    "tempmin": pl.Float64,
    "temp": pl.Float64,
    "feelslikemax": pl.Float64,
    "feelslikemin": pl.Float64,
    "feelslike": pl.Float64,
    "dew": pl.Float64,
    "humidity": pl.Float64,
    "precip": pl.Float64,
    "precipprob": pl.Float64,
    "precipcover": pl.Float64,
    "rain": pl.Float64,
    "snow": pl.Float64,
    "snowdepth": pl.Float64,
    "windgust": pl.Float64,
    "windspeed": pl.Float64,
    "winddir": pl.Float64,
    "pressure": pl.Float64,
    "cloudcover": pl.Float64,
    "visibility": pl.Float64,
    "solarradiation": pl.Float64,
    "solarenergy": pl.Float64,
    "uvindex": pl.Float64,
    "severerisk": pl.Float64,
    "sunrise": pl.Time,
    "sunset": pl.Time,
    "sunshine_duration": pl.Float64,
    "daylight_duration": pl.Float64,
    "moonphase": pl.Float64,
    "ingested_at": pl.Datetime("us", "UTC"),
}

WEATHER_HOURLY_SCHEMA: dict[str, pl.DataType] = {
    "source": pl.String,
    "location_slug": pl.String,
    "obs_timestamp_utc": pl.Datetime("us", "UTC"),
    "obs_date": pl.Date,
    "obs_hour": pl.Int16,
    "conditions": pl.String,
    "icon": pl.String,
    "weather_code": pl.Int16,
    "temp": pl.Float64,
    "feelslike": pl.Float64,
    "humidity": pl.Float64,
    "dew": pl.Float64,
    "precip": pl.Float64,
    "precipprob": pl.Float64,
    "rain": pl.Float64,
    "snow": pl.Float64,
    "snowdepth": pl.Float64,
    "windgust": pl.Float64,
    "windspeed": pl.Float64,
    "winddir": pl.Float64,
    "pressure": pl.Float64,
    "surface_pressure": pl.Float64,
    "visibility": pl.Float64,
    "cloudcover": pl.Float64,
    "solarradiation": pl.Float64,
    "solarenergy": pl.Float64,
    "uvindex": pl.Float64,
    "severerisk": pl.Float64,
    "ingested_at": pl.Datetime("us", "UTC"),
}

AIR_QUALITY_HOURLY_SCHEMA: dict[str, pl.DataType] = {
    "source": pl.String,
    "location_slug": pl.String,
    "obs_timestamp_utc": pl.Datetime("us", "UTC"),
    "obs_date": pl.Date,
    "obs_hour": pl.Int16,
    "pm2_5": pl.Float64,
    "pm10": pl.Float64,
    "carbon_monoxide": pl.Float64,
    "nitrogen_dioxide": pl.Float64,
    "sulphur_dioxide": pl.Float64,
    "ozone": pl.Float64,
    "uv_index": pl.Float64,
    "us_aqi": pl.Float64,
    "european_aqi": pl.Float64,
    "ingested_at": pl.Datetime("us", "UTC"),
}

WEATHER_FORECAST_HOURLY_SCHEMA: dict[str, pl.DataType] = {
    "source": pl.String,
    "location_slug": pl.String,
    "forecast_issued_date": pl.Date,
    "target_timestamp_utc": pl.Datetime("us", "UTC"),
    "lead_hours": pl.Int16,
    "temp": pl.Float64,
    "feelslike": pl.Float64,
    "humidity": pl.Float64,
    "precip": pl.Float64,
    "precipprob": pl.Float64,
    "rain": pl.Float64,
    "windspeed": pl.Float64,
    "winddir": pl.Float64,
    "cloudcover": pl.Float64,
    "pressure": pl.Float64,
    "conditions": pl.String,
    "weather_code": pl.Int16,
    "ingested_at": pl.Datetime("us", "UTC"),
}


def map_wmo_weather_code(code: int | None) -> tuple[str | None, str | None]:
    """Map an integer WMO 4677 weather code (0-99) to ``(conditions, icon)``."""
    if code is None or isinstance(code, bool):
        return None, None
    numeric = int(code)
    if numeric in WMO_WEATHER_CODE_MAP:
        return WMO_WEATHER_CODE_MAP[numeric]
    if 0 <= numeric <= 99:
        return (f"WMO code {numeric}", "cloudy")
    return None, None


def _normalize_ingested_at(ingested_at: datetime | None) -> datetime:
    if ingested_at is None:
        return datetime.now(UTC)
    if ingested_at.tzinfo is None:
        return ingested_at.replace(tzinfo=UTC)
    return ingested_at.astimezone(UTC)


def _extract_float_list(section: dict[str, Any], key: str, length: int) -> list[float | None]:
    values = section.get(key)
    if not isinstance(values, Sequence) or isinstance(values, (str, bytes)):
        return [None] * length
    return [safe_float(v) for v in values[:length]]


def _extract_int_list(section: dict[str, Any], key: str, length: int) -> list[int | None]:
    values = section.get(key)
    if not isinstance(values, Sequence) or isinstance(values, (str, bytes)):
        return [None] * length
    result: list[int | None] = []
    for raw in values[:length]:
        if raw is None or isinstance(raw, bool):
            result.append(None)
        else:
            parsed = safe_float(raw)
            result.append(int(round(parsed)) if parsed is not None else None)
    return result


def _extract_normalized_times(section: dict[str, Any], key: str, length: int) -> list[str | None]:
    values = section.get(key)
    if not isinstance(values, Sequence) or isinstance(values, (str, bytes)):
        return [None] * length
    return [normalize_time_only(v) for v in values[:length]]


def _wmo_conditions_and_icons(
    codes: Sequence[int | None],
) -> tuple[list[str | None], list[str | None]]:
    conditions: list[str | None] = []
    icons: list[str | None] = []
    for code in codes:
        cond, icon = map_wmo_weather_code(code)
        conditions.append(cond)
        icons.append(icon)
    return conditions, icons


def _parse_local_datetime_expr(col_name: str) -> pl.Expr:
    return pl.coalesce(
        pl.col(col_name).str.to_datetime("%Y-%m-%dT%H:%M", time_unit="us", strict=False),
        pl.col(col_name).str.to_datetime("%Y-%m-%dT%H:%M:%S", time_unit="us", strict=False),
    )


def _build_local_time_columns(
    raw_times: Sequence[str],
    timezone_name: str,
) -> pl.DataFrame:
    return (
        pl.DataFrame({"_raw_time": pl.Series("_raw_time", list(raw_times), dtype=pl.String)})
        .with_columns(_parse_local_datetime_expr("_raw_time").alias("_local_dt"))
        .with_columns(
            pl.col("_local_dt").dt.date().alias("obs_date"),
            pl.col("_local_dt").dt.hour().cast(pl.Int16).alias("obs_hour"),
            pl.col("_local_dt")
            .dt.replace_time_zone(timezone_name)
            .dt.convert_time_zone("UTC")
            .alias("obs_timestamp_utc"),
        )
        .select("obs_timestamp_utc", "obs_date", "obs_hour")
    )


def _transform_open_meteo_daily(
    daily: dict[str, Any],
    location: Location,
    ingested_utc: datetime,
) -> pl.DataFrame:
    raw_dates = daily.get("time")
    if not isinstance(raw_dates, list) or not raw_dates:
        return pl.DataFrame(schema=WEATHER_DAILY_SCHEMA)

    n = len(raw_dates)
    weather_codes = _extract_int_list(daily, "weather_code", n)
    conditions, icons = _wmo_conditions_and_icons(weather_codes)
    precip_hours = _extract_float_list(daily, "precipitation_hours", n)
    precipcover = [
        round((hrs / 24.0) * 100.0, 2) if hrs is not None else None for hrs in precip_hours
    ]
    sunrise_strs = _extract_normalized_times(daily, "sunrise", n)
    sunset_strs = _extract_normalized_times(daily, "sunset", n)

    df = pl.DataFrame(
        {
            "source": pl.Series("source", ["open_meteo"] * n, dtype=pl.String),
            "location_slug": pl.Series("location_slug", [location.slug] * n, dtype=pl.String),
            "_obs_date_str": pl.Series("_obs_date_str", raw_dates, dtype=pl.String),
            "conditions": pl.Series("conditions", conditions, dtype=pl.String),
            "icon": pl.Series("icon", icons, dtype=pl.String),
            "description": pl.Series("description", [None] * n, dtype=pl.String),
            "weather_code": pl.Series("weather_code", weather_codes, dtype=pl.Int16),
            "tempmax": pl.Series(
                "tempmax", _extract_float_list(daily, "temperature_2m_max", n), dtype=pl.Float64
            ),
            "tempmin": pl.Series(
                "tempmin", _extract_float_list(daily, "temperature_2m_min", n), dtype=pl.Float64
            ),
            "temp": pl.Series(
                "temp", _extract_float_list(daily, "temperature_2m_mean", n), dtype=pl.Float64
            ),
            "feelslikemax": pl.Series(
                "feelslikemax",
                _extract_float_list(daily, "apparent_temperature_max", n),
                dtype=pl.Float64,
            ),
            "feelslikemin": pl.Series(
                "feelslikemin",
                _extract_float_list(daily, "apparent_temperature_min", n),
                dtype=pl.Float64,
            ),
            "feelslike": pl.Series(
                "feelslike",
                _extract_float_list(daily, "apparent_temperature_mean", n),
                dtype=pl.Float64,
            ),
            "dew": pl.Series("dew", [None] * n, dtype=pl.Float64),
            "humidity": pl.Series("humidity", [None] * n, dtype=pl.Float64),
            "precip": pl.Series(
                "precip", _extract_float_list(daily, "precipitation_sum", n), dtype=pl.Float64
            ),
            "precipprob": pl.Series("precipprob", [None] * n, dtype=pl.Float64),
            "precipcover": pl.Series("precipcover", precipcover, dtype=pl.Float64),
            "rain": pl.Series("rain", _extract_float_list(daily, "rain_sum", n), dtype=pl.Float64),
            "snow": pl.Series(
                "snow", _extract_float_list(daily, "snowfall_sum", n), dtype=pl.Float64
            ),
            "snowdepth": pl.Series("snowdepth", [None] * n, dtype=pl.Float64),
            "windgust": pl.Series(
                "windgust", _extract_float_list(daily, "wind_gusts_10m_max", n), dtype=pl.Float64
            ),
            "windspeed": pl.Series(
                "windspeed", _extract_float_list(daily, "wind_speed_10m_max", n), dtype=pl.Float64
            ),
            "winddir": pl.Series(
                "winddir",
                _extract_float_list(daily, "wind_direction_10m_dominant", n),
                dtype=pl.Float64,
            ),
            "pressure": pl.Series("pressure", [None] * n, dtype=pl.Float64),
            "cloudcover": pl.Series("cloudcover", [None] * n, dtype=pl.Float64),
            "visibility": pl.Series("visibility", [None] * n, dtype=pl.Float64),
            "solarradiation": pl.Series("solarradiation", [None] * n, dtype=pl.Float64),
            "solarenergy": pl.Series(
                "solarenergy",
                _extract_float_list(daily, "shortwave_radiation_sum", n),
                dtype=pl.Float64,
            ),
            "uvindex": pl.Series(
                "uvindex", _extract_float_list(daily, "uv_index_max", n), dtype=pl.Float64
            ),
            "severerisk": pl.Series("severerisk", [None] * n, dtype=pl.Float64),
            "_sunrise_str": pl.Series("_sunrise_str", sunrise_strs, dtype=pl.String),
            "_sunset_str": pl.Series("_sunset_str", sunset_strs, dtype=pl.String),
            "sunshine_duration": pl.Series(
                "sunshine_duration",
                _extract_float_list(daily, "sunshine_duration", n),
                dtype=pl.Float64,
            ),
            "daylight_duration": pl.Series(
                "daylight_duration",
                _extract_float_list(daily, "daylight_duration", n),
                dtype=pl.Float64,
            ),
            "moonphase": pl.Series("moonphase", [None] * n, dtype=pl.Float64),
            "ingested_at": pl.Series(
                "ingested_at", [ingested_utc] * n, dtype=pl.Datetime("us", "UTC")
            ),
        }
    )

    return df.with_columns(
        pl.col("_obs_date_str").str.slice(0, 10).str.to_date("%Y-%m-%d").alias("obs_date"),
        pl.col("_sunrise_str").str.to_time("%H:%M:%S", strict=False).alias("sunrise"),
        pl.col("_sunset_str").str.to_time("%H:%M:%S", strict=False).alias("sunset"),
    ).select(list(WEATHER_DAILY_SCHEMA.keys()))


def _transform_open_meteo_hourly(
    hourly: dict[str, Any],
    location: Location,
    ingested_utc: datetime,
) -> pl.DataFrame:
    raw_times = hourly.get("time")
    if not isinstance(raw_times, list) or not raw_times:
        return pl.DataFrame(schema=WEATHER_HOURLY_SCHEMA)

    n = len(raw_times)
    time_df = _build_local_time_columns(raw_times, location.timezone)
    weather_codes = _extract_int_list(hourly, "weather_code", n)
    conditions, icons = _wmo_conditions_and_icons(weather_codes)

    df = pl.DataFrame(
        {
            "source": pl.Series("source", ["open_meteo"] * n, dtype=pl.String),
            "location_slug": pl.Series("location_slug", [location.slug] * n, dtype=pl.String),
            "obs_timestamp_utc": time_df["obs_timestamp_utc"],
            "obs_date": time_df["obs_date"],
            "obs_hour": time_df["obs_hour"],
            "conditions": pl.Series("conditions", conditions, dtype=pl.String),
            "icon": pl.Series("icon", icons, dtype=pl.String),
            "weather_code": pl.Series("weather_code", weather_codes, dtype=pl.Int16),
            "temp": pl.Series(
                "temp", _extract_float_list(hourly, "temperature_2m", n), dtype=pl.Float64
            ),
            "feelslike": pl.Series(
                "feelslike",
                _extract_float_list(hourly, "apparent_temperature", n),
                dtype=pl.Float64,
            ),
            "humidity": pl.Series(
                "humidity",
                _extract_float_list(hourly, "relative_humidity_2m", n),
                dtype=pl.Float64,
            ),
            "dew": pl.Series(
                "dew", _extract_float_list(hourly, "dew_point_2m", n), dtype=pl.Float64
            ),
            "precip": pl.Series(
                "precip", _extract_float_list(hourly, "precipitation", n), dtype=pl.Float64
            ),
            "precipprob": pl.Series("precipprob", [None] * n, dtype=pl.Float64),
            "rain": pl.Series("rain", _extract_float_list(hourly, "rain", n), dtype=pl.Float64),
            "snow": pl.Series("snow", _extract_float_list(hourly, "snowfall", n), dtype=pl.Float64),
            "snowdepth": pl.Series(
                "snowdepth", _extract_float_list(hourly, "snow_depth", n), dtype=pl.Float64
            ),
            "windgust": pl.Series(
                "windgust", _extract_float_list(hourly, "wind_gusts_10m", n), dtype=pl.Float64
            ),
            "windspeed": pl.Series(
                "windspeed", _extract_float_list(hourly, "wind_speed_10m", n), dtype=pl.Float64
            ),
            "winddir": pl.Series(
                "winddir", _extract_float_list(hourly, "wind_direction_10m", n), dtype=pl.Float64
            ),
            "pressure": pl.Series(
                "pressure", _extract_float_list(hourly, "pressure_msl", n), dtype=pl.Float64
            ),
            "surface_pressure": pl.Series(
                "surface_pressure",
                _extract_float_list(hourly, "surface_pressure", n),
                dtype=pl.Float64,
            ),
            "visibility": pl.Series("visibility", [None] * n, dtype=pl.Float64),
            "cloudcover": pl.Series(
                "cloudcover", _extract_float_list(hourly, "cloud_cover", n), dtype=pl.Float64
            ),
            "solarradiation": pl.Series(
                "solarradiation",
                _extract_float_list(hourly, "shortwave_radiation", n),
                dtype=pl.Float64,
            ),
            "solarenergy": pl.Series("solarenergy", [None] * n, dtype=pl.Float64),
            "uvindex": pl.Series("uvindex", [None] * n, dtype=pl.Float64),
            "severerisk": pl.Series("severerisk", [None] * n, dtype=pl.Float64),
            "ingested_at": pl.Series(
                "ingested_at", [ingested_utc] * n, dtype=pl.Datetime("us", "UTC")
            ),
        }
    )
    return df.select(list(WEATHER_HOURLY_SCHEMA.keys()))


def transform_open_meteo_weather(
    payload: dict[str, Any],
    location: Location,
    *,
    ingested_at: datetime | None = None,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Transform an Open-Meteo Archive payload into ``(weather_daily, weather_hourly)`` DataFrames.

    Accepts either a raw Open-Meteo JSON dict or a Bronze ``{"_metadata", "payload"}`` envelope.
    """
    raw_payload, _meta = unwrap_bronze_payload(payload)
    ingested_utc = _normalize_ingested_at(ingested_at)

    daily_section = raw_payload.get("daily")
    hourly_section = raw_payload.get("hourly")

    daily_df = (
        _transform_open_meteo_daily(daily_section, location, ingested_utc)
        if isinstance(daily_section, dict)
        else pl.DataFrame(schema=WEATHER_DAILY_SCHEMA)
    )
    hourly_df = (
        _transform_open_meteo_hourly(hourly_section, location, ingested_utc)
        if isinstance(hourly_section, dict)
        else pl.DataFrame(schema=WEATHER_HOURLY_SCHEMA)
    )
    return daily_df, hourly_df


def transform_open_meteo_air_quality(
    payload: dict[str, Any],
    location: Location,
    *,
    ingested_at: datetime | None = None,
) -> pl.DataFrame:
    """Transform an Open-Meteo Air Quality payload into ``air_quality_hourly``."""
    raw_payload, _meta = unwrap_bronze_payload(payload)
    ingested_utc = _normalize_ingested_at(ingested_at)

    hourly = raw_payload.get("hourly")
    if not isinstance(hourly, dict):
        return pl.DataFrame(schema=AIR_QUALITY_HOURLY_SCHEMA)

    raw_times = hourly.get("time")
    if not isinstance(raw_times, list) or not raw_times:
        return pl.DataFrame(schema=AIR_QUALITY_HOURLY_SCHEMA)

    n = len(raw_times)
    time_df = _build_local_time_columns(raw_times, location.timezone)

    df = pl.DataFrame(
        {
            "source": pl.Series("source", ["open_meteo"] * n, dtype=pl.String),
            "location_slug": pl.Series("location_slug", [location.slug] * n, dtype=pl.String),
            "obs_timestamp_utc": time_df["obs_timestamp_utc"],
            "obs_date": time_df["obs_date"],
            "obs_hour": time_df["obs_hour"],
            "pm2_5": pl.Series("pm2_5", _extract_float_list(hourly, "pm2_5", n), dtype=pl.Float64),
            "pm10": pl.Series("pm10", _extract_float_list(hourly, "pm10", n), dtype=pl.Float64),
            "carbon_monoxide": pl.Series(
                "carbon_monoxide",
                _extract_float_list(hourly, "carbon_monoxide", n),
                dtype=pl.Float64,
            ),
            "nitrogen_dioxide": pl.Series(
                "nitrogen_dioxide",
                _extract_float_list(hourly, "nitrogen_dioxide", n),
                dtype=pl.Float64,
            ),
            "sulphur_dioxide": pl.Series(
                "sulphur_dioxide",
                _extract_float_list(hourly, "sulphur_dioxide", n),
                dtype=pl.Float64,
            ),
            "ozone": pl.Series("ozone", _extract_float_list(hourly, "ozone", n), dtype=pl.Float64),
            "uv_index": pl.Series(
                "uv_index", _extract_float_list(hourly, "uv_index", n), dtype=pl.Float64
            ),
            "us_aqi": pl.Series(
                "us_aqi", _extract_float_list(hourly, "us_aqi", n), dtype=pl.Float64
            ),
            "european_aqi": pl.Series(
                "european_aqi", _extract_float_list(hourly, "european_aqi", n), dtype=pl.Float64
            ),
            "ingested_at": pl.Series(
                "ingested_at", [ingested_utc] * n, dtype=pl.Datetime("us", "UTC")
            ),
        }
    )
    return df.select(list(AIR_QUALITY_HOURLY_SCHEMA.keys()))


def transform_open_meteo_forecast(
    payload: dict[str, Any],
    location: Location,
    *,
    forecast_issued_date: date,
    ingested_at: datetime | None = None,
) -> pl.DataFrame:
    """Transform an Open-Meteo Forecast payload into ``weather_forecast_hourly``.

    Computes ``lead_hours`` relative to 00:00 local time on ``forecast_issued_date`` in
    ``location.timezone`` converted to UTC.
    """
    raw_payload, _meta = unwrap_bronze_payload(payload)
    ingested_utc = _normalize_ingested_at(ingested_at)

    hourly = raw_payload.get("hourly")
    if not isinstance(hourly, dict):
        return pl.DataFrame(schema=WEATHER_FORECAST_HOURLY_SCHEMA)

    raw_times = hourly.get("time")
    if not isinstance(raw_times, list) or not raw_times:
        return pl.DataFrame(schema=WEATHER_FORECAST_HOURLY_SCHEMA)

    n = len(raw_times)
    time_df = _build_local_time_columns(raw_times, location.timezone)
    weather_codes = _extract_int_list(hourly, "weather_code", n)
    conditions, _icons = _wmo_conditions_and_icons(weather_codes)

    issued_midnight_utc = datetime(
        forecast_issued_date.year,
        forecast_issued_date.month,
        forecast_issued_date.day,
        0,
        0,
        tzinfo=ZoneInfo(location.timezone),
    ).astimezone(UTC)

    df = pl.DataFrame(
        {
            "source": pl.Series("source", ["open_meteo"] * n, dtype=pl.String),
            "location_slug": pl.Series("location_slug", [location.slug] * n, dtype=pl.String),
            "forecast_issued_date": pl.Series(
                "forecast_issued_date", [forecast_issued_date] * n, dtype=pl.Date
            ),
            "target_timestamp_utc": time_df["obs_timestamp_utc"],
            "temp": pl.Series(
                "temp", _extract_float_list(hourly, "temperature_2m", n), dtype=pl.Float64
            ),
            "feelslike": pl.Series(
                "feelslike",
                _extract_float_list(hourly, "apparent_temperature", n),
                dtype=pl.Float64,
            ),
            "humidity": pl.Series(
                "humidity",
                _extract_float_list(hourly, "relative_humidity_2m", n),
                dtype=pl.Float64,
            ),
            "precip": pl.Series(
                "precip", _extract_float_list(hourly, "precipitation", n), dtype=pl.Float64
            ),
            "precipprob": pl.Series(
                "precipprob",
                _extract_float_list(hourly, "precipitation_probability", n),
                dtype=pl.Float64,
            ),
            "rain": pl.Series("rain", _extract_float_list(hourly, "rain", n), dtype=pl.Float64),
            "windspeed": pl.Series(
                "windspeed", _extract_float_list(hourly, "wind_speed_10m", n), dtype=pl.Float64
            ),
            "winddir": pl.Series(
                "winddir", _extract_float_list(hourly, "wind_direction_10m", n), dtype=pl.Float64
            ),
            "cloudcover": pl.Series(
                "cloudcover", _extract_float_list(hourly, "cloud_cover", n), dtype=pl.Float64
            ),
            "pressure": pl.Series(
                "pressure", _extract_float_list(hourly, "pressure_msl", n), dtype=pl.Float64
            ),
            "conditions": pl.Series("conditions", conditions, dtype=pl.String),
            "weather_code": pl.Series("weather_code", weather_codes, dtype=pl.Int16),
            "ingested_at": pl.Series(
                "ingested_at", [ingested_utc] * n, dtype=pl.Datetime("us", "UTC")
            ),
        }
    )

    return df.with_columns(
        (
            (
                pl.col("target_timestamp_utc")
                - pl.lit(issued_midnight_utc, dtype=pl.Datetime("us", "UTC"))
            ).dt.total_seconds()
            // 3600
        )
        .cast(pl.Int16)
        .alias("lead_hours")
    ).select(list(WEATHER_FORECAST_HOURLY_SCHEMA.keys()))


def transform_visual_crossing_weather(
    payload: dict[str, Any],
    location: Location,
    *,
    ingested_at: datetime | None = None,
) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Transform a Visual Crossing Timeline payload into ``(weather_daily, weather_hourly)``."""
    raw_payload, _meta = unwrap_bronze_payload(payload)
    ingested_utc = _normalize_ingested_at(ingested_at)
    parsed = parse_visual_crossing_payload(raw_payload)

    daily_records = parsed["daily"]
    hourly_records = parsed["hourly"]

    if not daily_records:
        daily_df = pl.DataFrame(schema=WEATHER_DAILY_SCHEMA)
    else:
        n_daily = len(daily_records)
        daily_df = (
            pl.DataFrame(
                {
                    "source": pl.Series("source", ["visual_crossing"] * n_daily, dtype=pl.String),
                    "location_slug": pl.Series(
                        "location_slug", [location.slug] * n_daily, dtype=pl.String
                    ),
                    "_obs_date_str": pl.Series(
                        "_obs_date_str", [r["date"] for r in daily_records], dtype=pl.String
                    ),
                    "conditions": pl.Series(
                        "conditions", [r["conditions"] for r in daily_records], dtype=pl.String
                    ),
                    "icon": pl.Series("icon", [r["icon"] for r in daily_records], dtype=pl.String),
                    "description": pl.Series(
                        "description", [r["description"] for r in daily_records], dtype=pl.String
                    ),
                    "weather_code": pl.Series("weather_code", [None] * n_daily, dtype=pl.Int16),
                    "tempmax": pl.Series(
                        "tempmax", [r["tempmax"] for r in daily_records], dtype=pl.Float64
                    ),
                    "tempmin": pl.Series(
                        "tempmin", [r["tempmin"] for r in daily_records], dtype=pl.Float64
                    ),
                    "temp": pl.Series("temp", [r["temp"] for r in daily_records], dtype=pl.Float64),
                    "feelslikemax": pl.Series(
                        "feelslikemax",
                        [r["feelslikemax"] for r in daily_records],
                        dtype=pl.Float64,
                    ),
                    "feelslikemin": pl.Series(
                        "feelslikemin",
                        [r["feelslikemin"] for r in daily_records],
                        dtype=pl.Float64,
                    ),
                    "feelslike": pl.Series(
                        "feelslike", [r["feelslike"] for r in daily_records], dtype=pl.Float64
                    ),
                    "dew": pl.Series("dew", [r["dew"] for r in daily_records], dtype=pl.Float64),
                    "humidity": pl.Series(
                        "humidity", [r["humidity"] for r in daily_records], dtype=pl.Float64
                    ),
                    "precip": pl.Series(
                        "precip", [r["precip"] for r in daily_records], dtype=pl.Float64
                    ),
                    "precipprob": pl.Series(
                        "precipprob", [r["precipprob"] for r in daily_records], dtype=pl.Float64
                    ),
                    "precipcover": pl.Series(
                        "precipcover",
                        [r["precipcover"] for r in daily_records],
                        dtype=pl.Float64,
                    ),
                    "rain": pl.Series("rain", [None] * n_daily, dtype=pl.Float64),
                    "snow": pl.Series("snow", [r["snow"] for r in daily_records], dtype=pl.Float64),
                    "snowdepth": pl.Series(
                        "snowdepth", [r["snowdepth"] for r in daily_records], dtype=pl.Float64
                    ),
                    "windgust": pl.Series(
                        "windgust", [r["windgust"] for r in daily_records], dtype=pl.Float64
                    ),
                    "windspeed": pl.Series(
                        "windspeed", [r["windspeed"] for r in daily_records], dtype=pl.Float64
                    ),
                    "winddir": pl.Series(
                        "winddir", [r["winddir"] for r in daily_records], dtype=pl.Float64
                    ),
                    "pressure": pl.Series(
                        "pressure", [r["pressure"] for r in daily_records], dtype=pl.Float64
                    ),
                    "cloudcover": pl.Series(
                        "cloudcover", [r["cloudcover"] for r in daily_records], dtype=pl.Float64
                    ),
                    "visibility": pl.Series(
                        "visibility", [r["visibility"] for r in daily_records], dtype=pl.Float64
                    ),
                    "solarradiation": pl.Series(
                        "solarradiation",
                        [r["solarradiation"] for r in daily_records],
                        dtype=pl.Float64,
                    ),
                    "solarenergy": pl.Series(
                        "solarenergy",
                        [r["solarenergy"] for r in daily_records],
                        dtype=pl.Float64,
                    ),
                    "uvindex": pl.Series(
                        "uvindex", [r["uvindex"] for r in daily_records], dtype=pl.Float64
                    ),
                    "severerisk": pl.Series(
                        "severerisk", [r["severerisk"] for r in daily_records], dtype=pl.Float64
                    ),
                    "_sunrise_str": pl.Series(
                        "_sunrise_str", [r["sunrise"] for r in daily_records], dtype=pl.String
                    ),
                    "_sunset_str": pl.Series(
                        "_sunset_str", [r["sunset"] for r in daily_records], dtype=pl.String
                    ),
                    "sunshine_duration": pl.Series(
                        "sunshine_duration", [None] * n_daily, dtype=pl.Float64
                    ),
                    "daylight_duration": pl.Series(
                        "daylight_duration", [None] * n_daily, dtype=pl.Float64
                    ),
                    "moonphase": pl.Series(
                        "moonphase", [r["moonphase"] for r in daily_records], dtype=pl.Float64
                    ),
                    "ingested_at": pl.Series(
                        "ingested_at", [ingested_utc] * n_daily, dtype=pl.Datetime("us", "UTC")
                    ),
                }
            )
            .with_columns(
                pl.col("_obs_date_str").str.slice(0, 10).str.to_date("%Y-%m-%d").alias("obs_date"),
                pl.col("_sunrise_str").str.to_time("%H:%M:%S", strict=False).alias("sunrise"),
                pl.col("_sunset_str").str.to_time("%H:%M:%S", strict=False).alias("sunset"),
            )
            .select(list(WEATHER_DAILY_SCHEMA.keys()))
        )

    if not hourly_records:
        hourly_df = pl.DataFrame(schema=WEATHER_HOURLY_SCHEMA)
    else:
        n_hourly = len(hourly_records)
        combined_times = [
            f"{r['date'][:10]}T{r['time']}" if r["date"] and r["time"] else None
            for r in hourly_records
        ]
        time_df = (
            pl.DataFrame({"_raw_time": pl.Series("_raw_time", combined_times, dtype=pl.String)})
            .with_columns(_parse_local_datetime_expr("_raw_time").alias("_local_dt"))
            .with_columns(
                pl.col("_local_dt").dt.date().alias("obs_date"),
                pl.col("_local_dt").dt.hour().cast(pl.Int16).alias("obs_hour"),
                pl.col("_local_dt")
                .dt.replace_time_zone(location.timezone)
                .dt.convert_time_zone("UTC")
                .alias("obs_timestamp_utc"),
            )
        )

        hourly_df = pl.DataFrame(
            {
                "source": pl.Series("source", ["visual_crossing"] * n_hourly, dtype=pl.String),
                "location_slug": pl.Series(
                    "location_slug", [location.slug] * n_hourly, dtype=pl.String
                ),
                "obs_timestamp_utc": time_df["obs_timestamp_utc"],
                "obs_date": time_df["obs_date"],
                "obs_hour": time_df["obs_hour"],
                "conditions": pl.Series(
                    "conditions", [r["conditions"] for r in hourly_records], dtype=pl.String
                ),
                "icon": pl.Series("icon", [r["icon"] for r in hourly_records], dtype=pl.String),
                "weather_code": pl.Series("weather_code", [None] * n_hourly, dtype=pl.Int16),
                "temp": pl.Series("temp", [r["temp"] for r in hourly_records], dtype=pl.Float64),
                "feelslike": pl.Series(
                    "feelslike", [r["feelslike"] for r in hourly_records], dtype=pl.Float64
                ),
                "humidity": pl.Series(
                    "humidity", [r["humidity"] for r in hourly_records], dtype=pl.Float64
                ),
                "dew": pl.Series("dew", [r["dew"] for r in hourly_records], dtype=pl.Float64),
                "precip": pl.Series(
                    "precip", [r["precip"] for r in hourly_records], dtype=pl.Float64
                ),
                "precipprob": pl.Series(
                    "precipprob", [r["precipprob"] for r in hourly_records], dtype=pl.Float64
                ),
                "rain": pl.Series("rain", [None] * n_hourly, dtype=pl.Float64),
                "snow": pl.Series("snow", [r["snow"] for r in hourly_records], dtype=pl.Float64),
                "snowdepth": pl.Series(
                    "snowdepth", [r["snowdepth"] for r in hourly_records], dtype=pl.Float64
                ),
                "windgust": pl.Series(
                    "windgust", [r["windgust"] for r in hourly_records], dtype=pl.Float64
                ),
                "windspeed": pl.Series(
                    "windspeed", [r["windspeed"] for r in hourly_records], dtype=pl.Float64
                ),
                "winddir": pl.Series(
                    "winddir", [r["winddir"] for r in hourly_records], dtype=pl.Float64
                ),
                "pressure": pl.Series(
                    "pressure", [r["pressure"] for r in hourly_records], dtype=pl.Float64
                ),
                "surface_pressure": pl.Series(
                    "surface_pressure", [None] * n_hourly, dtype=pl.Float64
                ),
                "visibility": pl.Series(
                    "visibility", [r["visibility"] for r in hourly_records], dtype=pl.Float64
                ),
                "cloudcover": pl.Series(
                    "cloudcover", [r["cloudcover"] for r in hourly_records], dtype=pl.Float64
                ),
                "solarradiation": pl.Series(
                    "solarradiation",
                    [r["solarradiation"] for r in hourly_records],
                    dtype=pl.Float64,
                ),
                "solarenergy": pl.Series(
                    "solarenergy", [r["solarenergy"] for r in hourly_records], dtype=pl.Float64
                ),
                "uvindex": pl.Series(
                    "uvindex", [r["uvindex"] for r in hourly_records], dtype=pl.Float64
                ),
                "severerisk": pl.Series(
                    "severerisk", [r["severerisk"] for r in hourly_records], dtype=pl.Float64
                ),
                "ingested_at": pl.Series(
                    "ingested_at", [ingested_utc] * n_hourly, dtype=pl.Datetime("us", "UTC")
                ),
            }
        ).select(list(WEATHER_HOURLY_SCHEMA.keys()))

    return daily_df, hourly_df
