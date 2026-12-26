"""Pure-Python normalization and parsing utilities for weather ETL pipelines."""

from __future__ import annotations

import math
import re
from datetime import date, datetime
from typing import Any

_TZ_OFFSET_SUFFIX_RE = re.compile(r"[+-]\d{2}:?\d{2}$")
_NULL_SENTINELS = frozenset({"nan", "none", "null", "n/a", "na"})


def safe_float(value: Any) -> float | None:
    """Convert a value to a finite float, returning None for null/invalid inputs."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        result = float(value)
        return None if (math.isnan(result) or math.isinf(result)) else result
    if isinstance(value, str):
        cleaned = value.strip()
        if not cleaned or cleaned.lower() in _NULL_SENTINELS:
            return None
        try:
            result = float(cleaned)
        except ValueError:
            return None
        return None if (math.isnan(result) or math.isinf(result)) else result
    try:
        result = float(value)
    except (TypeError, ValueError):
        return None
    return None if (math.isnan(result) or math.isinf(result)) else result


def safe_str(value: Any) -> str | None:
    """Convert a value to a stripped non-empty string, returning None for null/blank inputs."""
    if value is None:
        return None
    if isinstance(value, float) and math.isnan(value):
        return None
    cleaned = str(value).strip()
    return cleaned if cleaned else None


def normalize_conditions(value: Any) -> str | None:
    """Extract and whitespace-normalize the primary weather condition token."""
    cleaned = safe_str(value)
    if cleaned is None:
        return None

    tokens = [token.strip() for token in cleaned.split(",") if token.strip()]
    if not tokens:
        return None
    return " ".join(tokens[0].split())


def normalize_time_only(time_value: Any) -> str | None:
    """Normalize a time or ISO datetime string into zero-padded HH:MM:SS format."""
    cleaned = safe_str(time_value)
    if cleaned is None:
        return None

    candidate = cleaned
    if "T" in candidate:
        candidate = candidate.split("T", 1)[1]
    elif "t" in candidate:
        candidate = candidate.split("t", 1)[1]
    elif " " in candidate:
        candidate = candidate.rsplit(" ", 1)[-1]

    if candidate.endswith(("Z", "z")):
        candidate = candidate[:-1]
    candidate = _TZ_OFFSET_SUFFIX_RE.sub("", candidate)

    parts = candidate.split(":")
    if not 1 <= len(parts) <= 3:
        return None

    raw_hour = parts[0]
    raw_minute = parts[1] if len(parts) > 1 else "00"
    raw_second = parts[2] if len(parts) > 2 else "00"
    if "." in raw_second:
        raw_second = raw_second.split(".", 1)[0]

    if not (raw_hour.isdigit() and raw_minute.isdigit() and raw_second.isdigit()):
        return None

    hour = int(raw_hour)
    minute = int(raw_minute)
    second = int(raw_second)

    if not (0 <= hour <= 23 and 0 <= minute <= 59 and 0 <= second <= 59):
        return None

    return f"{hour:02d}:{minute:02d}:{second:02d}"


def extract_hour(datetime_value: Any) -> int | None:
    """Extract the 24-hour clock hour (0-23) from an int, time string, or ISO datetime."""
    if datetime_value is None or isinstance(datetime_value, bool):
        return None
    if isinstance(datetime_value, int):
        return datetime_value if 0 <= datetime_value <= 23 else None
    if isinstance(datetime_value, datetime):
        return datetime_value.hour

    normalized = normalize_time_only(datetime_value)
    if normalized is None:
        return None
    return int(normalized.split(":", 1)[0])


def get_part_of_day(hour: int | None) -> str:
    """Classify an hour (0-23) into night, morning, afternoon, or evening."""
    if hour is None:
        return "night"
    if isinstance(hour, bool) or not isinstance(hour, int) or not 0 <= hour <= 23:
        raise ValueError(f"hour must be an integer in [0, 23] or None, got {hour!r}.")

    if 0 <= hour <= 5:
        return "night"
    if 6 <= hour <= 11:
        return "morning"
    if 12 <= hour <= 17:
        return "afternoon"
    return "evening"


def make_date_id(date_value: str | date | datetime) -> int:
    """Convert a date, datetime, or ISO date string to an integer YYYYMMDD key."""
    if isinstance(date_value, datetime):
        parsed = date_value.date()
    elif isinstance(date_value, date):
        parsed = date_value
    elif isinstance(date_value, str):
        cleaned = date_value.strip()
        if len(cleaned) < 10:
            raise ValueError(f"Invalid ISO date string: {date_value!r}")
        parsed = date.fromisoformat(cleaned[:10])
    else:
        raise TypeError(f"Unsupported date_value type: {type(date_value).__name__}")

    return parsed.year * 10000 + parsed.month * 100 + parsed.day


def _split_resolved_address(resolved_address: str | None) -> tuple[str | None, str | None]:
    if not resolved_address:
        return None, None
    parts = [part.strip() for part in resolved_address.split(",") if part.strip()]
    if len(parts) >= 2:
        return parts[-2], parts[-1]
    if len(parts) == 1:
        return parts[0], None
    return None, None


def parse_visual_crossing_payload(
    payload: dict[str, Any],
) -> dict[str, list[dict[str, Any]]]:
    """Parse a Visual Crossing Timeline JSON payload into metadata, daily, and hourly rows."""
    if not isinstance(payload, dict) or not payload:
        return {"metadata": [], "daily": [], "hourly": []}

    resolved_address = safe_str(payload.get("resolvedAddress"))
    resolved_city, resolved_country = _split_resolved_address(resolved_address)

    metadata_record: dict[str, Any] = {
        "address": safe_str(payload.get("address")),
        "resolved_address": resolved_address,
        "resolved_city": resolved_city,
        "resolved_country": resolved_country,
        "latitude": safe_float(payload.get("latitude")),
        "longitude": safe_float(payload.get("longitude")),
        "timezone": safe_str(payload.get("timezone")),
        "tz_offset": safe_float(payload.get("tzoffset")),
    }

    has_metadata = any(value is not None for value in metadata_record.values())
    metadata_rows: list[dict[str, Any]] = [metadata_record] if has_metadata else []

    daily_rows: list[dict[str, Any]] = []
    hourly_rows: list[dict[str, Any]] = []

    raw_days = payload.get("days")
    if not isinstance(raw_days, list):
        return {"metadata": metadata_rows, "daily": daily_rows, "hourly": hourly_rows}

    for day in raw_days:
        if not isinstance(day, dict):
            continue

        day_date = safe_str(day.get("datetime"))
        day_date_id: int | None = None
        if day_date is not None:
            try:
                day_date_id = make_date_id(day_date)
            except ValueError:
                day_date_id = None

        daily_rows.append(
            {
                "date": day_date,
                "date_id": day_date_id,
                "conditions": normalize_conditions(day.get("conditions")),
                "icon": safe_str(day.get("icon")),
                "description": safe_str(day.get("description")),
                "tempmax": safe_float(day.get("tempmax")),
                "tempmin": safe_float(day.get("tempmin")),
                "temp": safe_float(day.get("temp")),
                "feelslikemax": safe_float(day.get("feelslikemax")),
                "feelslikemin": safe_float(day.get("feelslikemin")),
                "feelslike": safe_float(day.get("feelslike")),
                "dew": safe_float(day.get("dew")),
                "humidity": safe_float(day.get("humidity")),
                "precip": safe_float(day.get("precip")),
                "precipprob": safe_float(day.get("precipprob")),
                "precipcover": safe_float(day.get("precipcover")),
                "snow": safe_float(day.get("snow")),
                "snowdepth": safe_float(day.get("snowdepth")),
                "windgust": safe_float(day.get("windgust")),
                "windspeed": safe_float(day.get("windspeed")),
                "winddir": safe_float(day.get("winddir")),
                "pressure": safe_float(day.get("pressure")),
                "cloudcover": safe_float(day.get("cloudcover")),
                "visibility": safe_float(day.get("visibility")),
                "solarradiation": safe_float(day.get("solarradiation")),
                "solarenergy": safe_float(day.get("solarenergy")),
                "uvindex": safe_float(day.get("uvindex")),
                "severerisk": safe_float(day.get("severerisk")),
                "sunrise": normalize_time_only(day.get("sunrise")),
                "sunset": normalize_time_only(day.get("sunset")),
                "moonphase": safe_float(day.get("moonphase")),
            }
        )

        raw_hours = day.get("hours")
        if not isinstance(raw_hours, list):
            continue

        for hour_entry in raw_hours:
            if not isinstance(hour_entry, dict):
                continue

            time_only = normalize_time_only(hour_entry.get("datetime"))
            hour = extract_hour(hour_entry.get("datetime"))

            hourly_rows.append(
                {
                    "date": day_date,
                    "date_id": day_date_id,
                    "time": time_only,
                    "hour": hour,
                    "part_of_day": get_part_of_day(hour),
                    "conditions": normalize_conditions(hour_entry.get("conditions")),
                    "icon": safe_str(hour_entry.get("icon")),
                    "temp": safe_float(hour_entry.get("temp")),
                    "feelslike": safe_float(hour_entry.get("feelslike")),
                    "humidity": safe_float(hour_entry.get("humidity")),
                    "dew": safe_float(hour_entry.get("dew")),
                    "precip": safe_float(hour_entry.get("precip")),
                    "precipprob": safe_float(hour_entry.get("precipprob")),
                    "snow": safe_float(hour_entry.get("snow")),
                    "snowdepth": safe_float(hour_entry.get("snowdepth")),
                    "windgust": safe_float(hour_entry.get("windgust")),
                    "windspeed": safe_float(hour_entry.get("windspeed")),
                    "winddir": safe_float(hour_entry.get("winddir")),
                    "pressure": safe_float(hour_entry.get("pressure")),
                    "visibility": safe_float(hour_entry.get("visibility")),
                    "cloudcover": safe_float(hour_entry.get("cloudcover")),
                    "solarradiation": safe_float(hour_entry.get("solarradiation")),
                    "solarenergy": safe_float(hour_entry.get("solarenergy")),
                    "uvindex": safe_float(hour_entry.get("uvindex")),
                    "severerisk": safe_float(hour_entry.get("severerisk")),
                }
            )

    return {
        "metadata": metadata_rows,
        "daily": daily_rows,
        "hourly": hourly_rows,
    }
