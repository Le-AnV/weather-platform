"""Immutable Bronze layer envelope builder, writer, and location ingestion helpers."""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import Any
from zoneinfo import ZoneInfo

from pydantic import BaseModel, ConfigDict

from weather_platform.ingestion.http_client import sanitize_url_for_logging
from weather_platform.ingestion.open_meteo import OPEN_METEO_SOURCE, OpenMeteoClient
from weather_platform.ingestion.visual_crossing import (
    VISUAL_CROSSING_SOURCE,
    VisualCrossingClient,
)
from weather_platform.locations import Location
from weather_platform.logging import get_logger
from weather_platform.storage import ObjectStorageClient, build_bronze_key

logger = get_logger(__name__)

DATASET_OPEN_METEO_WEATHER = "open_meteo_weather"
DATASET_OPEN_METEO_AIR_QUALITY = "open_meteo_air_quality"
DATASET_OPEN_METEO_FORECAST = "open_meteo_forecast"
DATASET_VISUAL_CROSSING_WEATHER = "visual_crossing_weather"

BRONZE_ENVELOPE_SCHEMA_VERSION = "1.0"


class BronzeWriteResult(BaseModel):
    """Metadata describing the outcome of a Bronze object write or idempotent skip."""

    model_config = ConfigDict(frozen=True)

    bucket: str
    key: str
    uri: str
    skipped: bool
    dataset_source: str
    location_slug: str
    date_start: date
    date_end: date
    extracted_at_utc: datetime


def _normalize_utc_timestamp(value: datetime | None) -> datetime:
    if value is None:
        return datetime.now(UTC)
    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)


def build_bronze_filename(date_start: date, date_end: date) -> str:
    """Return the canonical Bronze filename for a single-day or multi-day chunk."""
    if date_start > date_end:
        raise ValueError(
            f"date_start ({date_start.isoformat()}) must be <= date_end ({date_end.isoformat()})."
        )
    if date_start == date_end:
        return "raw.json.gz"
    return f"{date_start.isoformat()}_to_{date_end.isoformat()}.json.gz"


def build_bronze_envelope(
    source: str,
    dataset_source: str,
    location_slug: str,
    payload: dict[str, Any],
    *,
    date_start: date,
    date_end: date,
    endpoint_url: str,
    forecast_issued_date: date | None = None,
    extracted_at_utc: datetime | None = None,
) -> dict[str, Any]:
    """Wrap a raw upstream JSON payload with immutable Bronze lineage metadata."""
    if date_start > date_end:
        raise ValueError(
            f"date_start ({date_start.isoformat()}) must be <= date_end ({date_end.isoformat()})."
        )

    ts_utc = _normalize_utc_timestamp(extracted_at_utc)
    metadata: dict[str, Any] = {
        "schema_version": BRONZE_ENVELOPE_SCHEMA_VERSION,
        "source": source,
        "dataset_source": dataset_source,
        "location_slug": location_slug,
        "date_start": date_start.isoformat(),
        "date_end": date_end.isoformat(),
        "endpoint_url": sanitize_url_for_logging(endpoint_url),
        "extracted_at_utc": ts_utc.isoformat(),
    }
    if forecast_issued_date is not None:
        metadata["forecast_issued_date"] = forecast_issued_date.isoformat()

    return {
        "_metadata": metadata,
        "payload": payload,
    }


def _resolve_bronze_target(
    storage_client: ObjectStorageClient,
    *,
    dataset_source: str,
    location_slug: str,
    obs_date: date,
    date_start: date,
    date_end: date,
    bucket: str | None = None,
) -> tuple[str, str, str]:
    target_bucket = bucket or storage_client.settings.bucket_bronze
    filename = build_bronze_filename(date_start, date_end)
    key = build_bronze_key(
        source=dataset_source,
        location_slug=location_slug,
        obs_date=obs_date,
        filename=filename,
    )
    return target_bucket, key, f"s3://{target_bucket}/{key}"


def write_bronze_payload(
    storage_client: ObjectStorageClient,
    *,
    source: str,
    dataset_source: str,
    location_slug: str,
    obs_date: date,
    date_start: date,
    date_end: date,
    payload: dict[str, Any],
    endpoint_url: str,
    forecast_issued_date: date | None = None,
    skip_existing: bool = True,
    overwrite: bool = False,
    bucket: str | None = None,
    extracted_at_utc: datetime | None = None,
) -> BronzeWriteResult:
    """Write a gzip-compressed Bronze JSON envelope to object storage.

    Preserves Bronze immutability by skipping existing keys when
    ``skip_existing=True`` and ``overwrite=False``.
    """
    target_bucket, key, uri = _resolve_bronze_target(
        storage_client,
        dataset_source=dataset_source,
        location_slug=location_slug,
        obs_date=obs_date,
        date_start=date_start,
        date_end=date_end,
        bucket=bucket,
    )
    ts_utc = _normalize_utc_timestamp(extracted_at_utc)

    if skip_existing and not overwrite and storage_client.object_exists(target_bucket, key):
        logger.info(
            "Skipping existing Bronze object",
            extra={
                "source": dataset_source,
                "location_slug": location_slug,
                "bucket": target_bucket,
                "key": key,
            },
        )
        return BronzeWriteResult(
            bucket=target_bucket,
            key=key,
            uri=uri,
            skipped=True,
            dataset_source=dataset_source,
            location_slug=location_slug,
            date_start=date_start,
            date_end=date_end,
            extracted_at_utc=ts_utc,
        )

    envelope = build_bronze_envelope(
        source=source,
        dataset_source=dataset_source,
        location_slug=location_slug,
        payload=payload,
        date_start=date_start,
        date_end=date_end,
        endpoint_url=endpoint_url,
        forecast_issued_date=forecast_issued_date,
        extracted_at_utc=ts_utc,
    )
    written_uri = storage_client.put_json_gz(target_bucket, key, envelope)

    logger.info(
        "Wrote Bronze payload",
        extra={
            "source": dataset_source,
            "location_slug": location_slug,
            "bucket": target_bucket,
            "key": key,
            "overwrite": overwrite,
        },
    )
    return BronzeWriteResult(
        bucket=target_bucket,
        key=key,
        uri=written_uri,
        skipped=False,
        dataset_source=dataset_source,
        location_slug=location_slug,
        date_start=date_start,
        date_end=date_end,
        extracted_at_utc=ts_utc,
    )


def _check_resumable_skip(
    storage_client: ObjectStorageClient,
    *,
    dataset_source: str,
    location_slug: str,
    obs_date: date,
    date_start: date,
    date_end: date,
    skip_existing: bool,
    overwrite: bool,
    bucket: str | None = None,
) -> BronzeWriteResult | None:
    """Short-circuit before upstream HTTP fetch when the Bronze object already exists."""
    target_bucket, key, uri = _resolve_bronze_target(
        storage_client,
        dataset_source=dataset_source,
        location_slug=location_slug,
        obs_date=obs_date,
        date_start=date_start,
        date_end=date_end,
        bucket=bucket,
    )
    if skip_existing and not overwrite and storage_client.object_exists(target_bucket, key):
        logger.info(
            "Skipping upstream fetch because Bronze object already exists",
            extra={
                "source": dataset_source,
                "location_slug": location_slug,
                "bucket": target_bucket,
                "key": key,
            },
        )
        return BronzeWriteResult(
            bucket=target_bucket,
            key=key,
            uri=uri,
            skipped=True,
            dataset_source=dataset_source,
            location_slug=location_slug,
            date_start=date_start,
            date_end=date_end,
            extracted_at_utc=datetime.now(UTC),
        )
    return None


def ingest_open_meteo_weather_chunk(
    location: Location,
    start_date: date,
    end_date: date,
    *,
    client: OpenMeteoClient,
    storage_client: ObjectStorageClient,
    skip_existing: bool = True,
    overwrite: bool = False,
    bucket: str | None = None,
) -> BronzeWriteResult:
    """Fetch an Open-Meteo historical weather chunk and persist it to Bronze."""
    skipped_result = _check_resumable_skip(
        storage_client,
        dataset_source=DATASET_OPEN_METEO_WEATHER,
        location_slug=location.slug,
        obs_date=start_date,
        date_start=start_date,
        date_end=end_date,
        skip_existing=skip_existing,
        overwrite=overwrite,
        bucket=bucket,
    )
    if skipped_result is not None:
        return skipped_result

    payload = client.fetch_historical_weather(location, start_date, end_date)
    return write_bronze_payload(
        storage_client,
        source=OPEN_METEO_SOURCE,
        dataset_source=DATASET_OPEN_METEO_WEATHER,
        location_slug=location.slug,
        obs_date=start_date,
        date_start=start_date,
        date_end=end_date,
        payload=payload,
        endpoint_url=client.weather_url,
        skip_existing=skip_existing,
        overwrite=overwrite,
        bucket=bucket,
    )


def ingest_open_meteo_air_quality_chunk(
    location: Location,
    start_date: date,
    end_date: date,
    *,
    client: OpenMeteoClient,
    storage_client: ObjectStorageClient,
    skip_existing: bool = True,
    overwrite: bool = False,
    bucket: str | None = None,
) -> BronzeWriteResult:
    """Fetch an Open-Meteo air quality chunk and persist it to Bronze."""
    skipped_result = _check_resumable_skip(
        storage_client,
        dataset_source=DATASET_OPEN_METEO_AIR_QUALITY,
        location_slug=location.slug,
        obs_date=start_date,
        date_start=start_date,
        date_end=end_date,
        skip_existing=skip_existing,
        overwrite=overwrite,
        bucket=bucket,
    )
    if skipped_result is not None:
        return skipped_result

    payload = client.fetch_air_quality(location, start_date, end_date)
    return write_bronze_payload(
        storage_client,
        source=OPEN_METEO_SOURCE,
        dataset_source=DATASET_OPEN_METEO_AIR_QUALITY,
        location_slug=location.slug,
        obs_date=start_date,
        date_start=start_date,
        date_end=end_date,
        payload=payload,
        endpoint_url=client.air_quality_url,
        skip_existing=skip_existing,
        overwrite=overwrite,
        bucket=bucket,
    )


def ingest_open_meteo_forecast(
    location: Location,
    *,
    client: OpenMeteoClient,
    storage_client: ObjectStorageClient,
    forecast_days: int = 7,
    issued_date: date | None = None,
    skip_existing: bool = True,
    overwrite: bool = False,
    bucket: str | None = None,
) -> BronzeWriteResult:
    """Fetch an Open-Meteo multi-day forecast snapshot and persist it to Bronze.

    Snapshots are partitioned by ``issued_date`` (defaulting to the location's local
    calendar date) and stored as ``raw.json.gz`` under that date partition.
    """
    resolved_issued_date = (
        issued_date if issued_date is not None else datetime.now(ZoneInfo(location.timezone)).date()
    )
    skipped_result = _check_resumable_skip(
        storage_client,
        dataset_source=DATASET_OPEN_METEO_FORECAST,
        location_slug=location.slug,
        obs_date=resolved_issued_date,
        date_start=resolved_issued_date,
        date_end=resolved_issued_date,
        skip_existing=skip_existing,
        overwrite=overwrite,
        bucket=bucket,
    )
    if skipped_result is not None:
        return skipped_result

    payload = client.fetch_forecast(location, forecast_days=forecast_days)
    return write_bronze_payload(
        storage_client,
        source=OPEN_METEO_SOURCE,
        dataset_source=DATASET_OPEN_METEO_FORECAST,
        location_slug=location.slug,
        obs_date=resolved_issued_date,
        date_start=resolved_issued_date,
        date_end=resolved_issued_date,
        payload=payload,
        endpoint_url=client.forecast_url,
        forecast_issued_date=resolved_issued_date,
        skip_existing=skip_existing,
        overwrite=overwrite,
        bucket=bucket,
    )


def ingest_visual_crossing_chunk(
    location: Location,
    start_date: date,
    end_date: date,
    *,
    client: VisualCrossingClient,
    storage_client: ObjectStorageClient,
    skip_existing: bool = True,
    overwrite: bool = False,
    bucket: str | None = None,
) -> BronzeWriteResult | None:
    """Fetch a Visual Crossing weather chunk if configured and persist it to Bronze.

    Returns ``None`` without touching object storage when ``VISUALCROSSING_API_KEY``
    is not configured.
    """
    endpoint_url = client.build_endpoint_url(location, start_date, end_date)
    if not client.is_configured:
        client.fetch_weather_if_configured(location, start_date, end_date)
        return None

    skipped_result = _check_resumable_skip(
        storage_client,
        dataset_source=DATASET_VISUAL_CROSSING_WEATHER,
        location_slug=location.slug,
        obs_date=start_date,
        date_start=start_date,
        date_end=end_date,
        skip_existing=skip_existing,
        overwrite=overwrite,
        bucket=bucket,
    )
    if skipped_result is not None:
        return skipped_result

    payload = client.fetch_weather(location, start_date, end_date)
    return write_bronze_payload(
        storage_client,
        source=VISUAL_CROSSING_SOURCE,
        dataset_source=DATASET_VISUAL_CROSSING_WEATHER,
        location_slug=location.slug,
        obs_date=start_date,
        date_start=start_date,
        date_end=end_date,
        payload=payload,
        endpoint_url=endpoint_url,
        skip_existing=skip_existing,
        overwrite=overwrite,
        bucket=bucket,
    )
