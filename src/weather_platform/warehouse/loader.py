"""Idempotent bulk loaders for PostgreSQL raw.* tables and audit logging."""

from __future__ import annotations

import io
import math
import re
import time
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import polars as pl
from psycopg2.extras import execute_values
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.engine import Engine

from weather_platform.config import PostgresSettings, Settings
from weather_platform.db import (
    PipelineRunRecord,
    get_psycopg2_connection,
    log_pipeline_run,
)
from weather_platform.locations import LocationCatalog
from weather_platform.logging import get_logger
from weather_platform.storage import ObjectStorageClient

logger = get_logger(__name__)

_SQL_IDENTIFIER_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_TERMINAL_PIPELINE_STATUSES = frozenset(
    {"success", "succeeded", "completed", "failed", "error", "partial", "skipped"}
)


@dataclass(frozen=True)
class RawTableSpec:
    """Schema metadata for a whitelisted PostgreSQL ``raw.*`` target table."""

    dataset: str
    table: str
    columns: tuple[str, ...]
    primary_key: tuple[str, ...]
    required_columns: tuple[str, ...]
    default_timestamp_col: str | None = None


RAW_TABLE_SPECS: dict[str, RawTableSpec] = {
    "locations": RawTableSpec(
        dataset="locations",
        table="raw.locations",
        columns=(
            "location_slug",
            "name",
            "country",
            "country_code",
            "region",
            "climate_zone",
            "latitude",
            "longitude",
            "timezone",
            "tz_offset",
            "is_capital",
            "updated_at",
        ),
        primary_key=("location_slug",),
        required_columns=(
            "location_slug",
            "name",
            "country",
            "country_code",
            "region",
            "climate_zone",
            "latitude",
            "longitude",
            "timezone",
            "tz_offset",
            "is_capital",
        ),
        default_timestamp_col="updated_at",
    ),
    "weather_daily": RawTableSpec(
        dataset="weather_daily",
        table="raw.weather_daily",
        columns=(
            "source",
            "location_slug",
            "obs_date",
            "conditions",
            "icon",
            "description",
            "weather_code",
            "tempmax",
            "tempmin",
            "temp",
            "feelslikemax",
            "feelslikemin",
            "feelslike",
            "dew",
            "humidity",
            "precip",
            "precipprob",
            "precipcover",
            "rain",
            "snow",
            "snowdepth",
            "windgust",
            "windspeed",
            "winddir",
            "pressure",
            "cloudcover",
            "visibility",
            "solarradiation",
            "solarenergy",
            "uvindex",
            "severerisk",
            "sunrise",
            "sunset",
            "sunshine_duration",
            "daylight_duration",
            "moonphase",
            "ingested_at",
        ),
        primary_key=("source", "location_slug", "obs_date"),
        required_columns=("source", "location_slug", "obs_date"),
        default_timestamp_col="ingested_at",
    ),
    "weather_hourly": RawTableSpec(
        dataset="weather_hourly",
        table="raw.weather_hourly",
        columns=(
            "source",
            "location_slug",
            "obs_timestamp_utc",
            "obs_date",
            "obs_hour",
            "conditions",
            "icon",
            "weather_code",
            "temp",
            "feelslike",
            "humidity",
            "dew",
            "precip",
            "precipprob",
            "rain",
            "snow",
            "snowdepth",
            "windgust",
            "windspeed",
            "winddir",
            "pressure",
            "surface_pressure",
            "visibility",
            "cloudcover",
            "solarradiation",
            "solarenergy",
            "uvindex",
            "severerisk",
            "ingested_at",
        ),
        primary_key=("source", "location_slug", "obs_timestamp_utc"),
        required_columns=(
            "source",
            "location_slug",
            "obs_timestamp_utc",
            "obs_date",
            "obs_hour",
        ),
        default_timestamp_col="ingested_at",
    ),
    "air_quality_hourly": RawTableSpec(
        dataset="air_quality_hourly",
        table="raw.air_quality_hourly",
        columns=(
            "source",
            "location_slug",
            "obs_timestamp_utc",
            "obs_date",
            "obs_hour",
            "pm2_5",
            "pm10",
            "carbon_monoxide",
            "nitrogen_dioxide",
            "sulphur_dioxide",
            "ozone",
            "uv_index",
            "us_aqi",
            "european_aqi",
            "ingested_at",
        ),
        primary_key=("source", "location_slug", "obs_timestamp_utc"),
        required_columns=("source", "location_slug", "obs_timestamp_utc", "obs_date"),
        default_timestamp_col="ingested_at",
    ),
    "weather_forecast_hourly": RawTableSpec(
        dataset="weather_forecast_hourly",
        table="raw.weather_forecast_hourly",
        columns=(
            "source",
            "location_slug",
            "forecast_issued_date",
            "target_timestamp_utc",
            "lead_hours",
            "temp",
            "feelslike",
            "humidity",
            "precip",
            "precipprob",
            "rain",
            "windspeed",
            "winddir",
            "cloudcover",
            "pressure",
            "conditions",
            "weather_code",
            "ingested_at",
        ),
        primary_key=(
            "source",
            "location_slug",
            "forecast_issued_date",
            "target_timestamp_utc",
        ),
        required_columns=(
            "source",
            "location_slug",
            "forecast_issued_date",
            "target_timestamp_utc",
        ),
        default_timestamp_col="ingested_at",
    ),
}

SILVER_DATASET_SPECS: dict[str, RawTableSpec] = {
    name: spec for name, spec in RAW_TABLE_SPECS.items() if name != "locations"
}

ALLOWED_TABLES: dict[str, RawTableSpec] = {spec.table: spec for spec in RAW_TABLE_SPECS.values()}

_LOCATION_INSERT_COLUMNS: tuple[str, ...] = tuple(
    col for col in RAW_TABLE_SPECS["locations"].columns if col != "updated_at"
)


class LoadResult(BaseModel):
    """Execution summary returned by PostgreSQL warehouse bulk loaders."""

    model_config = ConfigDict(frozen=True)

    dataset: str = Field(min_length=1)
    target_table: str = Field(min_length=1)
    rows_processed: int = Field(ge=0)
    batches: int = Field(ge=0)
    duration_ms: int = Field(ge=0)


def _validate_identifier(name: str, allowed: frozenset[str], label: str) -> str:
    if not isinstance(name, str) or name not in allowed or not _SQL_IDENTIFIER_RE.match(name):
        raise ValueError(f"Invalid or disallowed {label}: {name!r}")
    return name


def _elapsed_ms(started_perf: float) -> int:
    return max(0, int((time.perf_counter() - started_perf) * 1000))


def _resolve_silver_spec(dataset: str) -> RawTableSpec:
    spec = SILVER_DATASET_SPECS.get(dataset)
    if spec is None:
        supported = ", ".join(sorted(SILVER_DATASET_SPECS))
        raise ValueError(f"Unknown Silver dataset {dataset!r}. Supported datasets: {supported}")
    return spec


def build_upsert_sql(
    table: str,
    columns: Sequence[str],
    conflict_columns: Sequence[str],
    *,
    update_timestamp_col: str | None = None,
) -> str:
    """Build a parameterized ``INSERT ... VALUES %s ON CONFLICT ...`` statement.

    All table and column names are strictly validated against the whitelisted
    ``raw.*`` table specifications to prevent SQL injection.
    """
    spec = ALLOWED_TABLES.get(table)
    if spec is None:
        allowed = ", ".join(sorted(ALLOWED_TABLES))
        raise ValueError(f"Disallowed target table {table!r}. Allowed tables: {allowed}")

    allowed_cols = frozenset(spec.columns)
    if not columns:
        raise ValueError("columns must not be empty.")
    if not conflict_columns:
        raise ValueError("conflict_columns must not be empty.")

    validated_cols: list[str] = []
    seen_cols: set[str] = set()
    for col in columns:
        _validate_identifier(col, allowed_cols, f"column for {table}")
        if col in seen_cols:
            raise ValueError(f"Duplicate column {col!r} in columns.")
        seen_cols.add(col)
        validated_cols.append(col)

    validated_conflict: list[str] = []
    seen_conflict: set[str] = set()
    for col in conflict_columns:
        _validate_identifier(col, allowed_cols, f"conflict column for {table}")
        if col not in seen_cols:
            raise ValueError(f"Conflict column {col!r} must be included in columns.")
        if col in seen_conflict:
            raise ValueError(f"Duplicate conflict column {col!r}.")
        seen_conflict.add(col)
        validated_conflict.append(col)

    if update_timestamp_col is not None:
        _validate_identifier(
            update_timestamp_col,
            allowed_cols,
            f"update_timestamp_col for {table}",
        )
        if update_timestamp_col in seen_conflict:
            raise ValueError(
                f"update_timestamp_col {update_timestamp_col!r} cannot be a conflict column."
            )

    col_list = ", ".join(validated_cols)
    conflict_list = ", ".join(validated_conflict)

    update_clauses: list[str] = []
    for col in validated_cols:
        if col in seen_conflict:
            continue
        if update_timestamp_col is not None and col == update_timestamp_col:
            update_clauses.append(f"{col} = NOW()")
        else:
            update_clauses.append(f"{col} = EXCLUDED.{col}")

    if update_timestamp_col is not None and update_timestamp_col not in seen_cols:
        update_clauses.append(f"{update_timestamp_col} = NOW()")

    if not update_clauses:
        return (
            f"INSERT INTO {table} ({col_list})\n"
            f"VALUES %s\n"
            f"ON CONFLICT ({conflict_list})\n"
            "DO NOTHING"
        )

    set_clause = ", ".join(update_clauses)
    return (
        f"INSERT INTO {table} ({col_list})\n"
        f"VALUES %s\n"
        f"ON CONFLICT ({conflict_list})\n"
        f"DO UPDATE SET {set_clause}"
    )


def _sanitize_value(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, bool):
        return value
    if isinstance(value, float):
        return None if not math.isfinite(value) else value
    if isinstance(value, Decimal):
        return None if not value.is_finite() else value
    return value


def sanitize_row_values(rows: Iterable[Sequence[Any]]) -> list[tuple[Any, ...]]:
    """Convert non-finite floats (NaN, +/-Inf) and null-like values to ``None``."""
    return [tuple(_sanitize_value(cell) for cell in row) for row in rows]


def _execute_batched_upsert(
    sql: str,
    rows: Sequence[tuple[Any, ...]],
    *,
    conn: Any | None,
    settings: Settings | PostgresSettings | None,
    batch_size: int,
) -> int:
    """Execute ``psycopg2.extras.execute_values`` in chunks with clean transaction boundaries."""
    if not rows:
        return 0

    owns_conn = conn is None
    db_conn = get_psycopg2_connection(settings=settings) if owns_conn else conn
    batches = 0
    try:
        with db_conn.cursor() as cur:
            for start in range(0, len(rows), batch_size):
                batch = rows[start : start + batch_size]
                execute_values(cur, sql, batch, page_size=batch_size)
                batches += 1
        if owns_conn:
            db_conn.commit()
    except Exception:
        if owns_conn:
            db_conn.rollback()
        raise
    finally:
        if owns_conn:
            db_conn.close()
    return batches


def upsert_locations(
    catalog: LocationCatalog,
    *,
    conn: Any | None = None,
    settings: Settings | None = None,
) -> LoadResult:
    """Idempotently upsert all locations from a ``LocationCatalog`` into ``raw.locations``."""
    started = time.perf_counter()
    spec = RAW_TABLE_SPECS["locations"]

    if len(catalog) == 0:
        return LoadResult(
            dataset=spec.dataset,
            target_table=spec.table,
            rows_processed=0,
            batches=0,
            duration_ms=_elapsed_ms(started),
        )

    sql = build_upsert_sql(
        table=spec.table,
        columns=_LOCATION_INSERT_COLUMNS,
        conflict_columns=spec.primary_key,
        update_timestamp_col="updated_at",
    )

    raw_rows = [
        (
            loc.slug,
            loc.name,
            loc.country,
            loc.country_code,
            loc.region,
            loc.climate_zone,
            loc.latitude,
            loc.longitude,
            loc.timezone,
            loc.tz_offset,
            loc.is_capital,
        )
        for loc in catalog
    ]
    sanitized = sanitize_row_values(raw_rows)
    batches = _execute_batched_upsert(
        sql,
        sanitized,
        conn=conn,
        settings=settings,
        batch_size=max(len(sanitized), 1),
    )

    duration_ms = _elapsed_ms(started)
    logger.info(
        "Upserted %d locations into %s in %d batch(es)",
        len(sanitized),
        spec.table,
        batches,
        extra={"duration_ms": duration_ms},
    )
    return LoadResult(
        dataset=spec.dataset,
        target_table=spec.table,
        rows_processed=len(sanitized),
        batches=batches,
        duration_ms=duration_ms,
    )


def _deduplicate_by_primary_key(df: pl.DataFrame, spec: RawTableSpec) -> pl.DataFrame:
    """Deduplicate rows on dataset primary key so PostgreSQL ON CONFLICT never hits a row twice."""
    if df.height <= 1:
        return df

    working = df
    if "ingested_at" in working.columns and working.schema["ingested_at"] != pl.Null:
        working = working.sort("ingested_at", nulls_last=False, maintain_order=True)

    return working.unique(subset=list(spec.primary_key), keep="last", maintain_order=True)


def load_silver_dataframe(
    dataset: str,
    df: pl.DataFrame,
    *,
    conn: Any | None = None,
    settings: Settings | None = None,
    batch_size: int = 2000,
) -> LoadResult:
    """Idempotently bulk-upsert a validated Silver Polars DataFrame into PostgreSQL ``raw.*``."""
    started = time.perf_counter()
    spec = _resolve_silver_spec(dataset)

    if batch_size < 1:
        raise ValueError(f"batch_size must be >= 1, got {batch_size}.")

    df_col_set = set(df.columns)
    missing_required = [col for col in spec.required_columns if col not in df_col_set]
    if missing_required:
        missing_str = ", ".join(missing_required)
        raise ValueError(
            f"DataFrame for dataset {dataset!r} is missing required columns: {missing_str}"
        )

    selected_columns = [col for col in spec.columns if col in df_col_set]

    if df.is_empty():
        return LoadResult(
            dataset=dataset,
            target_table=spec.table,
            rows_processed=0,
            batches=0,
            duration_ms=_elapsed_ms(started),
        )

    projected = df.select(selected_columns)
    deduplicated = _deduplicate_by_primary_key(projected, spec)

    update_ts_col = None if "ingested_at" in selected_columns else spec.default_timestamp_col
    sql = build_upsert_sql(
        table=spec.table,
        columns=selected_columns,
        conflict_columns=spec.primary_key,
        update_timestamp_col=update_ts_col,
    )

    sanitized_rows = sanitize_row_values(deduplicated.iter_rows())
    batches = _execute_batched_upsert(
        sql,
        sanitized_rows,
        conn=conn,
        settings=settings,
        batch_size=batch_size,
    )

    duration_ms = _elapsed_ms(started)
    logger.info(
        "Loaded %d deduplicated rows into %s in %d batch(es)",
        len(sanitized_rows),
        spec.table,
        batches,
        extra={"duration_ms": duration_ms},
    )
    return LoadResult(
        dataset=dataset,
        target_table=spec.table,
        rows_processed=len(sanitized_rows),
        batches=batches,
        duration_ms=duration_ms,
    )


def load_silver_parquet_keys(
    dataset: str,
    keys: Sequence[str],
    storage_client: ObjectStorageClient,
    *,
    conn: Any | None = None,
    settings: Settings | None = None,
    batch_size: int = 2000,
    bucket: str | None = None,
) -> LoadResult:
    """Download Silver Parquet objects from S3/MinIO and bulk-upsert them into ``raw.*``."""
    started = time.perf_counter()
    spec = _resolve_silver_spec(dataset)

    if batch_size < 1:
        raise ValueError(f"batch_size must be >= 1, got {batch_size}.")

    if not keys:
        return LoadResult(
            dataset=dataset,
            target_table=spec.table,
            rows_processed=0,
            batches=0,
            duration_ms=_elapsed_ms(started),
        )

    resolved_bucket = bucket if bucket is not None else storage_client.settings.bucket_silver
    frames: list[pl.DataFrame] = []
    for key in keys:
        raw_bytes = storage_client.get_bytes(resolved_bucket, key)
        frame = pl.read_parquet(io.BytesIO(raw_bytes))
        frames.append(frame)

    combined = frames[0] if len(frames) == 1 else pl.concat(frames, how="diagonal_relaxed")
    result = load_silver_dataframe(
        dataset=dataset,
        df=combined,
        conn=conn,
        settings=settings,
        batch_size=batch_size,
    )
    return result.model_copy(update={"duration_ms": _elapsed_ms(started)})


def record_pipeline_run_audit(
    *,
    pipeline_name: str,
    source: str,
    status: str,
    rows_extracted: int = 0,
    rows_loaded: int = 0,
    rows_quarantined: int = 0,
    location_slug: str | None = None,
    target_date: date | None = None,
    duration_ms: int | None = None,
    error_message: str | None = None,
    run_id: str | None = None,
    engine: Engine | None = None,
    settings: Settings | None = None,
) -> str:
    """Build a ``PipelineRunRecord`` and persist it to ``meta.pipeline_runs``."""
    now = datetime.now(UTC)
    finished_at = now if status.strip().lower() in _TERMINAL_PIPELINE_STATUSES else None

    record_kwargs: dict[str, Any] = {
        "pipeline_name": pipeline_name,
        "source": source,
        "location_slug": location_slug,
        "target_date": target_date,
        "status": status,
        "rows_extracted": rows_extracted,
        "rows_loaded": rows_loaded,
        "rows_quarantined": rows_quarantined,
        "duration_ms": duration_ms,
        "error_message": error_message,
        "started_at": now,
        "finished_at": finished_at,
    }
    if run_id is not None:
        record_kwargs["run_id"] = run_id

    record = PipelineRunRecord(**record_kwargs)
    return log_pipeline_run(record, engine=engine, settings=settings)
