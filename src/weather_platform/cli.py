"""Command line interface for multi-source ingestion, 2-year backfill, and Silver auditing.

Subcommands (``weather-platform`` or ``python -m weather_platform.cli``):

* ``ingest-daily`` — incremental run for one target date across all (or selected) locations.
* ``backfill``     — resumable, chunked historical backfill with optional checkpoint file.
* ``audit-silver`` — DuckDB audit report over Silver Parquet (local directory or MinIO/S3).

Pipeline per (source, location, date-chunk):
Open-Meteo / Visual Crossing -> Bronze (.json.gz) -> Bronze contract + Pandera Silver gate ->
Silver Parquet (Snappy) / Quarantine -> PostgreSQL raw.* (idempotent upsert) ->
meta.pipeline_runs audit record.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import uuid
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any, TextIO

import duckdb
import polars as pl
import psycopg2
from botocore.exceptions import BotoCoreError, ClientError
from sqlalchemy.exc import SQLAlchemyError

from weather_platform.analytics.duckdb_queries import SilverDuckDBAnalytics
from weather_platform.config import Settings, get_settings
from weather_platform.db import create_db_engine
from weather_platform.etl.silver_pipeline import (
    ContractSlaBreachError,
    process_bronze_key_to_silver,
)
from weather_platform.ingestion import (
    DATASET_OPEN_METEO_AIR_QUALITY,
    DATASET_OPEN_METEO_FORECAST,
    DATASET_OPEN_METEO_WEATHER,
    DATASET_VISUAL_CROSSING_WEATHER,
    BronzeWriteResult,
    OpenMeteoClient,
    ResilientHttpClient,
    VisualCrossingClient,
    chunk_date_range,
    ingest_open_meteo_air_quality_chunk,
    ingest_open_meteo_forecast,
    ingest_open_meteo_weather_chunk,
    ingest_visual_crossing_chunk,
)
from weather_platform.locations import Location, LocationCatalog
from weather_platform.logging import get_logger
from weather_platform.storage import ObjectStorageClient
from weather_platform.warehouse.loader import (
    load_silver_parquet_keys,
    record_pipeline_run_audit,
    upsert_locations,
)

logger = get_logger(__name__)

EXIT_OK = 0
EXIT_FAILURE = 1
EXIT_USAGE = 2

SOURCE_WEATHER = "weather"
SOURCE_FORECAST = "forecast"
SOURCE_AIR_QUALITY = "air_quality"
SOURCE_VISUAL_CROSSING = "visual_crossing"

DAILY_SOURCES: tuple[str, ...] = (
    SOURCE_WEATHER,
    SOURCE_FORECAST,
    SOURCE_AIR_QUALITY,
    SOURCE_VISUAL_CROSSING,
)
DEFAULT_DAILY_SOURCES: tuple[str, ...] = (SOURCE_WEATHER, SOURCE_FORECAST, SOURCE_AIR_QUALITY)
BACKFILL_SOURCES: tuple[str, ...] = (SOURCE_WEATHER, SOURCE_AIR_QUALITY, SOURCE_VISUAL_CROSSING)
DEFAULT_BACKFILL_SOURCES: tuple[str, ...] = (SOURCE_WEATHER, SOURCE_AIR_QUALITY)

SOURCE_TO_DATASET_SOURCE: dict[str, str] = {
    SOURCE_WEATHER: DATASET_OPEN_METEO_WEATHER,
    SOURCE_FORECAST: DATASET_OPEN_METEO_FORECAST,
    SOURCE_AIR_QUALITY: DATASET_OPEN_METEO_AIR_QUALITY,
    SOURCE_VISUAL_CROSSING: DATASET_VISUAL_CROSSING_WEATHER,
}

SILVER_DATASETS: tuple[str, ...] = (
    "weather_daily",
    "weather_hourly",
    "air_quality_hourly",
    "weather_forecast_hourly",
)

PIPELINE_INGEST_DAILY = "ingest_daily"
PIPELINE_BACKFILL = "backfill"
FORECAST_DAYS = 7
DEFAULT_MIN_INTERVAL_SECONDS = 0.2
CHECKPOINT_VERSION = 1
MAX_ERROR_MESSAGE_CHARS = 1000

_SECRET_QUERY_RE = re.compile(
    r"(?i)\b(key|api_key|apikey|token|access_token|secret|password)=([^&\s'\"<>]+)"
)

# Infrastructure failures that make a whole run impossible (storage / database unreachable).
_INFRA_ERRORS: tuple[type[BaseException], ...] = (
    OSError,
    BotoCoreError,
    ClientError,
    psycopg2.Error,
    SQLAlchemyError,
)


class CliUsageError(Exception):
    """Raised for invalid user input that should terminate with exit code 2."""


# =============================================================================
# Parsing helpers
# =============================================================================


def _parse_iso_date(value: str) -> date:
    try:
        return date.fromisoformat(value.strip())
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"invalid date {value!r}; expected format YYYY-MM-DD"
        ) from exc


def _positive_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid integer {value!r}") from exc
    if parsed < 1:
        raise argparse.ArgumentTypeError(f"must be >= 1, got {parsed}")
    return parsed


def _non_negative_float(value: str) -> float:
    try:
        parsed = float(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"invalid number {value!r}") from exc
    if parsed < 0:
        raise argparse.ArgumentTypeError(f"must be >= 0, got {parsed}")
    return parsed


def _csv_items(value: str) -> tuple[str, ...]:
    """Split a comma-separated value into unique, lower-cased, non-empty items (order kept)."""
    items: list[str] = []
    for raw in value.split(","):
        item = raw.strip().lower()
        if item and item not in items:
            items.append(item)
    if not items:
        raise argparse.ArgumentTypeError("expected a non-empty comma-separated list")
    return tuple(items)


def _csv_choices(allowed: Sequence[str]) -> Callable[[str], tuple[str, ...]]:
    def _parse(value: str) -> tuple[str, ...]:
        items = _csv_items(value)
        invalid = [item for item in items if item not in allowed]
        if invalid:
            raise argparse.ArgumentTypeError(
                f"unsupported value(s): {', '.join(invalid)}. Allowed: {', '.join(allowed)}"
            )
        return items

    return _parse


def _sanitize_message(message: str) -> str:
    """Mask API keys / tokens embedded in URLs or error messages and truncate length."""
    masked = _SECRET_QUERY_RE.sub(lambda m: f"{m.group(1)}=***", message)
    if len(masked) > MAX_ERROR_MESSAGE_CHARS:
        return masked[: MAX_ERROR_MESSAGE_CHARS - 3] + "..."
    return masked


def _format_error(exc: BaseException) -> str:
    return _sanitize_message(f"{type(exc).__name__}: {exc}")


def _add_common_pipeline_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--locations",
        type=_csv_items,
        default=None,
        metavar="SLUG1,SLUG2",
        help="Comma-separated location slugs (default: all locations in config/locations.yaml).",
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--skip-existing",
        action="store_true",
        help="Do not re-fetch or overwrite existing Bronze objects (default behaviour).",
    )
    mode.add_argument(
        "--overwrite",
        action="store_true",
        help="Re-fetch upstream data and overwrite existing Bronze objects.",
    )
    parser.add_argument(
        "--skip-db",
        action="store_true",
        help="Skip PostgreSQL raw.* loading and meta.pipeline_runs audit logging.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the execution plan without calling APIs or touching storage / database.",
    )
    parser.add_argument(
        "--fail-on-sla-breach",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Fail a chunk when Silver quarantine ratio exceeds the contract SLA (default: on).",
    )


def build_parser() -> argparse.ArgumentParser:
    """Build the top-level ``weather-platform`` argument parser."""
    parser = argparse.ArgumentParser(
        prog="weather-platform",
        description="Weather & Air Quality Data Platform CLI (Vietnam & ASEAN).",
    )
    subparsers = parser.add_subparsers(dest="command", metavar="COMMAND", required=True)

    daily = subparsers.add_parser(
        "ingest-daily",
        help="Run the daily incremental pipeline (Bronze -> Silver -> raw.* -> audit).",
        description="Run the daily incremental pipeline for a single target date.",
    )
    daily.add_argument(
        "--target-date",
        type=_parse_iso_date,
        default=None,
        metavar="YYYY-MM-DD",
        help="Observation date to ingest (default: yesterday in UTC).",
    )
    daily.add_argument(
        "--sources",
        type=_csv_choices(DAILY_SOURCES),
        default=DEFAULT_DAILY_SOURCES,
        metavar="SRC1,SRC2",
        help=f"Comma-separated sources from {', '.join(DAILY_SOURCES)} "
        f"(default: {','.join(DEFAULT_DAILY_SOURCES)}).",
    )
    daily.add_argument(
        "--forecast-issued-date",
        type=_parse_iso_date,
        default=None,
        metavar="YYYY-MM-DD",
        help="Forecast snapshot issue date (default: today in each location's timezone).",
    )
    daily.add_argument(
        "--min-interval",
        type=_non_negative_float,
        default=DEFAULT_MIN_INTERVAL_SECONDS,
        metavar="SECONDS",
        help="Minimum pacing interval between HTTP requests "
        f"(default: {DEFAULT_MIN_INTERVAL_SECONDS}).",
    )
    _add_common_pipeline_args(daily)

    backfill = subparsers.add_parser(
        "backfill",
        help="Run a resumable chunked historical backfill.",
        description="Backfill a historical date range in safe chunks (default: monthly).",
    )
    backfill.add_argument(
        "--start-date",
        type=_parse_iso_date,
        required=True,
        metavar="YYYY-MM-DD",
        help="First date to backfill (inclusive).",
    )
    backfill.add_argument(
        "--end-date",
        type=_parse_iso_date,
        required=True,
        metavar="YYYY-MM-DD",
        help="Last date to backfill (inclusive).",
    )
    backfill.add_argument(
        "--sources",
        type=_csv_choices(BACKFILL_SOURCES),
        default=DEFAULT_BACKFILL_SOURCES,
        metavar="SRC1,SRC2",
        help=f"Comma-separated sources from {', '.join(BACKFILL_SOURCES)} "
        f"(default: {','.join(DEFAULT_BACKFILL_SOURCES)}).",
    )
    backfill.add_argument(
        "--chunk-days",
        type=_positive_int,
        default=31,
        metavar="N",
        help="Maximum days per API request chunk (default: 31, aligned to calendar months).",
    )
    backfill.add_argument(
        "--checkpoint-file",
        type=Path,
        default=None,
        metavar="PATH",
        help="JSON file recording completed chunks so interrupted backfills resume quickly.",
    )
    backfill.add_argument(
        "--min-interval",
        type=_non_negative_float,
        default=DEFAULT_MIN_INTERVAL_SECONDS,
        metavar="SECONDS",
        help="Minimum pacing interval between HTTP requests "
        f"(default: {DEFAULT_MIN_INTERVAL_SECONDS}).",
    )
    _add_common_pipeline_args(backfill)

    audit = subparsers.add_parser(
        "audit-silver",
        help="Print a DuckDB audit report over Silver Parquet datasets.",
        description="Audit Silver Parquet completeness and coverage using DuckDB.",
    )
    audit.add_argument(
        "--datasets",
        type=_csv_choices(SILVER_DATASETS),
        default=SILVER_DATASETS,
        metavar="DS1,DS2",
        help=f"Comma-separated Silver datasets (default: {','.join(SILVER_DATASETS)}).",
    )
    audit.add_argument(
        "--local-root",
        type=Path,
        default=None,
        metavar="PATH",
        help="Local Hive-partitioned Silver directory (default: read from MinIO/S3 settings).",
    )
    audit.add_argument("--json", action="store_true", help="Emit the report as JSON.")
    return parser


# =============================================================================
# Planning
# =============================================================================


@dataclass(frozen=True)
class IngestTask:
    """One unit of work: a single source/location/date-range request."""

    source: str
    location: Location
    date_start: date
    date_end: date
    forecast_issued_date: date | None = None

    @property
    def dataset_source(self) -> str:
        """Bronze dataset source name (e.g. ``open_meteo_weather``)."""
        return SOURCE_TO_DATASET_SOURCE[self.source]

    @property
    def checkpoint_key(self) -> str:
        """Stable identifier used by the backfill checkpoint file."""
        return (
            f"{self.dataset_source}|{self.location.slug}|"
            f"{self.date_start.isoformat()}|{self.date_end.isoformat()}"
        )


def resolve_locations(catalog: LocationCatalog, slugs: Sequence[str] | None) -> list[Location]:
    """Resolve requested slugs against the catalog (all locations when ``slugs`` is None)."""
    if slugs is None:
        return list(catalog.locations)

    resolved: list[Location] = []
    unknown: list[str] = []
    for slug in slugs:
        location = catalog.get_by_slug(slug)
        if location is None:
            unknown.append(slug)
        else:
            resolved.append(location)
    if unknown:
        known = ", ".join(loc.slug for loc in catalog.locations)
        raise CliUsageError(f"unknown location slug(s): {', '.join(unknown)}. Known: {known}")
    return resolved


def plan_daily_tasks(
    locations: Sequence[Location],
    sources: Sequence[str],
    target_date: date,
    forecast_issued_date: date | None = None,
) -> list[IngestTask]:
    """Build ingest tasks for a single-day incremental run."""
    tasks: list[IngestTask] = []
    for location in locations:
        for source in sources:
            tasks.append(
                IngestTask(
                    source=source,
                    location=location,
                    date_start=target_date,
                    date_end=target_date,
                    forecast_issued_date=(
                        forecast_issued_date if source == SOURCE_FORECAST else None
                    ),
                )
            )
    return tasks


def plan_backfill_tasks(
    locations: Sequence[Location],
    sources: Sequence[str],
    start_date: date,
    end_date: date,
    chunk_days: int,
) -> list[IngestTask]:
    """Build ingest tasks for a chunked historical backfill."""
    chunks = chunk_date_range(start_date, end_date, max_days=chunk_days)
    return [
        IngestTask(source=source, location=location, date_start=c_start, date_end=c_end)
        for source in sources
        for location in locations
        for c_start, c_end in chunks
    ]


# =============================================================================
# Checkpointing
# =============================================================================


class Checkpoint:
    """JSON checkpoint of completed ``(dataset_source, location, date range)`` chunks."""

    def __init__(self, path: Path | None) -> None:
        self._path = path
        self._completed: set[str] = set()
        if path is not None and path.exists():
            self._completed = self._load(path)

    @staticmethod
    def _load(path: Path) -> set[str]:
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise CliUsageError(f"cannot read checkpoint file {path}: {exc}") from exc
        if not isinstance(data, dict) or not isinstance(data.get("completed"), list):
            raise CliUsageError(f"checkpoint file {path} has an unexpected structure")
        return {str(item) for item in data["completed"]}

    @property
    def path(self) -> Path | None:
        """Checkpoint file path, or None when checkpointing is disabled."""
        return self._path

    def __len__(self) -> int:
        return len(self._completed)

    def is_done(self, key: str) -> bool:
        """Return True when the chunk key was previously completed."""
        return key in self._completed

    def mark_done(self, key: str) -> None:
        """Record a completed chunk and atomically persist the checkpoint file."""
        if key in self._completed:
            return
        self._completed.add(key)
        if self._path is None:
            return
        self._path.parent.mkdir(parents=True, exist_ok=True)
        tmp_path = self._path.with_name(self._path.name + ".tmp")
        document = {"version": CHECKPOINT_VERSION, "completed": sorted(self._completed)}
        tmp_path.write_text(json.dumps(document, indent=2), encoding="utf-8")
        os.replace(tmp_path, self._path)


# =============================================================================
# Execution
# =============================================================================


@dataclass(frozen=True)
class RunOptions:
    """Behavioural options shared by ``ingest-daily`` and ``backfill``."""

    pipeline_name: str
    skip_existing: bool = True
    overwrite: bool = False
    skip_db: bool = False
    fail_on_sla_breach: bool = True


@dataclass
class PipelineServices:
    """Injectable collaborators used by the pipeline runner."""

    settings: Settings
    catalog: LocationCatalog
    storage_client: ObjectStorageClient
    open_meteo: OpenMeteoClient
    visual_crossing: VisualCrossingClient
    db_conn: Any | None = None
    db_engine: Any | None = None

    @property
    def valid_slugs(self) -> set[str]:
        """Location slugs accepted by the Silver contract gate."""
        return {loc.slug for loc in self.catalog.locations}


@dataclass
class RunSummary:
    """Aggregated outcome of an ingestion run."""

    pipeline_name: str
    tasks_total: int = 0
    succeeded: int = 0
    failed: int = 0
    skipped_checkpoint: int = 0
    skipped_unconfigured: int = 0
    bronze_written: int = 0
    bronze_skipped: int = 0
    rows_extracted: int = 0
    rows_valid: int = 0
    rows_quarantined: int = 0
    rows_loaded: int = 0
    audit_errors: int = 0
    locations_upserted: int = 0
    failures: list[dict[str, str]] = field(default_factory=list)

    @property
    def exit_code(self) -> int:
        """Non-zero when at least one chunk failed."""
        return EXIT_FAILURE if self.failed else EXIT_OK

    def render(self) -> str:
        """Render a human-readable multi-line summary."""
        lines = [
            f"=== {self.pipeline_name} summary ===",
            f"tasks: {self.tasks_total} (succeeded={self.succeeded}, failed={self.failed}, "
            f"skipped_checkpoint={self.skipped_checkpoint}, "
            f"skipped_unconfigured={self.skipped_unconfigured})",
            f"bronze: written={self.bronze_written} skipped_existing={self.bronze_skipped}",
            f"rows: extracted={self.rows_extracted} valid={self.rows_valid} "
            f"quarantined={self.rows_quarantined} loaded={self.rows_loaded}",
            f"locations_upserted: {self.locations_upserted}  audit_errors: {self.audit_errors}",
        ]
        if self.failures:
            lines.append("failed chunks:")
            for failure in self.failures:
                lines.append(
                    f"  - {failure['dataset_source']} {failure['location_slug']} "
                    f"{failure['date_start']}..{failure['date_end']}: {failure['error']}"
                )
        return "\n".join(lines)


def _ingest_bronze(
    task: IngestTask,
    services: PipelineServices,
    options: RunOptions,
) -> BronzeWriteResult | None:
    common: dict[str, Any] = {
        "storage_client": services.storage_client,
        "skip_existing": options.skip_existing,
        "overwrite": options.overwrite,
    }
    if task.source == SOURCE_WEATHER:
        return ingest_open_meteo_weather_chunk(
            task.location,
            task.date_start,
            task.date_end,
            client=services.open_meteo,
            **common,
        )
    if task.source == SOURCE_AIR_QUALITY:
        return ingest_open_meteo_air_quality_chunk(
            task.location,
            task.date_start,
            task.date_end,
            client=services.open_meteo,
            **common,
        )
    if task.source == SOURCE_FORECAST:
        return ingest_open_meteo_forecast(
            task.location,
            client=services.open_meteo,
            forecast_days=FORECAST_DAYS,
            issued_date=task.forecast_issued_date,
            **common,
        )
    if task.source == SOURCE_VISUAL_CROSSING:
        return ingest_visual_crossing_chunk(
            task.location,
            task.date_start,
            task.date_end,
            client=services.visual_crossing,
            **common,
        )
    raise ValueError(f"Unsupported source: {task.source!r}")


def _audit_task(
    task: IngestTask,
    services: PipelineServices,
    options: RunOptions,
    summary: RunSummary,
    *,
    run_id: str,
    status: str,
    rows_extracted: int,
    rows_loaded: int,
    rows_quarantined: int,
    duration_ms: int,
    error_message: str | None,
) -> None:
    if options.skip_db:
        return
    try:
        record_pipeline_run_audit(
            pipeline_name=options.pipeline_name,
            source=task.dataset_source,
            status=status,
            rows_extracted=rows_extracted,
            rows_loaded=rows_loaded,
            rows_quarantined=rows_quarantined,
            location_slug=task.location.slug,
            target_date=task.date_start,
            duration_ms=duration_ms,
            error_message=error_message,
            run_id=run_id,
            engine=services.db_engine,
            settings=services.settings,
        )
    except _INFRA_ERRORS as exc:
        summary.audit_errors += 1
        logger.error(
            "Failed to write meta.pipeline_runs audit record",
            extra={
                "run_id": run_id,
                "source": task.dataset_source,
                "location_slug": task.location.slug,
                "error": _format_error(exc),
            },
        )


def _execute_task(
    task: IngestTask,
    services: PipelineServices,
    options: RunOptions,
    summary: RunSummary,
    checkpoint: Checkpoint | None,
) -> None:
    """Run Bronze -> Silver -> raw.* -> audit for one task, isolating failures per task."""
    if checkpoint is not None and not options.overwrite and checkpoint.is_done(task.checkpoint_key):
        summary.skipped_checkpoint += 1
        return

    run_id = str(uuid.uuid4())
    started = time.perf_counter()
    rows_extracted = rows_valid = rows_quarantined = rows_loaded = 0

    try:
        bronze = _ingest_bronze(task, services, options)
        if bronze is None:
            summary.skipped_unconfigured += 1
            return
        if bronze.skipped:
            summary.bronze_skipped += 1
        else:
            summary.bronze_written += 1

        silver_results = process_bronze_key_to_silver(
            task.dataset_source,
            bronze.key,
            task.location,
            services.storage_client,
            run_id=run_id,
            fail_on_sla_breach=options.fail_on_sla_breach,
            valid_slugs=services.valid_slugs,
            forecast_issued_date=bronze.date_start if task.source == SOURCE_FORECAST else None,
        )
        for result in silver_results:
            rows_extracted += result.rows_extracted
            rows_valid += result.rows_valid
            rows_quarantined += result.rows_quarantined

        if not options.skip_db:
            for result in silver_results:
                if not result.silver_keys:
                    continue
                load_result = load_silver_parquet_keys(
                    result.dataset,
                    result.silver_keys,
                    services.storage_client,
                    conn=services.db_conn,
                    settings=services.settings,
                )
                rows_loaded += load_result.rows_processed
    except Exception as exc:  # isolate every chunk failure, report it, and continue the run
        if isinstance(exc, ContractSlaBreachError):
            rows_extracted += exc.total_rows
            rows_quarantined += exc.quarantined_count
        duration_ms = int((time.perf_counter() - started) * 1000)
        error_message = _format_error(exc)
        summary.failed += 1
        summary.rows_extracted += rows_extracted
        summary.rows_valid += rows_valid
        summary.rows_quarantined += rows_quarantined
        summary.rows_loaded += rows_loaded
        summary.failures.append(
            {
                "dataset_source": task.dataset_source,
                "location_slug": task.location.slug,
                "date_start": task.date_start.isoformat(),
                "date_end": task.date_end.isoformat(),
                "error": error_message,
            }
        )
        logger.error(
            "Ingestion chunk failed",
            extra={
                "run_id": run_id,
                "source": task.dataset_source,
                "location_slug": task.location.slug,
                "date_start": task.date_start.isoformat(),
                "date_end": task.date_end.isoformat(),
                "error": error_message,
                "duration_ms": duration_ms,
            },
        )
        _audit_task(
            task,
            services,
            options,
            summary,
            run_id=run_id,
            status="failed",
            rows_extracted=rows_extracted,
            rows_loaded=rows_loaded,
            rows_quarantined=rows_quarantined,
            duration_ms=duration_ms,
            error_message=error_message,
        )
        return

    duration_ms = int((time.perf_counter() - started) * 1000)
    summary.succeeded += 1
    summary.rows_extracted += rows_extracted
    summary.rows_valid += rows_valid
    summary.rows_quarantined += rows_quarantined
    summary.rows_loaded += rows_loaded
    logger.info(
        "Ingestion chunk completed",
        extra={
            "run_id": run_id,
            "source": task.dataset_source,
            "location_slug": task.location.slug,
            "date_start": task.date_start.isoformat(),
            "date_end": task.date_end.isoformat(),
            "rows_extracted": rows_extracted,
            "rows_loaded": rows_loaded,
            "rows_quarantined": rows_quarantined,
            "duration_ms": duration_ms,
        },
    )
    _audit_task(
        task,
        services,
        options,
        summary,
        run_id=run_id,
        status="success",
        rows_extracted=rows_extracted,
        rows_loaded=rows_loaded,
        rows_quarantined=rows_quarantined,
        duration_ms=duration_ms,
        error_message=None,
    )
    if checkpoint is not None:
        checkpoint.mark_done(task.checkpoint_key)


def run_tasks(
    tasks: Sequence[IngestTask],
    services: PipelineServices,
    options: RunOptions,
    *,
    checkpoint: Checkpoint | None = None,
) -> RunSummary:
    """Execute ingest tasks sequentially, upserting the location catalog first."""
    summary = RunSummary(pipeline_name=options.pipeline_name, tasks_total=len(tasks))

    if not options.skip_db:
        location_result = upsert_locations(
            services.catalog,
            conn=services.db_conn,
            settings=services.settings,
        )
        summary.locations_upserted = location_result.rows_processed

    for task in tasks:
        _execute_task(task, services, options, summary, checkpoint)
    return summary


@contextmanager
def build_services(
    *,
    settings: Settings,
    catalog: LocationCatalog,
    skip_db: bool,
    min_interval: float,
    storage_client: ObjectStorageClient | None = None,
    http_client: ResilientHttpClient | None = None,
    db_conn: Any | None = None,
    db_engine: Any | None = None,
) -> Iterator[PipelineServices]:
    """Create pipeline collaborators, closing only the resources this function owns."""
    owns_http = http_client is None
    http = http_client if http_client is not None else _build_http_client(min_interval)
    storage = (
        storage_client if storage_client is not None else ObjectStorageClient(settings.storage)
    )
    engine = db_engine
    owns_engine = False
    if not skip_db and engine is None:
        engine = create_db_engine(settings=settings.postgres)
        owns_engine = True

    try:
        storage.ensure_default_buckets()
        yield PipelineServices(
            settings=settings,
            catalog=catalog,
            storage_client=storage,
            open_meteo=OpenMeteoClient(http_client=http, settings=settings.external_apis),
            visual_crossing=VisualCrossingClient(http_client=http, settings=settings.external_apis),
            db_conn=db_conn,
            db_engine=engine,
        )
    finally:
        if owns_http:
            http.close()
        if owns_engine and engine is not None:
            engine.dispose()


def _build_http_client(min_interval: float) -> ResilientHttpClient:
    return ResilientHttpClient(min_interval_seconds=min_interval)


# =============================================================================
# Command handlers
# =============================================================================


def _resolve_write_mode(args: argparse.Namespace) -> tuple[bool, bool]:
    """Return ``(skip_existing, overwrite)`` from mutually exclusive CLI flags."""
    if args.overwrite:
        return False, True
    return True, False


def _load_catalog(settings: Settings) -> LocationCatalog:
    try:
        return LocationCatalog.from_yaml(settings.locations_config_path)
    except (FileNotFoundError, ValueError) as exc:
        raise CliUsageError(f"cannot load locations catalog: {exc}") from exc


def _visual_crossing_configured(settings: Settings) -> bool:
    key = settings.external_apis.visualcrossing_api_key
    return bool(key and key.strip())


def _describe_locations(locations: Sequence[Location]) -> str:
    slugs = [loc.slug for loc in locations]
    shown = ", ".join(slugs[:6]) + (", ..." if len(slugs) > 6 else "")
    return f"locations: {len(slugs)} ({shown})"


def _render_dry_run(
    *,
    title: str,
    lines: Sequence[str],
    out: TextIO,
) -> None:
    print(f"[dry-run] {title}", file=out)
    for line in lines:
        print(f"  {line}", file=out)
    print("[dry-run] No API calls, storage writes, or database writes were performed.", file=out)


def _dry_run_daily(
    args: argparse.Namespace,
    settings: Settings,
    locations: Sequence[Location],
    target_date: date,
    out: TextIO,
) -> None:
    lines = [
        f"target_date: {target_date.isoformat()}",
        _describe_locations(locations),
        f"sources: {', '.join(args.sources)}",
    ]
    total_requests = 0
    for source in args.sources:
        if source == SOURCE_VISUAL_CROSSING and not _visual_crossing_configured(settings):
            lines.append(f"{source}: skipped (VISUALCROSSING_API_KEY is not configured)")
            continue
        total_requests += len(locations)
        lines.append(f"{source}: {len(locations)} request(s)")
    lines.append(f"total HTTP requests: {total_requests}")
    lines.append(f"write mode: {'overwrite' if args.overwrite else 'skip-existing'}")
    lines.append(f"database: {'skipped (--skip-db)' if args.skip_db else 'raw.* + meta audit'}")
    _render_dry_run(title="ingest-daily plan", lines=lines, out=out)


def _dry_run_backfill(
    args: argparse.Namespace,
    settings: Settings,
    locations: Sequence[Location],
    out: TextIO,
) -> None:
    chunks = chunk_date_range(args.start_date, args.end_date, max_days=args.chunk_days)
    total_days = (args.end_date - args.start_date).days + 1
    lines = [
        f"range: {args.start_date.isoformat()} .. {args.end_date.isoformat()} ({total_days} days)",
        f"chunk_days: {args.chunk_days} -> {len(chunks)} chunks per (source, location)",
        _describe_locations(locations),
    ]
    total_requests = 0
    for source in args.sources:
        if source == SOURCE_VISUAL_CROSSING and not _visual_crossing_configured(settings):
            lines.append(f"{source}: skipped (VISUALCROSSING_API_KEY is not configured)")
            continue
        requests = len(locations) * len(chunks)
        total_requests += requests
        lines.append(f"{source}: {len(locations)} locations x {len(chunks)} chunks = {requests}")
    lines.append(f"total HTTP requests: {total_requests}")
    lines.append(
        f"estimated pacing time at min-interval {args.min_interval}s: "
        f"{total_requests * args.min_interval:.0f}s"
    )
    lines.append(f"write mode: {'overwrite' if args.overwrite else 'skip-existing'}")
    if args.checkpoint_file is not None:
        lines.append(f"checkpoint file: {args.checkpoint_file}")
    lines.append(f"database: {'skipped (--skip-db)' if args.skip_db else 'raw.* + meta audit'}")
    _render_dry_run(title="backfill plan", lines=lines, out=out)


def run_ingest_daily(
    args: argparse.Namespace,
    *,
    settings: Settings,
    catalog: LocationCatalog,
    out: TextIO,
    storage_client: ObjectStorageClient | None = None,
    http_client: ResilientHttpClient | None = None,
    db_conn: Any | None = None,
    db_engine: Any | None = None,
) -> int:
    """Handle the ``ingest-daily`` subcommand."""
    target_date = (
        args.target_date
        if args.target_date is not None
        else datetime.now(UTC).date() - timedelta(1)
    )
    locations = resolve_locations(catalog, args.locations)

    if args.dry_run:
        _dry_run_daily(args, settings, locations, target_date, out)
        return EXIT_OK

    skip_existing, overwrite = _resolve_write_mode(args)
    options = RunOptions(
        pipeline_name=PIPELINE_INGEST_DAILY,
        skip_existing=skip_existing,
        overwrite=overwrite,
        skip_db=args.skip_db,
        fail_on_sla_breach=args.fail_on_sla_breach,
    )
    tasks = plan_daily_tasks(locations, args.sources, target_date, args.forecast_issued_date)
    return _run_and_report(
        tasks,
        options,
        settings=settings,
        catalog=catalog,
        out=out,
        min_interval=args.min_interval,
        checkpoint=None,
        storage_client=storage_client,
        http_client=http_client,
        db_conn=db_conn,
        db_engine=db_engine,
    )


def run_backfill(
    args: argparse.Namespace,
    *,
    settings: Settings,
    catalog: LocationCatalog,
    out: TextIO,
    storage_client: ObjectStorageClient | None = None,
    http_client: ResilientHttpClient | None = None,
    db_conn: Any | None = None,
    db_engine: Any | None = None,
) -> int:
    """Handle the ``backfill`` subcommand."""
    if args.start_date > args.end_date:
        raise CliUsageError(
            f"--start-date ({args.start_date.isoformat()}) must be <= "
            f"--end-date ({args.end_date.isoformat()})"
        )
    locations = resolve_locations(catalog, args.locations)

    if args.dry_run:
        _dry_run_backfill(args, settings, locations, out)
        return EXIT_OK

    skip_existing, overwrite = _resolve_write_mode(args)
    options = RunOptions(
        pipeline_name=PIPELINE_BACKFILL,
        skip_existing=skip_existing,
        overwrite=overwrite,
        skip_db=args.skip_db,
        fail_on_sla_breach=args.fail_on_sla_breach,
    )
    tasks = plan_backfill_tasks(
        locations,
        args.sources,
        args.start_date,
        args.end_date,
        args.chunk_days,
    )
    checkpoint = Checkpoint(args.checkpoint_file)
    return _run_and_report(
        tasks,
        options,
        settings=settings,
        catalog=catalog,
        out=out,
        min_interval=args.min_interval,
        checkpoint=checkpoint,
        storage_client=storage_client,
        http_client=http_client,
        db_conn=db_conn,
        db_engine=db_engine,
    )


def _run_and_report(
    tasks: Sequence[IngestTask],
    options: RunOptions,
    *,
    settings: Settings,
    catalog: LocationCatalog,
    out: TextIO,
    min_interval: float,
    checkpoint: Checkpoint | None,
    storage_client: ObjectStorageClient | None,
    http_client: ResilientHttpClient | None,
    db_conn: Any | None,
    db_engine: Any | None,
) -> int:
    try:
        with build_services(
            settings=settings,
            catalog=catalog,
            skip_db=options.skip_db,
            min_interval=min_interval,
            storage_client=storage_client,
            http_client=http_client,
            db_conn=db_conn,
            db_engine=db_engine,
        ) as services:
            summary = run_tasks(tasks, services, options, checkpoint=checkpoint)
    except _INFRA_ERRORS as exc:
        print(f"error: infrastructure failure: {_format_error(exc)}", file=sys.stderr)
        return EXIT_FAILURE

    print(summary.render(), file=out)
    return summary.exit_code


def _frame_rows(df: pl.DataFrame) -> list[dict[str, Any]]:
    return df.to_dicts()


def _render_frame(df: pl.DataFrame) -> str:
    with pl.Config(tbl_rows=40, tbl_cols=-1, tbl_width_chars=200):
        return str(df)


def run_audit_silver(
    args: argparse.Namespace,
    *,
    settings: Settings,
    out: TextIO,
) -> int:
    """Handle the ``audit-silver`` subcommand."""
    if args.local_root is not None:
        analytics = SilverDuckDBAnalytics(local_root=args.local_root)
        mode = "local"
    else:
        analytics = SilverDuckDBAnalytics(storage_settings=settings.storage)
        mode = "s3"

    report: dict[str, Any] = {"mode": mode, "datasets": {}, "city_climate_aqi_overview": []}
    errors: list[str] = []
    overview_frame: pl.DataFrame | None = None
    try:
        for dataset in args.datasets:
            entry: dict[str, Any] = {}
            try:
                entry["summary"] = _frame_rows(analytics.dataset_summary(dataset))
                entry["location_completeness"] = _frame_rows(
                    analytics.location_completeness(dataset)
                )
            except duckdb.Error as exc:
                entry["error"] = _sanitize_message(str(exc))
                errors.append(f"{dataset}: {entry['error']}")
            report["datasets"][dataset] = entry

        try:
            overview_frame = analytics.city_climate_aqi_overview()
            report["city_climate_aqi_overview"] = _frame_rows(overview_frame)
        except duckdb.Error as exc:
            errors.append(f"city_climate_aqi_overview: {_sanitize_message(str(exc))}")
    finally:
        analytics.close()

    report["errors"] = errors

    if args.json:
        print(json.dumps(report, indent=2, default=str), file=out)
    else:
        _print_audit_text(report, overview_frame, out)
    return EXIT_FAILURE if errors else EXIT_OK


def _print_audit_text(
    report: dict[str, Any],
    overview: pl.DataFrame | None,
    out: TextIO,
) -> None:
    print(f"=== Silver audit (mode={report['mode']}) ===", file=out)
    for dataset, entry in report["datasets"].items():
        print(f"\n[{dataset}]", file=out)
        if "error" in entry:
            print(f"  unavailable: {entry['error']}", file=out)
            continue
        for row in entry["summary"]:
            print(
                f"  rows={row['total_rows']} locations={row['location_count']} "
                f"range={row['min_date']}..{row['max_date']} "
                f"completeness={row['completeness_pct']}%",
                file=out,
            )
        completeness = entry["location_completeness"]
        if completeness:
            pcts = [float(r["completeness_pct"]) for r in completeness]
            print(
                f"  location-months={len(completeness)} "
                f"min_completeness={min(pcts):.2f}% avg_completeness={sum(pcts) / len(pcts):.2f}%",
                file=out,
            )
            lowest = sorted(completeness, key=lambda r: float(r["completeness_pct"]))[:5]
            for row in lowest:
                print(
                    f"    lowest: {row['location_slug']} {row['year']}-{int(row['month']):02d} "
                    f"rows={row['total_rows']}/{row['expected_rows']} "
                    f"({row['completeness_pct']}%)",
                    file=out,
                )
    print("\n[city_climate_aqi_overview]", file=out)
    if overview is None or overview.is_empty():
        print("  (no weather_daily / air_quality_hourly data available)", file=out)
    else:
        print(_render_frame(overview), file=out)
    for error in report["errors"]:
        print(f"warning: {error}", file=out)


# =============================================================================
# Entry point
# =============================================================================


def _exit_code_from_system_exit(code: object) -> int:
    if code is None:
        return EXIT_OK
    if isinstance(code, int):
        return code
    return EXIT_FAILURE


def main(
    argv: Sequence[str] | None = None,
    *,
    settings: Settings | None = None,
    catalog: LocationCatalog | None = None,
    storage_client: ObjectStorageClient | None = None,
    http_client: ResilientHttpClient | None = None,
    db_conn: Any | None = None,
    db_engine: Any | None = None,
    out: TextIO | None = None,
) -> int:
    """Run the CLI and return a process exit code (0 ok, 1 runtime failure, 2 usage error).

    All keyword-only collaborators exist for dependency injection in offline tests; production
    invocations (``weather-platform ...``) build them from environment settings.
    """
    parser = build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return _exit_code_from_system_exit(exc.code)

    stream = out if out is not None else sys.stdout
    try:
        resolved_settings = settings if settings is not None else get_settings()
        if args.command == "audit-silver":
            return run_audit_silver(args, settings=resolved_settings, out=stream)

        resolved_catalog = catalog if catalog is not None else _load_catalog(resolved_settings)
        handler = run_ingest_daily if args.command == "ingest-daily" else run_backfill
        return handler(
            args,
            settings=resolved_settings,
            catalog=resolved_catalog,
            out=stream,
            storage_client=storage_client,
            http_client=http_client,
            db_conn=db_conn,
            db_engine=db_engine,
        )
    except CliUsageError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return EXIT_USAGE


if __name__ == "__main__":
    raise SystemExit(main())
