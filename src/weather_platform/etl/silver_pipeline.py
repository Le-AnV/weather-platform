"""Silver contract gate, Quarantine audit routing, and Hive-partitioned Parquet writer."""

from __future__ import annotations

import io
import re
from datetime import date, datetime
from typing import Any

import polars as pl
from pydantic import BaseModel, ConfigDict, Field

from weather_platform.contracts.loader import DataContract, load_contract
from weather_platform.contracts.validators import (
    deduplicate_by_primary_key,
    unwrap_bronze_payload,
    validate_bronze_payload,
    validate_silver_dataframe,
)
from weather_platform.etl.transforms import (
    transform_open_meteo_air_quality,
    transform_open_meteo_forecast,
    transform_open_meteo_weather,
    transform_visual_crossing_weather,
)
from weather_platform.locations import Location
from weather_platform.logging import get_logger
from weather_platform.storage import ObjectStorageClient, build_quarantine_key, build_silver_key

logger = get_logger(__name__)

_DT_PARTITION_RE = re.compile(r"dt=(\d{4}-\d{2}-\d{2})")

_PARTITION_DATE_COLUMN: dict[str, str] = {
    "weather_daily": "obs_date",
    "weather_hourly": "obs_date",
    "air_quality_hourly": "obs_date",
    "weather_forecast_hourly": "forecast_issued_date",
}

_BRONZE_SOURCE_ALIASES: dict[str, str] = {
    "open_meteo_weather": "open_meteo_weather",
    "open_meteo_air_quality": "open_meteo_air_quality",
    "open_meteo_forecast": "open_meteo_forecast",
    "visual_crossing_weather": "visual_crossing_weather",
    "visual_crossing": "visual_crossing_weather",
}


class BronzeContractError(ValueError):
    """Raised when a Bronze payload fails hard contract requirements before Silver transform."""

    def __init__(self, contract_name: str, bronze_key: str, errors: list[str]) -> None:
        self.contract_name = contract_name
        self.bronze_key = bronze_key
        self.errors = errors
        joined = "; ".join(errors)
        super().__init__(f"Bronze contract '{contract_name}' failed for '{bronze_key}': {joined}")


class ContractSlaBreachError(RuntimeError):
    """Raised when a Silver batch exceeds its contract's max_quarantine_ratio SLA."""

    def __init__(
        self,
        *,
        dataset: str,
        run_id: str,
        quarantine_ratio: float,
        max_quarantine_ratio: float,
        quarantined_count: int,
        total_rows: int,
        quarantine_key: str | None = None,
    ) -> None:
        self.dataset = dataset
        self.run_id = run_id
        self.quarantine_ratio = quarantine_ratio
        self.max_quarantine_ratio = max_quarantine_ratio
        self.quarantined_count = quarantined_count
        self.total_rows = total_rows
        self.quarantine_key = quarantine_key
        super().__init__(
            f"Silver contract SLA breached for dataset '{dataset}' (run_id={run_id}): "
            f"{quarantined_count}/{total_rows} rows quarantined ({quarantine_ratio:.2%}) "
            f"exceeds max_quarantine_ratio={max_quarantine_ratio:.2%}. "
            f"Quarantine audit key: {quarantine_key}"
        )


class SilverBatchResult(BaseModel):
    """Execution summary for a single Silver validation and Parquet write batch."""

    model_config = ConfigDict(frozen=True)

    dataset: str
    run_id: str
    rows_extracted: int
    rows_valid: int
    rows_quarantined: int
    silver_keys: list[str] = Field(default_factory=list)
    quarantine_key: str | None = None
    violation_counts: dict[str, int] = Field(default_factory=dict)
    quarantine_ratio: float = 0.0
    sla_breached: bool = False


def _dataframe_to_snappy_parquet_bytes(df: pl.DataFrame) -> bytes:
    buffer = io.BytesIO()
    df.write_parquet(buffer, compression="snappy")
    return buffer.getvalue()


def _write_hive_silver_partitions(
    *,
    dataset: str,
    valid_df: pl.DataFrame,
    contract: DataContract,
    storage_client: ObjectStorageClient,
) -> list[str]:
    if valid_df.height == 0:
        return []

    date_col = _PARTITION_DATE_COLUMN.get(dataset, "obs_date")
    if date_col not in valid_df.columns:
        raise ValueError(f"Partition date column '{date_col}' not found in dataset '{dataset}'.")

    silver_bucket = storage_client.settings.bucket_silver
    partitioned = valid_df.with_columns(
        pl.col(date_col).dt.year().alias("_part_year"),
        pl.col(date_col).dt.month().alias("_part_month"),
    )

    silver_keys: list[str] = []
    groups = partitioned.partition_by(
        ["_part_year", "_part_month", "location_slug"],
        as_dict=True,
        include_key=True,
    )

    for (part_year, part_month, part_slug), group_df in sorted(groups.items()):
        part_clean = group_df.drop(["_part_year", "_part_month"]).select(contract.column_names)
        silver_key = build_silver_key(
            dataset=dataset,
            year=int(part_year),
            month=int(part_month),
            location_slug=str(part_slug),
            filename="data.parquet",
        )

        if storage_client.object_exists(silver_bucket, silver_key):
            existing_bytes = storage_client.get_bytes(silver_bucket, silver_key)
            existing_df = pl.read_parquet(io.BytesIO(existing_bytes)).select(contract.column_names)
            merged_df = deduplicate_by_primary_key(
                pl.concat([existing_df, part_clean], how="vertical"),
                contract,
            )
        else:
            merged_df = deduplicate_by_primary_key(part_clean, contract)

        parquet_bytes = _dataframe_to_snappy_parquet_bytes(merged_df)
        storage_client.put_bytes(
            bucket=silver_bucket,
            key=silver_key,
            data=parquet_bytes,
            content_type="application/octet-stream",
        )
        silver_keys.append(silver_key)

    return silver_keys


def process_dataframe_to_silver(
    dataset: str,
    df: pl.DataFrame,
    storage_client: ObjectStorageClient,
    *,
    source: str,
    location_slug: str,
    obs_date: date,
    run_id: str,
    valid_slugs: set[str] | None = None,
    fail_on_sla_breach: bool = True,
) -> SilverBatchResult:
    """Validate a DataFrame against its Silver contract, quarantine violations, and write Parquet.

    Quarantined records are always persisted to the ``quarantine`` bucket before raising
    ``ContractSlaBreachError`` so audit evidence is never lost on SLA failures.
    """
    contract = load_contract("silver", dataset)
    validation = validate_silver_dataframe(
        dataset,
        df,
        valid_slugs=valid_slugs,
        contract=contract,
    )

    quarantine_key: str | None = None
    if validation.quarantined_count > 0:
        quarantine_key = build_quarantine_key(
            source=source,
            location_slug=location_slug,
            obs_date=obs_date,
            run_id=run_id,
        )
        quarantine_payload: dict[str, Any] = {
            "run_id": run_id,
            "dataset": contract.contract.dataset,
            "source": source,
            "location_slug": location_slug,
            "obs_date": obs_date.isoformat(),
            "total_rows": validation.total_rows,
            "rows_quarantined": validation.quarantined_count,
            "quarantine_ratio": validation.quarantine_ratio,
            "sla_breached": validation.sla_breached,
            "violation_counts": validation.violation_counts,
            "records": validation.quarantined_rows,
        }
        storage_client.put_json_gz(
            storage_client.settings.bucket_quarantine,
            quarantine_key,
            quarantine_payload,
        )
        logger.warning(
            "Quarantined %d/%d rows for dataset=%s location=%s run_id=%s key=%s",
            validation.quarantined_count,
            validation.total_rows,
            dataset,
            location_slug,
            run_id,
            quarantine_key,
        )

    if validation.sla_breached and fail_on_sla_breach:
        raise ContractSlaBreachError(
            dataset=contract.contract.dataset,
            run_id=run_id,
            quarantine_ratio=validation.quarantine_ratio,
            max_quarantine_ratio=contract.sla.max_quarantine_ratio,
            quarantined_count=validation.quarantined_count,
            total_rows=validation.total_rows,
            quarantine_key=quarantine_key,
        )

    silver_keys = _write_hive_silver_partitions(
        dataset=contract.contract.dataset,
        valid_df=validation.valid_df,
        contract=contract,
        storage_client=storage_client,
    )

    return SilverBatchResult(
        dataset=contract.contract.dataset,
        run_id=run_id,
        rows_extracted=validation.total_rows,
        rows_valid=validation.valid_rows,
        rows_quarantined=validation.quarantined_count,
        silver_keys=silver_keys,
        quarantine_key=quarantine_key,
        violation_counts=validation.violation_counts,
        quarantine_ratio=validation.quarantine_ratio,
        sla_breached=validation.sla_breached,
    )


def _infer_obs_date(
    *,
    bronze_key: str,
    metadata: dict[str, Any] | None,
    raw_payload: dict[str, Any],
    explicit_date: date | None = None,
) -> date:
    if explicit_date is not None:
        return explicit_date

    if metadata:
        for meta_field in ("forecast_issued_date", "date_start", "obs_date"):
            meta_val = metadata.get(meta_field)
            if isinstance(meta_val, str) and len(meta_val.strip()) >= 10:
                return date.fromisoformat(meta_val.strip()[:10])

    match = _DT_PARTITION_RE.search(bronze_key)
    if match:
        return date.fromisoformat(match.group(1))

    for section_key in ("daily", "hourly"):
        section = raw_payload.get(section_key)
        if isinstance(section, dict):
            times = section.get("time")
            if isinstance(times, list) and times and isinstance(times[0], str):
                return date.fromisoformat(times[0][:10])

    days = raw_payload.get("days")
    if isinstance(days, list) and days and isinstance(days[0], dict):
        dt_val = days[0].get("datetime")
        if isinstance(dt_val, str) and len(dt_val) >= 10:
            return date.fromisoformat(dt_val[:10])

    return date.today()


def process_bronze_key_to_silver(
    dataset_source: str,
    bronze_key: str,
    location: Location,
    storage_client: ObjectStorageClient,
    *,
    run_id: str,
    fail_on_sla_breach: bool = True,
    valid_slugs: set[str] | None = None,
    ingested_at: datetime | None = None,
    forecast_issued_date: date | None = None,
) -> list[SilverBatchResult]:
    """Read a Bronze object, enforce Bronze contract, transform, and run the Silver pipeline."""
    normalized_source = _BRONZE_SOURCE_ALIASES.get(dataset_source.strip().lower())
    if normalized_source is None:
        allowed = ", ".join(sorted(_BRONZE_SOURCE_ALIASES))
        raise ValueError(
            f"Unsupported dataset_source '{dataset_source}'. Expected one of: {allowed}."
        )

    bronze_bucket = storage_client.settings.bucket_bronze
    raw_or_envelope = storage_client.get_json_gz(bronze_bucket, bronze_key)
    raw_payload, metadata = unwrap_bronze_payload(raw_or_envelope)

    bronze_validation = validate_bronze_payload(normalized_source, raw_or_envelope)
    if bronze_validation.has_schema_drift:
        for warning_msg in bronze_validation.drift_warnings:
            logger.warning(
                "Bronze schema drift (%s, key=%s): %s",
                normalized_source,
                bronze_key,
                warning_msg,
            )
    if not bronze_validation.is_valid:
        raise BronzeContractError(
            contract_name=normalized_source,
            bronze_key=bronze_key,
            errors=bronze_validation.errors,
        )

    resolved_obs_date = _infer_obs_date(
        bronze_key=bronze_key,
        metadata=metadata,
        raw_payload=raw_payload,
        explicit_date=forecast_issued_date,
    )

    datasets_to_process: list[tuple[str, str, pl.DataFrame]] = []
    if normalized_source == "open_meteo_weather":
        daily_df, hourly_df = transform_open_meteo_weather(
            raw_or_envelope,
            location,
            ingested_at=ingested_at,
        )
        datasets_to_process.append(("weather_daily", "open_meteo_weather_daily", daily_df))
        datasets_to_process.append(("weather_hourly", "open_meteo_weather_hourly", hourly_df))
    elif normalized_source == "open_meteo_air_quality":
        aq_df = transform_open_meteo_air_quality(
            raw_or_envelope,
            location,
            ingested_at=ingested_at,
        )
        datasets_to_process.append(("air_quality_hourly", "open_meteo_air_quality", aq_df))
    elif normalized_source == "open_meteo_forecast":
        forecast_df = transform_open_meteo_forecast(
            raw_or_envelope,
            location,
            forecast_issued_date=resolved_obs_date,
            ingested_at=ingested_at,
        )
        datasets_to_process.append(("weather_forecast_hourly", "open_meteo_forecast", forecast_df))
    elif normalized_source == "visual_crossing_weather":
        daily_df, hourly_df = transform_visual_crossing_weather(
            raw_or_envelope,
            location,
            ingested_at=ingested_at,
        )
        datasets_to_process.append(("weather_daily", "visual_crossing_weather_daily", daily_df))
        datasets_to_process.append(("weather_hourly", "visual_crossing_weather_hourly", hourly_df))

    results: list[SilverBatchResult] = []
    for dataset_name, quarantine_source, df in datasets_to_process:
        batch_result = process_dataframe_to_silver(
            dataset=dataset_name,
            df=df,
            storage_client=storage_client,
            source=quarantine_source,
            location_slug=location.slug,
            obs_date=resolved_obs_date,
            run_id=run_id,
            valid_slugs=valid_slugs,
            fail_on_sla_breach=fail_on_sla_breach,
        )
        results.append(batch_result)

    return results
