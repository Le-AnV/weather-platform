"""Daily multi-source weather & air quality ingestion DAG using Dynamic Task Mapping.

Flow:
1. Upsert the canonical 25-location catalog and split slugs into deterministic batches.
2. Fan out ingestion across batches via ``.expand()`` (Bronze -> Pandera Silver/Quarantine
   -> PostgreSQL ``raw.*`` -> ``meta.pipeline_runs``).
3. Publish Airflow Datasets once all batches succeed so the downstream dbt DAG triggers
   automatically via Data-Aware Scheduling.
"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

from airflow.datasets import Dataset
from airflow.decorators import dag, task

from weather_platform.orchestration import (
    RAW_AIR_QUALITY_DATASET_URI,
    RAW_FORECAST_DATASET_URI,
    RAW_WEATHER_DATASET_URI,
    notify_task_failure,
)

RAW_WEATHER_DATASET = Dataset(RAW_WEATHER_DATASET_URI)
RAW_AIR_QUALITY_DATASET = Dataset(RAW_AIR_QUALITY_DATASET_URI)
RAW_FORECAST_DATASET = Dataset(RAW_FORECAST_DATASET_URI)

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": notify_task_failure,
}


@dag(
    dag_id="weather_daily_ingestion",
    description=(
        "Daily Open-Meteo ingestion (weather, forecast, air quality) across 25 VN & ASEAN "
        "locations using Dynamic Task Mapping and Airflow Datasets."
    ),
    schedule="0 2 * * *",
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["ingestion", "lakehouse", "daily"],
)
def weather_daily_ingestion() -> None:
    @task
    def prepare_location_batches() -> list[list[str]]:
        from weather_platform.locations import LocationCatalog, load_locations
        from weather_platform.orchestration import build_location_batches
        from weather_platform.warehouse.loader import upsert_locations

        catalog = LocationCatalog(locations=tuple(load_locations()))
        upsert_locations(catalog)
        return build_location_batches(catalog, batch_size=5)

    @task
    def ingest_location_batch(location_slugs: list[str], target_date_iso: str) -> dict[str, Any]:
        from weather_platform.cli import main as cli_main

        argv = [
            "ingest-daily",
            "--target-date",
            target_date_iso,
            "--locations",
            ",".join(location_slugs),
            "--sources",
            "weather,forecast,air_quality",
            "--skip-existing",
            "--min-interval",
            "0.2",
        ]
        exit_code = cli_main(argv)
        return {
            "locations": location_slugs,
            "target_date": target_date_iso,
            "exit_code": exit_code,
        }

    @task(
        outlets=[
            RAW_WEATHER_DATASET,
            RAW_AIR_QUALITY_DATASET,
            RAW_FORECAST_DATASET,
        ]
    )
    def publish_raw_datasets(batch_summaries: list[dict[str, Any]]) -> dict[str, Any]:
        failed_batches = [b for b in batch_summaries if b.get("exit_code", 1) != 0]
        if failed_batches:
            raise RuntimeError(
                f"Daily ingestion completed with {len(failed_batches)} failed batch(es): "
                f"{failed_batches}"
            )
        total_locations = sum(len(b.get("locations", [])) for b in batch_summaries)
        return {
            "batches_succeeded": len(batch_summaries),
            "locations_processed": total_locations,
        }

    batches = prepare_location_batches()
    summaries = ingest_location_batch.partial(target_date_iso="{{ ds }}").expand(
        location_slugs=batches
    )
    publish_raw_datasets(summaries)


weather_daily_ingestion()
