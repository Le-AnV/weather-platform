"""Analytics Engineering DAG powered by Airflow Datasets and astronomer-cosmos.

Triggers automatically once all three raw datasets are updated by
``weather_daily_ingestion``. Each dbt model, snapshot, and test is rendered as an
individual Airflow task inside ``DbtTaskGroup`` using the isolated dbt virtualenv.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from airflow.datasets import Dataset
from airflow.decorators import dag, task
from cosmos import (
    DbtTaskGroup,
    ExecutionConfig,
    ProfileConfig,
    ProjectConfig,
    RenderConfig,
)
from cosmos.constants import TestBehavior

from weather_platform.orchestration import (
    MARTS_READY_DATASET_URI,
    RAW_AIR_QUALITY_DATASET_URI,
    RAW_FORECAST_DATASET_URI,
    RAW_WEATHER_DATASET_URI,
    notify_task_failure,
)

RAW_WEATHER_DATASET = Dataset(RAW_WEATHER_DATASET_URI)
RAW_AIR_QUALITY_DATASET = Dataset(RAW_AIR_QUALITY_DATASET_URI)
RAW_FORECAST_DATASET = Dataset(RAW_FORECAST_DATASET_URI)
MARTS_READY_DATASET = Dataset(MARTS_READY_DATASET_URI)

DBT_PROJECT_DIR = Path(os.environ.get("DBT_PROJECT_DIR", "/opt/airflow/dbt"))
DBT_PROFILES_FILE = Path(os.environ.get("DBT_PROFILES_DIR", "/opt/airflow/dbt")) / "profiles.yml"
DBT_EXECUTABLE_PATH = os.environ.get("DBT_EXECUTABLE_PATH", "/opt/airflow/dbt_venv/bin/dbt")
DBT_TARGET = os.environ.get("DBT_TARGET", "dev")

DEFAULT_ARGS = {
    "owner": "analytics-engineering",
    "retries": 1,
    "retry_delay": timedelta(minutes=3),
    "on_failure_callback": notify_task_failure,
}


@dag(
    dag_id="weather_dbt_transform",
    description=(
        "Transforms PostgreSQL raw.* tables into staging, intermediate, SCD2 snapshots, "
        "Kimball Star Schema, and analytical Data Marts via astronomer-cosmos."
    ),
    schedule=[
        RAW_WEATHER_DATASET,
        RAW_AIR_QUALITY_DATASET,
        RAW_FORECAST_DATASET,
    ],
    start_date=datetime(2026, 1, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["dbt", "warehouse", "cosmos", "marts"],
)
def weather_dbt_transform() -> None:
    dbt_build = DbtTaskGroup(
        group_id="dbt_weather_platform",
        project_config=ProjectConfig(dbt_project_path=DBT_PROJECT_DIR),
        profile_config=ProfileConfig(
            profile_name="weather_platform",
            target_name=DBT_TARGET,
            profiles_yml_filepath=DBT_PROFILES_FILE,
        ),
        execution_config=ExecutionConfig(dbt_executable_path=DBT_EXECUTABLE_PATH),
        render_config=RenderConfig(test_behavior=TestBehavior.AFTER_EACH),
        default_args=DEFAULT_ARGS,
    )

    @task(outlets=[MARTS_READY_DATASET])
    def publish_marts_ready() -> dict[str, Any]:
        return {
            "status": "ready",
            "dataset": MARTS_READY_DATASET_URI,
            "completed_at_utc": datetime.now(UTC).isoformat(),
        }

    dbt_build >> publish_marts_ready()


weather_dbt_transform()
