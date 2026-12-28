"""Pure-Python helpers for Airflow DAG orchestration, batching, and failure alerts."""

from __future__ import annotations

import os
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

import httpx

from weather_platform.locations import LocationCatalog, load_locations
from weather_platform.logging import get_logger

RAW_WEATHER_DATASET_URI = "postgres://postgres:5432/weather_dwh/raw/weather_daily"
RAW_AIR_QUALITY_DATASET_URI = "postgres://postgres:5432/weather_dwh/raw/air_quality_hourly"
RAW_FORECAST_DATASET_URI = "postgres://postgres:5432/weather_dwh/raw/weather_forecast_hourly"
MARTS_READY_DATASET_URI = "postgres://postgres:5432/weather_dwh/marts/ready"

logger = get_logger("weather_platform.orchestration")


def build_location_batches(
    catalog: LocationCatalog | None = None,
    *,
    batch_size: int = 5,
) -> list[list[str]]:
    """Split canonical location slugs into deterministic batches for Dynamic Task Mapping."""
    if isinstance(batch_size, bool) or not isinstance(batch_size, int) or batch_size <= 0:
        raise ValueError(f"batch_size must be a positive integer, got {batch_size!r}.")

    resolved_catalog = (
        catalog if catalog is not None else LocationCatalog(locations=tuple(load_locations()))
    )
    slugs = [loc.slug for loc in resolved_catalog]
    return [slugs[i : i + batch_size] for i in range(0, len(slugs), batch_size)]


def format_failure_alert_payload(context: Mapping[str, Any]) -> dict[str, Any]:
    """Build a structured alert payload from an Airflow task failure callback context."""
    task_instance = context.get("task_instance") or context.get("ti")
    dag_run = context.get("dag_run")
    exception = context.get("exception")

    dag_id = getattr(task_instance, "dag_id", None) or context.get("dag_id") or "unknown_dag"
    task_id = getattr(task_instance, "task_id", None) or context.get("task_id") or "unknown_task"
    run_id = getattr(dag_run, "run_id", None) or context.get("run_id") or "unknown_run"
    try_number = getattr(task_instance, "try_number", None)
    log_url = getattr(task_instance, "log_url", None)

    return {
        "event": "airflow_task_failure",
        "dag_id": str(dag_id),
        "task_id": str(task_id),
        "run_id": str(run_id),
        "try_number": try_number,
        "logical_date": str(context.get("logical_date") or context.get("ds") or ""),
        "exception": str(exception) if exception is not None else "",
        "log_url": str(log_url) if log_url is not None else "",
        "timestamp_utc": datetime.now(UTC).isoformat(),
    }


def notify_task_failure(
    context: Mapping[str, Any],
    *,
    webhook_url: str | None = None,
    http_client: httpx.Client | None = None,
    timeout: float = 10.0,
) -> dict[str, Any]:
    """Log a structured JSON failure alert and optionally POST it to a webhook URL."""
    payload = format_failure_alert_payload(context)
    logger.error(
        "Task failed: dag=%s task=%s run_id=%s",
        payload["dag_id"],
        payload["task_id"],
        payload["run_id"],
        extra={
            "run_id": payload["run_id"],
            "dag_id": payload["dag_id"],
            "task_id": payload["task_id"],
            "exception": payload["exception"],
            "log_url": payload["log_url"],
        },
    )

    resolved_url = (
        webhook_url if webhook_url is not None else os.environ.get("ALERT_WEBHOOK_URL", "")
    ).strip()
    if not resolved_url:
        return {"logged": True, "webhook_sent": False, "payload": payload}

    owns_client = http_client is None
    client = http_client if http_client is not None else httpx.Client(timeout=timeout)
    try:
        response = client.post(resolved_url, json=payload)
        response.raise_for_status()
        return {
            "logged": True,
            "webhook_sent": True,
            "status_code": response.status_code,
            "payload": payload,
        }
    except Exception as exc:
        logger.warning(
            "Failed to deliver task failure webhook alert: %s",
            exc,
            extra={"run_id": payload["run_id"], "dag_id": payload["dag_id"]},
        )
        return {
            "logged": True,
            "webhook_sent": False,
            "webhook_error": str(exc),
            "payload": payload,
        }
    finally:
        if owns_client:
            client.close()
