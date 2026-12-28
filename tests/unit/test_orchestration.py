"""Offline unit tests for Airflow orchestration helpers and DAG definitions."""

from __future__ import annotations

import ast
import json
import py_compile
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from weather_platform.locations import LocationCatalog, load_locations
from weather_platform.orchestration import (
    RAW_AIR_QUALITY_DATASET_URI,
    RAW_FORECAST_DATASET_URI,
    RAW_WEATHER_DATASET_URI,
    build_location_batches,
    format_failure_alert_payload,
    notify_task_failure,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
DAGS_DIR = REPO_ROOT / "orchestration" / "airflow" / "dags"


class TestBuildLocationBatches:
    def test_splits_real_25_locations_into_five_batches(self) -> None:
        catalog = LocationCatalog(locations=tuple(load_locations()))
        batches = build_location_batches(catalog, batch_size=5)

        assert len(batches) == 5
        assert all(len(batch) == 5 for batch in batches)
        flattened = [slug for batch in batches for slug in batch]
        assert len(flattened) == 25
        assert len(set(flattened)) == 25
        assert set(flattened) == {loc.slug for loc in catalog}

    def test_handles_non_even_batch_size(self) -> None:
        catalog = LocationCatalog(locations=tuple(load_locations()))
        batches = build_location_batches(catalog, batch_size=6)
        assert [len(b) for b in batches] == [6, 6, 6, 6, 1]

    @pytest.mark.parametrize("bad_size", [0, -1, True])
    def test_rejects_invalid_batch_size(self, bad_size: object) -> None:
        with pytest.raises(ValueError, match="batch_size"):
            build_location_batches(batch_size=bad_size)  # type: ignore[arg-type]


class TestFailureAlerts:
    def test_format_failure_alert_payload(self) -> None:
        context = {
            "task_instance": SimpleNamespace(
                dag_id="weather_daily_ingestion",
                task_id="ingest_location_batch",
                try_number=2,
                log_url="http://localhost:8080/log",
            ),
            "dag_run": SimpleNamespace(run_id="scheduled__2026-12-28"),
            "logical_date": "2026-12-28T02:00:00+00:00",
            "exception": RuntimeError("Open-Meteo timeout"),
        }
        payload = format_failure_alert_payload(context)
        assert payload["event"] == "airflow_task_failure"
        assert payload["dag_id"] == "weather_daily_ingestion"
        assert payload["task_id"] == "ingest_location_batch"
        assert payload["run_id"] == "scheduled__2026-12-28"
        assert payload["try_number"] == 2
        assert "Open-Meteo timeout" in payload["exception"]

    def test_notify_task_failure_skips_webhook_when_unset(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("ALERT_WEBHOOK_URL", raising=False)
        result = notify_task_failure(
            {"dag_id": "weather_dbt_transform", "task_id": "dbt_build", "run_id": "r1"}
        )
        assert result["logged"] is True
        assert result["webhook_sent"] is False

    def test_notify_task_failure_posts_webhook_payload(self) -> None:
        captured: list[dict[str, object]] = []

        def handler(request: httpx.Request) -> httpx.Response:
            captured.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"ok": True})

        with httpx.Client(transport=httpx.MockTransport(handler)) as client:
            result = notify_task_failure(
                {
                    "dag_id": "weather_daily_ingestion",
                    "task_id": "publish_raw_datasets",
                    "run_id": "run-123",
                    "exception": RuntimeError("batch failed"),
                },
                webhook_url="https://hooks.example.test/alerts",
                http_client=client,
            )

        assert result["webhook_sent"] is True
        assert result["status_code"] == 200
        assert len(captured) == 1
        assert captured[0]["dag_id"] == "weather_daily_ingestion"

    def test_notify_task_failure_swallows_webhook_errors(self) -> None:
        def failing_handler(request: httpx.Request) -> httpx.Response:
            return httpx.Response(500, text="webhook down")

        with httpx.Client(transport=httpx.MockTransport(failing_handler)) as client:
            result = notify_task_failure(
                {"dag_id": "d", "task_id": "t", "run_id": "r"},
                webhook_url="https://hooks.example.test/alerts",
                http_client=client,
            )

        assert result["logged"] is True
        assert result["webhook_sent"] is False
        assert "webhook_error" in result


class TestAirflowDagDefinitions:
    def test_all_dag_files_compile_cleanly(self) -> None:
        dag_files = sorted(DAGS_DIR.glob("*.py"))
        assert len(dag_files) >= 3
        for dag_file in dag_files:
            py_compile.compile(str(dag_file), doraise=True)

    def test_daily_ingestion_dag_uses_dynamic_task_mapping_and_assets(self) -> None:
        source = (DAGS_DIR / "weather_daily_ingestion_dag.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        assert tree is not None
        assert "from airflow.sdk import" in source
        assert "Asset(" in source
        assert 'dag_id="weather_daily_ingestion"' in source
        assert ".expand(" in source
        assert "outlets=[" in source
        assert "RAW_WEATHER_ASSET" in source
        assert "RAW_AIR_QUALITY_ASSET" in source
        assert "RAW_FORECAST_ASSET" in source
        assert "notify_task_failure" in source

    def test_dbt_transform_dag_uses_cosmos_and_asset_schedule(self) -> None:
        source = (DAGS_DIR / "weather_dbt_transform_dag.py").read_text(encoding="utf-8")
        tree = ast.parse(source)
        assert tree is not None
        assert "from airflow.sdk import" in source
        assert "Asset(" in source
        assert 'dag_id="weather_dbt_transform"' in source
        assert "DbtTaskGroup" in source
        assert "TestBehavior.AFTER_EACH" in source
        assert "schedule=[" in source
        assert "MARTS_READY_ASSET" in source
        assert "notify_task_failure" in source
        assert RAW_WEATHER_DATASET_URI.startswith("postgres://")
        assert RAW_AIR_QUALITY_DATASET_URI.startswith("postgres://")
        assert RAW_FORECAST_DATASET_URI.startswith("postgres://")
