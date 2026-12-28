"""Offline unit tests for weather_platform.cli (httpx.MockTransport + moto S3 + fake warehouse)."""

from __future__ import annotations

import io
import json
import logging
import re
from collections import defaultdict
from collections.abc import Iterator
from datetime import date, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import duckdb
import httpx
import polars as pl
import pytest
from moto import mock_aws

from weather_platform import cli
from weather_platform.config import ExternalAPISettings, Settings, StorageSettings
from weather_platform.ingestion import ResilientHttpClient
from weather_platform.locations import LocationCatalog
from weather_platform.logging import JsonLogFormatter
from weather_platform.storage import ObjectStorageClient

HANOI_LAT = 21.0285
SINGAPORE_LAT = 1.3521


# =============================================================================
# Test doubles
# =============================================================================


def _days(start: date, end: date) -> list[date]:
    return [start + timedelta(days=i) for i in range((end - start).days + 1)]


def _hours(days: list[date]) -> list[str]:
    return [f"{d.isoformat()}T{h:02d}:00" for d in days for h in range(24)]


def _weather_payload(
    *, lat: float, tz: str, days: list[date], bad_humidity_hours: int = 0
) -> dict[str, Any]:
    nd = len(days)
    times = _hours(days)
    nh = len(times)
    humidity = [78.0] * nh
    for idx in range(min(bad_humidity_hours, nh)):
        humidity[idx] = 150.0
    day_strs = [d.isoformat() for d in days]
    return {
        "latitude": lat,
        "longitude": 105.8542,
        "timezone": tz,
        "daily": {
            "time": day_strs,
            "weather_code": [3] * nd,
            "temperature_2m_max": [33.0] * nd,
            "temperature_2m_min": [23.0] * nd,
            "temperature_2m_mean": [28.0] * nd,
            "apparent_temperature_max": [36.5] * nd,
            "apparent_temperature_min": [25.0] * nd,
            "apparent_temperature_mean": [30.5] * nd,
            "sunrise": [f"{d}T05:32" for d in day_strs],
            "sunset": [f"{d}T18:14" for d in day_strs],
            "daylight_duration": [45720.0] * nd,
            "sunshine_duration": [30000.0] * nd,
            "uv_index_max": [8.5] * nd,
            "precipitation_sum": [2.4] * nd,
            "rain_sum": [2.4] * nd,
            "snowfall_sum": [0.0] * nd,
            "precipitation_hours": [6.0] * nd,
            "wind_speed_10m_max": [18.0] * nd,
            "wind_gusts_10m_max": [29.0] * nd,
            "wind_direction_10m_dominant": [150.0] * nd,
            "shortwave_radiation_sum": [19.2] * nd,
        },
        "hourly": {
            "time": times,
            "temperature_2m": [26.0] * nh,
            "relative_humidity_2m": humidity,
            "dew_point_2m": [21.5] * nh,
            "apparent_temperature": [29.0] * nh,
            "precipitation": [0.5] * nh,
            "rain": [0.5] * nh,
            "snowfall": [0.0] * nh,
            "snow_depth": [0.0] * nh,
            "weather_code": [61] * nh,
            "pressure_msl": [1011.0] * nh,
            "surface_pressure": [1009.5] * nh,
            "cloud_cover": [70.0] * nh,
            "wind_speed_10m": [10.0] * nh,
            "wind_direction_10m": [145.0] * nh,
            "wind_gusts_10m": [18.0] * nh,
            "shortwave_radiation": [120.0] * nh,
        },
    }


def _air_quality_payload(*, lat: float, tz: str, days: list[date]) -> dict[str, Any]:
    times = _hours(days)
    nh = len(times)
    return {
        "latitude": lat,
        "longitude": 105.8542,
        "timezone": tz,
        "hourly": {
            "time": times,
            "pm2_5": [32.5] * nh,
            "pm10": [54.0] * nh,
            "carbon_monoxide": [410.0] * nh,
            "nitrogen_dioxide": [21.0] * nh,
            "sulphur_dioxide": [7.5] * nh,
            "ozone": [44.0] * nh,
            "uv_index": [1.5] * nh,
            "us_aqi": [94.0] * nh,
            "european_aqi": [58.0] * nh,
        },
    }


def _forecast_payload(*, lat: float, tz: str, issued: date) -> dict[str, Any]:
    times = _hours([issued + timedelta(days=i) for i in range(7)])
    nh = len(times)
    return {
        "latitude": lat,
        "longitude": 105.8542,
        "timezone": tz,
        "hourly": {
            "time": times,
            "temperature_2m": [28.5] * nh,
            "relative_humidity_2m": [82.0] * nh,
            "apparent_temperature": [32.5] * nh,
            "precipitation_probability": [45.0] * nh,
            "precipitation": [0.8] * nh,
            "rain": [0.8] * nh,
            "weather_code": [80] * nh,
            "pressure_msl": [1009.2] * nh,
            "cloud_cover": [65.0] * nh,
            "wind_speed_10m": [11.5] * nh,
            "wind_direction_10m": [180.0] * nh,
        },
    }


class FakeUpstream:
    """Deterministic Open-Meteo / Visual Crossing replacement served via MockTransport."""

    def __init__(self) -> None:
        self.calls: list[httpx.Request] = []
        self.bad_humidity_hours: dict[float, int] = {}
        self.failing_air_quality_lats: set[float] = set()
        self.visual_crossing_status: int | None = None
        self.forecast_issued: dict[float, date] = {}

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.calls.append(request)
        params = dict(request.url.params)
        host = request.url.host

        if "visualcrossing" in host:
            status = self.visual_crossing_status or 200
            return httpx.Response(status, json={"message": "upstream"}, request=request)

        lat = float(params["latitude"])
        tz = params["timezone"]
        if host == "archive-api.open-meteo.com":
            days = _days(
                date.fromisoformat(params["start_date"]), date.fromisoformat(params["end_date"])
            )
            payload = _weather_payload(
                lat=lat,
                tz=tz,
                days=days,
                bad_humidity_hours=self.bad_humidity_hours.get(lat, 0),
            )
            return httpx.Response(200, json=payload, request=request)
        if host == "air-quality-api.open-meteo.com":
            if lat in self.failing_air_quality_lats:
                return httpx.Response(503, text="unavailable", request=request)
            days = _days(
                date.fromisoformat(params["start_date"]), date.fromisoformat(params["end_date"])
            )
            return httpx.Response(
                200, json=_air_quality_payload(lat=lat, tz=tz, days=days), request=request
            )
        if host == "api.open-meteo.com":
            issued = self.forecast_issued.get(lat, date(2026, 4, 20))
            return httpx.Response(
                200, json=_forecast_payload(lat=lat, tz=tz, issued=issued), request=request
            )
        return httpx.Response(404, json={"error": True}, request=request)

    def count(self, host_fragment: str) -> int:
        return sum(1 for r in self.calls if host_fragment in r.url.host)


class FakeWarehouse:
    """In-memory emulation of PostgreSQL upserts and meta.pipeline_runs audit inserts."""

    def __init__(self) -> None:
        self.tables: dict[str, dict[tuple[Any, ...], dict[str, Any]]] = defaultdict(dict)
        self.conn = MagicMock(name="db_conn")
        self.engine = MagicMock(name="db_engine")
        self._audit_conn = MagicMock(name="audit_conn")
        self.engine.begin.return_value.__enter__.return_value = self._audit_conn

    def execute_values(self, cur: Any, sql: str, rows: Any, *args: Any, **kwargs: Any) -> None:
        table_match = re.search(r"INSERT INTO (\S+) \(([^)]*)\)", sql)
        conflict_match = re.search(r"ON CONFLICT \(([^)]*)\)", sql)
        assert table_match is not None and conflict_match is not None
        table = table_match.group(1)
        columns = [c.strip() for c in table_match.group(2).split(",")]
        pk = [c.strip() for c in conflict_match.group(1).split(",")]
        for row in rows:
            record = dict(zip(columns, row, strict=True))
            self.tables[table][tuple(record[c] for c in pk)] = record

    def count(self, table: str) -> int:
        return len(self.tables[table])

    @property
    def audits(self) -> list[dict[str, Any]]:
        return [call.args[1] for call in self._audit_conn.execute.call_args_list]


# =============================================================================
# Fixtures
# =============================================================================


@pytest.fixture
def moto_storage() -> Iterator[ObjectStorageClient]:
    with mock_aws():
        client = ObjectStorageClient(
            StorageSettings(
                _env_file=None,
                endpoint_url=None,
                access_key="testing",
                secret_key="testing",
                region="us-east-1",
            )
        )
        client.ensure_default_buckets()
        yield client


@pytest.fixture
def settings(clean_env: Path) -> Settings:
    return Settings()


@pytest.fixture
def catalog() -> LocationCatalog:
    return LocationCatalog.from_yaml()


@pytest.fixture
def upstream() -> FakeUpstream:
    return FakeUpstream()


@pytest.fixture
def http_client(upstream: FakeUpstream) -> Iterator[ResilientHttpClient]:
    client = ResilientHttpClient(
        max_attempts=2,
        wait_min=0.0,
        wait_max=0.0,
        transport=httpx.MockTransport(upstream),
        sleep_fn=lambda _: None,
    )
    yield client
    client.close()


@pytest.fixture
def warehouse(monkeypatch: pytest.MonkeyPatch) -> FakeWarehouse:
    fake = FakeWarehouse()
    monkeypatch.setattr("weather_platform.warehouse.loader.execute_values", fake.execute_values)
    return fake


@pytest.fixture
def captured_logs() -> Iterator[io.StringIO]:
    stream = io.StringIO()
    restore: list[tuple[logging.StreamHandler, Any]] = []
    for name, logger in list(logging.Logger.manager.loggerDict.items()):
        if not isinstance(logger, logging.Logger) or not name.startswith("weather_platform"):
            continue
        for handler in logger.handlers:
            if isinstance(handler, logging.StreamHandler) and isinstance(
                handler.formatter, JsonLogFormatter
            ):
                restore.append((handler, handler.stream))
                handler.stream = stream
    yield stream
    for handler, original in restore:
        handler.stream = original


def _run(
    argv: list[str],
    *,
    settings: Settings,
    catalog: LocationCatalog,
    storage: ObjectStorageClient,
    http: ResilientHttpClient,
    warehouse: FakeWarehouse | None = None,
) -> int:
    return cli.main(
        argv,
        settings=settings,
        catalog=catalog,
        storage_client=storage,
        http_client=http,
        db_conn=warehouse.conn if warehouse else None,
        db_engine=warehouse.engine if warehouse else None,
    )


def _export_silver(storage: ObjectStorageClient, dest: Path) -> Path:
    root = dest / "silver"
    for key in storage.list_keys("silver"):
        target = root / key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(storage.get_bytes("silver", key))
    return root


DAILY_ARGS = [
    "ingest-daily",
    "--target-date",
    "2026-04-19",
    "--forecast-issued-date",
    "2026-04-20",
    "--locations",
    "hanoi,singapore",
    "--min-interval",
    "0",
]


# =============================================================================
# Parser & exit codes
# =============================================================================


class TestParserAndExitCodes:
    def test_help_returns_zero_and_lists_subcommands(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        assert cli.main(["--help"]) == 0
        out = capsys.readouterr().out
        for command in ("ingest-daily", "backfill", "audit-silver"):
            assert command in out

    @pytest.mark.parametrize("command", ["ingest-daily", "backfill", "audit-silver"])
    def test_subcommand_help_returns_zero(self, command: str) -> None:
        assert cli.main([command, "--help"]) == 0

    @pytest.mark.parametrize(
        "argv",
        [
            [],
            ["unknown-command"],
            ["backfill", "--start-date", "2026-01-01"],
            ["backfill", "--start-date", "2026-13-45", "--end-date", "2026-01-02"],
            [
                "backfill",
                "--start-date",
                "2026-01-01",
                "--end-date",
                "2026-01-02",
                "--sources",
                "forecast",
            ],
            [
                "backfill",
                "--start-date",
                "2026-01-01",
                "--end-date",
                "2026-01-02",
                "--chunk-days",
                "0",
            ],
            ["ingest-daily", "--sources", "weather,radar"],
            ["ingest-daily", "--skip-existing", "--overwrite"],
            ["ingest-daily", "--min-interval", "-1"],
            ["audit-silver", "--datasets", "bogus"],
        ],
    )
    def test_invalid_arguments_exit_with_usage_code(self, argv: list[str]) -> None:
        assert cli.main(argv) == cli.EXIT_USAGE

    def test_backfill_start_after_end_is_usage_error(
        self,
        settings: Settings,
        catalog: LocationCatalog,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        code = cli.main(
            ["backfill", "--start-date", "2026-05-02", "--end-date", "2026-05-01", "--dry-run"],
            settings=settings,
            catalog=catalog,
        )
        assert code == cli.EXIT_USAGE
        assert "--start-date" in capsys.readouterr().err

    def test_unknown_location_slug_is_usage_error(
        self,
        settings: Settings,
        catalog: LocationCatalog,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        code = cli.main(
            ["ingest-daily", "--locations", "hanoi,atlantis", "--dry-run"],
            settings=settings,
            catalog=catalog,
        )
        assert code == cli.EXIT_USAGE
        assert "atlantis" in capsys.readouterr().err

    def test_missing_locations_file_is_usage_error(
        self,
        settings: Settings,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        missing = settings.model_copy(update={"locations_config_path": tmp_path / "nope.yaml"})
        code = cli.main(["ingest-daily", "--dry-run"], settings=missing)
        assert code == cli.EXIT_USAGE
        assert "locations catalog" in capsys.readouterr().err


# =============================================================================
# Planning, dry-run, checkpoint
# =============================================================================


class TestPlanningAndDryRun:
    def test_two_year_plan_has_24_chunks_per_source_location(
        self, catalog: LocationCatalog
    ) -> None:
        tasks = cli.plan_backfill_tasks(
            list(catalog.locations),
            cli.DEFAULT_BACKFILL_SOURCES,
            date(2025, 1, 1),
            date(2026, 12, 31),
            31,
        )
        assert len(tasks) == 25 * 24 * 2
        assert len({t.checkpoint_key for t in tasks}) == len(tasks)

    def test_backfill_dry_run_has_no_side_effects(
        self,
        settings: Settings,
        catalog: LocationCatalog,
        monkeypatch: pytest.MonkeyPatch,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        def _boom(*_a: Any, **_k: Any) -> None:
            raise AssertionError("dry-run must not build clients")

        monkeypatch.setattr(cli, "ObjectStorageClient", _boom)
        monkeypatch.setattr(cli, "_build_http_client", _boom)
        monkeypatch.setattr(cli, "create_db_engine", _boom)
        checkpoint = tmp_path / "ckpt.json"

        code = cli.main(
            [
                "backfill",
                "--start-date",
                "2025-01-01",
                "--end-date",
                "2026-12-31",
                "--dry-run",
                "--checkpoint-file",
                str(checkpoint),
            ],
            settings=settings,
            catalog=catalog,
        )
        out = capsys.readouterr().out
        assert code == 0
        assert "730 days" in out
        assert "24 chunks" in out
        assert "weather: 25 locations x 24 chunks = 600" in out
        assert "total HTTP requests: 1200" in out
        assert "visual_crossing" not in out
        assert not checkpoint.exists()

    def test_daily_dry_run_reports_visual_crossing_skip(
        self,
        settings: Settings,
        catalog: LocationCatalog,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        code = cli.main(
            ["ingest-daily", "--dry-run", "--sources", "weather,visual_crossing"],
            settings=settings,
            catalog=catalog,
        )
        out = capsys.readouterr().out
        assert code == 0
        assert "VISUALCROSSING_API_KEY is not configured" in out
        assert "total HTTP requests: 25" in out

    def test_checkpoint_roundtrip_and_validation(self, tmp_path: Path) -> None:
        path = tmp_path / "nested" / "ckpt.json"
        checkpoint = cli.Checkpoint(path)
        assert len(checkpoint) == 0
        checkpoint.mark_done("a|hanoi|2026-01-01|2026-01-31")
        checkpoint.mark_done("a|hanoi|2026-01-01|2026-01-31")
        assert json.loads(path.read_text())["completed"] == ["a|hanoi|2026-01-01|2026-01-31"]
        assert cli.Checkpoint(path).is_done("a|hanoi|2026-01-01|2026-01-31")
        assert not list(path.parent.glob("*.tmp"))

        path.write_text("{not-json", encoding="utf-8")
        with pytest.raises(cli.CliUsageError):
            cli.Checkpoint(path)
        path.write_text('{"completed": "oops"}', encoding="utf-8")
        with pytest.raises(cli.CliUsageError):
            cli.Checkpoint(path)


# =============================================================================
# ingest-daily end-to-end (offline)
# =============================================================================


class TestIngestDaily:
    def test_end_to_end_bronze_silver_quarantine_raw_and_audit(
        self,
        settings: Settings,
        catalog: LocationCatalog,
        moto_storage: ObjectStorageClient,
        http_client: ResilientHttpClient,
        upstream: FakeUpstream,
        warehouse: FakeWarehouse,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        upstream.bad_humidity_hours[HANOI_LAT] = 1  # exactly 1/24 hourly rows violates contract

        code = _run(
            DAILY_ARGS,
            settings=settings,
            catalog=catalog,
            storage=moto_storage,
            http=http_client,
            warehouse=warehouse,
        )
        out = capsys.readouterr().out
        assert code == 0, out
        assert "tasks: 6 (succeeded=6, failed=0" in out

        # Bronze: 3 sources x 2 locations
        bronze_keys = moto_storage.list_keys("bronze")
        assert len(bronze_keys) == 6
        assert "source=open_meteo_weather/location=hanoi/dt=2026-04-19/raw.json.gz" in bronze_keys
        assert (
            "source=open_meteo_forecast/location=singapore/dt=2026-04-20/raw.json.gz" in bronze_keys
        )
        envelope = moto_storage.get_json_gz(
            "bronze", "source=open_meteo_weather/location=hanoi/dt=2026-04-19/raw.json.gz"
        )
        assert set(envelope) == {"_metadata", "payload"}

        # Quarantine: exactly the one bad Hanoi hourly row with a reason
        quarantine_keys = moto_storage.list_keys("quarantine")
        assert len(quarantine_keys) == 1
        assert quarantine_keys[0].startswith(
            "source=open_meteo_weather_hourly/location=hanoi/dt=2026-04-19/run_id="
        )
        quarantined = moto_storage.get_json_gz("quarantine", quarantine_keys[0])
        assert quarantined["rows_quarantined"] == 1
        assert quarantined["records"][0]["violation_reasons"]

        # Silver Parquet (Hive partitioned) for all four datasets
        silver_keys = moto_storage.list_keys("silver")
        for dataset in cli.SILVER_DATASETS:
            assert any(
                k.startswith(f"{dataset}/year=2026/month=04/location=hanoi/") for k in silver_keys
            )
            assert any(
                k.startswith(f"{dataset}/year=2026/month=04/location=singapore/")
                for k in silver_keys
            )

        # raw.* upserts (Hanoi hourly lost its quarantined row)
        assert warehouse.count("raw.locations") == len(catalog)
        assert warehouse.count("raw.weather_daily") == 2
        assert warehouse.count("raw.weather_hourly") == 2 * 24 - 1
        assert warehouse.count("raw.air_quality_hourly") == 2 * 24
        assert warehouse.count("raw.weather_forecast_hourly") == 2 * 7 * 24

        # meta.pipeline_runs audit: one row per task with exact row counts
        audits = warehouse.audits
        assert len(audits) == 6
        assert {a["pipeline_name"] for a in audits} == {"ingest_daily"}
        assert {a["status"] for a in audits} == {"success"}
        hanoi_weather = next(
            a
            for a in audits
            if a["source"] == "open_meteo_weather" and a["location_slug"] == "hanoi"
        )
        assert hanoi_weather["rows_extracted"] == 1 + 24
        assert hanoi_weather["rows_quarantined"] == 1
        assert hanoi_weather["rows_loaded"] == 1 + 23
        assert hanoi_weather["target_date"] == date(2026, 4, 19)
        assert len({a["run_id"] for a in audits}) == 6

    def test_rerun_is_idempotent_and_makes_no_http_calls(
        self,
        settings: Settings,
        catalog: LocationCatalog,
        moto_storage: ObjectStorageClient,
        http_client: ResilientHttpClient,
        upstream: FakeUpstream,
        warehouse: FakeWarehouse,
    ) -> None:
        kwargs: dict[str, Any] = {
            "settings": settings,
            "catalog": catalog,
            "storage": moto_storage,
            "http": http_client,
            "warehouse": warehouse,
        }
        assert _run(DAILY_ARGS, **kwargs) == 0
        calls_after_first = len(upstream.calls)
        counts = {t: warehouse.count(t) for t in list(warehouse.tables)}
        bronze_after_first = sorted(moto_storage.list_keys("bronze"))

        assert _run(DAILY_ARGS, **kwargs) == 0
        assert len(upstream.calls) == calls_after_first == 6
        assert {t: warehouse.count(t) for t in warehouse.tables} == counts
        assert sorted(moto_storage.list_keys("bronze")) == bronze_after_first
        assert len(warehouse.audits) == 12  # a new audit record per execution

    def test_overwrite_refetches_bronze(
        self,
        settings: Settings,
        catalog: LocationCatalog,
        moto_storage: ObjectStorageClient,
        http_client: ResilientHttpClient,
        upstream: FakeUpstream,
    ) -> None:
        argv = [*DAILY_ARGS, "--sources", "air_quality", "--skip-db"]
        kwargs: dict[str, Any] = {
            "settings": settings,
            "catalog": catalog,
            "storage": moto_storage,
            "http": http_client,
        }
        assert _run(argv, **kwargs) == 0
        assert upstream.count("air-quality") == 2
        assert _run(argv, **kwargs) == 0
        assert upstream.count("air-quality") == 2
        assert _run([*argv, "--overwrite"], **kwargs) == 0
        assert upstream.count("air-quality") == 4

    def test_skip_db_touches_no_database(
        self,
        settings: Settings,
        catalog: LocationCatalog,
        moto_storage: ObjectStorageClient,
        http_client: ResilientHttpClient,
        warehouse: FakeWarehouse,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        code = _run(
            [*DAILY_ARGS, "--sources", "weather", "--skip-db"],
            settings=settings,
            catalog=catalog,
            storage=moto_storage,
            http=http_client,
            warehouse=warehouse,
        )
        assert code == 0
        assert "rows: extracted=50 valid=50 quarantined=0 loaded=0" in capsys.readouterr().out
        assert not warehouse.tables
        assert warehouse.audits == []
        assert moto_storage.list_keys("silver")

    def test_sla_breach_fails_chunk_but_keeps_quarantine_and_audit(
        self,
        settings: Settings,
        catalog: LocationCatalog,
        moto_storage: ObjectStorageClient,
        http_client: ResilientHttpClient,
        upstream: FakeUpstream,
        warehouse: FakeWarehouse,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        upstream.bad_humidity_hours[HANOI_LAT] = 6  # 25% of hourly rows > 5% SLA
        argv = [*DAILY_ARGS, "--sources", "weather", "--locations", "hanoi,singapore"]

        code = _run(
            argv,
            settings=settings,
            catalog=catalog,
            storage=moto_storage,
            http=http_client,
            warehouse=warehouse,
        )
        out = capsys.readouterr().out
        assert code == cli.EXIT_FAILURE
        assert "succeeded=1, failed=1" in out
        assert "ContractSlaBreachError" in out
        assert len(moto_storage.list_keys("quarantine")) == 1

        failed = [a for a in warehouse.audits if a["status"] == "failed"]
        assert len(failed) == 1
        assert failed[0]["location_slug"] == "hanoi"
        assert failed[0]["rows_quarantined"] == 6
        assert "SLA" in failed[0]["error_message"]
        # Singapore is isolated from Hanoi's failure
        assert any(
            k.startswith("weather_daily/year=2026/month=04/location=singapore/")
            for k in moto_storage.list_keys("silver")
        )
        assert not any(
            k.startswith("weather_hourly/") and "location=hanoi" in k
            for k in moto_storage.list_keys("silver")
        )
        # The failed chunk is never loaded into raw.* (only Singapore's rows are present)
        assert {key[1] for key in warehouse.tables["raw.weather_daily"]} == {"singapore"}

        # Tolerant mode loads the valid rows instead of failing the run
        code = _run(
            [*argv, "--no-fail-on-sla-breach"],
            settings=settings,
            catalog=catalog,
            storage=moto_storage,
            http=http_client,
            warehouse=warehouse,
        )
        assert code == 0
        assert warehouse.count("raw.weather_hourly") == 2 * 24 - 6


# =============================================================================
# Visual Crossing
# =============================================================================


class TestVisualCrossingCli:
    def test_unconfigured_visual_crossing_is_skipped_without_http_or_db_audit(
        self,
        settings: Settings,
        catalog: LocationCatalog,
        moto_storage: ObjectStorageClient,
        http_client: ResilientHttpClient,
        upstream: FakeUpstream,
        warehouse: FakeWarehouse,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        code = _run(
            [*DAILY_ARGS, "--sources", "visual_crossing"],
            settings=settings,
            catalog=catalog,
            storage=moto_storage,
            http=http_client,
            warehouse=warehouse,
        )
        assert code == 0
        assert "skipped_unconfigured=2" in capsys.readouterr().out
        assert upstream.calls == []
        assert warehouse.audits == []
        assert moto_storage.list_keys("bronze") == []

    def test_api_key_never_leaks_into_output_logs_or_audit(
        self,
        clean_env: Path,
        catalog: LocationCatalog,
        moto_storage: ObjectStorageClient,
        http_client: ResilientHttpClient,
        upstream: FakeUpstream,
        warehouse: FakeWarehouse,
        captured_logs: io.StringIO,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        secret = "VC_SUPER_SECRET_KEY_424242"
        keyed_settings = Settings(
            external_apis=ExternalAPISettings(_env_file=None, visualcrossing_api_key=secret)
        )
        upstream.visual_crossing_status = 401

        code = _run(
            [*DAILY_ARGS, "--sources", "visual_crossing", "--locations", "hanoi"],
            settings=keyed_settings,
            catalog=catalog,
            storage=moto_storage,
            http=http_client,
            warehouse=warehouse,
        )
        captured = capsys.readouterr()
        assert code == cli.EXIT_FAILURE
        assert upstream.count("visualcrossing") == 1  # 401 is not retried
        assert "failed=1" in captured.out

        failed_audit = warehouse.audits[-1]
        assert failed_audit["status"] == "failed"
        assert "key=***" in failed_audit["error_message"]

        everything = "\n".join(
            [
                captured.out,
                captured.err,
                captured_logs.getvalue(),
                json.dumps(warehouse.audits, default=str),
            ]
        )
        assert secret not in everything


# =============================================================================
# backfill
# =============================================================================


BACKFILL_ARGS = [
    "backfill",
    "--start-date",
    "2026-03-01",
    "--end-date",
    "2026-05-04",  # 65 days -> March, April, May(1-4)
    "--locations",
    "hanoi,singapore",
    "--min-interval",
    "0",
]


class TestBackfill:
    def test_multi_month_chunking_checkpoint_resume_and_idempotency(
        self,
        settings: Settings,
        catalog: LocationCatalog,
        moto_storage: ObjectStorageClient,
        http_client: ResilientHttpClient,
        upstream: FakeUpstream,
        warehouse: FakeWarehouse,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        checkpoint = tmp_path / "state" / "backfill.json"
        argv = [*BACKFILL_ARGS, "--checkpoint-file", str(checkpoint)]
        kwargs: dict[str, Any] = {
            "settings": settings,
            "catalog": catalog,
            "storage": moto_storage,
            "http": http_client,
            "warehouse": warehouse,
        }

        assert _run(argv, **kwargs) == 0
        out = capsys.readouterr().out
        assert "tasks: 12 (succeeded=12, failed=0" in out
        assert upstream.count("archive-api") == 6  # 2 locations x 3 monthly chunks
        assert upstream.count("air-quality") == 6

        archive_ranges = sorted(
            {
                (r.url.params["start_date"], r.url.params["end_date"])
                for r in upstream.calls
                if r.url.host == "archive-api.open-meteo.com"
            }
        )
        assert archive_ranges == [
            ("2026-03-01", "2026-03-31"),
            ("2026-04-01", "2026-04-30"),
            ("2026-05-01", "2026-05-04"),
        ]
        assert (
            "source=open_meteo_weather/location=hanoi/dt=2026-04-01/"
            "2026-04-01_to_2026-04-30.json.gz"
        ) in moto_storage.list_keys("bronze")

        assert warehouse.count("raw.weather_daily") == 2 * 65
        assert warehouse.count("raw.weather_hourly") == 2 * 65 * 24
        assert warehouse.count("raw.air_quality_hourly") == 2 * 65 * 24
        assert len(json.loads(checkpoint.read_text())["completed"]) == 12
        counts = {t: warehouse.count(t) for t in warehouse.tables}
        audits_after_first = len(warehouse.audits)
        assert audits_after_first == 12

        # Resume with checkpoint: nothing to do, zero HTTP requests, zero new audits
        calls_before = len(upstream.calls)
        assert _run(argv, **kwargs) == 0
        assert len(upstream.calls) == calls_before
        assert "skipped_checkpoint=12" in capsys.readouterr().out
        assert len(warehouse.audits) == audits_after_first

        # No checkpoint, skip-existing Bronze: still zero HTTP calls and identical raw.* rows
        assert _run(BACKFILL_ARGS, **kwargs) == 0
        assert len(upstream.calls) == calls_before
        assert {t: warehouse.count(t) for t in warehouse.tables} == counts

    def test_partial_failure_is_isolated_audited_and_resumable(
        self,
        settings: Settings,
        catalog: LocationCatalog,
        moto_storage: ObjectStorageClient,
        http_client: ResilientHttpClient,
        upstream: FakeUpstream,
        warehouse: FakeWarehouse,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        checkpoint = tmp_path / "backfill.json"
        argv = [*BACKFILL_ARGS, "--checkpoint-file", str(checkpoint)]
        kwargs: dict[str, Any] = {
            "settings": settings,
            "catalog": catalog,
            "storage": moto_storage,
            "http": http_client,
            "warehouse": warehouse,
        }
        upstream.failing_air_quality_lats = {SINGAPORE_LAT}

        assert _run(argv, **kwargs) == cli.EXIT_FAILURE
        out = capsys.readouterr().out
        assert "succeeded=9, failed=3" in out
        assert out.count("open_meteo_air_quality singapore") == 3
        assert len(json.loads(checkpoint.read_text())["completed"]) == 9

        failed_audits = [a for a in warehouse.audits if a["status"] == "failed"]
        assert len(failed_audits) == 3
        assert all(a["location_slug"] == "singapore" for a in failed_audits)
        assert all("503" in a["error_message"] for a in failed_audits)
        assert len(warehouse.audits) == 12

        # Upstream recovers: only the 3 failed chunks are fetched
        upstream.failing_air_quality_lats = set()
        calls_before = len(upstream.calls)
        assert _run(argv, **kwargs) == 0
        assert len(upstream.calls) - calls_before == 3
        assert len(json.loads(checkpoint.read_text())["completed"]) == 12
        assert warehouse.count("raw.air_quality_hourly") == 2 * 65 * 24


# =============================================================================
# audit-silver
# =============================================================================


class TestAuditSilver:
    def test_audit_over_real_duckdb_and_hive_parquet_text_and_json(
        self,
        settings: Settings,
        catalog: LocationCatalog,
        moto_storage: ObjectStorageClient,
        http_client: ResilientHttpClient,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        assert (
            _run(
                [*BACKFILL_ARGS, "--skip-db"],
                settings=settings,
                catalog=catalog,
                storage=moto_storage,
                http=http_client,
            )
            == 0
        )
        capsys.readouterr()
        silver_root = _export_silver(moto_storage, tmp_path)

        # Silver files are Snappy-compressed Parquet
        sample = next(silver_root.rglob("*.parquet"))
        con = duckdb.connect(":memory:")
        try:
            codecs = {
                row[0]
                for row in con.execute(
                    f"SELECT DISTINCT compression FROM parquet_metadata('{sample.as_posix()}')"
                ).fetchall()
            }
        finally:
            con.close()
        assert codecs == {"SNAPPY"}

        # Text report
        assert cli.main(["audit-silver", "--local-root", str(silver_root)], settings=settings) == 0
        text = capsys.readouterr().out
        for dataset in ("weather_daily", "weather_hourly", "air_quality_hourly"):
            assert f"[{dataset}]" in text
        assert "rows=130 locations=2 range=2026-03-01..2026-05-04" in text
        assert "[city_climate_aqi_overview]" in text
        assert "hanoi" in text and "singapore" in text

        # JSON report
        code = cli.main(
            [
                "audit-silver",
                "--local-root",
                str(silver_root),
                "--json",
                "--datasets",
                "weather_daily,weather_hourly",
            ],
            settings=settings,
        )
        report = json.loads(capsys.readouterr().out)
        assert code == 0
        assert report["mode"] == "local"
        assert set(report["datasets"]) == {"weather_daily", "weather_hourly"}
        daily = report["datasets"]["weather_daily"]["summary"][0]
        assert daily["total_rows"] == 130
        assert daily["location_count"] == 2
        hourly = report["datasets"]["weather_hourly"]["summary"][0]
        assert hourly["total_rows"] == 130 * 24
        months = {
            (r["location_slug"], r["year"], r["month"])
            for r in report["datasets"]["weather_daily"]["location_completeness"]
        }
        assert ("hanoi", 2026, 4) in months and ("singapore", 2026, 5) in months
        overview = {row["location_slug"]: row for row in report["city_climate_aqi_overview"]}
        assert overview["hanoi"]["weather_days"] == 65
        assert overview["singapore"]["avg_pm2_5"] == pytest.approx(32.5)

    def test_missing_dataset_is_reported_not_fatal_in_local_mode(
        self,
        settings: Settings,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        code = cli.main(
            ["audit-silver", "--local-root", str(tmp_path / "empty"), "--json"],
            settings=settings,
        )
        report = json.loads(capsys.readouterr().out)
        assert code == 0
        assert report["datasets"]["weather_daily"]["summary"][0]["total_rows"] == 0
        assert report["city_climate_aqi_overview"] == []

    def test_without_local_root_uses_storage_settings_for_s3_mode(
        self,
        settings: Settings,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        captured_kwargs: dict[str, Any] = {}

        class FakeAnalytics:
            def __init__(self, **kwargs: Any) -> None:
                captured_kwargs.update(kwargs)

            def dataset_summary(self, dataset: str) -> pl.DataFrame:
                return pl.DataFrame(
                    [
                        {
                            "dataset": dataset,
                            "total_rows": 7,
                            "location_count": 1,
                            "min_date": date(2026, 1, 1),
                            "max_date": date(2026, 1, 1),
                            "date_span_days": 1,
                            "expected_rows": 24,
                            "completeness_pct": 29.17,
                        }
                    ]
                )

            def location_completeness(self, dataset: str) -> pl.DataFrame:
                return pl.DataFrame(
                    {
                        "location_slug": ["hanoi"],
                        "year": [2026],
                        "month": [1],
                        "total_rows": [7],
                        "expected_rows": [744],
                        "completeness_pct": [0.94],
                    }
                )

            def city_climate_aqi_overview(self) -> pl.DataFrame:
                return pl.DataFrame()

            def close(self) -> None:
                captured_kwargs["closed"] = True

        monkeypatch.setattr(cli, "SilverDuckDBAnalytics", FakeAnalytics)
        code = cli.main(["audit-silver", "--datasets", "weather_daily"], settings=settings)
        out = capsys.readouterr().out
        assert code == 0
        assert captured_kwargs["storage_settings"] == settings.storage
        assert "local_root" not in captured_kwargs
        assert captured_kwargs["closed"] is True
        assert "mode=s3" in out
        assert "rows=7 locations=1" in out
        assert "lowest: hanoi 2026-01" in out
