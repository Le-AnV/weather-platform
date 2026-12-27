"""Phase 2 end-to-end integration test against the real Docker Compose stack.

Requires live PostgreSQL 16 (``weather_dwh`` with ``infra/postgres/init`` applied) and MinIO
reachable through the usual ``POSTGRES_*`` / ``S3_*`` environment variables (or ``.env``).
Run with ``make up && make test-integration``. The test skips *only* when PostgreSQL or MinIO
is not reachable; any other problem (bad credentials, missing schema, broken pipeline) fails.

Upstream HTTP APIs are replaced by deterministic ``httpx.MockTransport`` payloads so the test
never touches the public Internet. Isolation guarantees:

* MinIO: unique per-run ``it-*`` buckets, deleted at teardown.
* PostgreSQL: only rows for ``hanoi``/``singapore`` dated December 1999 are written and are
  deleted before and after the run (real backfill data is never touched).
"""

from __future__ import annotations

import socket
import uuid
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, date, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import duckdb
import httpx
import psycopg2
import pytest

from weather_platform import cli
from weather_platform.analytics.duckdb_queries import (
    SilverDuckDBAnalytics,
    build_httpfs_config_statements,
)
from weather_platform.config import PostgresSettings, Settings, StorageSettings
from weather_platform.ingestion import ResilientHttpClient
from weather_platform.locations import LocationCatalog
from weather_platform.storage import ObjectStorageClient
from weather_platform.warehouse.loader import upsert_locations

pytestmark = pytest.mark.integration

DEFAULT_MINIO_ENDPOINT = "http://localhost:9000"
TARGET_DATE = date(1999, 12, 15)
ISSUED_DATE = date(1999, 12, 16)
WINDOW_START = date(1999, 12, 1)
WINDOW_END = date(1999, 12, 31)
LOCATIONS = ("hanoi", "singapore")
TZ_BY_LAT = {21.0285: "Asia/Ho_Chi_Minh", 1.3521: "Asia/Singapore"}
HANOI_LAT = 21.0285
RAW_TABLES = (
    "raw.weather_daily",
    "raw.weather_hourly",
    "raw.air_quality_hourly",
    "raw.weather_forecast_hourly",
)


# =============================================================================
# Synthetic upstream (no Internet)
# =============================================================================


def _hours(days: list[date]) -> list[str]:
    return [f"{d.isoformat()}T{h:02d}:00" for d in days for h in range(24)]


def _upstream_handler(request: httpx.Request) -> httpx.Response:
    params = dict(request.url.params)
    host = request.url.host
    lat = float(params["latitude"])
    tz = params["timezone"]
    base = {"latitude": lat, "longitude": 105.8542, "timezone": tz}

    if host == "api.open-meteo.com":
        times = _hours([ISSUED_DATE + timedelta(days=i) for i in range(7)])
        n = len(times)
        hourly = {
            "time": times,
            "temperature_2m": [28.5] * n,
            "relative_humidity_2m": [82.0] * n,
            "apparent_temperature": [32.5] * n,
            "precipitation_probability": [45.0] * n,
            "precipitation": [0.8] * n,
            "rain": [0.8] * n,
            "weather_code": [80] * n,
            "pressure_msl": [1009.2] * n,
            "cloud_cover": [65.0] * n,
            "wind_speed_10m": [11.5] * n,
            "wind_direction_10m": [180.0] * n,
        }
        return httpx.Response(200, json={**base, "hourly": hourly}, request=request)

    day = date.fromisoformat(params["start_date"])
    times = _hours([day])
    n = len(times)
    if host == "air-quality-api.open-meteo.com":
        hourly = {
            "time": times,
            "pm2_5": [32.5] * n,
            "pm10": [54.0] * n,
            "carbon_monoxide": [410.0] * n,
            "nitrogen_dioxide": [21.0] * n,
            "sulphur_dioxide": [7.5] * n,
            "ozone": [44.0] * n,
            "uv_index": [1.5] * n,
            "us_aqi": [94.0] * n,
            "european_aqi": [58.0] * n,
        }
        return httpx.Response(200, json={**base, "hourly": hourly}, request=request)

    humidity = [78.0] * n
    if lat == HANOI_LAT:
        humidity[0] = 150.0  # deliberate contract violation -> quarantine (1/24 < 5% SLA)
    iso = day.isoformat()
    daily = {
        "time": [iso],
        "weather_code": [3],
        "temperature_2m_max": [33.0],
        "temperature_2m_min": [23.0],
        "temperature_2m_mean": [28.0],
        "apparent_temperature_max": [36.5],
        "apparent_temperature_min": [25.0],
        "apparent_temperature_mean": [30.5],
        "sunrise": [f"{iso}T05:32"],
        "sunset": [f"{iso}T18:14"],
        "daylight_duration": [45720.0],
        "sunshine_duration": [30000.0],
        "uv_index_max": [8.5],
        "precipitation_sum": [2.4],
        "rain_sum": [2.4],
        "snowfall_sum": [0.0],
        "precipitation_hours": [6.0],
        "wind_speed_10m_max": [18.0],
        "wind_gusts_10m_max": [29.0],
        "wind_direction_10m_dominant": [150.0],
        "shortwave_radiation_sum": [19.2],
    }
    hourly = {
        "time": times,
        "temperature_2m": [26.0] * n,
        "relative_humidity_2m": humidity,
        "dew_point_2m": [21.5] * n,
        "apparent_temperature": [29.0] * n,
        "precipitation": [0.5] * n,
        "rain": [0.5] * n,
        "snowfall": [0.0] * n,
        "snow_depth": [0.0] * n,
        "weather_code": [61] * n,
        "pressure_msl": [1011.0] * n,
        "surface_pressure": [1009.5] * n,
        "cloud_cover": [70.0] * n,
        "wind_speed_10m": [10.0] * n,
        "wind_direction_10m": [145.0] * n,
        "wind_gusts_10m": [18.0] * n,
        "shortwave_radiation": [120.0] * n,
    }
    return httpx.Response(200, json={**base, "daily": daily, "hourly": hourly}, request=request)


# =============================================================================
# Environment fixtures
# =============================================================================


def _tcp_reachable(host: str, port: int, timeout: float = 2.0) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except OSError:
        return False


def _resolve_storage_settings() -> StorageSettings:
    base = StorageSettings()
    endpoint = base.endpoint_url or DEFAULT_MINIO_ENDPOINT
    suffix = uuid.uuid4().hex[:8]
    return base.model_copy(
        update={
            "endpoint_url": endpoint,
            "bucket_bronze": f"it-bronze-{suffix}",
            "bucket_silver": f"it-silver-{suffix}",
            "bucket_quarantine": f"it-quarantine-{suffix}",
        }
    )


def _purge_test_rows(pg: PostgresSettings) -> None:
    conn = psycopg2.connect(**pg.psycopg2_params)
    try:
        with conn, conn.cursor() as cur:
            slugs = list(LOCATIONS)
            for table in ("raw.weather_daily", "raw.weather_hourly", "raw.air_quality_hourly"):
                cur.execute(
                    f"DELETE FROM {table} WHERE location_slug = ANY(%s) "
                    "AND obs_date BETWEEN %s AND %s",
                    (slugs, WINDOW_START, WINDOW_END),
                )
            cur.execute(
                "DELETE FROM raw.weather_forecast_hourly WHERE location_slug = ANY(%s) "
                "AND forecast_issued_date BETWEEN %s AND %s",
                (slugs, WINDOW_START, WINDOW_END),
            )
            cur.execute(
                "DELETE FROM meta.pipeline_runs WHERE pipeline_name = 'ingest_daily' "
                "AND location_slug = ANY(%s) AND target_date BETWEEN %s AND %s",
                (slugs, WINDOW_START, WINDOW_END),
            )
    finally:
        conn.close()


def _scalar(pg: PostgresSettings, sql: str, params: tuple[Any, ...] = ()) -> Any:
    conn = psycopg2.connect(**pg.psycopg2_params)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            row = cur.fetchone()
            return row[0] if row else None
    finally:
        conn.close()


def _rows(pg: PostgresSettings, sql: str, params: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
    conn = psycopg2.connect(**pg.psycopg2_params)
    try:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            return list(cur.fetchall())
    finally:
        conn.close()


def _row_counts(pg: PostgresSettings) -> dict[str, int]:
    slugs = list(LOCATIONS)
    counts: dict[str, int] = {}
    for table in RAW_TABLES:
        date_col = "forecast_issued_date" if table.endswith("forecast_hourly") else "obs_date"
        counts[table] = _scalar(
            pg,
            f"SELECT count(*) FROM {table} WHERE location_slug = ANY(%s) "
            f"AND {date_col} BETWEEN %s AND %s",
            (slugs, WINDOW_START, WINDOW_END),
        )
    return counts


def _audit_rows(pg: PostgresSettings) -> list[tuple[Any, ...]]:
    return _rows(
        pg,
        "SELECT source, location_slug, status, rows_extracted, rows_loaded, rows_quarantined "
        "FROM meta.pipeline_runs WHERE pipeline_name = 'ingest_daily' "
        "AND location_slug = ANY(%s) AND target_date BETWEEN %s AND %s "
        "ORDER BY started_at, source, location_slug",
        (list(LOCATIONS), WINDOW_START, WINDOW_END),
    )


def _delete_bucket(storage: ObjectStorageClient, bucket: str) -> None:
    for key in storage.list_keys(bucket):
        storage.client.delete_object(Bucket=bucket, Key=key)
    storage.client.delete_bucket(Bucket=bucket)


@dataclass
class E2EState:
    settings: Settings
    storage: ObjectStorageClient
    catalog: LocationCatalog
    first_counts: dict[str, int] = field(default_factory=dict)
    second_counts: dict[str, int] = field(default_factory=dict)
    first_audits: list[tuple[Any, ...]] = field(default_factory=list)
    second_audits: list[tuple[Any, ...]] = field(default_factory=list)
    exit_codes: list[int] = field(default_factory=list)
    http_calls: list[int] = field(default_factory=list)


@pytest.fixture(scope="module")
def e2e() -> Iterator[E2EState]:
    pg = PostgresSettings()
    if not _tcp_reachable(pg.host, pg.port):
        pytest.skip(f"PostgreSQL is not reachable at {pg.host}:{pg.port} (run `make up`).")

    storage_settings = _resolve_storage_settings()
    parsed = urlparse(storage_settings.endpoint_url or DEFAULT_MINIO_ENDPOINT)
    minio_host = parsed.hostname or "localhost"
    minio_port = parsed.port or (443 if parsed.scheme == "https" else 80)
    if not _tcp_reachable(minio_host, minio_port):
        pytest.skip(f"MinIO is not reachable at {minio_host}:{minio_port} (run `make up`).")

    for table in ("raw.locations", *RAW_TABLES, "meta.pipeline_runs"):
        if _scalar(pg, "SELECT to_regclass(%s)", (table,)) is None:
            pytest.fail(
                f"PostgreSQL is reachable but table {table} is missing; "
                "apply infra/postgres/init/*.sql (docker compose up postgres)."
            )

    settings = Settings(postgres=pg, storage=storage_settings)
    storage = ObjectStorageClient(storage_settings)
    storage.ensure_default_buckets()
    catalog = LocationCatalog.from_yaml()
    _purge_test_rows(pg)

    state = E2EState(settings=settings, storage=storage, catalog=catalog)
    argv = [
        "ingest-daily",
        "--target-date",
        TARGET_DATE.isoformat(),
        "--forecast-issued-date",
        ISSUED_DATE.isoformat(),
        "--locations",
        ",".join(LOCATIONS),
        "--min-interval",
        "0",
    ]
    calls: list[httpx.Request] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        calls.append(request)
        return _upstream_handler(request)

    http = ResilientHttpClient(
        max_attempts=2,
        wait_min=0.0,
        wait_max=0.0,
        transport=httpx.MockTransport(_handler),
        sleep_fn=lambda _: None,
    )
    try:
        # Run 1 uses real PostgreSQL + real MinIO (no injected db/storage doubles).
        state.exit_codes.append(
            cli.main(
                argv, settings=settings, catalog=catalog, storage_client=storage, http_client=http
            )
        )
        state.http_calls.append(len(calls))
        state.first_counts = _row_counts(pg)
        state.first_audits = _audit_rows(pg)

        # Run 2 re-processes the identical window: must not add rows (idempotent upserts).
        state.exit_codes.append(
            cli.main(
                argv, settings=settings, catalog=catalog, storage_client=storage, http_client=http
            )
        )
        state.http_calls.append(len(calls))
        state.second_counts = _row_counts(pg)
        state.second_audits = _audit_rows(pg)
        yield state
    finally:
        http.close()
        _purge_test_rows(pg)
        for bucket in storage_settings.default_buckets:
            _delete_bucket(storage, bucket)


# =============================================================================
# Assertions
# =============================================================================


class TestPhase2EndToEnd:
    def test_locations_upsert_is_idempotent_with_25_rows(self, e2e: E2EState) -> None:
        pg = e2e.settings.postgres
        first = upsert_locations(e2e.catalog, settings=e2e.settings)
        second = upsert_locations(e2e.catalog, settings=e2e.settings)
        assert first.rows_processed == second.rows_processed == len(e2e.catalog) == 25
        assert _scalar(pg, "SELECT count(*) FROM raw.locations") == 25
        timezones = {
            slug: tz
            for slug, tz in _rows(
                pg,
                "SELECT location_slug, timezone FROM raw.locations WHERE location_slug = ANY(%s)",
                (list(LOCATIONS),),
            )
        }
        assert timezones == {"hanoi": "Asia/Ho_Chi_Minh", "singapore": "Asia/Singapore"}

    def test_pipeline_runs_succeed_and_second_run_makes_no_upstream_calls(
        self, e2e: E2EState
    ) -> None:
        assert e2e.exit_codes == [0, 0]
        assert e2e.http_calls == [6, 6]  # 3 sources x 2 locations, then Bronze skip-existing

    def test_bronze_silver_and_quarantine_objects_on_minio(
        self, e2e: E2EState, tmp_path: Path
    ) -> None:
        storage = e2e.storage
        cfg = e2e.settings.storage

        bronze_keys = storage.list_keys(cfg.bucket_bronze)
        assert len(bronze_keys) == 6
        assert (
            f"source=open_meteo_weather/location=hanoi/dt={TARGET_DATE.isoformat()}/raw.json.gz"
            in bronze_keys
        )

        quarantine_keys = storage.list_keys(cfg.bucket_quarantine)
        assert len(quarantine_keys) >= 1
        hanoi_q = [k for k in quarantine_keys if "location=hanoi" in k]
        assert hanoi_q
        document = storage.get_json_gz(cfg.bucket_quarantine, hanoi_q[0])
        assert document["rows_quarantined"] == 1
        assert document["records"][0]["violation_reasons"]

        silver_keys = storage.list_keys(cfg.bucket_silver)
        for dataset in cli.SILVER_DATASETS:
            for slug in LOCATIONS:
                assert (
                    f"{dataset}/year=1999/month=12/location={slug}/data.parquet" in silver_keys
                ), (dataset, slug)

        sample = tmp_path / "sample.parquet"
        sample.write_bytes(storage.get_bytes(cfg.bucket_silver, silver_keys[0]))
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

    def test_raw_tables_loaded_with_exact_counts_and_timezones(self, e2e: E2EState) -> None:
        pg = e2e.settings.postgres
        assert e2e.first_counts == {
            "raw.weather_daily": 2,
            "raw.weather_hourly": 2 * 24 - 1,  # Hanoi's invalid hour was quarantined
            "raw.air_quality_hourly": 2 * 24,
            "raw.weather_forecast_hourly": 2 * 7 * 24,
        }
        bounds = dict(
            _rows(
                pg,
                "SELECT location_slug, min(obs_timestamp_utc) FROM raw.weather_hourly "
                "WHERE location_slug = ANY(%s) AND obs_date = %s GROUP BY location_slug",
                (list(LOCATIONS), TARGET_DATE),
            )
        )
        # Local midnight on 1999-12-15: Hanoi UTC+7 -> 17:00Z (first valid hour is 01:00 local
        # because 00:00 was quarantined); Singapore UTC+8 -> 16:00Z the previous day.
        assert bounds["hanoi"].astimezone(UTC).utctimetuple()[:4] == (1999, 12, 14, 18)
        assert bounds["singapore"].astimezone(UTC).utctimetuple()[:4] == (1999, 12, 14, 16)

    def test_rerun_is_100_percent_idempotent(self, e2e: E2EState) -> None:
        assert e2e.second_counts == e2e.first_counts

    def test_pipeline_runs_audit_has_exact_row_metrics(self, e2e: E2EState) -> None:
        assert len(e2e.first_audits) == 6
        assert len(e2e.second_audits) == 12  # one new audit row per execution
        by_key = {(a[0], a[1]): a for a in e2e.first_audits}
        _, _, status, extracted, loaded, quarantined = by_key[("open_meteo_weather", "hanoi")]
        assert (status, extracted, loaded, quarantined) == ("success", 25, 24, 1)
        _, _, status, extracted, loaded, quarantined = by_key[("open_meteo_weather", "singapore")]
        assert (status, extracted, loaded, quarantined) == ("success", 25, 25, 0)
        _, _, status, extracted, loaded, quarantined = by_key[("open_meteo_air_quality", "hanoi")]
        assert (status, extracted, loaded, quarantined) == ("success", 24, 24, 0)
        _, _, status, extracted, loaded, quarantined = by_key[("open_meteo_forecast", "singapore")]
        assert (status, extracted, loaded, quarantined) == ("success", 168, 168, 0)

    def test_duckdb_reads_silver_parquet_locally_and_via_httpfs(
        self, e2e: E2EState, tmp_path: Path
    ) -> None:
        storage = e2e.storage
        cfg = e2e.settings.storage
        root = tmp_path / "silver"
        for key in storage.list_keys(cfg.bucket_silver):
            target = root / key
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(storage.get_bytes(cfg.bucket_silver, key))

        pg_hourly = e2e.first_counts["raw.weather_hourly"]
        with SilverDuckDBAnalytics(local_root=root) as analytics:
            summary = analytics.dataset_summary("weather_hourly")
            assert summary["total_rows"][0] == pg_hourly
            assert summary["location_count"][0] == 2
            overview = {
                r["location_slug"]: r for r in analytics.city_climate_aqi_overview().to_dicts()
            }
            assert overview["singapore"]["avg_pm2_5"] == pytest.approx(32.5)

        statements = build_httpfs_config_statements(cfg)
        if cfg.endpoint_url:
            assert any("s3_endpoint" in stmt for stmt in statements)
        assert any("s3_url_style" in stmt for stmt in statements)
        try:
            with SilverDuckDBAnalytics(storage_settings=cfg) as s3_analytics:
                s3_summary = s3_analytics.dataset_summary("weather_hourly")
            assert s3_summary["total_rows"][0] == pg_hourly
        except duckdb.Error as exc:
            message = str(exc).lower()
            if not any(t in message for t in ("httpfs", "extension", "install", "download")):
                raise
            # httpfs extension unavailable (offline CI): the configuration was still validated
            # above and local Parquet analytics succeeded, so this is a documented fallback.
