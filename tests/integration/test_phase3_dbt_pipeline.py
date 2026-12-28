"""Phase 3 live integration test for dbt-core Star Schema, SCD2 snapshots, and marts.

Requires a live PostgreSQL 16 instance (`weather_dwh` initialized with
`infra/postgres/init/*.sql`). Skips *only* when PostgreSQL is unreachable.
"""

from __future__ import annotations

import os
import subprocess
import time as py_time
from collections.abc import Iterator
from datetime import UTC, date, datetime, time, timedelta
from pathlib import Path
from typing import Any

import psycopg2
import pytest
from psycopg2.extras import execute_values

from weather_platform.config import PostgresSettings
from weather_platform.locations import LocationCatalog, load_locations
from weather_platform.warehouse.loader import upsert_locations

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[2]
DBT_DIR = REPO_ROOT / "warehouse" / "dbt"

TEST_DATES = (date(2025, 6, 10), date(2025, 6, 11), date(2025, 6, 12))
TEST_LOCATIONS = ("hanoi", "singapore")
TEST_TZ_HOURS = {"hanoi": 7, "singapore": 8}


def _postgres_reachable(pg: PostgresSettings) -> bool:
    try:
        conn = psycopg2.connect(**pg.psycopg2_params, connect_timeout=3)
        conn.close()
        return True
    except Exception:
        return False


def _dbt_env(pg: PostgresSettings) -> dict[str, str]:
    env = os.environ.copy()
    env.update(
        {
            "POSTGRES_HOST": pg.host,
            "POSTGRES_PORT": str(pg.port),
            "POSTGRES_DB": pg.database,
            "POSTGRES_USER": pg.user,
            "POSTGRES_PASSWORD": pg.password,
        }
    )
    return env


def _run_dbt(*args: str, pg: PostgresSettings) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "uv",
            "run",
            "dbt",
            *args,
            "--project-dir",
            str(DBT_DIR),
            "--profiles-dir",
            str(DBT_DIR),
        ],
        cwd=REPO_ROOT,
        env=_dbt_env(pg),
        check=True,
        capture_output=True,
        text=True,
    )


def _cleanup_test_rows(conn: Any) -> None:
    with conn.cursor() as cur:
        cur.execute(
            "DELETE FROM raw.weather_daily WHERE location_slug = ANY(%s) AND obs_date = ANY(%s)",
            (list(TEST_LOCATIONS), list(TEST_DATES)),
        )
        cur.execute(
            "DELETE FROM raw.weather_hourly WHERE location_slug = ANY(%s) AND obs_date = ANY(%s)",
            (list(TEST_LOCATIONS), list(TEST_DATES)),
        )
        cur.execute(
            "DELETE FROM raw.air_quality_hourly WHERE location_slug = ANY(%s) "
            "AND obs_date = ANY(%s)",
            (list(TEST_LOCATIONS), list(TEST_DATES)),
        )
        cur.execute(
            "DELETE FROM raw.weather_forecast_hourly WHERE location_slug = ANY(%s) "
            "AND forecast_issued_date = ANY(%s)",
            (list(TEST_LOCATIONS), list(TEST_DATES)),
        )
    conn.commit()


def _seed_raw_fixture(conn: Any) -> None:
    now = datetime.now(UTC)
    daily_rows: list[tuple[Any, ...]] = []
    hourly_rows: list[tuple[Any, ...]] = []
    aq_rows: list[tuple[Any, ...]] = []
    forecast_rows: list[tuple[Any, ...]] = []

    for slug in TEST_LOCATIONS:
        tz_offset = TEST_TZ_HOURS[slug]
        for day_idx, obs_date in enumerate(TEST_DATES):
            # Make day 1 for hanoi an extreme heat + heavy rain + hazardous AQI day
            is_extreme = slug == "hanoi" and day_idx == 1
            temp_min = 26.0
            temp = 32.0 if is_extreme else 29.0
            temp_max = 39.0 if is_extreme else 33.0
            precip = 65.0 if is_extreme else 4.0
            windgust = 78.0 if is_extreme else 22.0
            daily_rows.append(
                (
                    "open_meteo",
                    slug,
                    obs_date,
                    "Clear sky",
                    "clear-day",
                    "Deterministic Phase 3 fixture",
                    0,
                    temp_max,
                    temp_min,
                    temp,
                    temp_max + 2.0,
                    temp_min,
                    temp + 1.0,
                    24.0,
                    72.0,
                    precip,
                    80.0 if is_extreme else 20.0,
                    50.0,
                    precip,
                    0.0,
                    0.0,
                    windgust,
                    18.0,
                    180.0,
                    1008.0,
                    25.0,
                    10.0,
                    200.0,
                    18.0,
                    8.0,
                    0.0,
                    time(5, 30),
                    time(18, 30),
                    36000.0,
                    46800.0,
                    0.5,
                    now,
                )
            )
            for hour in range(24):
                local_dt = datetime(obs_date.year, obs_date.month, obs_date.day, hour, tzinfo=UTC)
                obs_utc = local_dt - timedelta(hours=tz_offset)
                h_temp = 31.0 if is_extreme else 28.0
                hourly_rows.append(
                    (
                        "open_meteo",
                        slug,
                        obs_utc,
                        obs_date,
                        hour,
                        "Partly cloudy",
                        "partly-cloudy-day",
                        2,
                        h_temp,
                        h_temp + 1.5,
                        75.0,
                        23.0,
                        1.0 if is_extreme else 0.0,
                        40.0,
                        1.0 if is_extreme else 0.0,
                        0.0,
                        0.0,
                        25.0,
                        14.0,
                        170.0,
                        1009.0,
                        1007.0,
                        10.0,
                        30.0,
                        180.0,
                        0.6,
                        5.0,
                        0.0,
                        now,
                    )
                )
                aq_rows.append(
                    (
                        "open_meteo",
                        slug,
                        obs_utc,
                        obs_date,
                        hour,
                        85.0 if is_extreme else 18.0,
                        120.0 if is_extreme else 30.0,
                        400.0,
                        22.0,
                        8.0,
                        45.0,
                        4.0,
                        175.0 if is_extreme else 45.0,
                        95.0 if is_extreme else 30.0,
                        now,
                    )
                )
                if day_idx == 0:
                    forecast_rows.append(
                        (
                            "open_meteo",
                            slug,
                            obs_date,
                            obs_utc,
                            hour,
                            2,
                            h_temp + 0.5,
                            h_temp + 2.0,
                            72.0,
                            0.2,
                            25.0,
                            0.2,
                            15.0,
                            175.0,
                            35.0,
                            1010.0,
                            "Partly cloudy",
                            now,
                        )
                    )

    with conn.cursor() as cur:
        execute_values(
            cur,
            """
            INSERT INTO raw.weather_daily (
                source, location_slug, obs_date, conditions, icon, description,
                weather_code, tempmax, tempmin, temp, feelslikemax, feelslikemin,
                feelslike, dew, humidity, precip, precipprob, precipcover, rain,
                snow, snowdepth, windgust, windspeed, winddir, pressure, cloudcover,
                visibility, solarradiation, solarenergy, uvindex, severerisk,
                sunrise, sunset, sunshine_duration, daylight_duration, moonphase, ingested_at
            ) VALUES %s
            ON CONFLICT (source, location_slug, obs_date) DO UPDATE SET
                tempmax = EXCLUDED.tempmax,
                temp = EXCLUDED.temp,
                precip = EXCLUDED.precip,
                windgust = EXCLUDED.windgust,
                ingested_at = EXCLUDED.ingested_at
            """,
            daily_rows,
        )
        execute_values(
            cur,
            """
            INSERT INTO raw.weather_hourly (
                source, location_slug, obs_timestamp_utc, obs_date, obs_hour,
                conditions, icon, weather_code, temp, feelslike, humidity, dew,
                precip, precipprob, rain, snow, snowdepth, windgust, windspeed,
                winddir, pressure, surface_pressure, visibility, cloudcover,
                solarradiation, solarenergy, uvindex, severerisk, ingested_at
            ) VALUES %s
            ON CONFLICT (source, location_slug, obs_timestamp_utc) DO UPDATE SET
                temp = EXCLUDED.temp,
                ingested_at = EXCLUDED.ingested_at
            """,
            hourly_rows,
        )
        execute_values(
            cur,
            """
            INSERT INTO raw.air_quality_hourly (
                source, location_slug, obs_timestamp_utc, obs_date, obs_hour,
                pm2_5, pm10, carbon_monoxide, nitrogen_dioxide, sulphur_dioxide,
                ozone, uv_index, us_aqi, european_aqi, ingested_at
            ) VALUES %s
            ON CONFLICT (source, location_slug, obs_timestamp_utc) DO UPDATE SET
                pm2_5 = EXCLUDED.pm2_5,
                us_aqi = EXCLUDED.us_aqi,
                ingested_at = EXCLUDED.ingested_at
            """,
            aq_rows,
        )
        execute_values(
            cur,
            """
            INSERT INTO raw.weather_forecast_hourly (
                source, location_slug, forecast_issued_date, target_timestamp_utc,
                lead_hours, weather_code, temp, feelslike, humidity, precip,
                precipprob, rain, windspeed, winddir, cloudcover, pressure,
                conditions, ingested_at
            ) VALUES %s
            ON CONFLICT (source, location_slug, forecast_issued_date, target_timestamp_utc)
            DO UPDATE SET
                temp = EXCLUDED.temp,
                ingested_at = EXCLUDED.ingested_at
            """,
            forecast_rows,
        )
    conn.commit()


@pytest.fixture(scope="module")
def dbt_ready_db() -> Iterator[tuple[PostgresSettings, Any]]:
    pg = PostgresSettings()
    if not _postgres_reachable(pg):
        pytest.skip(f"PostgreSQL not reachable at {pg.host}:{pg.port}")

    conn = psycopg2.connect(**pg.psycopg2_params)
    catalog = LocationCatalog(locations=tuple(load_locations()))
    upsert_locations(catalog, conn=conn)
    conn.commit()
    _cleanup_test_rows(conn)
    _seed_raw_fixture(conn)

    try:
        if not (DBT_DIR / "dbt_packages" / "dbt_utils").exists():
            _run_dbt("deps", pg=pg)
        _run_dbt("build", pg=pg)
        yield pg, conn
    finally:
        with conn.cursor() as cur:
            # Ensure hanoi climate_zone is restored if SCD2 test ran
            cur.execute(
                "UPDATE raw.locations SET climate_zone = %s WHERE location_slug = 'hanoi'",
                (catalog.get_by_slug("hanoi").climate_zone,),  # type: ignore[union-attr]
            )
        conn.commit()
        _cleanup_test_rows(conn)
        conn.close()


def test_dbt_build_populates_star_schema_and_marts(
    dbt_ready_db: tuple[PostgresSettings, Any],
) -> None:
    _, conn = dbt_ready_db
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM marts.dim_location")
        assert cur.fetchone()[0] == 25

        cur.execute("SELECT COUNT(*) FROM marts.dim_time")
        assert cur.fetchone()[0] == 24

        cur.execute("SELECT COUNT(*) FROM marts.dim_date")
        assert cur.fetchone()[0] >= 2192

        cur.execute("SELECT COUNT(*) FROM marts.fact_weather_daily")
        assert cur.fetchone()[0] >= 6

        cur.execute("SELECT COUNT(*) FROM marts.fact_weather_hourly")
        assert cur.fetchone()[0] >= 144

        cur.execute("SELECT COUNT(*) FROM marts.mart_city_weather_aqi_daily")
        assert cur.fetchone()[0] >= 6

        cur.execute("SELECT COUNT(*) FROM marts.mart_forecast_accuracy")
        assert cur.fetchone()[0] >= 2

        cur.execute(
            "SELECT DISTINCT event_type FROM marts.mart_extreme_weather_events "
            "WHERE location_slug = 'hanoi'"
        )
        event_types = {row[0] for row in cur.fetchall()}
        assert {
            "extreme_heat",
            "heavy_rainfall",
            "high_wind",
            "hazardous_air_quality",
        }.issubset(event_types)


def test_incremental_fact_models_are_idempotent(
    dbt_ready_db: tuple[PostgresSettings, Any],
) -> None:
    pg, conn = dbt_ready_db
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM marts.fact_weather_daily")
        daily_before = cur.fetchone()[0]
        cur.execute("SELECT COUNT(*) FROM marts.fact_weather_hourly")
        hourly_before = cur.fetchone()[0]

    _run_dbt("run", "--select", "fact_weather_daily", "fact_weather_hourly", pg=pg)

    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM marts.fact_weather_daily")
        assert cur.fetchone()[0] == daily_before
        cur.execute("SELECT COUNT(*) FROM marts.fact_weather_hourly")
        assert cur.fetchone()[0] == hourly_before


def test_scd2_snapshot_tracks_location_attribute_change(
    dbt_ready_db: tuple[PostgresSettings, Any],
) -> None:
    pg, conn = dbt_ready_db
    with conn.cursor() as cur:
        cur.execute("SELECT climate_zone FROM raw.locations WHERE location_slug = 'hanoi'")
        original_zone = cur.fetchone()[0]
        cur.execute(
            "UPDATE raw.locations SET climate_zone = %s, updated_at = NOW() "
            "WHERE location_slug = 'hanoi'",
            ("Modified Subtropical Test",),
        )
    conn.commit()
    # Guarantee distinct timestamp for dbt snapshot valid_from/valid_to
    py_time.sleep(0.05)

    try:
        _run_dbt("snapshot", "--select", "snap_locations", pg=pg)
        _run_dbt("run", "--select", "dim_location", pg=pg)

        with conn.cursor() as cur:
            cur.execute(
                "SELECT COUNT(*), COUNT(*) FILTER (WHERE dbt_valid_to IS NULL), "
                "COUNT(*) FILTER (WHERE dbt_valid_to IS NOT NULL) "
                "FROM snapshots.snap_locations WHERE location_slug = 'hanoi'"
            )
            total, current_cnt, closed_cnt = cur.fetchone()
            assert total >= 2
            assert current_cnt == 1
            assert closed_cnt >= 1

            cur.execute(
                "SELECT COUNT(*), MAX(climate_zone) FROM marts.dim_location "
                "WHERE location_slug = 'hanoi'"
            )
            dim_cnt, dim_zone = cur.fetchone()
            assert dim_cnt == 1
            assert dim_zone == "Modified Subtropical Test"
    finally:
        with conn.cursor() as cur:
            cur.execute(
                "UPDATE raw.locations SET climate_zone = %s, updated_at = NOW() "
                "WHERE location_slug = 'hanoi'",
                (original_zone,),
            )
        conn.commit()


def test_legacy_flask_api_queries_remain_compatible(
    dbt_ready_db: tuple[PostgresSettings, Any],
) -> None:
    _, conn = dbt_ready_db
    with conn.cursor() as cur:
        cur.execute(
            """
            SELECT l.location_id, l.address, l.resolved_city, l.resolved_country
            FROM dim_location AS l
            JOIN fact_weather_daily AS fwd ON fwd.location_id = l.location_id
            GROUP BY l.location_id, l.address, l.resolved_city, l.resolved_country
            ORDER BY MAX(fwd.date_id) DESC
            LIMIT 1
            """
        )
        loc_row = cur.fetchone()
        assert loc_row is not None
        location_id = loc_row[0]

        cur.execute(
            """
            SELECT dd.date_id, dd.day_name, dd.day, dd.month, dd.year,
                   fwd.conditions, fwd.temp, fwd.tempmax, fwd.tempmin, fwd.humidity
            FROM fact_weather_daily AS fwd
            JOIN dim_date AS dd ON dd.date_id = fwd.date_id
            WHERE fwd.location_id = %s
            ORDER BY dd.date_id
            """,
            (location_id,),
        )
        assert cur.fetchall()

        cur.execute(
            """
            SELECT fwh.date_id, dt.time_string, dt.part_of_date, fwh.temp, fwh.humidity
            FROM fact_weather_hourly AS fwh
            JOIN dim_time AS dt ON dt.time_id = fwh.time_id
            WHERE fwh.location_id = %s
            ORDER BY fwh.date_id, dt.time_string
            """,
            (location_id,),
        )
        hourly_rows = cur.fetchall()
        assert hourly_rows
        assert isinstance(hourly_rows[0][1], time)
