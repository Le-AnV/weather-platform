"""Offline unit tests for weather_platform.analytics.duckdb_queries using real DuckDB."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest

from weather_platform.analytics.duckdb_queries import (
    SilverDuckDBAnalytics,
    build_httpfs_config_statements,
    validate_read_only_sql,
)
from weather_platform.config import StorageSettings


def _write_hive_parquet(
    root: Path,
    dataset: str,
    year: int,
    month: int,
    location_slug: str,
    df: pl.DataFrame,
    filename: str = "data.parquet",
) -> Path:
    target = (
        root / dataset / f"year={year:04d}" / f"month={month:02d}" / f"location={location_slug}"
    )
    target.mkdir(parents=True, exist_ok=True)
    file_path = target / filename
    df.write_parquet(file_path, compression="snappy")
    return file_path


def _seed_sample_silver_lakehouse(root: Path) -> None:
    """Create realistic Hive-partitioned Silver Parquet files in tmp_path."""
    # weather_daily: Hanoi (3 days in Apr 2026) & Ho Chi Minh (2 days in Apr 2026, missing Apr 2)
    hanoi_daily = pl.DataFrame(
        {
            "source": ["open_meteo"] * 3,
            "location_slug": ["hanoi"] * 3,
            "obs_date": [date(2026, 4, 1), date(2026, 4, 2), date(2026, 4, 3)],
            "temp": [24.0, 26.0, 28.0],
            "tempmax": [28.0, 30.0, 32.0],
            "tempmin": [20.0, 22.0, 24.0],
            "precip": [0.0, 5.5, 2.5],
            "humidity": [70.0, 75.0, 80.0],
        }
    )
    _write_hive_parquet(root, "weather_daily", 2026, 4, "hanoi", hanoi_daily)

    hcm_daily = pl.DataFrame(
        {
            "source": ["open_meteo"] * 2,
            "location_slug": ["ho-chi-minh"] * 2,
            "obs_date": [date(2026, 4, 1), date(2026, 4, 3)],
            "temp": [31.0, 33.0],
            "tempmax": [35.0, 37.0],
            "tempmin": [27.0, 29.0],
            "precip": [10.0, 0.0],
            "humidity": [65.0, 69.0],
        }
    )
    _write_hive_parquet(root, "weather_daily", 2026, 4, "ho-chi-minh", hcm_daily)

    # Full leap-year February 2024 for Singapore (29/29 days = 100% monthly completeness)
    sg_feb_dates = [date(2024, 2, 1) + timedelta(days=i) for i in range(29)]
    sg_daily = pl.DataFrame(
        {
            "source": ["open_meteo"] * 29,
            "location_slug": ["singapore"] * 29,
            "obs_date": sg_feb_dates,
            "temp": [29.0] * 29,
            "tempmax": [32.0] * 29,
            "tempmin": [26.0] * 29,
            "precip": [1.0] * 29,
            "humidity": [82.0] * 29,
        }
    )
    _write_hive_parquet(root, "weather_daily", 2024, 2, "singapore", sg_daily)

    # air_quality_hourly: Hanoi (24h on Apr 1 + 12h on Apr 2 = 36 rows) & Ho Chi Minh (24h on Apr 1)
    hanoi_aq_times = [
        datetime(2026, 4, 1, 0, 0, tzinfo=UTC) + timedelta(hours=h) for h in range(36)
    ]
    hanoi_aq = pl.DataFrame(
        {
            "source": ["open_meteo"] * 36,
            "location_slug": ["hanoi"] * 36,
            "obs_timestamp_utc": hanoi_aq_times,
            "obs_date": [t.date() for t in hanoi_aq_times],
            "obs_hour": [t.hour for t in hanoi_aq_times],
            "pm2_5": [40.0 if i < 35 else 80.0 for i in range(36)],
            "us_aqi": [110.0 if i < 35 else 160.0 for i in range(36)],
        }
    )
    _write_hive_parquet(root, "air_quality_hourly", 2026, 4, "hanoi", hanoi_aq)

    hcm_aq_times = [datetime(2026, 4, 1, 0, 0, tzinfo=UTC) + timedelta(hours=h) for h in range(24)]
    hcm_aq = pl.DataFrame(
        {
            "source": ["open_meteo"] * 24,
            "location_slug": ["ho-chi-minh"] * 24,
            "obs_timestamp_utc": hcm_aq_times,
            "obs_date": [date(2026, 4, 1)] * 24,
            "obs_hour": list(range(24)),
            "pm2_5": [22.0] * 24,
            "us_aqi": [72.0] * 24,
        }
    )
    _write_hive_parquet(root, "air_quality_hourly", 2026, 4, "ho-chi-minh", hcm_aq)

    # weather_forecast_hourly: issued 2026-04-19 with 24 forecast hours
    fc_targets = [datetime(2026, 4, 19, 0, 0, tzinfo=UTC) + timedelta(hours=h) for h in range(24)]
    hanoi_fc = pl.DataFrame(
        {
            "source": ["open_meteo"] * 24,
            "location_slug": ["hanoi"] * 24,
            "forecast_issued_date": [date(2026, 4, 19)] * 24,
            "target_timestamp_utc": fc_targets,
            "lead_hours": list(range(24)),
            "temp": [27.5] * 24,
            "rain": [0.2] * 24,
            "weather_code": [3] * 24,
        }
    )
    _write_hive_parquet(root, "weather_forecast_hourly", 2026, 4, "hanoi", hanoi_fc)


class TestSilverDuckDBAnalyticsLocalQueries:
    def test_dataset_summary_for_daily_hourly_and_forecast(self, tmp_path: Path) -> None:
        # Clean isolated subset for exact deterministic summary assertions
        hanoi_daily = pl.DataFrame(
            {
                "source": ["open_meteo"] * 3,
                "location_slug": ["hanoi"] * 3,
                "obs_date": [date(2026, 4, 1), date(2026, 4, 2), date(2026, 4, 3)],
                "temp": [25.0, 26.0, 27.0],
            }
        )
        hcm_daily = pl.DataFrame(
            {
                "source": ["open_meteo"] * 2,
                "location_slug": ["ho-chi-minh"] * 2,
                "obs_date": [date(2026, 4, 1), date(2026, 4, 3)],
                "temp": [31.0, 32.0],
            }
        )
        _write_hive_parquet(tmp_path, "weather_daily", 2026, 4, "hanoi", hanoi_daily)
        _write_hive_parquet(tmp_path, "weather_daily", 2026, 4, "ho-chi-minh", hcm_daily)

        fc_df = pl.DataFrame(
            {
                "source": ["open_meteo"] * 24,
                "location_slug": ["hanoi"] * 24,
                "forecast_issued_date": [date(2026, 4, 19)] * 24,
                "target_timestamp_utc": [
                    datetime(2026, 4, 19, 0, 0, tzinfo=UTC) + timedelta(hours=h) for h in range(24)
                ],
                "lead_hours": list(range(24)),
                "temp": [28.0] * 24,
            }
        )
        _write_hive_parquet(tmp_path, "weather_forecast_hourly", 2026, 4, "hanoi", fc_df)

        with SilverDuckDBAnalytics(local_root=tmp_path) as analytics:
            assert analytics.mode == "local"

            daily_summary = analytics.dataset_summary("weather_daily")
            assert daily_summary.height == 1
            row = daily_summary.row(0, named=True)
            assert row["dataset"] == "weather_daily"
            assert row["total_rows"] == 5
            assert row["location_count"] == 2
            assert row["min_date"] == date(2026, 4, 1)
            assert row["max_date"] == date(2026, 4, 3)
            assert row["date_span_days"] == 3
            assert row["expected_rows"] == 6
            assert row["completeness_pct"] == pytest.approx(83.33, abs=0.01)

            # Forecast uses forecast_issued_date and supports custom expected_rows_per_day
            fc_summary = analytics.dataset_summary(
                "weather_forecast_hourly",
                expected_rows_per_day=24,
            )
            fc_row = fc_summary.row(0, named=True)
            assert fc_row["min_date"] == date(2026, 4, 19)
            assert fc_row["max_date"] == date(2026, 4, 19)
            assert fc_row["total_rows"] == 24
            assert fc_row["completeness_pct"] == 100.0

            # Missing dataset returns zeroed summary row without crashing
            empty_summary = analytics.dataset_summary("weather_hourly")
            assert empty_summary.row(0, named=True)["total_rows"] == 0
            assert empty_summary.row(0, named=True)["completeness_pct"] == 0.0

            with pytest.raises(ValueError, match="Unknown Silver dataset"):
                analytics.dataset_summary("invalid_dataset")

    def test_location_completeness_handles_leap_year_and_hourly_ratios(
        self, tmp_path: Path
    ) -> None:
        _seed_sample_silver_lakehouse(tmp_path)

        with SilverDuckDBAnalytics(local_root=tmp_path) as analytics:
            daily_comp = analytics.location_completeness("weather_daily")
            rows = {(r["location_slug"], r["year"], r["month"]): r for r in daily_comp.to_dicts()}

            # Singapore Feb 2024 leap year: 29/29 = 100%
            sg = rows[("singapore", 2024, 2)]
            assert sg["days_with_data"] == 29
            assert sg["calendar_days"] == 29
            assert sg["total_rows"] == 29
            assert sg["expected_rows"] == 29
            assert sg["completeness_pct"] == 100.0

            # Hanoi Apr 2026: 3/30 = 10.0%
            hn = rows[("hanoi", 2026, 4)]
            assert hn["days_with_data"] == 3
            assert hn["calendar_days"] == 30
            assert hn["total_rows"] == 3
            assert hn["completeness_pct"] == 10.0

            # Air quality hourly (default 24 rows/day * 30 days = 720 expected)
            aq_comp = analytics.location_completeness("air_quality_hourly")
            aq_rows = {(r["location_slug"], r["year"], r["month"]): r for r in aq_comp.to_dicts()}
            hn_aq = aq_rows[("hanoi", 2026, 4)]
            assert hn_aq["days_with_data"] == 2
            assert hn_aq["total_rows"] == 36
            assert hn_aq["expected_rows"] == 720
            assert hn_aq["completeness_pct"] == 5.0

            # Override expected_rows_per_day
            aq_custom = analytics.location_completeness(
                "air_quality_hourly",
                expected_rows_per_day=12,
            )
            aq_custom_hn = aq_custom.filter(pl.col("location_slug") == "hanoi").row(0, named=True)
            assert aq_custom_hn["expected_rows"] == 360
            assert aq_custom_hn["completeness_pct"] == 10.0

            # Missing dataset returns empty DataFrame with expected columns
            missing = analytics.location_completeness("weather_hourly")
            assert missing.is_empty()
            assert "completeness_pct" in missing.columns

    def test_city_climate_aqi_overview_joins_weather_and_air_quality(self, tmp_path: Path) -> None:
        _seed_sample_silver_lakehouse(tmp_path)

        with SilverDuckDBAnalytics(local_root=tmp_path) as analytics:
            overview = analytics.city_climate_aqi_overview()
            by_city = {row["location_slug"]: row for row in overview.to_dicts()}

            assert list(by_city.keys()) == ["hanoi", "ho-chi-minh", "singapore"]

            # Hanoi: weather (avg_temp=26.0, precip=8.0) + AQI (36 hours, max_pm2_5=80, max_aqi=160)
            hn = by_city["hanoi"]
            assert hn["weather_days"] == 3
            assert hn["avg_temp"] == 26.0
            assert hn["avg_tempmax"] == 30.0
            assert hn["avg_tempmin"] == 22.0
            assert hn["total_precip_mm"] == 8.0
            assert hn["avg_humidity"] == 75.0
            assert hn["aqi_hours"] == 36
            assert hn["avg_pm2_5"] == pytest.approx((35 * 40.0 + 80.0) / 36, abs=0.01)
            assert hn["max_pm2_5"] == 80.0
            assert hn["max_us_aqi"] == 160.0

            # Ho Chi Minh: both weather and AQI present
            hcm = by_city["ho-chi-minh"]
            assert hcm["weather_days"] == 2
            assert hcm["avg_temp"] == 32.0
            assert hcm["total_precip_mm"] == 10.0
            assert hcm["aqi_hours"] == 24
            assert hcm["avg_pm2_5"] == 22.0
            assert hcm["avg_us_aqi"] == 72.0

            # Singapore: weather present, no AQI yet (preserved by FULL OUTER JOIN)
            sg = by_city["singapore"]
            assert sg["weather_days"] == 29
            assert sg["avg_temp"] == 29.0
            assert sg["total_precip_mm"] == 29.0
            assert sg["aqi_hours"] == 0
            assert sg["avg_pm2_5"] is None
            assert sg["avg_us_aqi"] is None

    def test_city_climate_aqi_overview_handles_partial_or_empty_lakehouse(
        self, tmp_path: Path
    ) -> None:
        # Empty lakehouse
        with SilverDuckDBAnalytics(local_root=tmp_path) as analytics:
            empty = analytics.city_climate_aqi_overview()
            assert empty.is_empty()
            assert "avg_temp" in empty.columns
            assert "avg_pm2_5" in empty.columns

        # Minimal weather_daily without optional tempmax/humidity columns
        minimal_daily = pl.DataFrame(
            {
                "source": ["open_meteo"],
                "location_slug": ["da-nang"],
                "obs_date": [date(2026, 4, 19)],
                "temp": [30.0],
                "precip": [4.2],
            }
        )
        _write_hive_parquet(tmp_path, "weather_daily", 2026, 4, "da-nang", minimal_daily)

        with SilverDuckDBAnalytics(local_root=tmp_path) as analytics:
            weather_only = analytics.city_climate_aqi_overview()
            assert weather_only.height == 1
            row = weather_only.row(0, named=True)
            assert row["location_slug"] == "da-nang"
            assert row["avg_temp"] == 30.0
            assert row["total_precip_mm"] == 4.2
            assert row["avg_tempmax"] is None
            assert row["aqi_hours"] == 0
            assert row["avg_pm2_5"] is None


class TestAdHocReadOnlyQuery:
    def test_allows_select_cte_and_registered_views(self, tmp_path: Path) -> None:
        _seed_sample_silver_lakehouse(tmp_path)

        with SilverDuckDBAnalytics(local_root=tmp_path) as analytics:
            df = analytics.query(
                """
                -- Read-only CTE query over registered view
                WITH hot_days AS (
                    SELECT location_slug, temp, 'DELETE is just a string' AS note
                    FROM weather_daily
                    WHERE temp >= 30.0
                )
                SELECT location_slug, COUNT(*) AS hot_day_count
                FROM hot_days
                GROUP BY location_slug
                ORDER BY location_slug;
                """
            )
            assert df.to_dicts() == [{"location_slug": "ho-chi-minh", "hot_day_count": 2}]

    @pytest.mark.parametrize(
        "unsafe_sql",
        [
            "",
            "   -- comment only",
            "DROP TABLE weather_daily",
            "DELETE FROM weather_daily",
            "CREATE TABLE evil (id INT)",
            "COPY (SELECT 1) TO '/tmp/out.csv'",
            "SET s3_region = 'eu-west-1'",
            "PRAGMA database_list",
            "SELECT 1; DROP TABLE weather_daily;",
        ],
    )
    def test_rejects_mutating_and_multi_statement_sql(self, unsafe_sql: str) -> None:
        with pytest.raises(ValueError):
            validate_read_only_sql(unsafe_sql)


class TestS3HttpfsConfigurationOffline:
    def test_build_httpfs_config_statements_for_minio_http(self) -> None:
        cfg = StorageSettings(
            _env_file=None,
            endpoint_url="http://minio:9000/",
            access_key="minioadmin",
            secret_key="minioadmin123",
            region="us-east-1",
            bucket_silver="silver",
        )
        stmts = build_httpfs_config_statements(cfg)

        assert stmts == [
            "LOAD httpfs;",
            "SET s3_endpoint = 'minio:9000';",
            "SET s3_region = 'us-east-1';",
            "SET s3_url_style = 'path';",
            "SET s3_use_ssl = false;",
            "SET s3_access_key_id = 'minioadmin';",
            "SET s3_secret_access_key = 'minioadmin123';",
        ]

    def test_build_httpfs_config_statements_for_https_and_aws_s3_and_escaping(self) -> None:
        https_cfg = StorageSettings(
            _env_file=None,
            endpoint_url="https://storage.internal:9443",
            access_key="key'quote",
            secret_key="sec'ret",
            region="ap-southeast-1",
        )
        https_stmts = build_httpfs_config_statements(https_cfg, install_extension=True)
        assert https_stmts[0] == "INSTALL httpfs;"
        assert "SET s3_endpoint = 'storage.internal:9443';" in https_stmts
        assert "SET s3_use_ssl = true;" in https_stmts
        assert "SET s3_access_key_id = 'key''quote';" in https_stmts
        assert "SET s3_secret_access_key = 'sec''ret';" in https_stmts

        aws_cfg = StorageSettings(
            _env_file=None,
            endpoint_url=None,
            access_key="AKIA_TEST",
            secret_key="SECRET_TEST",
            region="ap-southeast-1",
        )
        aws_stmts = build_httpfs_config_statements(aws_cfg)
        assert not any("s3_endpoint" in s for s in aws_stmts)
        assert "SET s3_use_ssl = true;" in aws_stmts
        assert "SET s3_region = 'ap-southeast-1';" in aws_stmts
        assert "SET s3_url_style = 'path';" in aws_stmts

    def test_s3_mode_initialization_and_glob_building_offline(self, tmp_path: Path) -> None:
        cfg = StorageSettings(
            _env_file=None,
            endpoint_url="http://localhost:9000",
            access_key="minioadmin",
            secret_key="minioadmin123",
            region="us-east-1",
            bucket_silver="weather-silver",
        )

        with SilverDuckDBAnalytics(storage_settings=cfg) as analytics:
            assert analytics.mode == "s3"
            assert (
                analytics.dataset_glob("weather_daily")
                == "s3://weather-silver/weather_daily/**/*.parquet"
            )
            assert (
                analytics.dataset_glob("air_quality_hourly")
                == "s3://weather-silver/air_quality_hourly/**/*.parquet"
            )
            # In-memory read-only query still works without touching network
            probe = analytics.query("SELECT 42 AS answer")
            assert probe.to_dicts() == [{"answer": 42}]

        with pytest.raises(ValueError, match="not both"):
            SilverDuckDBAnalytics(local_root=tmp_path, storage_settings=cfg)
