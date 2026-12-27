"""Offline unit tests for weather_platform.warehouse.loader."""

from __future__ import annotations

import io
import math
import re
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import polars as pl
import pytest

from weather_platform.config import StorageSettings
from weather_platform.locations import LocationCatalog
from weather_platform.storage import ObjectStorageClient, build_silver_key
from weather_platform.warehouse.loader import (
    RAW_TABLE_SPECS,
    SILVER_DATASET_SPECS,
    LoadResult,
    build_upsert_sql,
    load_silver_dataframe,
    load_silver_parquet_keys,
    record_pipeline_run_audit,
    sanitize_row_values,
    upsert_locations,
)


def _mock_psycopg2_connection() -> tuple[MagicMock, MagicMock]:
    mock_cursor = MagicMock()
    mock_conn = MagicMock()
    mock_conn.cursor.return_value.__enter__.return_value = mock_cursor
    mock_conn.cursor.return_value.__exit__.return_value = None
    return mock_conn, mock_cursor


def _extract_ddl_columns(sql_text: str, table_name: str) -> list[str]:
    pattern = re.compile(
        rf"CREATE TABLE IF NOT EXISTS {re.escape(table_name)}\s*\((.*?)\);",
        re.DOTALL | re.IGNORECASE,
    )
    match = pattern.search(sql_text)
    assert match is not None, f"Could not find CREATE TABLE block for {table_name}"
    body = match.group(1)
    columns: list[str] = []
    for raw_line in body.splitlines():
        line = raw_line.strip()
        if not line or line.startswith("--"):
            continue
        upper = line.upper()
        if upper.startswith(("PRIMARY KEY", "CONSTRAINT", "UNIQUE", "CHECK", "FOREIGN KEY")):
            continue
        col_name = line.split()[0].strip('"')
        columns.append(col_name)
    return columns


class TestRawTableSchemaParity:
    def test_raw_table_specs_match_init_sql_ddl_exactly(self) -> None:
        ddl_path = (
            Path(__file__).resolve().parents[2]
            / "infra"
            / "postgres"
            / "init"
            / "02_create_raw_and_meta_tables.sql"
        )
        ddl_text = ddl_path.read_text(encoding="utf-8")

        for spec in RAW_TABLE_SPECS.values():
            ddl_cols = _extract_ddl_columns(ddl_text, spec.table)
            assert list(spec.columns) == ddl_cols, (
                f"Column mismatch for {spec.table}: spec={list(spec.columns)} vs ddl={ddl_cols}"
            )

        assert "obs_hour" in RAW_TABLE_SPECS["air_quality_hourly"].columns
        assert "rain" in RAW_TABLE_SPECS["weather_forecast_hourly"].columns
        assert "weather_code" in RAW_TABLE_SPECS["weather_forecast_hourly"].columns
        assert set(SILVER_DATASET_SPECS) == {
            "weather_daily",
            "weather_hourly",
            "air_quality_hourly",
            "weather_forecast_hourly",
        }


class TestBuildUpsertSql:
    @pytest.mark.parametrize(
        ("dataset", "expected_table", "expected_pk"),
        [
            ("locations", "raw.locations", ("location_slug",)),
            ("weather_daily", "raw.weather_daily", ("source", "location_slug", "obs_date")),
            (
                "weather_hourly",
                "raw.weather_hourly",
                ("source", "location_slug", "obs_timestamp_utc"),
            ),
            (
                "air_quality_hourly",
                "raw.air_quality_hourly",
                ("source", "location_slug", "obs_timestamp_utc"),
            ),
            (
                "weather_forecast_hourly",
                "raw.weather_forecast_hourly",
                ("source", "location_slug", "forecast_issued_date", "target_timestamp_utc"),
            ),
        ],
    )
    def test_build_upsert_sql_for_all_five_raw_tables(
        self,
        dataset: str,
        expected_table: str,
        expected_pk: tuple[str, ...],
    ) -> None:
        spec = RAW_TABLE_SPECS[dataset]
        assert spec.table == expected_table
        assert spec.primary_key == expected_pk

        sql = build_upsert_sql(
            table=spec.table,
            columns=spec.columns,
            conflict_columns=spec.primary_key,
        )

        assert f"INSERT INTO {expected_table} ({', '.join(spec.columns)})" in sql
        assert "VALUES %s" in sql
        assert f"ON CONFLICT ({', '.join(expected_pk)})" in sql
        assert "DO UPDATE SET " in sql
        for col in spec.columns:
            if col in expected_pk:
                assert f"{col} = EXCLUDED.{col}" not in sql
            else:
                assert f"{col} = EXCLUDED.{col}" in sql

    def test_update_timestamp_col_appended_when_absent_and_replaced_when_present(self) -> None:
        sql_absent = build_upsert_sql(
            table="raw.locations",
            columns=("location_slug", "name", "country"),
            conflict_columns=("location_slug",),
            update_timestamp_col="updated_at",
        )
        assert "INSERT INTO raw.locations (location_slug, name, country)" in sql_absent
        expected_set = (
            "DO UPDATE SET name = EXCLUDED.name, country = EXCLUDED.country, updated_at = NOW()"
        )
        assert expected_set in sql_absent

        sql_present = build_upsert_sql(
            table="raw.weather_daily",
            columns=("source", "location_slug", "obs_date", "temp", "ingested_at"),
            conflict_columns=("source", "location_slug", "obs_date"),
            update_timestamp_col="ingested_at",
        )
        assert "temp = EXCLUDED.temp, ingested_at = NOW()" in sql_present
        assert "ingested_at = EXCLUDED.ingested_at" not in sql_present

    def test_do_nothing_when_all_columns_are_conflict_keys(self) -> None:
        sql = build_upsert_sql(
            table="raw.weather_daily",
            columns=("source", "location_slug", "obs_date"),
            conflict_columns=("source", "location_slug", "obs_date"),
        )
        assert "ON CONFLICT (source, location_slug, obs_date)\nDO NOTHING" in sql

    def test_rejects_sql_injection_and_invalid_arguments(self) -> None:
        with pytest.raises(ValueError, match="Disallowed target table"):
            build_upsert_sql(
                table="raw.weather_daily; DROP TABLE raw.locations",
                columns=("source",),
                conflict_columns=("source",),
            )

        with pytest.raises(ValueError, match="Invalid or disallowed column"):
            build_upsert_sql(
                table="raw.weather_daily",
                columns=("source", "location_slug", "obs_date", "temp; --"),
                conflict_columns=("source", "location_slug", "obs_date"),
            )

        with pytest.raises(ValueError, match="Duplicate column"):
            build_upsert_sql(
                table="raw.locations",
                columns=("location_slug", "name", "name"),
                conflict_columns=("location_slug",),
            )

        with pytest.raises(ValueError, match="must be included in columns"):
            build_upsert_sql(
                table="raw.weather_daily",
                columns=("source", "location_slug"),
                conflict_columns=("source", "location_slug", "obs_date"),
            )

        with pytest.raises(ValueError, match="cannot be a conflict column"):
            build_upsert_sql(
                table="raw.locations",
                columns=("location_slug", "name"),
                conflict_columns=("location_slug",),
                update_timestamp_col="location_slug",
            )

        with pytest.raises(ValueError, match="columns must not be empty"):
            build_upsert_sql("raw.locations", (), ("location_slug",))

        with pytest.raises(ValueError, match="conflict_columns must not be empty"):
            build_upsert_sql("raw.locations", ("location_slug",), ())


class TestSanitizeRowValues:
    def test_converts_nan_inf_and_null_to_none_while_preserving_valid_types(self) -> None:
        ts = datetime(2026, 4, 19, 12, 0, tzinfo=UTC)
        rows = [
            (
                "open_meteo",
                float("nan"),
                float("inf"),
                float("-inf"),
                Decimal("NaN"),
                Decimal("Infinity"),
                Decimal("-Infinity"),
                Decimal("31.25"),
                None,
                True,
                False,
                0,
                0.0,
                32.5,
                date(2026, 4, 19),
                ts,
            )
        ]

        sanitized = sanitize_row_values(rows)

        assert sanitized == [
            (
                "open_meteo",
                None,
                None,
                None,
                None,
                None,
                None,
                Decimal("31.25"),
                None,
                True,
                False,
                0,
                0.0,
                32.5,
                date(2026, 4, 19),
                ts,
            )
        ]

    def test_sanitizes_polars_iter_rows_nulls_and_nans(self) -> None:
        df = pl.DataFrame(
            {
                "location_slug": ["hanoi", "da-nang"],
                "temp": [float("nan"), 29.5],
                "humidity": [None, float("inf")],
            }
        )
        sanitized = sanitize_row_values(df.iter_rows())
        assert sanitized == [
            ("hanoi", None, None),
            ("da-nang", 29.5, None),
        ]


class TestLoadSilverDataframe:
    def test_deduplicates_duplicate_primary_keys_keeping_latest_record(self) -> None:
        mock_conn, mock_cursor = _mock_psycopg2_connection()
        df = pl.DataFrame(
            {
                "source": ["open_meteo", "open_meteo", "open_meteo"],
                "location_slug": ["hanoi", "hanoi", "ho-chi-minh"],
                "obs_date": [date(2026, 4, 19), date(2026, 4, 19), date(2026, 4, 19)],
                "temp": [24.0, 26.5, 31.2],
                "precip": [float("nan"), 1.2, 0.0],
                "ingested_at": [
                    datetime(2026, 4, 19, 10, 0, tzinfo=UTC),
                    datetime(2026, 4, 19, 12, 0, tzinfo=UTC),
                    datetime(2026, 4, 19, 11, 0, tzinfo=UTC),
                ],
                # Hive partition columns should be ignored gracefully
                "year": [2026, 2026, 2026],
                "month": [4, 4, 4],
            }
        )

        captured_batches: list[list[tuple[Any, ...]]] = []
        captured_sql: list[str] = []

        def _capture_execute_values(
            cur: Any, sql: str, argslist: list[tuple[Any, ...]], page_size: int = 100
        ) -> None:
            assert cur is mock_cursor
            captured_sql.append(sql)
            captured_batches.append(list(argslist))

        with patch(
            "weather_platform.warehouse.loader.execute_values",
            side_effect=_capture_execute_values,
        ):
            result = load_silver_dataframe("weather_daily", df, conn=mock_conn, batch_size=100)

        assert isinstance(result, LoadResult)
        assert result.dataset == "weather_daily"
        assert result.target_table == "raw.weather_daily"
        assert result.rows_processed == 2
        assert result.batches == 1
        assert result.duration_ms >= 0

        assert len(captured_batches) == 1
        rows_by_slug = {row[1]: row for row in captured_batches[0]}
        assert set(rows_by_slug) == {"hanoi", "ho-chi-minh"}
        # Hanoi kept the 12:00 ingested_at row (temp=26.5, precip=1.2)
        assert rows_by_slug["hanoi"][3] == 26.5
        assert rows_by_slug["hanoi"][4] == 1.2
        assert "year" not in captured_sql[0]
        assert "month" not in captured_sql[0]

        # Caller-owned connection must NOT be committed or closed
        mock_conn.commit.assert_not_called()
        mock_conn.rollback.assert_not_called()
        mock_conn.close.assert_not_called()

    def test_deduplicates_out_of_order_ingested_at_keeping_newest(self) -> None:
        mock_conn, _ = _mock_psycopg2_connection()
        df = pl.DataFrame(
            {
                "source": ["open_meteo", "open_meteo"],
                "location_slug": ["hanoi", "hanoi"],
                "obs_date": [date(2026, 4, 19), date(2026, 4, 19)],
                "temp": [28.0, 22.0],
                "ingested_at": [
                    datetime(2026, 4, 19, 15, 0, tzinfo=UTC),
                    datetime(2026, 4, 19, 9, 0, tzinfo=UTC),
                ],
            }
        )
        captured: list[tuple[Any, ...]] = []

        def _capture(cur: Any, sql: str, argslist: list[tuple[Any, ...]], **kwargs: Any) -> None:
            captured.extend(argslist)

        with patch("weather_platform.warehouse.loader.execute_values", side_effect=_capture):
            result = load_silver_dataframe("weather_daily", df, conn=mock_conn)

        assert result.rows_processed == 1
        assert captured[0][3] == 28.0

    def test_batch_chunking_and_atomic_owned_connection_commit(self) -> None:
        mock_conn, _ = _mock_psycopg2_connection()
        df = pl.DataFrame(
            {
                "source": ["open_meteo"] * 5,
                "location_slug": ["hanoi"] * 5,
                "obs_date": [date(2026, 4, day) for day in range(1, 6)],
                "temp": [24.0, 25.0, math.nan, 27.0, math.inf],
            }
        )

        batch_sizes: list[int] = []
        all_rows: list[tuple[Any, ...]] = []

        def _capture(cur: Any, sql: str, argslist: list[tuple[Any, ...]], page_size: int) -> None:
            assert page_size == 2
            assert "ingested_at = NOW()" in sql
            batch_sizes.append(len(argslist))
            all_rows.extend(argslist)

        with (
            patch(
                "weather_platform.warehouse.loader.get_psycopg2_connection",
                return_value=mock_conn,
            ) as mock_get_conn,
            patch("weather_platform.warehouse.loader.execute_values", side_effect=_capture),
        ):
            result = load_silver_dataframe("weather_daily", df, batch_size=2)

        assert result.rows_processed == 5
        assert result.batches == 3
        assert batch_sizes == [2, 2, 1]
        assert [row[3] for row in all_rows] == [24.0, 25.0, None, 27.0, None]

        mock_get_conn.assert_called_once()
        mock_conn.commit.assert_called_once()
        mock_conn.rollback.assert_not_called()
        mock_conn.close.assert_called_once()

    def test_owned_connection_rolls_back_and_closes_on_error(self) -> None:
        mock_conn, _ = _mock_psycopg2_connection()
        df = pl.DataFrame(
            {
                "source": ["open_meteo"],
                "location_slug": ["hanoi"],
                "obs_date": [date(2026, 4, 19)],
                "temp": [28.0],
            }
        )

        with (
            patch(
                "weather_platform.warehouse.loader.get_psycopg2_connection",
                return_value=mock_conn,
            ),
            patch(
                "weather_platform.warehouse.loader.execute_values",
                side_effect=RuntimeError("db write failed"),
            ),
            pytest.raises(RuntimeError, match="db write failed"),
        ):
            load_silver_dataframe("weather_daily", df)

        mock_conn.commit.assert_not_called()
        mock_conn.rollback.assert_called_once()
        mock_conn.close.assert_called_once()

    def test_supports_new_columns_on_air_quality_and_forecast_tables(self) -> None:
        mock_conn, _ = _mock_psycopg2_connection()
        aq_df = pl.DataFrame(
            {
                "source": ["open_meteo"],
                "location_slug": ["hanoi"],
                "obs_timestamp_utc": [datetime(2026, 4, 19, 3, 0, tzinfo=UTC)],
                "obs_date": [date(2026, 4, 19)],
                "obs_hour": [10],
                "pm2_5": [42.5],
                "us_aqi": [118.0],
            }
        )
        fc_df = pl.DataFrame(
            {
                "source": ["open_meteo"],
                "location_slug": ["singapore"],
                "forecast_issued_date": [date(2026, 4, 19)],
                "target_timestamp_utc": [datetime(2026, 4, 20, 4, 0, tzinfo=UTC)],
                "lead_hours": [24],
                "temp": [31.5],
                "rain": [3.2],
                "weather_code": [61],
            }
        )

        sqls: list[str] = []

        def _capture(cur: Any, sql: str, argslist: list[tuple[Any, ...]], **kwargs: Any) -> None:
            sqls.append(sql)

        with patch("weather_platform.warehouse.loader.execute_values", side_effect=_capture):
            aq_res = load_silver_dataframe("air_quality_hourly", aq_df, conn=mock_conn)
            fc_res = load_silver_dataframe("weather_forecast_hourly", fc_df, conn=mock_conn)

        assert aq_res.target_table == "raw.air_quality_hourly"
        assert "obs_hour" in sqls[0]
        assert fc_res.target_table == "raw.weather_forecast_hourly"
        assert "rain" in sqls[1]
        assert "weather_code" in sqls[1]

    def test_empty_dataframe_and_validation_errors(self) -> None:
        empty_df = pl.DataFrame(
            schema={
                "source": pl.String,
                "location_slug": pl.String,
                "obs_date": pl.Date,
                "temp": pl.Float64,
            }
        )
        with patch("weather_platform.warehouse.loader.execute_values") as mock_exec:
            result = load_silver_dataframe("weather_daily", empty_df)
        assert result.rows_processed == 0
        assert result.batches == 0
        mock_exec.assert_not_called()

        with pytest.raises(ValueError, match="Unknown Silver dataset"):
            load_silver_dataframe("nonexistent_dataset", empty_df)

        with pytest.raises(ValueError, match="batch_size must be >= 1"):
            load_silver_dataframe("weather_daily", empty_df, batch_size=0)

        missing_req_df = pl.DataFrame({"source": ["open_meteo"], "location_slug": ["hanoi"]})
        with pytest.raises(ValueError, match="missing required columns: obs_date"):
            load_silver_dataframe("weather_daily", missing_req_df)


class TestLoadSilverParquetKeysWithMoto:
    def test_reads_multiple_parquet_files_from_moto_s3_and_deduplicates(self) -> None:
        moto = pytest.importorskip("moto")
        mock_conn, _ = _mock_psycopg2_connection()

        with moto.mock_aws():
            cfg = StorageSettings(
                _env_file=None,
                endpoint_url=None,
                access_key="testing",
                secret_key="testing",
                region="us-east-1",
            )
            storage = ObjectStorageClient(settings=cfg)
            storage.ensure_default_buckets()

            df_part_1 = pl.DataFrame(
                {
                    "source": ["open_meteo", "open_meteo"],
                    "location_slug": ["hanoi", "hanoi"],
                    "obs_date": [date(2026, 4, 1), date(2026, 4, 2)],
                    "temp": [24.0, 25.0],
                    "precip": [0.0, float("nan")],
                    "ingested_at": [
                        datetime(2026, 4, 2, 1, 0, tzinfo=UTC),
                        datetime(2026, 4, 2, 1, 0, tzinfo=UTC),
                    ],
                }
            )
            # Second partition overlaps 2026-04-02 with fresher ingested_at + adds da-nang
            df_part_2 = pl.DataFrame(
                {
                    "source": ["open_meteo", "open_meteo"],
                    "location_slug": ["hanoi", "da-nang"],
                    "obs_date": [date(2026, 4, 2), date(2026, 4, 2)],
                    "temp": [26.2, 29.8],
                    "precip": [4.5, 0.0],
                    "ingested_at": [
                        datetime(2026, 4, 3, 2, 0, tzinfo=UTC),
                        datetime(2026, 4, 3, 2, 0, tzinfo=UTC),
                    ],
                }
            )

            key_1 = build_silver_key("weather_daily", 2026, 4, "hanoi", "part-1.parquet")
            key_2 = build_silver_key("weather_daily", 2026, 4, "hanoi", "part-2.parquet")

            for key, frame in [(key_1, df_part_1), (key_2, df_part_2)]:
                buf = io.BytesIO()
                frame.write_parquet(buf, compression="snappy")
                storage.put_bytes(
                    cfg.bucket_silver,
                    key,
                    buf.getvalue(),
                    content_type="application/octet-stream",
                )

            captured_rows: list[tuple[Any, ...]] = []

            def _capture(
                cur: Any, sql: str, argslist: list[tuple[Any, ...]], page_size: int
            ) -> None:
                captured_rows.extend(argslist)

            with patch("weather_platform.warehouse.loader.execute_values", side_effect=_capture):
                result = load_silver_parquet_keys(
                    "weather_daily",
                    [key_1, key_2],
                    storage,
                    conn=mock_conn,
                    batch_size=2,
                )

            assert result.dataset == "weather_daily"
            assert result.target_table == "raw.weather_daily"
            assert result.rows_processed == 3
            assert result.batches == 2

            by_key = {(row[1], row[2]): row for row in captured_rows}
            assert set(by_key) == {
                ("hanoi", date(2026, 4, 1)),
                ("hanoi", date(2026, 4, 2)),
                ("da-nang", date(2026, 4, 2)),
            }
            # Duplicate 2026-04-02 took the newer value from part-2
            assert by_key[("hanoi", date(2026, 4, 2))][3] == 26.2
            assert by_key[("hanoi", date(2026, 4, 2))][4] == 4.5

            # Empty keys list returns zero result cleanly
            empty_result = load_silver_parquet_keys("weather_daily", [], storage, conn=mock_conn)
            assert empty_result.rows_processed == 0
            assert empty_result.batches == 0


class TestUpsertLocations:
    def test_upserts_all_25_real_catalog_locations(self) -> None:
        catalog = LocationCatalog.from_yaml()
        assert len(catalog) == 25

        mock_conn, _ = _mock_psycopg2_connection()
        captured_sql: list[str] = []
        captured_rows: list[tuple[Any, ...]] = []

        def _capture(cur: Any, sql: str, argslist: list[tuple[Any, ...]], **kwargs: Any) -> None:
            captured_sql.append(sql)
            captured_rows.extend(argslist)

        with patch("weather_platform.warehouse.loader.execute_values", side_effect=_capture):
            result = upsert_locations(catalog, conn=mock_conn)

        assert result.dataset == "locations"
        assert result.target_table == "raw.locations"
        assert result.rows_processed == 25
        assert result.batches == 1

        assert len(captured_rows) == 25
        sql = captured_sql[0]
        assert "INSERT INTO raw.locations" in sql
        assert "ON CONFLICT (location_slug)" in sql
        assert "updated_at = NOW()" in sql

        by_slug = {row[0]: row for row in captured_rows}
        assert "hanoi" in by_slug
        assert "singapore" in by_slug
        assert by_slug["hanoi"][3] == "VN"
        assert by_slug["hanoi"][10] is True
        assert by_slug["singapore"][8] == "Asia/Singapore"
        assert by_slug["singapore"][9] == 8.0

        mock_conn.commit.assert_not_called()
        mock_conn.close.assert_not_called()

    def test_empty_catalog_skips_database(self) -> None:
        empty_catalog = LocationCatalog(locations=())
        with patch("weather_platform.warehouse.loader.execute_values") as mock_exec:
            result = upsert_locations(empty_catalog)
        assert result.rows_processed == 0
        assert result.batches == 0
        mock_exec.assert_not_called()


class TestRecordPipelineRunAudit:
    def test_records_terminal_and_running_pipeline_runs(self) -> None:
        mock_conn = MagicMock()
        mock_engine = MagicMock()
        mock_engine.begin.return_value.__enter__.return_value = mock_conn

        returned_id = record_pipeline_run_audit(
            pipeline_name="load_silver_to_postgres",
            source="open_meteo",
            status="success",
            rows_extracted=100,
            rows_loaded=98,
            rows_quarantined=2,
            location_slug="hanoi",
            target_date=date(2026, 4, 19),
            duration_ms=340,
            run_id="run-fixed-001",
            engine=mock_engine,
        )

        assert returned_id == "run-fixed-001"
        mock_conn.execute.assert_called_once()
        sql_stmt, params = mock_conn.execute.call_args.args
        assert "meta.pipeline_runs" in str(sql_stmt)
        assert params["run_id"] == "run-fixed-001"
        assert params["pipeline_name"] == "load_silver_to_postgres"
        assert params["rows_extracted"] == 100
        assert params["rows_loaded"] == 98
        assert params["rows_quarantined"] == 2
        assert params["finished_at"] is not None

        # Non-terminal 'running' status should leave finished_at as None and auto-generate run_id
        mock_conn.reset_mock()
        auto_id = record_pipeline_run_audit(
            pipeline_name="backfill_weather",
            source="open_meteo",
            status="running",
            engine=mock_engine,
        )
        assert len(auto_id) == 36
        _, running_params = mock_conn.execute.call_args.args
        assert running_params["finished_at"] is None
