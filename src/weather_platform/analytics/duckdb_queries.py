"""Zero-ETL DuckDB analytical queries over Hive-partitioned Silver Parquet files."""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from types import TracebackType
from typing import Literal
from urllib.parse import urlparse

import duckdb
import polars as pl

from weather_platform.config import Settings, StorageSettings, get_settings
from weather_platform.logging import get_logger

logger = get_logger(__name__)

_READ_ONLY_LEADING_KEYWORDS = frozenset(
    {"SELECT", "WITH", "SUMMARIZE", "DESCRIBE", "SHOW", "EXPLAIN", "VALUES", "FROM", "TABLE"}
)
_DISALLOWED_SQL_KEYWORDS = frozenset(
    {
        "INSERT",
        "UPDATE",
        "DELETE",
        "MERGE",
        "DROP",
        "CREATE",
        "ALTER",
        "TRUNCATE",
        "COPY",
        "ATTACH",
        "DETACH",
        "PRAGMA",
        "SET",
        "RESET",
        "LOAD",
        "INSTALL",
        "EXPORT",
        "IMPORT",
        "CALL",
        "VACUUM",
        "CHECKPOINT",
        "GRANT",
        "REVOKE",
    }
)
_BLOCK_COMMENT_RE = re.compile(r"/\*.*?\*/", re.DOTALL)
_LINE_COMMENT_RE = re.compile(r"--[^\n]*")
_SINGLE_QUOTED_RE = re.compile(r"'(?:''|[^'])*'")
_DOUBLE_QUOTED_RE = re.compile(r'"(?:""|[^"])*"')
_WORD_TOKEN_RE = re.compile(r"\b([A-Za-z_][A-Za-z0-9_]*)\b")


@dataclass(frozen=True)
class AnalyticsDatasetSpec:
    """Analytical metadata for a Silver Parquet dataset."""

    dataset: str
    date_column: str
    default_expected_rows_per_day: int


ANALYTICS_DATASET_SPECS: dict[str, AnalyticsDatasetSpec] = {
    "weather_daily": AnalyticsDatasetSpec(
        dataset="weather_daily",
        date_column="obs_date",
        default_expected_rows_per_day=1,
    ),
    "weather_hourly": AnalyticsDatasetSpec(
        dataset="weather_hourly",
        date_column="obs_date",
        default_expected_rows_per_day=24,
    ),
    "air_quality_hourly": AnalyticsDatasetSpec(
        dataset="air_quality_hourly",
        date_column="obs_date",
        default_expected_rows_per_day=24,
    ),
    "weather_forecast_hourly": AnalyticsDatasetSpec(
        dataset="weather_forecast_hourly",
        date_column="forecast_issued_date",
        default_expected_rows_per_day=168,
    ),
}

_SUMMARY_SCHEMA: dict[str, pl.DataType] = {
    "dataset": pl.String,
    "total_rows": pl.Int64,
    "location_count": pl.Int64,
    "min_date": pl.Date,
    "max_date": pl.Date,
    "date_span_days": pl.Int64,
    "expected_rows": pl.Int64,
    "completeness_pct": pl.Float64,
}

_COMPLETENESS_SCHEMA: dict[str, pl.DataType] = {
    "location_slug": pl.String,
    "year": pl.Int32,
    "month": pl.Int32,
    "days_with_data": pl.Int64,
    "calendar_days": pl.Int64,
    "total_rows": pl.Int64,
    "expected_rows": pl.Int64,
    "completeness_pct": pl.Float64,
}

_CLIMATE_AQI_SCHEMA: dict[str, pl.DataType] = {
    "location_slug": pl.String,
    "weather_days": pl.Int64,
    "avg_temp": pl.Float64,
    "avg_tempmax": pl.Float64,
    "avg_tempmin": pl.Float64,
    "total_precip_mm": pl.Float64,
    "avg_humidity": pl.Float64,
    "aqi_hours": pl.Int64,
    "avg_pm2_5": pl.Float64,
    "max_pm2_5": pl.Float64,
    "avg_us_aqi": pl.Float64,
    "max_us_aqi": pl.Float64,
}


def _escape_sql_literal(value: str) -> str:
    return value.replace("'", "''")


def _resolve_dataset_spec(dataset: str) -> AnalyticsDatasetSpec:
    spec = ANALYTICS_DATASET_SPECS.get(dataset)
    if spec is None:
        supported = ", ".join(sorted(ANALYTICS_DATASET_SPECS))
        raise ValueError(f"Unknown Silver dataset {dataset!r}. Supported datasets: {supported}")
    return spec


def _resolve_storage_settings(
    storage_settings: StorageSettings | Settings | None,
) -> StorageSettings:
    if storage_settings is None:
        return get_settings().storage
    if isinstance(storage_settings, Settings):
        return storage_settings.storage
    return storage_settings


def _parse_s3_endpoint(endpoint_url: str | None) -> tuple[str | None, bool]:
    """Parse an S3/MinIO endpoint URL into ``(host_port, use_ssl)`` for DuckDB httpfs."""
    if not endpoint_url or not endpoint_url.strip():
        return None, True

    cleaned = endpoint_url.strip().rstrip("/")
    if "://" in cleaned:
        parsed = urlparse(cleaned)
        scheme = parsed.scheme.lower()
        if scheme not in {"http", "https"}:
            raise ValueError(f"Unsupported S3 endpoint scheme in {endpoint_url!r}.")
        host_port = parsed.netloc
        if parsed.path and parsed.path != "/":
            host_port = f"{host_port}{parsed.path.rstrip('/')}"
        if not host_port:
            raise ValueError(f"Missing host in S3 endpoint URL {endpoint_url!r}.")
        return host_port, scheme == "https"

    return cleaned, False


def build_httpfs_config_statements(
    storage_settings: StorageSettings,
    *,
    install_extension: bool = False,
    url_style: Literal["path", "vhost"] = "path",
) -> list[str]:
    """Build DuckDB ``httpfs`` SQL statements for MinIO or AWS S3 access.

    This pure helper is separated from connection execution so S3 configuration
    generation can be verified completely offline in unit tests.
    """
    if url_style not in {"path", "vhost"}:
        raise ValueError(f"url_style must be 'path' or 'vhost', got {url_style!r}.")

    statements: list[str] = []
    if install_extension:
        statements.append("INSTALL httpfs;")
    statements.append("LOAD httpfs;")

    endpoint, use_ssl = _parse_s3_endpoint(storage_settings.endpoint_url)
    if endpoint is not None:
        statements.append(f"SET s3_endpoint = '{_escape_sql_literal(endpoint)}';")

    statements.append(f"SET s3_region = '{_escape_sql_literal(storage_settings.region)}';")
    statements.append(f"SET s3_url_style = '{url_style}';")
    statements.append(f"SET s3_use_ssl = {'true' if use_ssl else 'false'};")

    if storage_settings.access_key:
        statements.append(
            f"SET s3_access_key_id = '{_escape_sql_literal(storage_settings.access_key)}';"
        )
    if storage_settings.secret_key:
        statements.append(
            f"SET s3_secret_access_key = '{_escape_sql_literal(storage_settings.secret_key)}';"
        )

    return statements


def validate_read_only_sql(sql: str) -> str:
    """Validate that an ad-hoc SQL statement is a single read-only query."""
    if not isinstance(sql, str) or not sql.strip():
        raise ValueError("SQL query must be a non-empty string.")

    stripped = sql.strip()
    no_comments = _LINE_COMMENT_RE.sub(" ", _BLOCK_COMMENT_RE.sub(" ", stripped)).strip()
    if not no_comments:
        raise ValueError("SQL query must contain an executable read-only statement.")

    without_quotes = _DOUBLE_QUOTED_RE.sub(" ", _SINGLE_QUOTED_RE.sub(" ", no_comments))
    trimmed_semicolon = without_quotes.rstrip()
    if trimmed_semicolon.endswith(";"):
        trimmed_semicolon = trimmed_semicolon[:-1].rstrip()

    if ";" in trimmed_semicolon:
        raise ValueError("Multiple SQL statements are not allowed in read-only query().")

    tokens = [tok.upper() for tok in _WORD_TOKEN_RE.findall(trimmed_semicolon)]
    if not tokens:
        raise ValueError("SQL query must contain a valid read-only statement.")

    if tokens[0] not in _READ_ONLY_LEADING_KEYWORDS:
        raise ValueError(
            "Only read-only queries are permitted; "
            f"unexpected statement starting with {tokens[0]!r}."
        )

    forbidden = sorted(set(tokens) & _DISALLOWED_SQL_KEYWORDS)
    if forbidden:
        raise ValueError(f"Read-only query rejected disallowed keyword(s): {', '.join(forbidden)}.")

    return stripped.rstrip(";").strip()


class SilverDuckDBAnalytics:
    """Run analytical SQL queries directly over Silver Parquet files using DuckDB.

    Supports two mutually exclusive storage backends:
    1. **Local directory mode** (``local_root``): queries local Hive-partitioned
       Parquet files at ``{local_root}/{dataset}/year=*/month=*/location=*/*.parquet``.
    2. **S3/MinIO mode** (``storage_settings``): configures DuckDB ``httpfs`` and
       queries ``s3://{silver_bucket}/{dataset}/**/*.parquet``.
    """

    def __init__(
        self,
        *,
        local_root: Path | str | None = None,
        storage_settings: StorageSettings | Settings | None = None,
        configure_httpfs: bool = True,
    ) -> None:
        if local_root is not None and storage_settings is not None:
            raise ValueError("Specify either local_root or storage_settings, not both.")

        self._conn: duckdb.DuckDBPyConnection = duckdb.connect(":memory:")
        self._closed = False

        if local_root is not None:
            self._mode: Literal["local", "s3"] = "local"
            self._local_root: Path | None = Path(local_root)
            self._storage_settings: StorageSettings | None = None
            self.register_views()
        else:
            self._mode = "s3"
            self._local_root = None
            self._storage_settings = _resolve_storage_settings(storage_settings)
            if configure_httpfs:
                self._apply_httpfs_config()

    @property
    def mode(self) -> Literal["local", "s3"]:
        """Return the active storage backend mode (``'local'`` or ``'s3'``)."""
        return self._mode

    @property
    def local_root(self) -> Path | None:
        """Return the configured local Silver directory, if in local mode."""
        return self._local_root

    @property
    def storage_settings(self) -> StorageSettings | None:
        """Return the configured ``StorageSettings``, if in S3/MinIO mode."""
        return self._storage_settings

    @property
    def connection(self) -> duckdb.DuckDBPyConnection:
        """Return the active in-memory DuckDB connection."""
        if self._closed:
            raise RuntimeError("SilverDuckDBAnalytics connection is already closed.")
        return self._conn

    def __enter__(self) -> SilverDuckDBAnalytics:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying DuckDB connection."""
        if not self._closed:
            self._conn.close()
            self._closed = True

    def _apply_httpfs_config(self) -> None:
        assert self._storage_settings is not None
        for stmt in build_httpfs_config_statements(self._storage_settings):
            self.connection.execute(stmt)

    def dataset_glob(self, dataset: str) -> str:
        """Return the Parquet glob path for a validated Silver dataset."""
        _resolve_dataset_spec(dataset)
        if self._mode == "local":
            assert self._local_root is not None
            root = self._local_root.as_posix().rstrip("/")
            return f"{root}/{dataset}/year=*/month=*/location=*/*.parquet"

        assert self._storage_settings is not None
        return f"s3://{self._storage_settings.bucket_silver}/{dataset}/**/*.parquet"

    def _read_parquet_expr(self, dataset: str) -> str:
        glob_path = _escape_sql_literal(self.dataset_glob(dataset))
        return f"read_parquet('{glob_path}', hive_partitioning = true, union_by_name = true)"

    def dataset_has_files(self, dataset: str) -> bool:
        """Return True if Parquet files exist for the dataset (checks filesystem in local mode)."""
        _resolve_dataset_spec(dataset)
        if self._mode == "local":
            assert self._local_root is not None
            return any(self._local_root.glob(f"{dataset}/year=*/month=*/location=*/*.parquet"))
        return True

    def register_views(self) -> list[str]:
        """Register DuckDB views named after available datasets for convenient ad-hoc SQL."""
        registered: list[str] = []
        for dataset in ANALYTICS_DATASET_SPECS:
            if self._mode == "local" and not self.dataset_has_files(dataset):
                continue
            read_expr = self._read_parquet_expr(dataset)
            self.connection.execute(
                f"CREATE OR REPLACE VIEW {dataset} AS SELECT * FROM {read_expr}"
            )
            registered.append(dataset)
        return registered

    def _relation_to_polars(self, sql: str) -> pl.DataFrame:
        rel = self.connection.sql(sql)
        return pl.DataFrame(rel)

    def _parquet_columns(self, dataset: str) -> set[str]:
        read_expr = self._read_parquet_expr(dataset)
        rows = self.connection.execute(f"DESCRIBE SELECT * FROM {read_expr}").fetchall()
        return {str(row[0]) for row in rows}

    def query(self, sql: str) -> pl.DataFrame:
        """Execute a read-only ad-hoc DuckDB SQL query and return a Polars DataFrame."""
        validated_sql = validate_read_only_sql(sql)
        return self._relation_to_polars(validated_sql)

    def dataset_summary(
        self,
        dataset: str,
        *,
        expected_rows_per_day: int | None = None,
    ) -> pl.DataFrame:
        """Return dataset-level row count, location coverage, date range, and completeness (%)."""
        spec = _resolve_dataset_spec(dataset)
        rows_per_day = (
            spec.default_expected_rows_per_day
            if expected_rows_per_day is None
            else expected_rows_per_day
        )
        if rows_per_day < 1:
            raise ValueError(f"expected_rows_per_day must be >= 1, got {rows_per_day}.")

        if self._mode == "local" and not self.dataset_has_files(dataset):
            return pl.DataFrame(
                [
                    {
                        "dataset": dataset,
                        "total_rows": 0,
                        "location_count": 0,
                        "min_date": None,
                        "max_date": None,
                        "date_span_days": 0,
                        "expected_rows": 0,
                        "completeness_pct": 0.0,
                    }
                ],
                schema=_SUMMARY_SCHEMA,
            )

        read_expr = self._read_parquet_expr(dataset)
        date_col = spec.date_column
        dataset_lit = _escape_sql_literal(dataset)

        sql = f"""
        WITH base AS (
            SELECT
                COUNT(*)::BIGINT AS total_rows,
                COUNT(DISTINCT location_slug)::BIGINT AS location_count,
                MIN({date_col})::DATE AS min_date,
                MAX({date_col})::DATE AS max_date
            FROM {read_expr}
        ),
        enriched AS (
            SELECT
                total_rows,
                location_count,
                min_date,
                max_date,
                CASE
                    WHEN min_date IS NULL OR max_date IS NULL THEN 0::BIGINT
                    ELSE (DATE_DIFF('day', min_date, max_date) + 1)::BIGINT
                END AS date_span_days
            FROM base
        )
        SELECT
            '{dataset_lit}' AS dataset,
            total_rows,
            location_count,
            min_date,
            max_date,
            date_span_days,
            (location_count * date_span_days * {rows_per_day})::BIGINT AS expected_rows,
            COALESCE(
                ROUND(
                    100.0 * total_rows
                    / NULLIF(location_count * date_span_days * {rows_per_day}, 0),
                    2
                ),
                0.0
            )::DOUBLE AS completeness_pct
        FROM enriched
        """
        return self._relation_to_polars(sql)

    def location_completeness(
        self,
        dataset: str,
        expected_rows_per_day: int | None = None,
    ) -> pl.DataFrame:
        """Compute monthly data coverage & completeness (%) per ``(location_slug, year, month)``."""
        spec = _resolve_dataset_spec(dataset)
        rows_per_day = (
            spec.default_expected_rows_per_day
            if expected_rows_per_day is None
            else expected_rows_per_day
        )
        if rows_per_day < 1:
            raise ValueError(f"expected_rows_per_day must be >= 1, got {rows_per_day}.")

        if self._mode == "local" and not self.dataset_has_files(dataset):
            return pl.DataFrame(schema=_COMPLETENESS_SCHEMA)

        read_expr = self._read_parquet_expr(dataset)
        date_col = spec.date_column

        sql = f"""
        WITH grouped AS (
            SELECT
                location_slug,
                CAST(year AS INTEGER) AS year,
                CAST(month AS INTEGER) AS month,
                COUNT(DISTINCT {date_col})::BIGINT AS days_with_data,
                COUNT(*)::BIGINT AS total_rows
            FROM {read_expr}
            GROUP BY location_slug, CAST(year AS INTEGER), CAST(month AS INTEGER)
        ),
        with_expected AS (
            SELECT
                location_slug,
                year,
                month,
                days_with_data,
                DAY(LAST_DAY(MAKE_DATE(year, month, 1)))::BIGINT AS calendar_days,
                total_rows
            FROM grouped
        )
        SELECT
            location_slug,
            year,
            month,
            days_with_data,
            calendar_days,
            total_rows,
            (calendar_days * {rows_per_day})::BIGINT AS expected_rows,
            COALESCE(
                ROUND(100.0 * total_rows / NULLIF(calendar_days * {rows_per_day}, 0), 2),
                0.0
            )::DOUBLE AS completeness_pct
        FROM with_expected
        ORDER BY location_slug ASC, year ASC, month ASC
        """
        return self._relation_to_polars(sql)

    def _has_dataset_readable(self, dataset: str) -> bool:
        if self._mode == "local":
            return self.dataset_has_files(dataset)
        try:
            self._parquet_columns(dataset)
            return True
        except duckdb.IOException:
            return False

    def city_climate_aqi_overview(self) -> pl.DataFrame:
        """Aggregate temperature, precipitation, and PM2.5 / US AQI per ``location_slug``."""
        has_weather = self._has_dataset_readable("weather_daily")
        has_aqi = self._has_dataset_readable("air_quality_hourly")

        if not has_weather and not has_aqi:
            return pl.DataFrame(schema=_CLIMATE_AQI_SCHEMA)

        weather_cte = ""
        if has_weather:
            weather_cols = self._parquet_columns("weather_daily")
            weather_expr = self._read_parquet_expr("weather_daily")
            temp_expr = "ROUND(AVG(temp), 2)::DOUBLE" if "temp" in weather_cols else "NULL::DOUBLE"
            tempmax_expr = (
                "ROUND(AVG(tempmax), 2)::DOUBLE" if "tempmax" in weather_cols else "NULL::DOUBLE"
            )
            tempmin_expr = (
                "ROUND(AVG(tempmin), 2)::DOUBLE" if "tempmin" in weather_cols else "NULL::DOUBLE"
            )
            precip_expr = (
                "ROUND(SUM(precip), 2)::DOUBLE" if "precip" in weather_cols else "NULL::DOUBLE"
            )
            humidity_expr = (
                "ROUND(AVG(humidity), 2)::DOUBLE" if "humidity" in weather_cols else "NULL::DOUBLE"
            )
            weather_cte = f"""
            weather_agg AS (
                SELECT
                    location_slug,
                    COUNT(DISTINCT obs_date)::BIGINT AS weather_days,
                    {temp_expr} AS avg_temp,
                    {tempmax_expr} AS avg_tempmax,
                    {tempmin_expr} AS avg_tempmin,
                    {precip_expr} AS total_precip_mm,
                    {humidity_expr} AS avg_humidity
                FROM {weather_expr}
                GROUP BY location_slug
            )
            """

        aqi_cte = ""
        if has_aqi:
            aqi_cols = self._parquet_columns("air_quality_hourly")
            aqi_expr = self._read_parquet_expr("air_quality_hourly")
            avg_pm25 = "ROUND(AVG(pm2_5), 2)::DOUBLE" if "pm2_5" in aqi_cols else "NULL::DOUBLE"
            max_pm25 = "ROUND(MAX(pm2_5), 2)::DOUBLE" if "pm2_5" in aqi_cols else "NULL::DOUBLE"
            avg_aqi = "ROUND(AVG(us_aqi), 2)::DOUBLE" if "us_aqi" in aqi_cols else "NULL::DOUBLE"
            max_aqi = "ROUND(MAX(us_aqi), 2)::DOUBLE" if "us_aqi" in aqi_cols else "NULL::DOUBLE"
            aqi_cte = f"""
            aqi_agg AS (
                SELECT
                    location_slug,
                    COUNT(*)::BIGINT AS aqi_hours,
                    {avg_pm25} AS avg_pm2_5,
                    {max_pm25} AS max_pm2_5,
                    {avg_aqi} AS avg_us_aqi,
                    {max_aqi} AS max_us_aqi
                FROM {aqi_expr}
                GROUP BY location_slug
            )
            """

        if has_weather and has_aqi:
            sql = f"""
            WITH {weather_cte},
            {aqi_cte}
            SELECT
                COALESCE(w.location_slug, a.location_slug) AS location_slug,
                COALESCE(w.weather_days, 0)::BIGINT AS weather_days,
                w.avg_temp,
                w.avg_tempmax,
                w.avg_tempmin,
                w.total_precip_mm,
                w.avg_humidity,
                COALESCE(a.aqi_hours, 0)::BIGINT AS aqi_hours,
                a.avg_pm2_5,
                a.max_pm2_5,
                a.avg_us_aqi,
                a.max_us_aqi
            FROM weather_agg w
            FULL OUTER JOIN aqi_agg a
                ON w.location_slug = a.location_slug
            ORDER BY location_slug ASC
            """
        elif has_weather:
            sql = f"""
            WITH {weather_cte}
            SELECT
                location_slug,
                weather_days,
                avg_temp,
                avg_tempmax,
                avg_tempmin,
                total_precip_mm,
                avg_humidity,
                0::BIGINT AS aqi_hours,
                NULL::DOUBLE AS avg_pm2_5,
                NULL::DOUBLE AS max_pm2_5,
                NULL::DOUBLE AS avg_us_aqi,
                NULL::DOUBLE AS max_us_aqi
            FROM weather_agg
            ORDER BY location_slug ASC
            """
        else:
            sql = f"""
            WITH {aqi_cte}
            SELECT
                location_slug,
                0::BIGINT AS weather_days,
                NULL::DOUBLE AS avg_temp,
                NULL::DOUBLE AS avg_tempmax,
                NULL::DOUBLE AS avg_tempmin,
                NULL::DOUBLE AS total_precip_mm,
                NULL::DOUBLE AS avg_humidity,
                aqi_hours,
                avg_pm2_5,
                max_pm2_5,
                avg_us_aqi,
                max_us_aqi
            FROM aqi_agg
            ORDER BY location_slug ASC
            """

        return self._relation_to_polars(sql)
