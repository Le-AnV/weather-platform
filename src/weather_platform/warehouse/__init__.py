"""PostgreSQL raw warehouse bulk loader and audit helpers."""

from weather_platform.warehouse.loader import (
    ALLOWED_TABLES,
    RAW_TABLE_SPECS,
    SILVER_DATASET_SPECS,
    LoadResult,
    RawTableSpec,
    build_upsert_sql,
    load_silver_dataframe,
    load_silver_parquet_keys,
    record_pipeline_run_audit,
    sanitize_row_values,
    upsert_locations,
)

__all__ = [
    "ALLOWED_TABLES",
    "LoadResult",
    "RAW_TABLE_SPECS",
    "RawTableSpec",
    "SILVER_DATASET_SPECS",
    "build_upsert_sql",
    "load_silver_dataframe",
    "load_silver_parquet_keys",
    "record_pipeline_run_audit",
    "sanitize_row_values",
    "upsert_locations",
]
