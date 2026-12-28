"""DuckDB analytical queries over Silver Parquet Lakehouse partitions."""

from weather_platform.analytics.duckdb_queries import (
    ANALYTICS_DATASET_SPECS,
    AnalyticsDatasetSpec,
    SilverDuckDBAnalytics,
    build_httpfs_config_statements,
    validate_read_only_sql,
)

__all__ = [
    "ANALYTICS_DATASET_SPECS",
    "AnalyticsDatasetSpec",
    "SilverDuckDBAnalytics",
    "build_httpfs_config_statements",
    "validate_read_only_sql",
]
