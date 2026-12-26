"""Core shared package for the Weather Intelligence Platform."""

from weather_platform.config import (
    ExternalAPISettings,
    PostgresSettings,
    Settings,
    StorageSettings,
    get_settings,
)
from weather_platform.db import (
    PipelineRunRecord,
    check_db_connection,
    create_db_engine,
    get_psycopg2_connection,
    log_pipeline_run,
)
from weather_platform.locations import (
    Location,
    LocationCatalog,
    filter_by_country,
    filter_by_region,
    get_location_by_slug,
    load_locations,
)
from weather_platform.logging import JsonLogFormatter, get_logger
from weather_platform.storage import (
    ObjectStorageClient,
    build_bronze_key,
    build_quarantine_key,
    build_silver_key,
)

__version__ = "0.1.0"

__all__ = [
    "__version__",
    "ExternalAPISettings",
    "JsonLogFormatter",
    "Location",
    "LocationCatalog",
    "ObjectStorageClient",
    "PipelineRunRecord",
    "PostgresSettings",
    "Settings",
    "StorageSettings",
    "build_bronze_key",
    "build_quarantine_key",
    "build_silver_key",
    "check_db_connection",
    "create_db_engine",
    "filter_by_country",
    "filter_by_region",
    "get_location_by_slug",
    "get_logger",
    "get_psycopg2_connection",
    "get_settings",
    "load_locations",
    "log_pipeline_run",
]
