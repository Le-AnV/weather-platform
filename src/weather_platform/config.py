"""Application configuration backed by Pydantic v2 BaseSettings."""

from __future__ import annotations

from functools import lru_cache
from pathlib import Path
from typing import Any

from pydantic import AliasChoices, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import URL

VALID_LOG_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})


def _empty_str_to_none(value: Any) -> Any:
    """Normalize blank environment variable strings to None."""
    if isinstance(value, str) and not value.strip():
        return None
    return value


class PostgresSettings(BaseSettings):
    """PostgreSQL connection settings with legacy DB_* environment fallbacks."""

    model_config = SettingsConfigDict(
        env_prefix="POSTGRES_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    user: str = Field(
        default="weather_admin",
        validation_alias=AliasChoices("POSTGRES_USER", "DB_USER"),
    )
    password: str = Field(
        default="weather_secret",
        validation_alias=AliasChoices("POSTGRES_PASSWORD", "DB_PASSWORD"),
    )
    database: str = Field(
        default="weather_dwh",
        validation_alias=AliasChoices("POSTGRES_DB", "DB_NAME"),
    )
    host: str = Field(
        default="localhost",
        validation_alias=AliasChoices("POSTGRES_HOST", "DB_HOST"),
    )
    port: int = Field(
        default=5432,
        ge=1,
        le=65535,
        validation_alias=AliasChoices("POSTGRES_PORT", "DB_PORT"),
    )
    airflow_db_name: str = Field(
        default="airflow",
        validation_alias=AliasChoices("AIRFLOW_DB_NAME"),
    )

    @property
    def db(self) -> str:
        """Alias for the warehouse database name."""
        return self.database

    @property
    def sqlalchemy_url(self) -> str:
        """Return a SQLAlchemy PostgreSQL connection URL."""
        return URL.create(
            drivername="postgresql+psycopg2",
            username=self.user,
            password=self.password,
            host=self.host,
            port=self.port,
            database=self.database,
        ).render_as_string(hide_password=False)

    @property
    def dsn(self) -> str:
        """Return a standard PostgreSQL URI DSN compatible with psycopg2/libpq."""
        return URL.create(
            drivername="postgresql",
            username=self.user,
            password=self.password,
            host=self.host,
            port=self.port,
            database=self.database,
        ).render_as_string(hide_password=False)

    @property
    def psycopg2_params(self) -> dict[str, str | int]:
        """Return keyword arguments suitable for psycopg2.connect()."""
        return {
            "host": self.host,
            "port": self.port,
            "dbname": self.database,
            "user": self.user,
            "password": self.password,
        }


class StorageSettings(BaseSettings):
    """S3-compatible object storage settings (MinIO locally or AWS S3 in cloud)."""

    model_config = SettingsConfigDict(
        env_prefix="S3_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    endpoint_url: str | None = Field(
        default=None,
        validation_alias=AliasChoices("S3_ENDPOINT_URL"),
    )
    access_key: str = Field(
        default="minioadmin",
        validation_alias=AliasChoices("S3_ACCESS_KEY"),
    )
    secret_key: str = Field(
        default="minioadmin123",
        validation_alias=AliasChoices("S3_SECRET_KEY"),
    )
    region: str = Field(
        default="us-east-1",
        validation_alias=AliasChoices("S3_REGION"),
    )
    bucket_bronze: str = Field(
        default="bronze",
        validation_alias=AliasChoices("S3_BUCKET_BRONZE"),
    )
    bucket_silver: str = Field(
        default="silver",
        validation_alias=AliasChoices("S3_BUCKET_SILVER"),
    )
    bucket_quarantine: str = Field(
        default="quarantine",
        validation_alias=AliasChoices("S3_BUCKET_QUARANTINE"),
    )

    @field_validator("endpoint_url", mode="before")
    @classmethod
    def _normalize_endpoint_url(cls, value: Any) -> Any:
        cleaned = _empty_str_to_none(value)
        if isinstance(cleaned, str):
            return cleaned.strip()
        return cleaned

    @property
    def default_buckets(self) -> tuple[str, str, str]:
        """Return the configured Medallion bucket names."""
        return (self.bucket_bronze, self.bucket_silver, self.bucket_quarantine)


class ExternalAPISettings(BaseSettings):
    """Configuration for upstream weather and air quality HTTP APIs."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    open_meteo_weather_url: str = Field(
        default="https://archive-api.open-meteo.com/v1/archive",
        validation_alias=AliasChoices("OPEN_METEO_WEATHER_URL"),
    )
    open_meteo_forecast_url: str = Field(
        default="https://api.open-meteo.com/v1/forecast",
        validation_alias=AliasChoices("OPEN_METEO_FORECAST_URL"),
    )
    open_meteo_air_quality_url: str = Field(
        default="https://air-quality-api.open-meteo.com/v1/air-quality",
        validation_alias=AliasChoices("OPEN_METEO_AIR_QUALITY_URL"),
    )
    visualcrossing_api_key: str | None = Field(
        default=None,
        validation_alias=AliasChoices("VISUALCROSSING_API_KEY"),
    )
    visualcrossing_base_url: str = Field(
        default=(
            "https://weather.visualcrossing.com/VisualCrossingWebServices/rest/services/timeline"
        ),
        validation_alias=AliasChoices("VISUALCROSSING_BASE_URL"),
    )

    @field_validator("visualcrossing_api_key", mode="before")
    @classmethod
    def _normalize_api_key(cls, value: Any) -> Any:
        cleaned = _empty_str_to_none(value)
        if isinstance(cleaned, str):
            return cleaned.strip()
        return cleaned


class Settings(BaseSettings):
    """Top-level platform settings aggregating all configuration groups."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        populate_by_name=True,
    )

    log_level: str = Field(
        default="INFO",
        validation_alias=AliasChoices("LOG_LEVEL"),
    )
    locations_config_path: Path | None = Field(
        default=None,
        validation_alias=AliasChoices("LOCATIONS_CONFIG_PATH"),
    )
    postgres: PostgresSettings = Field(default_factory=PostgresSettings)
    storage: StorageSettings = Field(default_factory=StorageSettings)
    external_apis: ExternalAPISettings = Field(default_factory=ExternalAPISettings)

    @field_validator("log_level", mode="before")
    @classmethod
    def _validate_log_level(cls, value: Any) -> str:
        if not isinstance(value, str) or not value.strip():
            return "INFO"
        normalized = value.strip().upper()
        if normalized not in VALID_LOG_LEVELS:
            allowed = ", ".join(sorted(VALID_LOG_LEVELS))
            raise ValueError(f"Invalid LOG_LEVEL '{value}'. Must be one of: {allowed}")
        return normalized

    @field_validator("locations_config_path", mode="before")
    @classmethod
    def _normalize_locations_path(cls, value: Any) -> Any:
        return _empty_str_to_none(value)

    @property
    def apis(self) -> ExternalAPISettings:
        """Convenience alias for external_apis."""
        return self.external_apis


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a process-wide cached Settings instance."""
    return Settings()
