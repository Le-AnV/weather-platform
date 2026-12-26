"""Unit tests for weather_platform.config."""

from __future__ import annotations

from pathlib import Path

import pytest
from pydantic import ValidationError

from weather_platform.config import (
    ExternalAPISettings,
    PostgresSettings,
    Settings,
    StorageSettings,
    get_settings,
)


class TestPostgresSettings:
    def test_defaults_ignore_shell_user(
        self,
        clean_env: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("USER", "shell_user_should_be_ignored")
        monkeypatch.setenv("HOST", "shell_host_should_be_ignored")
        monkeypatch.setenv("PORT", "9999")
        pg = PostgresSettings()

        assert pg.user == "weather_admin"
        assert pg.password == "weather_secret"
        assert pg.database == "weather_dwh"
        assert pg.db == "weather_dwh"
        assert pg.host == "localhost"
        assert pg.port == 5432
        assert pg.airflow_db_name == "airflow"
        assert pg.sqlalchemy_url == (
            "postgresql+psycopg2://weather_admin:weather_secret@localhost:5432/weather_dwh"
        )
        assert pg.dsn == "postgresql://weather_admin:weather_secret@localhost:5432/weather_dwh"

    def test_postgres_env_vars_override_defaults(
        self,
        clean_env: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("POSTGRES_USER", "custom_user")
        monkeypatch.setenv("POSTGRES_PASSWORD", "p@ss:word/1")
        monkeypatch.setenv("POSTGRES_DB", "analytics_db")
        monkeypatch.setenv("POSTGRES_HOST", "postgres")
        monkeypatch.setenv("POSTGRES_PORT", "5433")
        monkeypatch.setenv("AIRFLOW_DB_NAME", "airflow_meta")

        pg = PostgresSettings()

        assert pg.user == "custom_user"
        assert pg.password == "p@ss:word/1"
        assert pg.database == "analytics_db"
        assert pg.host == "postgres"
        assert pg.port == 5433
        assert pg.airflow_db_name == "airflow_meta"
        assert pg.sqlalchemy_url == (
            "postgresql+psycopg2://custom_user:p%40ss%3Aword%2F1@postgres:5433/analytics_db"
        )
        assert pg.dsn == "postgresql://custom_user:p%40ss%3Aword%2F1@postgres:5433/analytics_db"

    def test_legacy_db_env_fallback(
        self,
        clean_env: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("DB_USER", "legacy_user")
        monkeypatch.setenv("DB_PASSWORD", "legacy_pass")
        monkeypatch.setenv("DB_NAME", "legacy_db")
        monkeypatch.setenv("DB_HOST", "db.internal")
        monkeypatch.setenv("DB_PORT", "6432")

        pg = PostgresSettings()

        assert pg.user == "legacy_user"
        assert pg.password == "legacy_pass"
        assert pg.database == "legacy_db"
        assert pg.host == "db.internal"
        assert pg.port == 6432

    def test_postgres_vars_take_precedence_over_legacy_db_vars(
        self,
        clean_env: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("POSTGRES_HOST", "primary-pg")
        monkeypatch.setenv("DB_HOST", "legacy-pg")
        monkeypatch.setenv("POSTGRES_DB", "primary_dwh")
        monkeypatch.setenv("DB_NAME", "legacy_dwh")

        pg = PostgresSettings()

        assert pg.host == "primary-pg"
        assert pg.database == "primary_dwh"


class TestStorageAndAPISettings:
    def test_storage_defaults(self, clean_env: Path) -> None:
        storage = StorageSettings()

        assert storage.endpoint_url is None
        assert storage.access_key == "minioadmin"
        assert storage.secret_key == "minioadmin123"
        assert storage.region == "us-east-1"
        assert storage.bucket_bronze == "bronze"
        assert storage.bucket_silver == "silver"
        assert storage.bucket_quarantine == "quarantine"
        assert storage.default_buckets == ("bronze", "silver", "quarantine")

    def test_storage_env_overrides_and_blank_endpoint(
        self,
        clean_env: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("S3_ENDPOINT_URL", "   ")
        monkeypatch.setenv("S3_REGION", "ap-southeast-1")
        monkeypatch.setenv("S3_BUCKET_BRONZE", "weather-bronze")

        storage = StorageSettings()

        assert storage.endpoint_url is None
        assert storage.region == "ap-southeast-1"
        assert storage.bucket_bronze == "weather-bronze"

    def test_external_api_defaults_and_blank_key(
        self,
        clean_env: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("VISUALCROSSING_API_KEY", "")
        apis = ExternalAPISettings()

        assert apis.open_meteo_weather_url == "https://archive-api.open-meteo.com/v1/archive"
        assert apis.open_meteo_forecast_url == "https://api.open-meteo.com/v1/forecast"
        assert (
            apis.open_meteo_air_quality_url
            == "https://air-quality-api.open-meteo.com/v1/air-quality"
        )
        assert apis.visualcrossing_api_key is None
        assert "visualcrossing.com" in apis.visualcrossing_base_url


class TestTopLevelSettings:
    def test_get_settings_caches_instance(
        self,
        clean_env: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("LOG_LEVEL", "debug")
        first = get_settings()
        second = get_settings()

        assert first is second
        assert first.log_level == "DEBUG"
        assert first.apis is first.external_apis

        monkeypatch.setenv("LOG_LEVEL", "WARNING")
        get_settings.cache_clear()
        third = get_settings()

        assert third is not first
        assert third.log_level == "WARNING"

    def test_invalid_log_level_raises(
        self,
        clean_env: Path,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        monkeypatch.setenv("LOG_LEVEL", "VERBOSE")
        with pytest.raises(ValidationError):
            Settings()
