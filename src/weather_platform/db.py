"""Database connection helpers and pipeline run audit logging."""

from __future__ import annotations

import uuid
from datetime import UTC, date, datetime
from typing import Any

import psycopg2
from pydantic import BaseModel, Field
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from weather_platform.config import PostgresSettings, Settings, get_settings

_LOG_PIPELINE_RUN_SQL = text(
    """
    INSERT INTO meta.pipeline_runs (
        run_id,
        pipeline_name,
        source,
        location_slug,
        target_date,
        status,
        rows_extracted,
        rows_loaded,
        rows_quarantined,
        duration_ms,
        error_message,
        started_at,
        finished_at
    )
    VALUES (
        :run_id,
        :pipeline_name,
        :source,
        :location_slug,
        :target_date,
        :status,
        :rows_extracted,
        :rows_loaded,
        :rows_quarantined,
        :duration_ms,
        :error_message,
        :started_at,
        :finished_at
    )
    ON CONFLICT (run_id) DO UPDATE SET
        status = EXCLUDED.status,
        rows_extracted = EXCLUDED.rows_extracted,
        rows_loaded = EXCLUDED.rows_loaded,
        rows_quarantined = EXCLUDED.rows_quarantined,
        duration_ms = EXCLUDED.duration_ms,
        error_message = EXCLUDED.error_message,
        finished_at = EXCLUDED.finished_at
    """
)


def _resolve_postgres_settings(
    settings: Settings | PostgresSettings | None,
) -> PostgresSettings:
    if settings is None:
        return get_settings().postgres
    if isinstance(settings, Settings):
        return settings.postgres
    return settings


class PipelineRunRecord(BaseModel):
    """Audit record written to meta.pipeline_runs for pipeline observability."""

    run_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    pipeline_name: str = Field(min_length=1)
    source: str = Field(min_length=1)
    location_slug: str | None = None
    target_date: date | None = None
    status: str = Field(min_length=1)
    rows_extracted: int = Field(default=0, ge=0)
    rows_loaded: int = Field(default=0, ge=0)
    rows_quarantined: int = Field(default=0, ge=0)
    duration_ms: int | None = Field(default=None, ge=0)
    error_message: str | None = None
    started_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    finished_at: datetime | None = None


def create_db_engine(
    settings: Settings | PostgresSettings | None = None,
    **engine_kwargs: Any,
) -> Engine:
    """Create a SQLAlchemy engine configured with pool_pre_ping enabled."""
    pg = _resolve_postgres_settings(settings)
    kwargs: dict[str, Any] = {"pool_pre_ping": True}
    kwargs.update(engine_kwargs)
    return create_engine(pg.sqlalchemy_url, **kwargs)


def get_psycopg2_connection(
    settings: Settings | PostgresSettings | None = None,
    **connect_kwargs: Any,
) -> Any:
    """Open a raw psycopg2 connection using resolved PostgreSQL settings."""
    pg = _resolve_postgres_settings(settings)
    params: dict[str, Any] = dict(pg.psycopg2_params)
    params.update(connect_kwargs)
    return psycopg2.connect(**params)


def check_db_connection(
    settings: Settings | PostgresSettings | None = None,
    *,
    connect_timeout: int = 5,
) -> bool:
    """Verify PostgreSQL connectivity via a lightweight SELECT 1 probe."""
    engine = create_db_engine(
        settings=settings,
        connect_args={"connect_timeout": connect_timeout},
    )
    try:
        with engine.connect() as conn:
            result = conn.execute(text("SELECT 1")).scalar()
            return result == 1
    except (SQLAlchemyError, OSError):
        return False
    finally:
        engine.dispose()


def log_pipeline_run(
    record: PipelineRunRecord,
    *,
    engine: Engine | None = None,
    settings: Settings | PostgresSettings | None = None,
) -> str:
    """Insert or update a pipeline execution audit row in meta.pipeline_runs."""
    owns_engine = engine is None
    db_engine = engine if engine is not None else create_db_engine(settings=settings)
    try:
        with db_engine.begin() as conn:
            conn.execute(_LOG_PIPELINE_RUN_SQL, record.model_dump())
        return record.run_id
    finally:
        if owns_engine:
            db_engine.dispose()
