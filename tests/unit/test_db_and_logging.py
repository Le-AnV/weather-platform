"""Unit tests for weather_platform.db and weather_platform.logging."""

from __future__ import annotations

import io
import json
import logging
from datetime import date
from unittest.mock import MagicMock, patch

from sqlalchemy.exc import OperationalError

from weather_platform.config import PostgresSettings
from weather_platform.db import (
    PipelineRunRecord,
    check_db_connection,
    create_db_engine,
    log_pipeline_run,
)
from weather_platform.logging import JsonLogFormatter, get_logger


class TestDatabaseHelpers:
    def test_create_db_engine_enables_pool_pre_ping(self) -> None:
        pg = PostgresSettings(_env_file=None)
        engine = create_db_engine(settings=pg)
        try:
            assert engine.pool._pre_ping is True  # noqa: SLF001
            assert engine.url.database == "weather_dwh"
        finally:
            engine.dispose()

    def test_check_db_connection_returns_true_on_success(self) -> None:
        mock_conn = MagicMock()
        mock_conn.execute.return_value.scalar.return_value = 1

        mock_engine = MagicMock()
        mock_engine.connect.return_value.__enter__.return_value = mock_conn

        with patch("weather_platform.db.create_db_engine", return_value=mock_engine):
            assert check_db_connection() is True

        mock_engine.dispose.assert_called_once()

    def test_check_db_connection_returns_false_on_db_error(self) -> None:
        mock_engine = MagicMock()
        mock_engine.connect.side_effect = OperationalError("SELECT 1", {}, Exception("down"))

        with patch("weather_platform.db.create_db_engine", return_value=mock_engine):
            assert check_db_connection() is False

        mock_engine.dispose.assert_called_once()

    def test_log_pipeline_run_executes_insert_with_record_fields(self) -> None:
        record = PipelineRunRecord(
            pipeline_name="ingest_open_meteo",
            source="open-meteo",
            location_slug="hanoi",
            target_date=date(2026, 4, 19),
            status="success",
            rows_extracted=24,
            rows_loaded=24,
            rows_quarantined=0,
            duration_ms=412,
        )

        mock_conn = MagicMock()
        mock_engine = MagicMock()
        mock_engine.begin.return_value.__enter__.return_value = mock_conn

        returned_run_id = log_pipeline_run(record, engine=mock_engine)

        assert returned_run_id == record.run_id
        mock_conn.execute.assert_called_once()
        sql_stmt, params = mock_conn.execute.call_args.args
        assert "meta.pipeline_runs" in str(sql_stmt)
        assert params["pipeline_name"] == "ingest_open_meteo"
        assert params["location_slug"] == "hanoi"
        assert params["target_date"] == date(2026, 4, 19)
        assert params["rows_loaded"] == 24
        assert params["duration_ms"] == 412
        mock_engine.dispose.assert_not_called()


class TestStructuredLogging:
    def test_json_log_formatter_includes_structured_fields(self) -> None:
        formatter = JsonLogFormatter()
        record = logging.LogRecord(
            name="weather_platform.test",
            level=logging.INFO,
            pathname=__file__,
            lineno=10,
            msg="Loaded %d rows",
            args=(24,),
            exc_info=None,
        )
        record.run_id = "run-abc"
        record.source = "open-meteo"
        record.location_slug = "hanoi"
        record.duration_ms = 128

        parsed = json.loads(formatter.format(record))

        assert parsed["level"] == "INFO"
        assert parsed["logger"] == "weather_platform.test"
        assert parsed["message"] == "Loaded 24 rows"
        assert parsed["run_id"] == "run-abc"
        assert parsed["source"] == "open-meteo"
        assert parsed["location_slug"] == "hanoi"
        assert parsed["duration_ms"] == 128
        assert "timestamp" in parsed

    def test_get_logger_emits_valid_json_without_duplicate_handlers(self) -> None:
        logger_name = "weather_platform.tests.json_output"
        logger_a = get_logger(logger_name, level="DEBUG")
        logger_b = get_logger(logger_name, level="DEBUG")

        assert logger_a is logger_b
        assert len(logger_a.handlers) == 1

        stream = io.StringIO()
        handler = logger_a.handlers[0]
        assert isinstance(handler, logging.StreamHandler)
        original_stream = handler.stream
        handler.stream = stream
        try:
            logger_a.info(
                "pipeline completed",
                extra={"run_id": "r-1", "location_slug": "da-nang", "duration_ms": 55},
            )
        finally:
            handler.stream = original_stream

        line = stream.getvalue().strip()
        parsed = json.loads(line)
        assert parsed["message"] == "pipeline completed"
        assert parsed["run_id"] == "r-1"
        assert parsed["location_slug"] == "da-nang"
        assert parsed["duration_ms"] == 55
