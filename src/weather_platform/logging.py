"""Structured JSON logging configuration for platform pipelines and services."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import Any

from weather_platform.config import get_settings

STRUCTURED_EXTRA_FIELDS: tuple[str, ...] = (
    "run_id",
    "source",
    "location_slug",
    "duration_ms",
)

_STANDARD_RECORD_ATTRS = frozenset(
    logging.LogRecord(
        name="",
        level=logging.INFO,
        pathname="",
        lineno=0,
        msg="",
        args=(),
        exc_info=None,
    ).__dict__.keys()
    | {"message", "asctime"}
)


class JsonLogFormatter(logging.Formatter):
    """Formats log records as single-line JSON with structured pipeline context."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }

        for field in STRUCTURED_EXTRA_FIELDS:
            value = getattr(record, field, None)
            if value is not None:
                payload[field] = value

        for key, value in record.__dict__.items():
            if key in _STANDARD_RECORD_ATTRS or key in payload or key.startswith("_"):
                continue
            if value is not None:
                payload[key] = value

        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)

        return json.dumps(payload, default=str, ensure_ascii=False)


def _resolve_log_level(level: str | int | None) -> int:
    if isinstance(level, int):
        return level
    if isinstance(level, str) and level.strip():
        resolved = logging.getLevelName(level.strip().upper())
        if isinstance(resolved, int):
            return resolved
    try:
        configured = get_settings().log_level
        resolved = logging.getLevelName(configured.upper())
        if isinstance(resolved, int):
            return resolved
    except Exception:
        pass
    return logging.INFO


def get_logger(name: str, level: str | int | None = None) -> logging.Logger:
    """Return a logger configured with JsonLogFormatter without duplicate handlers."""
    logger = logging.getLogger(name)
    logger.setLevel(_resolve_log_level(level))

    has_json_handler = any(
        isinstance(handler.formatter, JsonLogFormatter) for handler in logger.handlers
    )
    if not has_json_handler:
        handler = logging.StreamHandler()
        handler.setFormatter(JsonLogFormatter())
        logger.addHandler(handler)

    logger.propagate = False
    return logger
