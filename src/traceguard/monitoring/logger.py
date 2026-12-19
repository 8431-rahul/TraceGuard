"""Structured logging configuration for TraceGuard."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from traceguard.ai.redaction import redact_text


class RedactingLogFilter(logging.Filter):
    """Sanitize emails, phones, and credentials before log handlers write output."""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            rendered = record.getMessage()
            redacted = redact_text(rendered)
            if redacted != rendered:
                record.msg = redacted
                record.args = ()
            extra_fields = getattr(record, "structured_fields", None)
            if isinstance(extra_fields, dict):
                record.structured_fields = {
                    k: redact_text(v) if isinstance(v, str) else v
                    for k, v in extra_fields.items()
                }
        except Exception:
            pass
        return True


class JsonLineFormatter(logging.Formatter):
    """Format log records as single-line JSON objects."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        extra_fields = getattr(record, "structured_fields", None)
        if isinstance(extra_fields, dict):
            payload.update(extra_fields)
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def get_logger(logs_dir: Path | None = None, name: str = "traceguard") -> logging.Logger:
    """Create or return a configured logger writing structured logs to disk."""
    logger = logging.getLogger(name)
    logger.setLevel(logging.INFO)
    logger.propagate = False

    if logs_dir is not None:
        logs_dir.mkdir(parents=True, exist_ok=True)
        log_file = (logs_dir / "traceguard.log").resolve()
        has_file_handler = any(
            isinstance(h, logging.FileHandler) and Path(h.baseFilename).resolve() == log_file
            for h in logger.handlers
        )
        if not has_file_handler:
            file_handler = logging.FileHandler(log_file, encoding="utf-8")
            file_handler.setLevel(logging.INFO)
            file_handler.setFormatter(JsonLineFormatter())
            file_handler.addFilter(RedactingLogFilter())
            logger.addHandler(file_handler)

    has_stream_handler = any(
        isinstance(h, logging.StreamHandler) and not isinstance(h, logging.FileHandler)
        for h in logger.handlers
    )
    if not has_stream_handler:
        stream_handler = logging.StreamHandler()
        stream_handler.setLevel(logging.WARNING)
        stream_handler.setFormatter(
            logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
        )
        stream_handler.addFilter(RedactingLogFilter())
        logger.addHandler(stream_handler)

    return logger


def log_event(
    logger: logging.Logger,
    level: int,
    message: str,
    **fields: Any,
) -> None:
    """Emit a structured log entry with arbitrary key-value context."""
    logger.log(level, message, extra={"structured_fields": fields})
