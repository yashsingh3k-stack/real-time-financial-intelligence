#!/usr/bin/env python3
"""Opt-in JSON-lines structured logging helper using the Python stdlib."""

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional


class JsonLogFormatter(logging.Formatter):
    """Render LogRecord objects as single-line UTC JSON records."""

    def __init__(self, component: Optional[str] = None) -> None:
        super().__init__()
        self.component = component

    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat().replace("+00:00", "Z")
        payload: dict[str, Any] = {
            "ts": ts,
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        comp = getattr(record, "component", None) or self.component
        if comp:
            payload["component"] = comp
        event = getattr(record, "event", None)
        if event:
            payload["event"] = event
        fields = getattr(record, "fields", None)
        if isinstance(fields, dict) and fields:
            payload["fields"] = fields
        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)
        return json.dumps(payload, sort_keys=True, default=str)


def log_event(
    logger: logging.Logger,
    level: int,
    event: str,
    message: Optional[str] = None,
    **fields: Any,
) -> None:
    """Emit a log entry carrying structured event/field metadata."""
    logger.log(
        level,
        message or event,
        extra={"event": event, "fields": fields},
    )


def configure_logging(
    logger_name: Optional[str] = None,
    level: str = "INFO",
    json_format: bool = False,
    log_file: Optional[str | Path] = None,
    component: Optional[str] = None,
) -> logging.Logger:
    """Configure a logger with optional JSON formatting and file output."""
    target = logging.getLogger(logger_name)
    target.setLevel(getattr(logging, level.upper(), logging.INFO))

    formatter: logging.Formatter
    if json_format:
        formatter = JsonLogFormatter(component=component)
    else:
        formatter = logging.Formatter(
            "%(asctime)s [%(levelname)s] %(name)s - %(message)s"
        )

    if target.handlers:
        for handler in target.handlers:
            handler.setFormatter(formatter)
    else:
        stream_handler = logging.StreamHandler()
        stream_handler.setFormatter(formatter)
        target.addHandler(stream_handler)

    if log_file is not None:
        log_path = Path(log_file)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        resolved = str(log_path.resolve())
        already_attached = any(
            isinstance(h, logging.FileHandler) and h.baseFilename == resolved
            for h in target.handlers
        )
        if not already_attached:
            fh = logging.FileHandler(log_path, encoding="utf-8")
            fh.setFormatter(formatter)
            target.addHandler(fh)

    return target
