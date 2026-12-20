"""Структурированные события приложения без пользовательского содержимого."""

import json
import logging
from datetime import UTC, datetime
from uuid import UUID

from .repository import JobRecord

logger = logging.getLogger(__name__)

_OPERATIONS = {"find_duplicates", "assess_quality"}
_JOB_ERRORS = {
    "execution_interrupted", "image_too_large", "internal_error", "invalid_image",
    "invalid_tool_input", "source_invalid_response", "source_not_found",
    "source_rejected", "source_timeout", "source_unavailable", "unknown_operation",
}


def event(name: str, level: int = logging.INFO, **fields: object) -> None:
    logger.log(level, json.dumps({
        "timestamp": datetime.now(UTC).isoformat(),
        "level": logging.getLevelName(level),
        "event": name,
        **fields,
    }, ensure_ascii=False))


def request_finished(
    correlation_id: UUID, job_id: UUID | None, route: str | None, status: int, code: str | None
) -> None:
    event(
        "http.request_finished",
        logging.WARNING if status >= 400 else logging.INFO,
        correlation_id=str(correlation_id), job_id=str(job_id) if job_id is not None else None,
        route=route, status=status, error_code=code,
    )


def job_event(name: str, record: JobRecord, outcome: str, error_code: str | None = None) -> None:
    event(
        name,
        logging.WARNING if error_code else logging.INFO,
        correlation_id=str(record.correlation_id),
        job_id=str(record.job.id),
        operation=record.job.operation if record.job.operation in _OPERATIONS else "unknown",
        outcome=outcome,
        error_code=error_code if error_code in _JOB_ERRORS else "internal_error" if error_code else None,
    )
