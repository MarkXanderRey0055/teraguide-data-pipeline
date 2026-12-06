"""Structured JSON Lines metadata logging for Stage 3 CSV loading runs.

This module records dataset-level Stage 3 load metadata to
``logs/loading/load_log.jsonl`` without fabricating upstream transformation run
IDs, batch IDs, or batch windows.
"""

from __future__ import annotations

import json
import os
import uuid
from dataclasses import asdict, is_dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_LOG_DIR = ROOT / "logs" / "loading"
DEFAULT_LOG_PATH = DEFAULT_LOG_DIR / "load_log.jsonl"


class LoadLoggingError(RuntimeError):
    """Raised when Stage 3 load metadata cannot be written."""


def _utc_iso(value: datetime | str | None) -> str:
    if value is None:
        value = datetime.now(timezone.utc)
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise ValueError(f"Invalid ISO 8601 timestamp: {value!r}") from exc
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _as_dict(value: Any) -> dict[str, Any]:
    if is_dataclass(value):
        return asdict(value)
    if isinstance(value, dict):
        return dict(value)
    raise TypeError(f"Unsupported validation metadata type: {type(value).__name__}")


def serialize_validation_checks(checks: Iterable[Any] | None) -> list[dict[str, Any]]:
    """Serialize LoadCheckResult dataclasses or dictionaries for JSON output."""
    return [_as_dict(check) for check in (checks or ())]


def _validation_metadata(report: Any | None) -> tuple[str | None, list[dict[str, Any]]]:
    if report is None:
        return None, []
    if hasattr(report, "checks"):
        raw_checks = report.checks
    elif isinstance(report, dict):
        raw_checks = report.get("checks", [])
    else:
        raise TypeError(f"Unsupported validation report type: {type(report).__name__}")
    checks = serialize_validation_checks(raw_checks)
    if hasattr(report, "critical_failures"):
        validation_status = "FAILED" if report.critical_failures else "PASSED"
    else:
        failures = [check for check in checks if not check.get("passed", True)]
        critical = [check for check in failures if check.get("severity") == "Critical"]
        validation_status = "FAILED" if critical else "PASSED"
    return validation_status, checks


def _log_path(log_path: Path | str | None = None) -> Path:
    if log_path is not None:
        return Path(log_path)
    configured = os.getenv("LOAD_LOG_PATH")
    if configured:
        return Path(configured)
    configured_dir = os.getenv("LOAD_LOG_DIR")
    return Path(configured_dir) / "load_log.jsonl" if configured_dir else DEFAULT_LOG_PATH


def _write_jsonl(record: dict[str, Any], log_path: Path) -> None:
    try:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        with log_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
    except (OSError, TypeError, ValueError) as exc:
        raise LoadLoggingError(f"Could not write Stage 3 load log {log_path}: {exc}") from exc


def log_load(
    dataset_name: str,
    *,
    load_run_id: str | None = None,
    transformation_run_id: str | None = None,
    batch_id: str | None = None,
    input_parquet_path: Path | str | None = None,
    output_csv_path: Path | str | None = None,
    load_type: str = "FULL_REPLACEMENT",
    start_timestamp: datetime | str | None = None,
    end_timestamp: datetime | str | None = None,
    input_record_count: int = 0,
    exported_record_count: int = 0,
    rejected_record_count: int = 0,
    existing_record_count: int = 0,
    new_record_count: int = 0,
    matching_record_count: int = 0,
    absent_existing_record_count: int = 0,
    validation_report: Any | None = None,
    validation_status: str | None = None,
    validation_checks: Iterable[Any] | None = None,
    final_load_status: str = "SUCCESS",
    error_type: str | None = None,
    error_message: str | None = None,
    code_version: str | None = None,
    log_path: Path | str | None = None,
) -> dict[str, Any]:
    """Create and append one dataset-level Stage 3 load log record."""
    if not dataset_name:
        raise ValueError("dataset_name is required")
    start = _utc_iso(start_timestamp)
    end = _utc_iso(end_timestamp)
    start_dt = datetime.fromisoformat(start.replace("Z", "+00:00"))
    end_dt = datetime.fromisoformat(end.replace("Z", "+00:00"))
    validation_from_report, checks_from_report = _validation_metadata(validation_report)
    checks = (
        serialize_validation_checks(validation_checks)
        if validation_checks is not None
        else checks_from_report
    )
    resolved_code_version = (
        code_version
        if code_version is not None
        else os.getenv("LOAD_CODE_VERSION")
    )
    record = {
        "load_run_id": load_run_id or str(uuid.uuid4()),
        "transformation_run_id": transformation_run_id,
        "batch_id": batch_id,
        "dataset_name": dataset_name,
        "input_parquet_path": str(input_parquet_path) if input_parquet_path is not None else None,
        "output_csv_path": str(output_csv_path) if output_csv_path is not None else None,
        "load_type": load_type,
        "start_timestamp": start,
        "end_timestamp": end,
        "duration_seconds": (end_dt - start_dt).total_seconds(),
        "input_record_count": input_record_count,
        "exported_record_count": exported_record_count,
        "rejected_record_count": rejected_record_count,
        "existing_record_count": existing_record_count,
        "new_record_count": new_record_count,
        "matching_record_count": matching_record_count,
        "absent_existing_record_count": absent_existing_record_count,
        "validation_status": (
            validation_status if validation_status is not None else validation_from_report
        ),
        "validation_checks": checks,
        "final_load_status": final_load_status,
        "error_type": error_type,
        "error_message": error_message,
        "code_version": resolved_code_version,
    }
    _write_jsonl(record, _log_path(log_path))
    return record


class LoadLogger:
    """Configurable wrapper for logging multiple dataset loads in a single run."""

    def __init__(self, log_path: Path | str | None = None):
        self.log_path = log_path

    def log_dataset(self, dataset_name: str, **metadata: Any) -> dict[str, Any]:
        return log_load(dataset_name, log_path=self.log_path, **metadata)
