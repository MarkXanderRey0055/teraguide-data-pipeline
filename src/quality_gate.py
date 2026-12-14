"""Reusable batch-wide 0.5% data-quality gate for the TerraGuide ETL pipeline.

Evaluates each logical dataset (``property_listings``, ``buyer_listings``,
``transaction_listings``) independently using exact, unrounded failure rates:

    failure_rate = (rejected_records / total_input_records) * 100

Acceptance rules:
- ``failure_rate <= MAX_FAILURE_RATE_PERCENT`` (0.5%): PASS
- ``failure_rate > MAX_FAILURE_RATE_PERCENT`` (0.5%): REJECT

Batch-wide rule:
- If every dataset passes, the batch passes and Stage 3 CSV loading may proceed.
- If even one dataset exceeds 0.5%, the entire ETL batch is rejected and Stage 3
  must not execute for any dataset.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import dataclass, field, replace
from datetime import datetime, timezone
from fractions import Fraction
from pathlib import Path
from typing import Any, Iterable, Mapping

import pyarrow as pa

# PRESENTATION: QUALITY GATE - MAXIMUM FAILURE RATE
# The maximum allowed failure rate is 0.5% per logical dataset (exact, unrounded comparison).
MAX_FAILURE_RATE_PERCENT: float = 0.5
STAGE2_HANDOVER_FILENAME: str = "_stage2_handover.json"
LOGICAL_DATASETS: tuple[str, ...] = (
    "property_listings",
    "buyer_listings",
    "transaction_listings",
)


class QualityGateRejectedError(RuntimeError):
    """Raised when a batch fails the 0.5% data-quality gate and Stage 3 is blocked."""

    def __init__(self, report: "BatchQualityGateReport | None", message: str | None = None):
        self.report = report
        resolved_message = (
            message
            if message is not None
            else (report.reason if report is not None else "Batch rejected by quality gate.")
        )
        super().__init__(resolved_message)


class QualityGateIntegrityError(QualityGateRejectedError):
    """Raised when a supplied BatchQualityGateReport is fabricated, malformed, stale, or mismatched."""


@dataclass(frozen=True)
class DatasetQualityEvaluation:
    dataset_name: str
    total_input_records: int
    rejected_records: int
    accepted_records: int
    failure_rate_percent: float
    max_failure_rate_percent: float
    max_allowed_rejected: int
    decision: str  # "PASS" or "REJECT"
    empty_dataset: bool
    rejected_record_tokens: tuple[str, ...]
    reason: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "dataset_name": self.dataset_name,
            "total_input_records": self.total_input_records,
            "rejected_records": self.rejected_records,
            "accepted_records": self.accepted_records,
            "failure_rate_percent": self.failure_rate_percent,
            "max_failure_rate_percent": self.max_failure_rate_percent,
            "max_allowed_rejected": self.max_allowed_rejected,
            "decision": self.decision,
            "empty_dataset": self.empty_dataset,
            "reason": self.reason,
        }


@dataclass(frozen=True)
class BatchQualityGateReport:
    batch_id: str | None
    max_failure_rate_percent: float
    datasets: dict[str, DatasetQualityEvaluation]
    batch_decision: str  # "PASS" or "REJECT"
    failed_datasets: tuple[str, ...]
    reason: str
    dataset_fingerprints: dict[str, str] = field(default_factory=dict)
    transformation_run_id: str | None = None
    transformation_status: str | None = None
    transformation_timestamp: str | None = None
    processed_files: dict[str, str] = field(default_factory=dict)
    b01_output_path: str | None = None
    _issued_by_gate: bool = field(default=False, repr=False, compare=False)

    @property
    def stage3_allowed(self) -> bool:
        return self.batch_decision == "PASS"

    def to_dict(self) -> dict[str, Any]:
        return {
            "timestamp": datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
            "batch_id": self.batch_id,
            "transformation_run_id": self.transformation_run_id,
            "transformation_status": self.transformation_status,
            "transformation_timestamp": self.transformation_timestamp,
            "max_failure_rate_percent": self.max_failure_rate_percent,
            "batch_decision": self.batch_decision,
            "quality_gate_decision": self.batch_decision,
            "stage3_allowed": self.stage3_allowed,
            "failed_datasets": list(self.failed_datasets),
            "reason": self.reason,
            "dataset_fingerprints": dict(self.dataset_fingerprints),
            "processed_files": dict(self.processed_files),
            "b01_output_path": self.b01_output_path,
            "datasets": {name: ev.to_dict() for name, ev in self.datasets.items()},
        }

    def format_console_report(self) -> str:
        lines = [
            "=== ETL DATA QUALITY GATE ===",
            f"Threshold: {self.max_failure_rate_percent}%",
            "",
        ]
        for name, ev in self.datasets.items():
            lines.append(f"{name}:")
            lines.append(f"  Input: {ev.total_input_records}")
            lines.append(f"  Rejected: {ev.rejected_records}")
            lines.append(f"  Failure rate: {ev.failure_rate_percent:.2f}%")
            lines.append(f"  Decision: {ev.decision}")
            lines.append("")
        lines.append(f"BATCH DECISION: {self.batch_decision}")
        lines.append(f"Reason: {self.reason}")
        lines.append("")
        lines.append(
            "Stage 3 Loading: ALLOWED" if self.stage3_allowed else "Stage 3 Loading: SKIPPED"
        )
        return "\n".join(lines)


def deduplicate_rejected_tokens(
    *sources: Iterable[int | str] | None,
) -> tuple[str, ...]:
    """Combine rejected record identities from multiple stages/checks without double-counting.

    Integer row indices are normalized as ``idx:<index>`` so separate records
    that lack an ``_id`` are never accidentally merged. String identifiers are
    preserved as ``id:<value>`` unless already prefixed with ``idx:`` or ``id:``.
    """
    unique: list[str] = []
    seen: set[str] = set()
    for source in sources:
        if not source:
            continue
        for item in source:
            if isinstance(item, int):
                token = f"idx:{item}"
            else:
                text = str(item)
                token = text if text.startswith(("idx:", "id:")) else f"id:{text}"
            if token not in seen:
                seen.add(token)
                unique.append(token)
    return tuple(unique)


def find_stage1_rejected_indices(
    records: list[dict[str, Any]],
    config: Mapping[str, Any],
) -> set[int]:
    """Identify 0-based row indices violating Stage 1 extraction rules without double-counting."""
    rejected: set[int] = set()
    required_fields = tuple(config.get("required", ()))
    expected_columns: Mapping[str, Any] = config.get("columns", {})

    seen_ids: set[str] = set()
    for idx, doc in enumerate(records):
        # Required fields null/missing check
        for field in required_fields:
            if field not in doc or doc[field] is None:
                rejected.add(idx)

        # Primary key _id missing or duplicate check
        raw_id = doc.get("_id")
        if raw_id is None:
            rejected.add(idx)
        else:
            id_str = str(raw_id)
            if id_str in seen_ids:
                rejected.add(idx)
            else:
                seen_ids.add(id_str)

        # Expected Python data types check
        for field, expected_type in expected_columns.items():
            val = doc.get(field)
            if val is not None and not isinstance(val, expected_type):
                rejected.add(idx)

    return rejected


def find_schema_type_mismatch_indices(
    table: pa.Table,
    expected_schema: pa.Schema,
) -> set[int]:
    """Identify 0-based row indices whose values violate expected Arrow numeric/timestamp types."""
    rejected: set[int] = set()
    expected_types = {field.name: field.type for field in expected_schema}
    for col_name in table.column_names:
        expected_type = expected_types.get(col_name)
        if expected_type is None:
            continue
        actual_type = table.schema.field(col_name).type
        if actual_type == expected_type:
            continue
        values = table.column(col_name).to_pylist()
        for idx, val in enumerate(values):
            if val is None:
                continue
            if pa.types.is_integer(expected_type):
                try:
                    int(val)
                except (ValueError, TypeError):
                    rejected.add(idx)
            elif pa.types.is_floating(expected_type):
                try:
                    float(val)
                except (ValueError, TypeError):
                    rejected.add(idx)
            elif pa.types.is_timestamp(expected_type):
                if not isinstance(val, datetime):
                    try:
                        datetime.fromisoformat(str(val).replace("Z", "+00:00"))
                    except ValueError:
                        rejected.add(idx)
            else:
                rejected.add(idx)
    return rejected


def extract_row_indices_from_rejected_rows(
    rejected_rows: Iterable[Mapping[str, Any]],
    source_rows: list[dict[str, Any]] | None = None,
    key_field: str = "_id",
) -> set[int]:
    """Extract deterministic 0-based source row indices from Stage 2/B-01 rejected row dicts."""
    indices: set[int] = set()
    id_to_indices: dict[str, list[int]] = {}
    if source_rows is not None:
        for idx, row in enumerate(source_rows):
            val = row.get(key_field)
            if val is not None:
                id_to_indices.setdefault(str(val), []).append(idx)

    for row in rejected_rows:
        if "__validation_row_index" in row and row["__validation_row_index"] is not None:
            indices.add(int(row["__validation_row_index"]))
            continue
        val = row.get(key_field)
        if val is not None and str(val) in id_to_indices:
            for idx in id_to_indices[str(val)]:
                indices.add(idx)
    return indices


# PRESENTATION: QUALITY GATE - DATASET EVALUATION (EXACT UNROUNDED 0.5% CHECK)
# Evaluates each dataset independently using rational arithmetic (Fraction) so rounding
# never distorts boundary decisions: failure_rate = (rejected / total) * 100 <= 0.5%.
def evaluate_dataset_quality(
    dataset_name: str,
    total_input_records: int,
    rejected_records: int | Iterable[int | str],
    *,
    max_failure_rate_percent: float = MAX_FAILURE_RATE_PERCENT,
) -> DatasetQualityEvaluation:
    """Evaluate a single dataset against the exact unrounded failure-rate threshold."""
    if total_input_records < 0:
        raise ValueError(f"total_input_records must be >= 0, got {total_input_records}")
    if max_failure_rate_percent < 0:
        raise ValueError(
            f"max_failure_rate_percent must be >= 0, got {max_failure_rate_percent}"
        )

    if isinstance(rejected_records, int):
        if rejected_records < 0:
            raise ValueError(f"rejected_records must be >= 0, got {rejected_records}")
        rejected_count = rejected_records
        tokens: tuple[str, ...] = ()
    else:
        tokens = deduplicate_rejected_tokens(rejected_records)
        rejected_count = len(tokens)

    if rejected_count > total_input_records:
        raise ValueError(
            f"rejected_records ({rejected_count}) cannot exceed total_input_records ({total_input_records}) "
            f"for dataset {dataset_name!r}."
        )

    accepted_count = total_input_records - rejected_count
    threshold_fraction = Fraction(str(max_failure_rate_percent))
    max_allowed = math.floor(total_input_records * (threshold_fraction / Fraction(100)))

    if total_input_records == 0:
        return DatasetQualityEvaluation(
            dataset_name=dataset_name,
            total_input_records=0,
            rejected_records=0,
            accepted_records=0,
            failure_rate_percent=0.0,
            max_failure_rate_percent=max_failure_rate_percent,
            max_allowed_rejected=0,
            decision="PASS",
            empty_dataset=True,
            rejected_record_tokens=(),
            reason="Empty dataset (0 records); 0.00% failure rate passes without division by zero.",
        )

    exact_rate_fraction = Fraction(rejected_count * 100, total_input_records)
    failure_rate_float = float(exact_rate_fraction)
    passed = exact_rate_fraction <= threshold_fraction
    decision = "PASS" if passed else "REJECT"
    if passed:
        reason = (
            f"{rejected_count}/{total_input_records} ({failure_rate_float:.4f}%) "
            f"<= {max_failure_rate_percent}% threshold."
        )
    else:
        reason = (
            f"{dataset_name} exceeded the {max_failure_rate_percent}% failure threshold "
            f"({rejected_count}/{total_input_records} = {failure_rate_float:.4f}%)."
        )

    return DatasetQualityEvaluation(
        dataset_name=dataset_name,
        total_input_records=total_input_records,
        rejected_records=rejected_count,
        accepted_records=accepted_count,
        failure_rate_percent=failure_rate_float,
        max_failure_rate_percent=max_failure_rate_percent,
        max_allowed_rejected=max_allowed,
        decision=decision,
        empty_dataset=False,
        rejected_record_tokens=tokens,
        reason=reason,
    )


# PRESENTATION: QUALITY GATE - BATCH-WIDE DECISION
# Evaluates all 3 base datasets together: if ANY single dataset exceeds 0.5%,
# the entire ETL batch is marked REJECT and Stage 3 is blocked for all datasets.
def evaluate_batch_quality(
    dataset_evaluations: Mapping[str, DatasetQualityEvaluation],
    *,
    batch_id: str | None = None,
    max_failure_rate_percent: float = MAX_FAILURE_RATE_PERCENT,
) -> BatchQualityGateReport:
    """Make the batch-wide PASS/REJECT decision across all evaluated datasets."""
    if not dataset_evaluations:
        raise ValueError("At least one dataset evaluation is required for the quality gate.")

    ordered = dict(dataset_evaluations)
    failed = tuple(
        name for name, ev in ordered.items() if ev.decision != "PASS"
    )
    if failed:
        batch_decision = "REJECT"
        joined = ", ".join(failed)
        reason = f"{joined} exceeded the {max_failure_rate_percent}% failure threshold."
    else:
        batch_decision = "PASS"
        reason = f"All datasets are within the {max_failure_rate_percent}% failure threshold."

    return BatchQualityGateReport(
        batch_id=batch_id,
        max_failure_rate_percent=max_failure_rate_percent,
        datasets=ordered,
        batch_decision=batch_decision,
        failed_datasets=failed,
        reason=reason,
        dataset_fingerprints={},
        _issued_by_gate=True,
    )


def compute_file_sha256(path: Path) -> str:
    """Return the SHA-256 hex digest of a file."""
    file_path = Path(path)
    if not file_path.is_file():
        raise FileNotFoundError(f"Required Parquet file for fingerprinting not found: {file_path}")
    digest = hashlib.sha256()
    with file_path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(65536), b""):
            digest.update(chunk)
    return digest.hexdigest()


def compute_processed_directory_fingerprints(processed_dir: Path) -> dict[str, str]:
    """Compute SHA-256 fingerprints for all three required base Parquet files in ``processed_dir``."""
    directory = Path(processed_dir)
    return {
        name: compute_file_sha256(directory / f"{name}.parquet")
        for name in LOGICAL_DATASETS
    }


def bind_processed_directory_fingerprints(
    report: BatchQualityGateReport,
    processed_dir: Path,
) -> BatchQualityGateReport:
    """Bind current processed Parquet SHA-256 fingerprints to a gate-issued report."""
    if not isinstance(report, BatchQualityGateReport) or not report._issued_by_gate:
        raise QualityGateIntegrityError(
            report if isinstance(report, BatchQualityGateReport) else None,
            "Cannot bind fingerprints to a report not issued by quality_gate.",
        )
    fingerprints = compute_processed_directory_fingerprints(processed_dir)
    return replace(report, dataset_fingerprints=fingerprints)


# PRESENTATION: QUALITY GATE - STAGE 3 PROTECTION & SHA-256 REPORT INTEGRITY
# Called by Stage 3 (CSV & SQLite) before any write. Rejects fabricated, relaxed-threshold,
# cross-batch, or stale reports whose SHA-256 fingerprints do not match processed Parquet files.
def verify_quality_gate_report(
    report: Any,
    processed_dir: Path,
    *,
    batch_id: str | None = None,
    max_failure_rate_percent: float = MAX_FAILURE_RATE_PERCENT,
) -> None:
    """Strictly verify integrity, consistency, batch identity, and freshness of a quality-gate report.

    Raises:
        QualityGateIntegrityError: If the report is fabricated, malformed,
            exceeds the allowed threshold, is missing required datasets or
            fingerprints, belongs to a different batch, or has stale SHA-256
            fingerprints relative to ``processed_dir``.
        QualityGateRejectedError: If the report represents a valid ``REJECT``
            decision.
    """
    if not isinstance(report, BatchQualityGateReport):
        raise QualityGateIntegrityError(
            None,
            f"Invalid quality-gate report type: expected BatchQualityGateReport, got {type(report).__name__}.",
        )
    if not report._issued_by_gate:
        raise QualityGateIntegrityError(
            report,
            "Quality-gate report was not issued by quality_gate evaluation (possible fabricated report).",
        )
    if report.max_failure_rate_percent < 0 or Fraction(str(report.max_failure_rate_percent)) > Fraction(
        str(max_failure_rate_percent)
    ):
        raise QualityGateIntegrityError(
            report,
            f"Quality-gate report threshold ({report.max_failure_rate_percent}%) exceeds allowed maximum ({max_failure_rate_percent}%).",
        )
    if batch_id is not None and report.batch_id != batch_id:
        raise QualityGateIntegrityError(
            report,
            f"Quality-gate report batch_id mismatch: expected {batch_id!r}, got {report.batch_id!r}.",
        )

    missing_datasets = [name for name in LOGICAL_DATASETS if name not in report.datasets]
    if missing_datasets:
        raise QualityGateIntegrityError(
            report,
            f"Quality-gate report is missing required datasets: {missing_datasets}.",
        )

    if not report.stage3_allowed or report.batch_decision != "PASS" or report.failed_datasets:
        raise QualityGateRejectedError(report)

    threshold_fraction = Fraction(str(max_failure_rate_percent))
    for name in LOGICAL_DATASETS:
        ev = report.datasets[name]
        if not isinstance(ev, DatasetQualityEvaluation) or ev.dataset_name != name:
            raise QualityGateIntegrityError(
                report,
                f"Malformed DatasetQualityEvaluation entry for {name!r}.",
            )
        if ev.total_input_records < 0 or ev.rejected_records < 0 or ev.rejected_records > ev.total_input_records:
            raise QualityGateIntegrityError(
                report,
                f"Invalid record counts in quality-gate report for {name!r}.",
            )
        if ev.accepted_records != ev.total_input_records - ev.rejected_records:
            raise QualityGateIntegrityError(
                report,
                f"Inconsistent accepted_records count in quality-gate report for {name!r}.",
            )
        expected_max_allowed = math.floor(
            ev.total_input_records * (Fraction(str(ev.max_failure_rate_percent)) / Fraction(100))
        )
        if ev.max_allowed_rejected != expected_max_allowed:
            raise QualityGateIntegrityError(
                report,
                f"Inconsistent max_allowed_rejected in quality-gate report for {name!r}.",
            )
        if ev.total_input_records == 0:
            if not math.isclose(ev.failure_rate_percent, 0.0, abs_tol=1e-12):
                raise QualityGateIntegrityError(
                    report,
                    f"Inconsistent failure_rate_percent for empty dataset {name!r}.",
                )
        else:
            exact_rate = Fraction(ev.rejected_records * 100, ev.total_input_records)
            if not math.isclose(ev.failure_rate_percent, float(exact_rate), rel_tol=1e-9, abs_tol=1e-12):
                raise QualityGateIntegrityError(
                    report,
                    f"Inconsistent failure_rate_percent in quality-gate report for {name!r}.",
                )
            if exact_rate > threshold_fraction:
                raise QualityGateIntegrityError(
                    report,
                    f"Dataset {name!r} failure rate ({float(exact_rate):.4f}%) exceeds {max_failure_rate_percent}% despite PASS decision.",
                )
        if ev.decision != "PASS":
            raise QualityGateIntegrityError(
                report,
                f"Dataset {name!r} decision is {ev.decision!r}, expected 'PASS'.",
            )

    if not isinstance(report.dataset_fingerprints, Mapping):
        raise QualityGateIntegrityError(
            report,
            "Quality-gate report is missing dataset_fingerprints.",
        )
    missing_fps = [
        name
        for name in LOGICAL_DATASETS
        if not report.dataset_fingerprints.get(name)
    ]
    if missing_fps:
        raise QualityGateIntegrityError(
            report,
            f"Quality-gate report is missing SHA-256 fingerprints for: {missing_fps}.",
        )

    actual_fingerprints = compute_processed_directory_fingerprints(processed_dir)
    mismatched_fps = [
        name
        for name in LOGICAL_DATASETS
        if report.dataset_fingerprints.get(name) != actual_fingerprints[name]
    ]
    if mismatched_fps:
        raise QualityGateIntegrityError(
            report,
            f"Stale or mismatched quality-gate report: Parquet SHA-256 mismatch for {mismatched_fps}.",
        )


def filter_table_by_excluded_indices(
    table: pa.Table, excluded_indices: set[int]
) -> pa.Table:
    """Return a PyArrow table containing only rows whose index is not in ``excluded_indices``."""
    if not excluded_indices:
        return table
    keep_indices = [i for i in range(table.num_rows) if i not in excluded_indices]
    return table.take(pa.array(keep_indices, type=pa.int64()))


def write_stage2_handover(
    report: BatchQualityGateReport,
    processed_dir: Path,
) -> Path:
    """Atomically persist Stage 2 -> Stage 3 handover metadata alongside processed Parquet files."""
    import os
    import tempfile

    directory = Path(processed_dir)
    directory.mkdir(parents=True, exist_ok=True)
    handover_path = directory / STAGE2_HANDOVER_FILENAME
    payload = report.to_dict()

    with tempfile.NamedTemporaryFile(
        mode="w",
        encoding="utf-8",
        dir=directory,
        prefix=f".{STAGE2_HANDOVER_FILENAME}.",
        suffix=".tmp",
        delete=False,
    ) as handle:
        tmp_path = Path(handle.name)
        json.dump(payload, handle, indent=2, ensure_ascii=False)
        handle.write("\n")
    try:
        os.replace(tmp_path, handover_path)
    finally:
        tmp_path.unlink(missing_ok=True)
    return handover_path


def read_verified_stage2_handover(
    processed_dir: Path,
    *,
    batch_id: str | None = None,
) -> dict[str, Any] | None:
    """Read and fingerprint-verify ``_stage2_handover.json`` if present in ``processed_dir``.

    Returns the verified handover dictionary (including ``transformation_run_id``)
    only when:
    - The handover file exists and is valid JSON.
    - ``quality_gate_decision == 'PASS'`` and ``transformation_status == 'SUCCESS'``.
    - ``transformation_run_id`` is a non-empty string.
    - ``batch_id`` matches when supplied.
    - Stored SHA-256 ``dataset_fingerprints`` match the live Parquet files in
      ``processed_dir``.

    Never bypasses ``verify_quality_gate_report()``.
    """
    directory = Path(processed_dir)
    handover_path = directory / STAGE2_HANDOVER_FILENAME
    if not handover_path.is_file():
        return None
    try:
        payload = json.loads(handover_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(payload, dict):
        return None

    decision = payload.get("quality_gate_decision") or payload.get("batch_decision")
    if decision != "PASS" or payload.get("transformation_status") != "SUCCESS":
        return None

    trn_id = payload.get("transformation_run_id")
    if not isinstance(trn_id, str) or not trn_id.strip():
        return None

    if batch_id is not None and payload.get("batch_id") != batch_id:
        return None

    stored_fps = payload.get("dataset_fingerprints")
    if not isinstance(stored_fps, dict):
        return None
    try:
        current_fps = compute_processed_directory_fingerprints(directory)
    except OSError:
        return None
    for name in LOGICAL_DATASETS:
        if stored_fps.get(name) != current_fps.get(name):
            return None

    return payload


def write_quality_gate_log(
    report: BatchQualityGateReport,
    log_path: Path,
) -> dict[str, Any]:
    """Append a structured JSON Lines quality-gate decision record."""
    record = report.to_dict()
    path = Path(log_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(record, ensure_ascii=False, default=str) + "\n")
    return record


def evaluate_processed_directory_quality_gate(
    processed_dir: Path,
    *,
    batch_id: str | None = None,
    max_failure_rate_percent: float = MAX_FAILURE_RATE_PERCENT,
) -> BatchQualityGateReport:
    """Automatically evaluate all three base Stage 2 Parquet datasets in ``processed_dir``.

    Requires ``property_listings.parquet``, ``buyer_listings.parquet``, and
    ``transaction_listings.parquet`` to exist and be readable Parquet files.
    Missing files raise ``FileNotFoundError`` (never assumed to have a 0%
    failure rate). Unreadable/corrupt files raise ``LoadValidationError``.
    """
    import extract
    import load_validation
    import transform_validation

    processed_dir = Path(processed_dir)
    tables: dict[str, pa.Table] = {}
    rows_by_dataset: dict[str, list[dict[str, Any]]] = {}

    for dataset_name in LOGICAL_DATASETS:
        path = processed_dir / f"{dataset_name}.parquet"
        table, _ = load_validation.read_and_validate_parquet_input(path, dataset_name)
        tables[dataset_name] = table
        rows_by_dataset[dataset_name] = table.to_pylist()

    eval_batch_id = batch_id or "auto-quality-gate"
    rejected_by_dataset: dict[str, set[int]] = {}
    accepted_tables: dict[str, pa.Table] = {}

    for dataset_name in ("property_listings", "buyer_listings"):
        table = tables[dataset_name]
        stage1_idx = find_stage1_rejected_indices(
            rows_by_dataset[dataset_name], extract.DATASETS[dataset_name]
        )
        _, stage2_rejected = transform_validation.validate_dataset(
            table,
            dataset_name,
            eval_batch_id,
            required_fields=tuple(extract.DATASETS[dataset_name]["required"]),
            expected_schema=load_validation.STAGE2_SCHEMAS[dataset_name],
        )
        stage2_idx = extract_row_indices_from_rejected_rows(stage2_rejected)
        type_idx = find_schema_type_mismatch_indices(
            table, load_validation.STAGE2_SCHEMAS[dataset_name]
        )
        # PRESENTATION: QUALITY GATE - DEDUPLICATED REJECTION UNION & QUARANTINE OUTPUT
        # Unions failing row indices across Stage 1, Stage 2, and type-mismatch checks so
        # one record violating multiple rules is counted only ONCE, then writes quarantine Parquet.
        combined = stage1_idx | stage2_idx | type_idx
        rejected_by_dataset[dataset_name] = combined
        accepted_tables[dataset_name] = filter_table_by_excluded_indices(table, combined)

    # Evaluate transaction_listings including referential integrity against accepted parents.
    tx_table = tables["transaction_listings"]
    tx_stage1_idx = find_stage1_rejected_indices(
        rows_by_dataset["transaction_listings"], extract.DATASETS["transaction_listings"]
    )
    _, tx_stage2_rejected = transform_validation.validate_dataset(
        tx_table,
        "transaction_listings",
        eval_batch_id,
        required_fields=tuple(extract.DATASETS["transaction_listings"]["required"]),
        expected_schema=load_validation.STAGE2_SCHEMAS["transaction_listings"],
    )
    _, prop_ref_rejected = transform_validation.validate_referential_integrity(
        tx_table,
        "transaction_listings",
        "propertyId",
        accepted_tables["property_listings"],
        "property_listings",
        "_id",
        batch_id=eval_batch_id,
    )
    _, buyer_ref_rejected = transform_validation.validate_referential_integrity(
        tx_table,
        "transaction_listings",
        "buyerId",
        accepted_tables["buyer_listings"],
        "buyer_listings",
        "userId",
        batch_id=eval_batch_id,
    )
    tx_stage2_idx = extract_row_indices_from_rejected_rows(
        list(tx_stage2_rejected) + list(prop_ref_rejected) + list(buyer_ref_rejected)
    )
    tx_type_idx = find_schema_type_mismatch_indices(
        tx_table, load_validation.STAGE2_SCHEMAS["transaction_listings"]
    )
    rejected_by_dataset["transaction_listings"] = tx_stage1_idx | tx_stage2_idx | tx_type_idx

    evaluations = {
        name: evaluate_dataset_quality(
            name,
            tables[name].num_rows,
            rejected_by_dataset[name],
            max_failure_rate_percent=max_failure_rate_percent,
        )
        for name in LOGICAL_DATASETS
    }
    report = evaluate_batch_quality(
        evaluations,
        batch_id=batch_id,
        max_failure_rate_percent=max_failure_rate_percent,
    )
    return bind_processed_directory_fingerprints(report, processed_dir)


@dataclass(frozen=True)
class QualityGatedBatchResult:
    batch_id: str
    run_id: str
    quality_gate_report: BatchQualityGateReport
    quarantine_paths: dict[str, Path | None]
    b01_result: Any | None
    stage3_results: tuple[Any, ...]
    stage3_skipped: bool

    @property
    def transformation_run_id(self) -> str:
        return self.run_id

    @property
    def passed(self) -> bool:
        return self.quality_gate_report.stage3_allowed and not self.stage3_skipped


def run_quality_gated_stage2_to_stage3(
    batch_id: str,
    *,
    raw_dir: Path,
    processed_dir: Path,
    quarantine_dir: Path,
    loaded_dir: Path,
    transform_log_path: Path | None = None,
    load_log_path: Path | None = None,
    quality_gate_log_path: Path | None = None,
    max_failure_rate_percent: float = MAX_FAILURE_RATE_PERCENT,
    storage_adapter: Any | None = None,
) -> QualityGatedBatchResult:
    """Execute the production Stage 2 -> 0.5% quality gate -> B-01 -> Stage 3 batch flow.

    - Reads the latest timestamped Stage 1 Parquet snapshots from ``raw_dir``.
    - Validates all three datasets without double-counting rejected records and
      quarantines invalid records into ``quarantine_dir``.
    - If every dataset is ``<= 0.5%``: writes validated accepted records into
      ``processed_dir``, runs approved B-01 integration using accepted buyers
      and properties, and loads valid CSV outputs via ``load.load_all``.
    - If any dataset exceeds ``0.5%``: preserves quarantine files, logs the
      batch rejection, skips Stage 3 completely (never calling ``storage_adapter``
      or modifying existing CSV outputs), and returns ``stage3_skipped=True``.
    """
    import tempfile
    import uuid

    import pyarrow.parquet as pq

    import extract
    import load
    import load_validation
    import transform
    import transform_business
    import transform_logger
    import transform_validation

    if not batch_id:
        raise ValueError("batch_id is required for quality-gated batch execution.")

    transformation_run_id = str(uuid.uuid4())
    transformation_started = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    raw_dir = Path(raw_dir)
    processed_dir = Path(processed_dir)
    quarantine_dir = Path(quarantine_dir)
    loaded_dir = Path(loaded_dir)

    # 1. Stage 2 lossless snapshot read & publication into processed_dir.
    try:
        transform_results = transform.transform_all(raw_dir=raw_dir, processed_dir=processed_dir)
    except Exception as exc:
        if transform_log_path is not None:
            transform_logger.log_transformation(
                "stage2_batch",
                run_id=transformation_run_id,
                batch_id=batch_id,
                input_file=raw_dir,
                output_file=processed_dir,
                status="FAILED",
                records_read=0,
                records_output=0,
                records_rejected=0,
                error_code=type(exc).__name__.upper(),
                error_message=str(exc),
                log_path=transform_log_path,
            )
        raise
    raw_paths = {res.dataset_name: res.input_path for res in transform_results}
    tables = {name: pq.read_table(processed_dir / f"{name}.parquet") for name in LOGICAL_DATASETS}
    rows_by_dataset = {name: tables[name].to_pylist() for name in LOGICAL_DATASETS}

    # 2. Validate Properties and Buyers with deduplicated row-index counting & quarantine.
    rejected_by_dataset: dict[str, set[int]] = {}
    accepted_tables: dict[str, pa.Table] = {}
    quarantine_paths: dict[str, Path | None] = {}
    validation_reports: dict[str, transform_validation.ValidationReport] = {}

    for dataset_name in ("property_listings", "buyer_listings"):
        table = tables[dataset_name]
        stage1_idx = find_stage1_rejected_indices(
            rows_by_dataset[dataset_name], extract.DATASETS[dataset_name]
        )
        report, stage2_rejected = transform_validation.validate_dataset(
            table,
            dataset_name,
            batch_id,
            required_fields=tuple(extract.DATASETS[dataset_name]["required"]),
            expected_schema=load_validation.STAGE2_SCHEMAS[dataset_name],
        )
        stage2_idx = extract_row_indices_from_rejected_rows(stage2_rejected)
        type_idx = find_schema_type_mismatch_indices(
            table, load_validation.STAGE2_SCHEMAS[dataset_name]
        )
        # PRESENTATION: QUALITY GATE - DEDUPLICATED REJECTION UNION & QUARANTINE OUTPUT
        # Unions failing row indices across Stage 1, Stage 2, and type-mismatch checks so
        # one record violating multiple rules is counted only ONCE, then writes quarantine Parquet.
        combined = stage1_idx | stage2_idx | type_idx
        rejected_by_dataset[dataset_name] = combined

        merged_rejected = list(stage2_rejected)
        already_q = extract_row_indices_from_rejected_rows(merged_rejected)
        for idx in sorted(combined - already_q):
            item = dict(rows_by_dataset[dataset_name][idx])
            item["__validation_row_index"] = idx
            item["quarantine_reason"] = "schema/type or Stage 1 validation failure"
            item["batch_id"] = batch_id
            item["rule_id"] = transform_validation.RULE_SCHEMA
            merged_rejected.append(item)

        q_path = (
            transform_validation.write_quarantine(
                transform_validation._merge_rejected_rows(merged_rejected),
                dataset_name,
                batch_id,
                quarantine_dir,
            )
            if merged_rejected
            else None
        )
        quarantine_paths[dataset_name] = q_path
        validation_reports[dataset_name] = transform_validation.ValidationReport(
            dataset_name,
            batch_id,
            table.num_rows,
            table.num_rows - len(combined),
            len(combined),
            report.checks,
            q_path,
        )
        accepted_tables[dataset_name] = filter_table_by_excluded_indices(table, combined)

    # 3. Validate Transactions including referential integrity against accepted parents.
    tx_table = tables["transaction_listings"]
    tx_stage1_idx = find_stage1_rejected_indices(
        rows_by_dataset["transaction_listings"], extract.DATASETS["transaction_listings"]
    )
    tx_report, tx_stage2_rejected = transform_validation.validate_dataset(
        tx_table,
        "transaction_listings",
        batch_id,
        required_fields=tuple(extract.DATASETS["transaction_listings"]["required"]),
        expected_schema=load_validation.STAGE2_SCHEMAS["transaction_listings"],
    )
    prop_ref_check, prop_ref_rejected = transform_validation.validate_referential_integrity(
        tx_table,
        "transaction_listings",
        "propertyId",
        accepted_tables["property_listings"],
        "property_listings",
        "_id",
        batch_id=batch_id,
    )
    buyer_ref_check, buyer_ref_rejected = transform_validation.validate_referential_integrity(
        tx_table,
        "transaction_listings",
        "buyerId",
        accepted_tables["buyer_listings"],
        "buyer_listings",
        "userId",
        batch_id=batch_id,
    )
    all_tx_rejected = list(tx_stage2_rejected) + list(prop_ref_rejected) + list(buyer_ref_rejected)
    tx_stage2_idx = extract_row_indices_from_rejected_rows(all_tx_rejected)
    tx_type_idx = find_schema_type_mismatch_indices(
        tx_table, load_validation.STAGE2_SCHEMAS["transaction_listings"]
    )
    tx_combined = tx_stage1_idx | tx_stage2_idx | tx_type_idx
    rejected_by_dataset["transaction_listings"] = tx_combined

    tx_q_path = (
        transform_validation.write_quarantine(
            transform_validation._merge_rejected_rows(all_tx_rejected),
            "transaction_listings",
            batch_id,
            quarantine_dir,
        )
        if all_tx_rejected
        else None
    )
    quarantine_paths["transaction_listings"] = tx_q_path
    validation_reports["transaction_listings"] = transform_validation.ValidationReport(
        "transaction_listings",
        batch_id,
        tx_table.num_rows,
        tx_table.num_rows - len(tx_combined),
        len(tx_combined),
        tx_report.checks + (prop_ref_check, buyer_ref_check),
        tx_q_path,
    )
    accepted_tables["transaction_listings"] = filter_table_by_excluded_indices(
        tx_table, tx_combined
    )

    # 4. Evaluate batch-wide 0.5% quality gate.
    evaluations = {
        name: evaluate_dataset_quality(
            name,
            tables[name].num_rows,
            rejected_by_dataset[name],
            max_failure_rate_percent=max_failure_rate_percent,
        )
        for name in LOGICAL_DATASETS
    }
    gate_report = evaluate_batch_quality(
        evaluations,
        batch_id=batch_id,
        max_failure_rate_percent=max_failure_rate_percent,
    )
    gate_report = replace(
        gate_report,
        transformation_run_id=transformation_run_id,
        transformation_status="SUCCESS" if gate_report.stage3_allowed else "REJECTED",
        transformation_timestamp=transformation_started,
    )
    if quality_gate_log_path is not None:
        write_quality_gate_log(gate_report, Path(quality_gate_log_path))

    # PRESENTATION: QUALITY GATE - BATCH REJECTION HANDLING (STAGE 3 SKIPPED)
    # When any dataset exceeds 0.5%, Stage 3 is skipped completely: no CSV or SQLite outputs
    # are modified, quarantine Parquet files are preserved, and the rejection is logged.
    # 5. If REJECTED: log, preserve quarantine, skip Stage 3 completely.
    if not gate_report.stage3_allowed:
        if transform_log_path is not None:
            for name in LOGICAL_DATASETS:
                ev = gate_report.datasets[name]
                transform_logger.log_transformation(
                    name,
                    run_id=transformation_run_id,
                    batch_id=batch_id,
                    input_file=raw_paths[name],
                    output_file=processed_dir / f"{name}.parquet",
                    status="FAILED" if ev.decision == "REJECT" else "SUCCESS",
                    records_read=ev.total_input_records,
                    records_output=ev.accepted_records,
                    records_rejected=ev.rejected_records,
                    validation_report=validation_reports[name],
                    error_code="QUALITY_GATE_REJECTED" if ev.decision == "REJECT" else None,
                    error_message=ev.reason if ev.decision == "REJECT" else None,
                    log_path=transform_log_path,
                )
        return QualityGatedBatchResult(
            batch_id=batch_id,
            run_id=transformation_run_id,
            quality_gate_report=gate_report,
            quarantine_paths=quarantine_paths,
            b01_result=None,
            stage3_results=(),
            stage3_skipped=True,
        )

    # 6. If PASSED (all datasets <= 0.5%): write validated accepted records to processed_dir,
    #    bind SHA-256 fingerprints to those exact accepted-only Parquet files,
    #    run B-01 using accepted buyers & properties, persist Stage 2 handover metadata,
    #    and execute Stage 3 CSV loading with a distinct load_run_id.
    for name in LOGICAL_DATASETS:
        pq.write_table(
            accepted_tables[name],
            processed_dir / f"{name}.parquet",
            compression="snappy",
        )
    gate_report = bind_processed_directory_fingerprints(gate_report, processed_dir)

    try:
        with tempfile.TemporaryDirectory(prefix="teraguide_b01_") as tmp_dir:
            tmp_raw = Path(tmp_dir)
            for name in ("property_listings", "buyer_listings"):
                pq.write_table(
                    accepted_tables[name],
                    tmp_raw / raw_paths[name].name,
                    compression="snappy",
                )
            # Pass raw transactions so B-01 quarantines any <= 0.5% unmatched transactions
            # with exact exclusion_reason while reconciling Input = Integrated + Quarantined.
            pq.write_table(
                tx_table,
                tmp_raw / raw_paths["transaction_listings"].name,
                compression="snappy",
            )
            b01_result = transform_business.transform_business(
                batch_id,
                raw_dir=tmp_raw,
                processed_dir=processed_dir,
                quarantine_dir=quarantine_dir,
            )
            quarantine_paths["integrated_transactions"] = b01_result.quarantine_path
    except Exception as exc:
        if transform_log_path is not None:
            transform_logger.log_transformation(
                "integrated_transactions",
                run_id=transformation_run_id,
                batch_id=batch_id,
                input_file=raw_paths["transaction_listings"],
                output_file=processed_dir / "integrated_transactions.parquet",
                status="FAILED",
                records_read=tx_table.num_rows,
                records_output=0,
                records_rejected=tx_table.num_rows,
                rules_applied=("B-01",),
                error_code=type(exc).__name__.upper(),
                error_message=str(exc),
                log_path=transform_log_path,
            )
        raise

    processed_files = {
        name: str(processed_dir / f"{name}.parquet") for name in LOGICAL_DATASETS
    }
    processed_files["integrated_transactions"] = str(b01_result.integrated_path)
    gate_report = replace(
        gate_report,
        transformation_run_id=transformation_run_id,
        transformation_status="SUCCESS",
        transformation_timestamp=datetime.now(timezone.utc).isoformat().replace("+00:00", "Z"),
        processed_files=processed_files,
        b01_output_path=str(b01_result.integrated_path),
    )
    write_stage2_handover(gate_report, processed_dir)

    if transform_log_path is not None:
        for name in LOGICAL_DATASETS:
            ev = gate_report.datasets[name]
            transform_logger.log_transformation(
                name,
                run_id=transformation_run_id,
                batch_id=batch_id,
                input_file=raw_paths[name],
                output_file=processed_dir / f"{name}.parquet",
                status="SUCCESS",
                records_read=ev.total_input_records,
                records_output=ev.accepted_records,
                records_rejected=ev.rejected_records,
                validation_report=validation_reports[name],
                log_path=transform_log_path,
            )
        transform_logger.log_transformation(
            "integrated_transactions",
            run_id=transformation_run_id,
            batch_id=batch_id,
            input_file=raw_paths["transaction_listings"],
            output_file=b01_result.integrated_path,
            status="SUCCESS",
            records_read=b01_result.input_transactions,
            records_output=b01_result.integrated_transactions,
            records_rejected=b01_result.quarantined_transactions,
            rules_applied=("B-01",),
            log_path=transform_log_path,
        )

    stage3_load_run_id = str(uuid.uuid4())
    stage3_results = tuple(
        load.load_all(
            processed_dir=processed_dir,
            loaded_dir=loaded_dir,
            log_path=load_log_path if load_log_path is not None else load.DEFAULT_LOG_PATH,
            load_run_id=stage3_load_run_id,
            transformation_run_id=transformation_run_id,
            batch_id=batch_id,
            storage_adapter=storage_adapter,
            quality_gate_report=gate_report,
        )
    )
    return QualityGatedBatchResult(
        batch_id=batch_id,
        run_id=transformation_run_id,
        quality_gate_report=gate_report,
        quarantine_paths=quarantine_paths,
        b01_result=b01_result,
        stage3_results=stage3_results,
        stage3_skipped=False,
    )
