"""Stage 3 CSV loading module for the TerraGuide data pipeline.

Reads deterministic Stage 2 processed Parquet datasets from ``data/processed/``,
validates schemas, keys, referential integrity, and existing CSV records,
writes and verifies temporary CSV files, publishes final CSV outputs to
``data/loaded/{dataset_name}.csv``, and records JSON Lines load metadata to
``logs/loading/load_log.jsonl``.
"""

from __future__ import annotations

import argparse
import csv
import os
import sys
import tempfile
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = Path(__file__).resolve().parent
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import load_logger
import load_sqlite
import load_validation
import quality_gate

PROCESSED_DIR = Path(os.getenv("PROCESSED_DATA_DIR", ROOT / "data" / "processed"))
LOADED_DIR = Path(os.getenv("LOADED_DATA_DIR", ROOT / "data" / "loaded"))
DEFAULT_LOG_PATH = load_logger.DEFAULT_LOG_PATH

BASE_DATASETS = load_validation.BASE_DATASETS
INTEGRATED_DATASET = load_validation.INTEGRATED_DATASET
SUPPORTED_DATASETS = load_validation.SUPPORTED_DATASETS
LOAD_TYPE_FULL_REPLACEMENT = "FULL_REPLACEMENT"


class LoadError(RuntimeError):
    """Raised when a Stage 3 CSV load operation fails."""


class StorageConnectionError(LoadError):
    """Raised when target CSV storage is inaccessible or a storage adapter fails to connect."""


@dataclass(frozen=True)
class PreparedDataset:
    dataset_name: str
    input_path: Path
    output_path: Path
    table: pa.Table
    columns: tuple[str, ...]
    formatted_rows: tuple[tuple[str, ...], ...]
    pre_load_report: load_validation.LoadValidationReport
    comparison: load_validation.RecordComparisonResult


@dataclass(frozen=True)
class LoadResult:
    load_run_id: str
    dataset_name: str
    input_path: Path
    output_path: Path
    load_type: str
    input_rows: int
    exported_rows: int
    rejected_rows: int
    existing_rows: int
    new_rows: int
    matching_rows: int
    absent_existing_rows: int
    pre_load_report: load_validation.LoadValidationReport
    post_load_report: load_validation.LoadValidationReport
    comparison: load_validation.RecordComparisonResult
    log_record: dict[str, Any]


class CSVStorageAdapter:
    """File-based transactional storage adapter for safe Stage 3 CSV publication.

    Provides ``connect``, ``write_temporary``, ``verify``, ``commit``,
    ``rollback``, and ``close`` lifecycle methods so file publication follows a
    prepare -> verify -> atomic-replace pattern and can be mocked in unit tests
    for storage-connection, rollback, and insertion scenarios.
    """

    def __init__(self, loaded_dir: Path = LOADED_DIR):
        self.loaded_dir = Path(loaded_dir)
        self.connected = False

    def connect(self) -> None:
        """Ensure the target CSV directory exists and is accessible for writing."""
        try:
            self.loaded_dir.mkdir(parents=True, exist_ok=True)
            if not self.loaded_dir.is_dir():
                raise StorageConnectionError(
                    f"Target CSV storage path is not a directory: {self.loaded_dir}"
                )
        except OSError as exc:
            raise StorageConnectionError(
                f"Could not access or create target CSV storage directory {self.loaded_dir}: {exc}"
            ) from exc
        self.connected = True

    def write_temporary(
        self,
        columns: tuple[str, ...],
        formatted_rows: tuple[tuple[str, ...], ...],
        output_path: Path,
    ) -> Path:
        """Write CSV header and rows to a temporary file in the destination directory."""
        if not self.connected:
            self.connect()
        output_path.parent.mkdir(parents=True, exist_ok=True)
        temporary_path: Path | None = None
        try:
            with tempfile.NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                newline="",
                dir=output_path.parent,
                prefix=f".{output_path.name}.",
                suffix=".tmp",
                delete=False,
            ) as handle:
                temporary_path = Path(handle.name)
                writer = csv.writer(handle)
                writer.writerow(columns)
                writer.writerows(formatted_rows)
            return temporary_path
        except Exception as exc:
            if temporary_path is not None:
                temporary_path.unlink(missing_ok=True)
            raise LoadError(f"Failed to write temporary CSV for {output_path}: {exc}") from exc

    def verify(
        self,
        temporary_path: Path,
        source_table: pa.Table,
        dataset_name: str,
    ) -> load_validation.LoadValidationReport:
        """Read back the temporary CSV and verify header, row count, and values."""
        report = load_validation.verify_exported_csv(temporary_path, source_table, dataset_name)
        if not report.passed:
            reasons = "; ".join(
                f"{c.check_name}: {c.details}" for c in report.critical_failures if c.details
            ) or "CSV verification failed"
            raise load_validation.LoadValidationError(
                f"Post-write CSV verification failed for {dataset_name!r}: {reasons}"
            )
        return report

    def commit(self, temporary_path: Path, output_path: Path) -> Path:
        """Atomically publish the verified temporary CSV file to its final path."""
        try:
            os.replace(temporary_path, output_path)
            return output_path
        except OSError as exc:
            raise LoadError(f"Failed to publish CSV output {output_path}: {exc}") from exc

    def rollback(self, temporary_path: Path | None) -> None:
        """Remove any temporary file created during an aborted or failed load."""
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)

    def close(self) -> None:
        """Mark the storage adapter session as closed."""
        self.connected = False


def prepare_dataset_for_loading(
    dataset_name: str,
    *,
    processed_dir: Path = PROCESSED_DIR,
    loaded_dir: Path = LOADED_DIR,
    reference_tables: dict[str, pa.Table] | None = None,
    expected_schema: pa.Schema | None = None,
) -> PreparedDataset:
    """Read, validate, compare with existing CSV, and format a Stage 2 dataset for CSV loading."""
    load_validation.ensure_supported_dataset(dataset_name)
    input_path = Path(processed_dir) / f"{dataset_name}.parquet"
    output_path = Path(loaded_dir) / f"{dataset_name}.csv"

    table, input_check = load_validation.read_and_validate_parquet_input(input_path, dataset_name)
    validation_report = load_validation.validate_table_for_loading(
        table,
        dataset_name,
        reference_tables=reference_tables,
        expected_schema=expected_schema,
    )
    combined_checks = (input_check,) + validation_report.checks

    if not validation_report.passed:
        reasons = "; ".join(
            f"{c.check_name} ({c.details})" if c.details else c.check_name
            for c in validation_report.critical_failures
        )
        raise load_validation.LoadValidationError(
            f"Pre-load validation failed for {dataset_name!r}: {reasons}"
        )

    existing_source = output_path if output_path.exists() else None
    comparison = load_validation.identify_records(table, existing_source, dataset_name)
    if output_path.exists():
        existing_report = load_validation.validate_existing_records(output_path, dataset_name)
        combined_checks = combined_checks + existing_report.checks

    full_pre_report = load_validation.LoadValidationReport(
        dataset=dataset_name,
        input_count=table.num_rows,
        accepted_count=table.num_rows,
        rejected_count=0,
        checks=combined_checks,
    )

    columns = tuple(table.column_names)
    rows = table.to_pylist()
    formatted_rows = tuple(
        tuple(load_validation.format_csv_value(row.get(col)) for col in columns)
        for row in rows
    )

    return PreparedDataset(
        dataset_name=dataset_name,
        input_path=input_path,
        output_path=output_path,
        table=table,
        columns=columns,
        formatted_rows=formatted_rows,
        pre_load_report=full_pre_report,
        comparison=comparison,
    )


def _classify_error_type(exc: BaseException) -> str:
    if isinstance(exc, StorageConnectionError):
        return "STORAGE_CONNECTION_ERROR"
    if isinstance(exc, FileNotFoundError):
        return "MISSING_INPUT_FILE"
    if isinstance(exc, load_validation.LoadValidationError):
        return "LOAD_VALIDATION_ERROR"
    if isinstance(exc, load_logger.LoadLoggingError):
        return "LOAD_LOGGING_ERROR"
    if isinstance(exc, LoadError):
        return "CSV_EXPORT_ERROR"
    return type(exc).__name__.upper()


def _load_available_reference_tables(
    processed_dir: Path,
    cache: dict[str, pa.Table] | None = None,
) -> dict[str, pa.Table]:
    references: dict[str, pa.Table] = dict(cache or {})
    for ref_name in ("property_listings", "buyer_listings"):
        if ref_name in references:
            continue
        ref_path = Path(processed_dir) / f"{ref_name}.parquet"
        if ref_path.is_file():
            try:
                table, _ = load_validation.read_and_validate_parquet_input(ref_path, ref_name)
                references[ref_name] = table
            except Exception:
                # If a reference dataset is unreadable, referential integrity or its own
                # dataset load will surface the failure explicitly.
                pass
    return references


def load_dataset(
    dataset_name: str,
    processed_dir: Path = PROCESSED_DIR,
    loaded_dir: Path = LOADED_DIR,
    *,
    log_path: Path | str | None = DEFAULT_LOG_PATH,
    load_run_id: str | None = None,
    transformation_run_id: str | None = None,
    batch_id: str | None = None,
    code_version: str | None = None,
    reference_tables: dict[str, pa.Table] | None = None,
    expected_schema: pa.Schema | None = None,
    storage_adapter: CSVStorageAdapter | None = None,
    quality_gate_report: quality_gate.BatchQualityGateReport | None = None,
) -> LoadResult:
    """Validate, export, verify, publish, and log one Stage 2 dataset to CSV.

    Enforces the batch-wide 0.5% data-quality gate before accessing target CSV
    storage: if ``quality_gate_report`` is omitted, all three base processed
    Parquet datasets in ``processed_dir`` are evaluated automatically. If the
    batch decision is ``REJECT``, ``QualityGateRejectedError`` is raised
    immediately without invoking ``storage_adapter`` or modifying CSV outputs.
    """
    run_id = load_run_id or str(uuid.uuid4())
    started = datetime.now(timezone.utc)
    processed_dir = Path(processed_dir)
    loaded_dir = Path(loaded_dir)
    input_path = processed_dir / f"{dataset_name}.parquet"
    output_path = loaded_dir / f"{dataset_name}.csv"

    load_validation.ensure_supported_dataset(dataset_name)
    effective_gate_report = (
        quality_gate_report
        if quality_gate_report is not None
        else quality_gate.evaluate_processed_directory_quality_gate(
            processed_dir,
            batch_id=batch_id,
        )
    )
    try:
        quality_gate.verify_quality_gate_report(
            effective_gate_report,
            processed_dir,
            batch_id=batch_id,
        )
    except quality_gate.QualityGateRejectedError as exc:
        now = datetime.now(timezone.utc)
        report_obj = exc.report
        load_logger.log_load(
            dataset_name,
            load_run_id=run_id,
            transformation_run_id=transformation_run_id,
            batch_id=batch_id or (report_obj.batch_id if report_obj is not None else None),
            input_parquet_path=input_path,
            output_csv_path=None,
            load_type=LOAD_TYPE_FULL_REPLACEMENT,
            start_timestamp=started,
            end_timestamp=now,
            input_record_count=(
                sum(ev.total_input_records for ev in report_obj.datasets.values())
                if report_obj is not None and isinstance(report_obj.datasets, dict)
                else 0
            ),
            exported_record_count=0,
            rejected_record_count=(
                sum(ev.rejected_records for ev in report_obj.datasets.values())
                if report_obj is not None and isinstance(report_obj.datasets, dict)
                else 0
            ),
            validation_status="FAILED",
            final_load_status="REJECTED",
            error_type=(
                "QUALITY_GATE_INTEGRITY_ERROR"
                if isinstance(exc, quality_gate.QualityGateIntegrityError)
                else "QUALITY_GATE_REJECTED"
            ),
            error_message=str(exc),
            code_version=code_version,
            log_path=log_path,
        )
        raise

    adapter = storage_adapter or CSVStorageAdapter(loaded_dir)
    temporary_path: Path | None = None

    input_rows = 0
    exported_rows = 0
    rejected_rows = 0
    existing_rows = 0
    new_rows = 0
    matching_rows = 0
    absent_existing_rows = 0
    combined_checks: tuple[load_validation.LoadCheckResult, ...] = ()
    validation_status: str | None = None

    try:
        adapter.connect()

        resolved_references = (
            reference_tables
            if reference_tables is not None
            else _load_available_reference_tables(processed_dir)
        )
        prepared = prepare_dataset_for_loading(
            dataset_name,
            processed_dir=processed_dir,
            loaded_dir=loaded_dir,
            reference_tables=resolved_references,
            expected_schema=expected_schema,
        )
        input_rows = prepared.table.num_rows
        existing_rows = prepared.comparison.existing_count
        new_rows = prepared.comparison.new_count
        matching_rows = prepared.comparison.matching_count
        absent_existing_rows = prepared.comparison.absent_existing_count
        combined_checks = prepared.pre_load_report.checks

        temporary_path = adapter.write_temporary(
            prepared.columns, prepared.formatted_rows, output_path
        )
        post_load_report = adapter.verify(temporary_path, prepared.table, dataset_name)
        combined_checks = combined_checks + post_load_report.checks
        adapter.commit(temporary_path, output_path)
        temporary_path = None

        exported_rows = input_rows
        rejected_rows = 0
        validation_status = "PASSED"
        ended = datetime.now(timezone.utc)

        log_record = load_logger.log_load(
            dataset_name,
            load_run_id=run_id,
            transformation_run_id=transformation_run_id,
            batch_id=batch_id,
            input_parquet_path=input_path,
            output_csv_path=output_path,
            load_type=LOAD_TYPE_FULL_REPLACEMENT,
            start_timestamp=started,
            end_timestamp=ended,
            input_record_count=input_rows,
            exported_record_count=exported_rows,
            rejected_record_count=rejected_rows,
            existing_record_count=existing_rows,
            new_record_count=new_rows,
            matching_record_count=matching_rows,
            absent_existing_record_count=absent_existing_rows,
            validation_status=validation_status,
            validation_checks=combined_checks,
            final_load_status="SUCCESS",
            error_type=None,
            error_message=None,
            code_version=code_version,
            log_path=log_path,
        )

        return LoadResult(
            load_run_id=run_id,
            dataset_name=dataset_name,
            input_path=input_path,
            output_path=output_path,
            load_type=LOAD_TYPE_FULL_REPLACEMENT,
            input_rows=input_rows,
            exported_rows=exported_rows,
            rejected_rows=rejected_rows,
            existing_rows=existing_rows,
            new_rows=new_rows,
            matching_rows=matching_rows,
            absent_existing_rows=absent_existing_rows,
            pre_load_report=prepared.pre_load_report,
            post_load_report=post_load_report,
            comparison=prepared.comparison,
            log_record=log_record,
        )
    except load_logger.LoadLoggingError:
        # Never mask a logging failure as a silent success.
        raise
    except Exception as exc:
        adapter.rollback(temporary_path)
        temporary_path = None
        ended = datetime.now(timezone.utc)
        rejected_rows = input_rows
        if isinstance(exc, load_validation.LoadValidationError):
            validation_status = "FAILED"
        elif validation_status is None:
            validation_status = "FAILED"
        error_type = _classify_error_type(exc)
        try:
            load_logger.log_load(
                dataset_name or "unknown",
                load_run_id=run_id,
                transformation_run_id=transformation_run_id,
                batch_id=batch_id,
                input_parquet_path=input_path if dataset_name in SUPPORTED_DATASETS else None,
                output_csv_path=None,
                load_type=LOAD_TYPE_FULL_REPLACEMENT,
                start_timestamp=started,
                end_timestamp=ended,
                input_record_count=input_rows,
                exported_record_count=0,
                rejected_record_count=rejected_rows,
                existing_record_count=existing_rows,
                new_record_count=new_rows,
                matching_record_count=matching_rows,
                absent_existing_record_count=absent_existing_rows,
                validation_status=validation_status,
                validation_checks=combined_checks,
                final_load_status="FAILED",
                error_type=error_type,
                error_message=str(exc),
                code_version=code_version,
                log_path=log_path,
            )
        except load_logger.LoadLoggingError as log_exc:
            print(
                f"Stage 3 load log write failed after load error ({error_type}: {exc}): {log_exc}",
                file=sys.stderr,
            )
        if isinstance(
            exc,
            (
                LoadError,
                load_validation.LoadValidationError,
                FileNotFoundError,
            ),
        ):
            raise
        raise LoadError(f"Failed to load dataset {dataset_name!r}: {exc}") from exc
    finally:
        if temporary_path is not None:
            adapter.rollback(temporary_path)
        adapter.close()


def discover_datasets_to_load(
    processed_dir: Path = PROCESSED_DIR,
) -> tuple[str, ...]:
    """Return the ordered Stage 2 datasets to load.

    The three base datasets (``property_listings``, ``buyer_listings``,
    ``transaction_listings``) are always included in parent-before-child order.
    ``integrated_transactions`` is included automatically whenever
    ``integrated_transactions.parquet`` exists in ``processed_dir``.
    """
    processed_dir = Path(processed_dir)
    datasets = list(BASE_DATASETS)
    if (processed_dir / f"{INTEGRATED_DATASET}.parquet").exists():
        datasets.append(INTEGRATED_DATASET)
    return tuple(datasets)


def load_all(
    processed_dir: Path = PROCESSED_DIR,
    loaded_dir: Path = LOADED_DIR,
    *,
    log_path: Path | str | None = DEFAULT_LOG_PATH,
    load_run_id: str | None = None,
    transformation_run_id: str | None = None,
    batch_id: str | None = None,
    code_version: str | None = None,
    storage_adapter: CSVStorageAdapter | None = None,
    quality_gate_report: quality_gate.BatchQualityGateReport | None = None,
    quality_gate_log_path: Path | str | None = None,
) -> list[LoadResult]:
    """Load all available supported Stage 2 datasets in parent-before-child order.

    If ``quality_gate_report`` is provided and its batch decision is ``REJECT``,
    Stage 3 is blocked immediately: no dataset is loaded, no target CSV files
    are modified, the rejection is logged, and ``QualityGateRejectedError`` is
    raised.

    Note on publication guarantees: Each dataset CSV is prepared in a temporary
    file, verified by reading it back, and atomically published via
    ``os.replace``. Multiple CSV files are published sequentially rather than in
    a single multi-file database transaction; if a later dataset fails, earlier
    verified CSV files remain published and the failed dataset leaves no partial
    output.
    """
    run_id = load_run_id or str(uuid.uuid4())
    processed_dir = Path(processed_dir)
    loaded_dir = Path(loaded_dir)

    effective_gate_report = (
        quality_gate_report
        if quality_gate_report is not None
        else quality_gate.evaluate_processed_directory_quality_gate(
            processed_dir,
            batch_id=batch_id,
        )
    )
    if quality_gate_log_path is not None and isinstance(
        effective_gate_report, quality_gate.BatchQualityGateReport
    ):
        quality_gate.write_quality_gate_log(
            effective_gate_report, Path(quality_gate_log_path)
        )
    try:
        quality_gate.verify_quality_gate_report(
            effective_gate_report,
            processed_dir,
            batch_id=batch_id,
        )
    except quality_gate.QualityGateRejectedError as exc:
        now = datetime.now(timezone.utc)
        report_obj = exc.report
        load_logger.log_load(
            "batch_quality_gate",
            load_run_id=run_id,
            transformation_run_id=transformation_run_id,
            batch_id=batch_id or (report_obj.batch_id if report_obj is not None else None),
            input_parquet_path=processed_dir,
            output_csv_path=None,
            load_type=LOAD_TYPE_FULL_REPLACEMENT,
            start_timestamp=now,
            end_timestamp=now,
            input_record_count=(
                sum(ev.total_input_records for ev in report_obj.datasets.values())
                if report_obj is not None and isinstance(report_obj.datasets, dict)
                else 0
            ),
            exported_record_count=0,
            rejected_record_count=(
                sum(ev.rejected_records for ev in report_obj.datasets.values())
                if report_obj is not None and isinstance(report_obj.datasets, dict)
                else 0
            ),
            validation_status="FAILED",
            final_load_status="REJECTED",
            error_type=(
                "QUALITY_GATE_INTEGRITY_ERROR"
                if isinstance(exc, quality_gate.QualityGateIntegrityError)
                else "QUALITY_GATE_REJECTED"
            ),
            error_message=str(exc),
            code_version=code_version,
            log_path=log_path,
        )
        raise

    datasets = discover_datasets_to_load(processed_dir)

    resolved_transformation_run_id = transformation_run_id
    if not resolved_transformation_run_id and effective_gate_report.transformation_run_id:
        resolved_transformation_run_id = effective_gate_report.transformation_run_id
    if not resolved_transformation_run_id:
        handover = quality_gate.read_verified_stage2_handover(
            processed_dir,
            batch_id=batch_id,
        )
        if handover is not None:
            resolved_transformation_run_id = handover["transformation_run_id"]

    results: list[LoadResult] = []
    loaded_tables: dict[str, pa.Table] = {}

    for name in datasets:
        result = load_dataset(
            name,
            processed_dir=processed_dir,
            loaded_dir=loaded_dir,
            log_path=log_path,
            load_run_id=run_id,
            transformation_run_id=resolved_transformation_run_id,
            batch_id=batch_id,
            code_version=code_version,
            reference_tables=loaded_tables,
            storage_adapter=storage_adapter,
            quality_gate_report=effective_gate_report,
        )
        loaded_tables[name] = pq.read_table(result.input_path) if hasattr(result, "input_path") else None  # type: ignore[assignment]
        results.append(result)

    return results


def main(argv: list[str] | None = None) -> int:
    """Command-line entry point for Stage 3 CSV loading."""
    parser = argparse.ArgumentParser(
        prog="python -m src.load",
        description="Stage 3 CSV Loader: validate and export Stage 2 Parquet datasets to CSV.",
    )
    selection = parser.add_mutually_exclusive_group()
    selection.add_argument(
        "--dataset",
        choices=SUPPORTED_DATASETS,
        help="Load a single supported Stage 2 dataset.",
    )
    selection.add_argument(
        "--all",
        action="store_true",
        help="Load all available supported Stage 2 datasets (default behavior).",
    )
    parser.add_argument(
        "--processed-dir",
        type=Path,
        default=PROCESSED_DIR,
        help="Directory containing Stage 2 processed Parquet files (default: data/processed).",
    )
    parser.add_argument(
        "--loaded-dir",
        type=Path,
        default=LOADED_DIR,
        help="Destination directory for Stage 3 CSV outputs (default: data/loaded).",
    )
    parser.add_argument(
        "--target",
        choices=("csv", "sqlite", "both"),
        default="csv",
        help="Stage 3 target output: csv (default), sqlite, or both.",
    )
    parser.add_argument(
        "--sqlite-path",
        type=Path,
        default=load_sqlite.DEFAULT_SQLITE_PATH,
        help="Path to SQLite reporting database when --target is sqlite or both.",
    )
    parser.add_argument(
        "--log-path",
        type=Path,
        default=DEFAULT_LOG_PATH,
        help="Path to the Stage 3 JSON Lines load log file (default: logs/loading/load_log.jsonl).",
    )
    parser.add_argument(
        "--run-id",
        default=None,
        help="Optional Stage 3 load run ID (auto-generated UUID if omitted).",
    )
    parser.add_argument(
        "--transformation-run-id",
        default=None,
        help="Optional linked Stage 2 transformation run ID (recorded as null if omitted).",
    )
    parser.add_argument(
        "--batch-id",
        default=None,
        help="Optional linked batch ID (recorded as null if omitted).",
    )
    args = parser.parse_args(argv)

    try:
        if args.dataset and args.target in ("sqlite", "both"):
            raise ValueError(
                "--dataset cannot be combined with --target sqlite or --target both "
                "because SQLite loading always performs a whole-batch full reload across "
                "all core reporting tables."
            )

        gate_report = quality_gate.evaluate_processed_directory_quality_gate(
            args.processed_dir,
            batch_id=args.batch_id,
        )
        if not gate_report.stage3_allowed:
            now = datetime.now(timezone.utc)
            load_logger.log_load(
                "batch_quality_gate",
                load_run_id=args.run_id,
                transformation_run_id=args.transformation_run_id,
                batch_id=args.batch_id,
                input_parquet_path=args.processed_dir,
                output_csv_path=None,
                load_type=LOAD_TYPE_FULL_REPLACEMENT,
                start_timestamp=now,
                end_timestamp=now,
                input_record_count=sum(
                    ev.total_input_records for ev in gate_report.datasets.values()
                ),
                exported_record_count=0,
                rejected_record_count=sum(
                    ev.rejected_records for ev in gate_report.datasets.values()
                ),
                validation_status="FAILED",
                final_load_status="REJECTED",
                error_type="QUALITY_GATE_REJECTED",
                error_message=gate_report.reason,
                log_path=args.log_path,
            )
            raise quality_gate.QualityGateRejectedError(gate_report)

        if args.target in ("csv", "both"):
            if args.dataset:
                results = [
                    load_dataset(
                        args.dataset,
                        processed_dir=args.processed_dir,
                        loaded_dir=args.loaded_dir,
                        log_path=args.log_path,
                        load_run_id=args.run_id,
                        transformation_run_id=args.transformation_run_id,
                        batch_id=args.batch_id,
                        quality_gate_report=gate_report,
                    )
                ]
            else:
                results = load_all(
                    processed_dir=args.processed_dir,
                    loaded_dir=args.loaded_dir,
                    log_path=args.log_path,
                    load_run_id=args.run_id,
                    transformation_run_id=args.transformation_run_id,
                    batch_id=args.batch_id,
                    quality_gate_report=gate_report,
                )

            for res in results:
                print(
                    f"{res.dataset_name}: SUCCESS | input={res.input_rows} exported={res.exported_rows} "
                    f"new={res.new_rows} existing_matched={res.matching_rows} -> {res.output_path}"
                )

        if args.target in ("sqlite", "both"):
            sqlite_res = load_sqlite.load_sqlite_all(
                processed_dir=args.processed_dir,
                db_path=args.sqlite_path,
                batch_id=args.batch_id,
                load_run_id=args.run_id,
                transformation_run_id=args.transformation_run_id,
                log_path=args.log_path,
                quality_gate_report=gate_report,
            )
            for tbl in sqlite_res.table_results:
                print(
                    f"sqlite.{tbl.table_name}: SUCCESS | input={tbl.input_rows} "
                    f"loaded={tbl.loaded_rows} -> {sqlite_res.db_path}"
                )
        return 0
    except quality_gate.QualityGateRejectedError as exc:
        if exc.report is not None:
            print(exc.report.format_console_report(), file=sys.stderr)
        print(f"Stage 3 load rejected by quality gate: {exc}", file=sys.stderr)
        return 1
    except (
        LoadError,
        load_sqlite.SQLiteLoadError,
        load_validation.LoadValidationError,
        load_logger.LoadLoggingError,
        FileNotFoundError,
        OSError,
        ValueError,
    ) as exc:
        print(f"Stage 3 load failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
