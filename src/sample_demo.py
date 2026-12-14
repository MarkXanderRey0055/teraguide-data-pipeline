"""Isolated sample demonstration and 0.5% quality-gate threshold runner.

Demonstrates Stage 1 validation, Stage 2 transformation/validation/quarantine,
the 0.5% batch-wide data-quality gate, approved B-01 transaction integration,
and Stage 3 CSV loading using:

1. The six sample CSV files in ``data/sample/`` (``--scenario success``,
   ``--scenario failed``, or ``--scenario both``).
2. Dedicated synthetic dummy datasets for verifying the 0.5% failure-rate
   threshold across Scenarios A–E (``--threshold-test``).

Never connects to MongoDB and never modifies production data directories
(``data/raw/``, ``data/processed/``, ``data/quarantine/``, ``data/loaded/``,
or production logs).
"""

from __future__ import annotations

import argparse
import csv
import sys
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

import dummy_threshold_data
import extract
import load
import load_validation
import quality_gate
import transform
import transform_business
import transform_logger
import transform_validation

DEFAULT_SAMPLE_DIR = ROOT / "data" / "sample"
DEFAULT_STAGING_DIR = ROOT / "data" / "sample_staging"
DEFAULT_OUTPUT_DIR = ROOT / "data" / "sample_output"
DEFAULT_LOG_DIR = ROOT / "logs" / "sample_demo"
DEFAULT_DUMMY_DIR = ROOT / "data" / "dummy_threshold"
SAMPLE_SNAPSHOT_STAMP = "20261129T000000Z"

DATASET_FILE_PREFIX: dict[str, str] = {
    "property_listings": "properties",
    "buyer_listings": "buyers",
    "transaction_listings": "transactions",
}


@dataclass(frozen=True)
class SampleScenarioResult:
    scenario: str
    batch_id: str
    run_id: str
    stage1_validation: dict[str, dict[str, Any]]
    stage2_validation: dict[str, transform_validation.ValidationReport]
    quality_gate_report: quality_gate.BatchQualityGateReport
    b01_result: transform_business.BusinessTransformationResult | None
    b01_quarantine_records: tuple[dict[str, Any], ...]
    stage3_loaded_files: tuple[Path, ...]
    stage3_failures: dict[str, str]
    stage3_skipped: bool = False
    succeeded: bool = True
    stage2_b01_error: str | None = None
    error_summary: str | None = None


@dataclass(frozen=True)
class ThresholdScenarioRunResult:
    spec: dummy_threshold_data.ThresholdScenarioSpec
    pipeline_result: SampleScenarioResult
    matched_expectation: bool


def _parse_iso_timestamp_naive_utc(raw: str) -> datetime:
    dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def read_sample_csv(
    csv_path: Path, dataset_name: str
) -> tuple[list[dict[str, Any]], pa.Table, list[str]]:
    """Read a sample CSV into typed Python records and a PyArrow table.

    Values that cannot be parsed into their documented Stage 2 numeric or
    timestamp type (e.g. ``price = "not_a_number"``) are preserved as raw
    strings so existing Stage 1/Stage 2/Stage 3 schema and type validators can
    detect and report the exact failure without inventing cleaning rules.
    """
    if not csv_path.is_file():
        raise FileNotFoundError(f"Sample CSV file not found: {csv_path}")

    expected_schema = load_validation.STAGE2_SCHEMAS[dataset_name]
    expected_types = {field.name: field.type for field in expected_schema}

    with csv_path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.DictReader(handle)
        if reader.fieldnames is None:
            raise ValueError(f"Sample CSV file has no header: {csv_path}")
        columns = list(reader.fieldnames)
        raw_rows = [dict(row) for row in reader]

    parsed_rows: list[dict[str, Any]] = []
    parse_issues: list[str] = []
    fallback_string_cols: set[str] = set()

    for row_idx, raw_row in enumerate(raw_rows):
        parsed: dict[str, Any] = {}
        for col in columns:
            cell = raw_row.get(col, "")
            if cell is None or cell == "":
                parsed[col] = None
                continue
            field_type = expected_types.get(col)
            if field_type is None or pa.types.is_string(field_type):
                parsed[col] = cell
            elif pa.types.is_integer(field_type):
                try:
                    parsed[col] = int(cell)
                except ValueError:
                    parsed[col] = cell
                    fallback_string_cols.add(col)
                    parse_issues.append(
                        f"row {row_idx} column {col!r}: could not parse {cell!r} as int64"
                    )
            elif pa.types.is_floating(field_type):
                try:
                    parsed[col] = float(cell)
                except ValueError:
                    parsed[col] = cell
                    fallback_string_cols.add(col)
                    parse_issues.append(
                        f"row {row_idx} column {col!r}: could not parse {cell!r} as double"
                    )
            elif pa.types.is_timestamp(field_type):
                try:
                    parsed[col] = _parse_iso_timestamp_naive_utc(cell)
                except ValueError:
                    parsed[col] = cell
                    fallback_string_cols.add(col)
                    parse_issues.append(
                        f"row {row_idx} column {col!r}: could not parse {cell!r} as timestamp[us]"
                    )
            else:
                parsed[col] = cell
        parsed_rows.append(parsed)

    arrays: list[pa.Array] = []
    fields: list[pa.Field] = []
    for col in columns:
        if col in fallback_string_cols:
            col_values = [None if r[col] is None else str(r[col]) for r in parsed_rows]
            arrays.append(pa.array(col_values, type=pa.string()))
            fields.append(pa.field(col, pa.string()))
        else:
            target_type = expected_types.get(col, pa.string())
            arrays.append(pa.array([r[col] for r in parsed_rows], type=target_type))
            fields.append(pa.field(col, target_type))

    table = pa.Table.from_arrays(arrays, schema=pa.schema(fields))
    return parsed_rows, table, parse_issues


def stage_csv_to_parquet(
    csv_path: Path,
    dataset_name: str,
    staging_raw_dir: Path,
    *,
    timestamp_stamp: str = SAMPLE_SNAPSHOT_STAMP,
) -> tuple[Path, list[dict[str, Any]], pa.Table, list[str]]:
    """Convert one sample CSV into a timestamped Parquet snapshot in a sample staging dir."""
    staging_raw_dir.mkdir(parents=True, exist_ok=True)
    records, table, parse_issues = read_sample_csv(csv_path, dataset_name)
    parquet_path = staging_raw_dir / f"{dataset_name}_{timestamp_stamp}.parquet"
    pq.write_table(table, parquet_path, compression="snappy")
    return parquet_path, records, table, parse_issues


def _summarize_stage1_checks(checks: dict[str, dict[str, Any]]) -> list[str]:
    failures = []
    for name, check in checks.items():
        if check.get("severity") == "CRITICAL" and check.get("status") == "FAIL":
            failures.append(f"{name} (actual={check.get('actual')})")
    return failures


def run_quality_gated_pipeline(
    *,
    scenario_name: str,
    raw_dir: Path,
    processed_dir: Path,
    quarantine_dir: Path,
    loaded_dir: Path,
    log_dir: Path,
    batch_id: str,
    staged_records: dict[str, list[dict[str, Any]]],
    staged_tables: dict[str, pa.Table],
    reference_lookup_raw_dir: Path | None = None,
    reference_lookup_tables: dict[str, pa.Table] | None = None,
    timestamp_stamp: str = SAMPLE_SNAPSHOT_STAMP,
    max_failure_rate_percent: float = quality_gate.MAX_FAILURE_RATE_PERCENT,
    storage_adapter: load.CSVStorageAdapter | None = None,
) -> SampleScenarioResult:
    """Execute Stage 1 validation, Stage 2 validation/quarantine, 0.5% quality gate, B-01, and Stage 3.

    Key guarantees:
    - Rejected records are counted once per source row across Stage 1, Stage 2,
      and B-01 referential checks (no double-counting).
    - If every dataset is <= ``max_failure_rate_percent`` (0.5%), invalid
      records are quarantined, valid accepted records proceed to B-01 and Stage
      3 CSV loading, and the batch passes.
    - If any dataset exceeds ``max_failure_rate_percent``, the entire batch is
      rejected, quarantine/validation artifacts are preserved, Stage 3 is
      skipped for all datasets, and prior CSV outputs remain untouched.
    """
    run_id = f"{scenario_name}-{uuid.uuid4().hex[:8]}"
    transform_log = Path(log_dir) / "transformation_log.jsonl"
    load_log = Path(log_dir) / "load_log.jsonl"
    gate_log = Path(log_dir) / "quality_gate_log.jsonl"

    # Stage 1 validation (MongoDB-free, reusing extract.validate_documents)
    stage1_results: dict[str, dict[str, Any]] = {}
    stage1_rejected_indices: dict[str, set[int]] = {}
    for dataset_name in quality_gate.LOGICAL_DATASETS:
        records = staged_records[dataset_name]
        stage1_results[dataset_name] = extract.validate_documents(
            records, extract.DATASETS[dataset_name]
        )
        stage1_rejected_indices[dataset_name] = quality_gate.find_stage1_rejected_indices(
            records, extract.DATASETS[dataset_name]
        )

    # Stage 2 Issue #4: lossless Parquet transformation into processed_dir.
    transform_results = transform.transform_all(raw_dir=raw_dir, processed_dir=processed_dir)
    for res in transform_results:
        transform_logger.log_transformation(
            res.dataset_name,
            run_id=run_id,
            batch_id=batch_id,
            input_file=res.input_path,
            output_file=res.output_path,
            status="SUCCESS",
            records_read=res.input_rows,
            records_output=res.output_rows,
            log_path=transform_log,
        )

    # Stage 2 Issue #5: per-dataset validation, quarantine, and deduplicated rejection tracking.
    stage2_reports: dict[str, transform_validation.ValidationReport] = {}
    rejected_indices_by_dataset: dict[str, set[int]] = {}
    accepted_tables: dict[str, pa.Table] = {}

    for dataset_name in ("property_listings", "buyer_listings"):
        table = staged_tables[dataset_name]
        report, rejected_rows = transform_validation.validate_dataset(
            table,
            dataset_name,
            batch_id,
            required_fields=tuple(extract.DATASETS[dataset_name]["required"]),
            expected_schema=load_validation.STAGE2_SCHEMAS[dataset_name],
        )
        stage2_idx = quality_gate.extract_row_indices_from_rejected_rows(rejected_rows)
        type_mismatch_idx = quality_gate.find_schema_type_mismatch_indices(
            table, load_validation.STAGE2_SCHEMAS[dataset_name]
        )
        combined_rejected_idx = (
            stage1_rejected_indices[dataset_name] | stage2_idx | type_mismatch_idx
        )
        rejected_indices_by_dataset[dataset_name] = combined_rejected_idx

        # Quarantine rejected rows (preserving existing Stage 2 quarantine metadata).
        merged_rejected = list(rejected_rows)
        already_in_q = quality_gate.extract_row_indices_from_rejected_rows(merged_rejected)
        source_rows = table.to_pylist()
        for idx in sorted(combined_rejected_idx - already_in_q):
            item = dict(source_rows[idx])
            item["__validation_row_index"] = idx
            item["quarantine_reason"] = "schema/type or Stage 1 validation failure"
            item["batch_id"] = batch_id
            item["rule_id"] = transform_validation.RULE_SCHEMA
            merged_rejected.append(item)

        quarantine_path = (
            transform_validation.write_quarantine(
                transform_validation._merge_rejected_rows(merged_rejected),
                dataset_name,
                batch_id,
                quarantine_dir,
            )
            if merged_rejected
            else None
        )
        unique_rejected_count = len(combined_rejected_idx)
        full_report = transform_validation.ValidationReport(
            dataset_name,
            batch_id,
            table.num_rows,
            table.num_rows - unique_rejected_count,
            unique_rejected_count,
            report.checks,
            quarantine_path,
        )
        stage2_reports[dataset_name] = full_report
        accepted_tables[dataset_name] = quality_gate.filter_table_by_excluded_indices(
            table, combined_rejected_idx
        )

    # Validate transaction_listings against accepted parent lookups (or supplied reference tables).
    tx_table = staged_tables["transaction_listings"]
    tx_report, tx_rejected_rows = transform_validation.validate_dataset(
        tx_table,
        "transaction_listings",
        batch_id,
        required_fields=tuple(extract.DATASETS["transaction_listings"]["required"]),
        expected_schema=load_validation.STAGE2_SCHEMAS["transaction_listings"],
    )
    parent_props = (
        reference_lookup_tables["property_listings"]
        if reference_lookup_tables and "property_listings" in reference_lookup_tables
        else accepted_tables["property_listings"]
    )
    parent_buyers = (
        reference_lookup_tables["buyer_listings"]
        if reference_lookup_tables and "buyer_listings" in reference_lookup_tables
        else accepted_tables["buyer_listings"]
    )
    prop_ref_check, prop_ref_rejected = transform_validation.validate_referential_integrity(
        tx_table,
        "transaction_listings",
        "propertyId",
        parent_props,
        "property_listings",
        "_id",
        batch_id=batch_id,
    )
    buyer_ref_check, buyer_ref_rejected = transform_validation.validate_referential_integrity(
        tx_table,
        "transaction_listings",
        "buyerId",
        parent_buyers,
        "buyer_listings",
        "userId",
        batch_id=batch_id,
    )
    all_tx_rejected = list(tx_rejected_rows) + list(prop_ref_rejected) + list(buyer_ref_rejected)
    tx_stage2_idx = quality_gate.extract_row_indices_from_rejected_rows(all_tx_rejected)
    tx_type_idx = quality_gate.find_schema_type_mismatch_indices(
        tx_table, load_validation.STAGE2_SCHEMAS["transaction_listings"]
    )
    tx_combined_rejected_idx = stage1_rejected_indices["transaction_listings"] | tx_stage2_idx | tx_type_idx
    rejected_indices_by_dataset["transaction_listings"] = tx_combined_rejected_idx

    tx_quarantine_path = (
        transform_validation.write_quarantine(
            transform_validation._merge_rejected_rows(all_tx_rejected),
            "transaction_listings",
            batch_id,
            quarantine_dir,
        )
        if all_tx_rejected
        else None
    )
    tx_checks = tuple(
        c for c in tx_report.checks if c.rule_id != transform_validation.RULE_RECONCILIATION
    ) + (
        prop_ref_check,
        buyer_ref_check,
        transform_validation.reconcile_counts(
            tx_table.num_rows,
            tx_table.num_rows - len(tx_combined_rejected_idx),
            len(tx_combined_rejected_idx),
            "transaction_listings",
        ),
    )
    stage2_reports["transaction_listings"] = transform_validation.ValidationReport(
        "transaction_listings",
        batch_id,
        tx_table.num_rows,
        tx_table.num_rows - len(tx_combined_rejected_idx),
        len(tx_combined_rejected_idx),
        tx_checks,
        tx_quarantine_path,
    )
    accepted_tables["transaction_listings"] = quality_gate.filter_table_by_excluded_indices(
        tx_table, tx_combined_rejected_idx
    )

    # PRESENTATION: SAMPLE DEMO - QUALITY GATE EVALUATION & STAGE 3 SKIP ON REJECT
    # Uses the exact same 0.5% quality_gate rules as production (no hardcoded PASS/FAIL).
    # Evaluate the 0.5% batch-wide data quality gate per dataset using exact deduplicated counts.
    dataset_evaluations = {
        name: quality_gate.evaluate_dataset_quality(
            name,
            staged_tables[name].num_rows,
            rejected_indices_by_dataset[name],
            max_failure_rate_percent=max_failure_rate_percent,
        )
        for name in quality_gate.LOGICAL_DATASETS
    }
    gate_report = quality_gate.evaluate_batch_quality(
        dataset_evaluations,
        batch_id=batch_id,
        max_failure_rate_percent=max_failure_rate_percent,
    )
    quality_gate.write_quality_gate_log(gate_report, gate_log)

    # PRESENTATION: SAMPLE DEMO - REJECTED BATCH PRESERVES QUARANTINE & SKIPS STAGE 3
    # If the batch is REJECTED by the 0.5% gate:
    # - Preserve validation & quarantine artifacts (including B-01 unmatched quarantine if requested)
    # - Skip Stage 3 completely (never call load.load_all / load_dataset)
    if not gate_report.stage3_allowed:
        b01_result: transform_business.BusinessTransformationResult | None = None
        b01_quarantine_records: tuple[dict[str, Any], ...] = ()
        if reference_lookup_raw_dir is not None:
            b01_result = transform_business.transform_business(
                batch_id,
                raw_dir=reference_lookup_raw_dir,
                processed_dir=processed_dir,
                quarantine_dir=quarantine_dir,
            )
            if b01_result.quarantine_path and b01_result.quarantine_path.exists():
                b01_quarantine_records = tuple(
                    pq.read_table(b01_result.quarantine_path).to_pylist()
                )
        for name in quality_gate.LOGICAL_DATASETS:
            rep = stage2_reports[name]
            ev = gate_report.datasets[name]
            transform_logger.log_transformation(
                name,
                run_id=run_id,
                batch_id=batch_id,
                input_file=raw_dir / f"{name}_{timestamp_stamp}.parquet",
                output_file=processed_dir / f"{name}.parquet",
                status="FAILED" if ev.decision == "REJECT" else "SUCCESS",
                records_read=ev.total_input_records,
                records_output=ev.accepted_records,
                records_rejected=ev.rejected_records,
                validation_report=rep,
                error_code="QUALITY_GATE_REJECTED" if ev.decision == "REJECT" else None,
                error_message=ev.reason if ev.decision == "REJECT" else None,
                log_path=transform_log,
            )

        return SampleScenarioResult(
            scenario=scenario_name,
            batch_id=batch_id,
            run_id=run_id,
            stage1_validation=stage1_results,
            stage2_validation=stage2_reports,
            quality_gate_report=gate_report,
            b01_result=b01_result,
            b01_quarantine_records=b01_quarantine_records,
            stage3_loaded_files=(),
            stage3_failures={},
            stage3_skipped=True,
            succeeded=False,
            stage2_b01_error=None,
            error_summary=f"BATCH REJECTED: {gate_report.reason} Stage 3 loading skipped.",
        )

    # Batch PASSED (all datasets <= 0.5%):
    # Write accepted-only Parquet files for B-01 (using validated accepted buyers and properties)
    # and Stage 3 (loading only valid processed records).
    accepted_raw_dir = processed_dir.parent / "accepted_raw"
    accepted_raw_dir.mkdir(parents=True, exist_ok=True)
    for name in quality_gate.LOGICAL_DATASETS:
        pq.write_table(
            accepted_tables[name],
            accepted_raw_dir / f"{name}_{timestamp_stamp}.parquet",
            compression="snappy",
        )
        pq.write_table(
            accepted_tables[name],
            processed_dir / f"{name}.parquet",
            compression="snappy",
        )
    gate_report = quality_gate.bind_processed_directory_fingerprints(gate_report, processed_dir)

    # Pass raw transactions (with accepted buyers/properties) to B-01 so any unmatched
    # transactions within <= 0.5% are also quarantined with B-01 exclusion_reason,
    # while B-01 never sees rejected buyer/property null lookup keys.
    pq.write_table(
        staged_tables["transaction_listings"],
        accepted_raw_dir / f"transaction_listings_{timestamp_stamp}.parquet",
        compression="snappy",
    )

    try:
        b01_result = transform_business.transform_business(
            batch_id,
            raw_dir=accepted_raw_dir,
            processed_dir=processed_dir,
            quarantine_dir=quarantine_dir,
        )
    except transform_business.BusinessTransformationError as exc:
        transform_logger.log_transformation(
            "integrated_transactions",
            run_id=run_id,
            batch_id=batch_id,
            input_file=accepted_raw_dir / f"transaction_listings_{timestamp_stamp}.parquet",
            output_file=None,
            status="FAILED",
            rules_applied=("B-01",),
            error_code=type(exc).__name__.upper(),
            error_message=str(exc),
            log_path=transform_log,
        )
        return SampleScenarioResult(
            scenario=scenario_name,
            batch_id=batch_id,
            run_id=run_id,
            stage1_validation=stage1_results,
            stage2_validation=stage2_reports,
            quality_gate_report=gate_report,
            b01_result=None,
            b01_quarantine_records=(),
            stage3_loaded_files=(),
            stage3_failures={},
            stage3_skipped=True,
            succeeded=False,
            stage2_b01_error=f"{type(exc).__name__}: {exc}",
            error_summary=f"Stage 2 B-01 integration failed ({type(exc).__name__}): {exc}",
        )

    b01_quarantine_records = (
        tuple(pq.read_table(b01_result.quarantine_path).to_pylist())
        if b01_result.quarantine_path and b01_result.quarantine_path.exists()
        else ()
    )
    transform_logger.log_transformation(
        "integrated_transactions",
        run_id=run_id,
        batch_id=batch_id,
        input_file=b01_result.input_paths["transactions"],
        output_file=b01_result.integrated_path,
        status="SUCCESS",
        records_read=b01_result.input_transactions,
        records_output=b01_result.integrated_transactions,
        records_rejected=b01_result.quarantined_transactions,
        rules_applied=("B-01",),
        log_path=transform_log,
    )

    # Stage 3: CSV loading for all 3 valid base datasets + integrated_transactions.
    try:
        load_results = load.load_all(
            processed_dir=processed_dir,
            loaded_dir=loaded_dir,
            log_path=load_log,
            load_run_id=run_id,
            transformation_run_id=run_id,
            batch_id=batch_id,
            storage_adapter=storage_adapter,
            quality_gate_report=gate_report,
        )
    except (load.LoadError, load_validation.LoadValidationError, quality_gate.QualityGateRejectedError) as exc:
        return SampleScenarioResult(
            scenario=scenario_name,
            batch_id=batch_id,
            run_id=run_id,
            stage1_validation=stage1_results,
            stage2_validation=stage2_reports,
            quality_gate_report=gate_report,
            b01_result=b01_result,
            b01_quarantine_records=b01_quarantine_records,
            stage3_loaded_files=(),
            stage3_failures={"stage3": str(exc)},
            stage3_skipped=False,
            succeeded=False,
            stage2_b01_error=None,
            error_summary=f"Stage 3 CSV loading failed: {exc}",
        )

    return SampleScenarioResult(
        scenario=scenario_name,
        batch_id=batch_id,
        run_id=run_id,
        stage1_validation=stage1_results,
        stage2_validation=stage2_reports,
        quality_gate_report=gate_report,
        b01_result=b01_result,
        b01_quarantine_records=b01_quarantine_records,
        stage3_loaded_files=tuple(r.output_path for r in load_results),
        stage3_failures={},
        stage3_skipped=False,
        succeeded=True,
        stage2_b01_error=None,
        error_summary=None,
    )


def run_success_scenario(
    *,
    sample_dir: Path = DEFAULT_SAMPLE_DIR,
    staging_dir: Path = DEFAULT_STAGING_DIR,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    log_dir: Path = DEFAULT_LOG_DIR,
    batch_id: str = "sample-success-batch",
    max_failure_rate_percent: float = quality_gate.MAX_FAILURE_RATE_PERCENT,
) -> SampleScenarioResult:
    """Run the successful sample datasets through the 0.5% quality-gated ETL pipeline."""
    scenario_staging = Path(staging_dir) / "success"
    raw_dir = scenario_staging / "raw"
    processed_dir = scenario_staging / "processed"
    quarantine_dir = scenario_staging / "quarantine"
    loaded_dir = Path(output_dir) / "success"

    staged_records: dict[str, list[dict[str, Any]]] = {}
    staged_tables: dict[str, pa.Table] = {}
    for dataset_name, prefix in DATASET_FILE_PREFIX.items():
        csv_path = Path(sample_dir) / f"{prefix}_success.csv"
        _, records, table, _ = stage_csv_to_parquet(csv_path, dataset_name, raw_dir)
        staged_records[dataset_name] = records
        staged_tables[dataset_name] = table

    return run_quality_gated_pipeline(
        scenario_name="success",
        raw_dir=raw_dir,
        processed_dir=processed_dir,
        quarantine_dir=quarantine_dir,
        loaded_dir=loaded_dir,
        log_dir=Path(log_dir),
        batch_id=batch_id,
        staged_records=staged_records,
        staged_tables=staged_tables,
        max_failure_rate_percent=max_failure_rate_percent,
    )


# PRESENTATION: CONTROLLED FAILURE DEMONSTRATION (SAMPLE DATA ONLY — NOT PRODUCTION DB)
# Runs intentionally invalid CSVs in data/sample/*_failed.csv (e.g., missing location,
# non-numeric price, null/duplicate buyer userId, and unmatched TXN-F001/F002/F003) to
# demonstrate Stage 2 quarantine, B-01 exclusion reasons, 0.5% batch rejection, and Stage 3 skip.
# Isolated outputs go to data/sample_staging/failed/quarantine/ (production DB is never touched).
def run_failed_scenario(
    *,
    sample_dir: Path = DEFAULT_SAMPLE_DIR,
    staging_dir: Path = DEFAULT_STAGING_DIR,
    output_dir: Path = DEFAULT_OUTPUT_DIR,
    log_dir: Path = DEFAULT_LOG_DIR,
    batch_id: str = "sample-failed-batch",
    max_failure_rate_percent: float = quality_gate.MAX_FAILURE_RATE_PERCENT,
) -> SampleScenarioResult:
    """Run the failed sample datasets through the 0.5% quality-gated ETL pipeline.

    Because the failed datasets exceed 0.5%, the batch is rejected by the
    quality gate, Stage 3 is skipped completely, and all Stage 2 validation and
    B-01 unmatched transaction quarantine artifacts are preserved.
    """
    scenario_staging = Path(staging_dir) / "failed"
    raw_dir = scenario_staging / "raw"
    processed_dir = scenario_staging / "processed"
    quarantine_dir = scenario_staging / "quarantine"
    b01_raw_dir = scenario_staging / "b01_raw"
    loaded_dir = Path(output_dir) / "failed"

    staged_records: dict[str, list[dict[str, Any]]] = {}
    staged_tables: dict[str, pa.Table] = {}
    for dataset_name, prefix in DATASET_FILE_PREFIX.items():
        csv_path = Path(sample_dir) / f"{prefix}_failed.csv"
        _, records, table, _ = stage_csv_to_parquet(csv_path, dataset_name, raw_dir)
        staged_records[dataset_name] = records
        staged_tables[dataset_name] = table

    # Stage valid reference lookups for B-01 unmatched classification of transactions_failed.csv
    _, _, valid_props_table, _ = stage_csv_to_parquet(
        Path(sample_dir) / "properties_success.csv", "property_listings", b01_raw_dir
    )
    _, _, valid_buyers_table, _ = stage_csv_to_parquet(
        Path(sample_dir) / "buyers_success.csv", "buyer_listings", b01_raw_dir
    )
    stage_csv_to_parquet(
        Path(sample_dir) / "transactions_failed.csv", "transaction_listings", b01_raw_dir
    )

    return run_quality_gated_pipeline(
        scenario_name="failed",
        raw_dir=raw_dir,
        processed_dir=processed_dir,
        quarantine_dir=quarantine_dir,
        loaded_dir=loaded_dir,
        log_dir=Path(log_dir),
        batch_id=batch_id,
        staged_records=staged_records,
        staged_tables=staged_tables,
        reference_lookup_raw_dir=b01_raw_dir,
        reference_lookup_tables={
            "property_listings": valid_props_table,
            "buyer_listings": valid_buyers_table,
        },
        max_failure_rate_percent=max_failure_rate_percent,
    )


def run_threshold_test_suite(
    *,
    dummy_root_dir: Path = DEFAULT_DUMMY_DIR,
    log_dir: Path = DEFAULT_LOG_DIR,
    scenarios: tuple[dummy_threshold_data.ThresholdScenarioSpec, ...] = (
        dummy_threshold_data.REQUIRED_THRESHOLD_SCENARIOS
    ),
    max_failure_rate_percent: float = quality_gate.MAX_FAILURE_RATE_PERCENT,
) -> list[ThresholdScenarioRunResult]:
    """Run all dummy 0.5% threshold scenarios in isolated directories without MongoDB."""
    results: list[ThresholdScenarioRunResult] = []
    dummy_root = Path(dummy_root_dir)
    for spec in scenarios:
        scenario_root = dummy_root / f"scenario_{spec.scenario_id.lower()}"
        raw_dir = scenario_root / "raw"
        processed_dir = scenario_root / "processed"
        quarantine_dir = scenario_root / "quarantine"
        loaded_dir = scenario_root / "loaded"
        scenario_log_dir = Path(log_dir) / "threshold_tests"

        records, tables, _ = dummy_threshold_data.write_dummy_scenario_snapshots(
            spec, raw_dir, timestamp_stamp=dummy_threshold_data.DUMMY_SNAPSHOT_STAMP
        )
        pipeline_result = run_quality_gated_pipeline(
            scenario_name=f"threshold_{spec.scenario_id}",
            raw_dir=raw_dir,
            processed_dir=processed_dir,
            quarantine_dir=quarantine_dir,
            loaded_dir=loaded_dir,
            log_dir=scenario_log_dir,
            batch_id=f"dummy-threshold-{spec.scenario_id.lower()}",
            staged_records=records,
            staged_tables=tables,
            timestamp_stamp=dummy_threshold_data.DUMMY_SNAPSHOT_STAMP,
            max_failure_rate_percent=max_failure_rate_percent,
        )
        matched = (
            pipeline_result.quality_gate_report.batch_decision == spec.expected_decision
            and (
                (spec.expected_decision == "PASS" and not pipeline_result.stage3_skipped and bool(pipeline_result.stage3_loaded_files))
                or (spec.expected_decision == "REJECT" and pipeline_result.stage3_skipped and not pipeline_result.stage3_loaded_files)
            )
        )
        results.append(
            ThresholdScenarioRunResult(
                spec=spec,
                pipeline_result=pipeline_result,
                matched_expectation=matched,
            )
        )
    return results


def print_scenario_summary(result: SampleScenarioResult) -> None:
    """Print an understandable console summary including the quality-gate report."""
    print(f"\n=== Sample ETL Demonstration: {result.scenario.upper()} (batch_id={result.batch_id}) ===")
    print("Stage 1 Validation (MongoDB-free sample check):")
    for dataset_name, checks in result.stage1_validation.items():
        failures = _summarize_stage1_checks(checks)
        if failures:
            print(f"  - {dataset_name}: FAILED ({'; '.join(failures)})")
        else:
            print(f"  - {dataset_name}: PASSED")

    print("Stage 2 Validation & Quarantine:")
    for dataset_name, report in result.stage2_validation.items():
        if report.rejected_count > 0 or report.critical_failures:
            failed_names = ", ".join(c.check_name for c in report.critical_failures)
            print(
                f"  - {dataset_name}: input={report.input_count}, accepted={report.accepted_count}, "
                f"rejected={report.rejected_count}, checks=[{failed_names}], quarantine={report.quarantined_path}"
            )
        else:
            print(
                f"  - {dataset_name}: PASSED (input={report.input_count}, accepted={report.accepted_count}, rejected=0)"
            )

    print()
    print(result.quality_gate_report.format_console_report())
    print()

    if result.b01_result is not None:
        b01 = result.b01_result
        print(
            f"Stage 2 B-01 Integration: input={b01.input_transactions}, "
            f"integrated={b01.integrated_transactions}, quarantined={b01.quarantined_transactions}, "
            f"exclusions={b01.exclusion_counts}"
        )
        if b01.quarantine_path is not None:
            print(f"  B-01 Quarantine File: {b01.quarantine_path}")
        for row in result.b01_quarantine_records:
            print(f"  - Quarantined {row['_id']}: exclusion_reason={row['exclusion_reason']}")
    elif result.stage2_b01_error is not None:
        print(f"Stage 2 B-01 Integration: FAILED ({result.stage2_b01_error})")
    else:
        print("Stage 2 B-01 Integration: SKIPPED (halted by quality gate)")

    print("Stage 3 CSV Loading:")
    if result.stage3_skipped:
        print("  - SKIPPED (batch rejected by 0.5% quality gate)")
    else:
        for path in result.stage3_loaded_files:
            print(f"  - LOADED: {path}")
        for dataset_name, err in result.stage3_failures.items():
            print(f"  - REJECTED ({dataset_name}): {err}")

    if result.error_summary:
        print(f"Scenario Outcome: FAILED — {result.error_summary}")


def print_threshold_test_summary(results: list[ThresholdScenarioRunResult]) -> None:
    """Print detailed quality-gate reports for every dummy threshold scenario."""
    print("\n============================================================")
    print("  DUMMY DATASET 0.5% QUALITY-GATE THRESHOLD DEMONSTRATION")
    print("============================================================")
    for item in results:
        spec = item.spec
        res = item.pipeline_result
        print(f"\n--- Scenario {spec.scenario_id}: {spec.description} ---")
        print(res.quality_gate_report.format_console_report())
        if res.stage3_skipped:
            print("Stage 3 Output Files: NONE (Stage 3 skipped)")
        else:
            print(f"Stage 3 Output Files Loaded: {len(res.stage3_loaded_files)} CSV files")
        status = "MATCHED EXPECTED" if item.matched_expectation else "MISMATCH"
        print(
            f"Verification: expected={spec.expected_decision}, "
            f"actual={res.quality_gate_report.batch_decision} [{status}]"
        )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m src.sample_demo",
        description="Run isolated sample ETL demonstrations or 0.5% dummy threshold tests.",
    )
    parser.add_argument(
        "--scenario",
        choices=("success", "failed", "both"),
        default="both",
        help="Which sample demonstration scenario to execute (default: both).",
    )
    parser.add_argument(
        "--threshold-test",
        action="store_true",
        help="Run the separate dummy-dataset 0.5%% quality-gate threshold scenarios (A-E).",
    )
    parser.add_argument("--sample-dir", type=Path, default=DEFAULT_SAMPLE_DIR)
    parser.add_argument("--staging-dir", type=Path, default=DEFAULT_STAGING_DIR)
    parser.add_argument("--output-dir", type=Path, default=DEFAULT_OUTPUT_DIR)
    parser.add_argument("--log-dir", type=Path, default=DEFAULT_LOG_DIR)
    parser.add_argument("--dummy-dir", type=Path, default=DEFAULT_DUMMY_DIR)
    parser.add_argument("--batch-id", default=None)
    args = parser.parse_args(argv)

    exit_code = 0
    try:
        if args.threshold_test:
            threshold_results = run_threshold_test_suite(
                dummy_root_dir=args.dummy_dir,
                log_dir=args.log_dir,
            )
            print_threshold_test_summary(threshold_results)
            return 0 if all(item.matched_expectation for item in threshold_results) else 1

        if args.scenario in ("success", "both"):
            res = run_success_scenario(
                sample_dir=args.sample_dir,
                staging_dir=args.staging_dir,
                output_dir=args.output_dir,
                log_dir=args.log_dir,
                batch_id=args.batch_id or "sample-success-batch",
            )
            print_scenario_summary(res)
            if not res.succeeded:
                exit_code = 1

        if args.scenario in ("failed", "both"):
            res = run_failed_scenario(
                sample_dir=args.sample_dir,
                staging_dir=args.staging_dir,
                output_dir=args.output_dir,
                log_dir=args.log_dir,
                batch_id=args.batch_id or "sample-failed-batch",
            )
            print_scenario_summary(res)
            if args.scenario == "failed" and not res.succeeded:
                exit_code = 1
    except (
        FileNotFoundError,
        ValueError,
        OSError,
        transform.TransformationError,
        transform_business.BusinessTransformationError,
        load.LoadError,
        load_validation.LoadValidationError,
        quality_gate.QualityGateRejectedError,
    ) as exc:
        print(f"Sample demonstration failed ({type(exc).__name__}): {exc}", file=sys.stderr)
        return 1

    return exit_code


if __name__ == "__main__":
    raise SystemExit(main())
