"""Validation, record identification, and CSV verification for Stage 3 loading.

This module validates Stage 2 processed Parquet datasets before CSV export,
identifies existing and new records when a target CSV already exists, and
verifies exported CSV files against the input Arrow table contract.
"""

from __future__ import annotations

import csv
import math
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable

import pyarrow as pa
import pyarrow.parquet as pq

BASE_DATASETS: tuple[str, ...] = (
    "property_listings",
    "buyer_listings",
    "transaction_listings",
)
INTEGRATED_DATASET = "integrated_transactions"
SUPPORTED_DATASETS: tuple[str, ...] = BASE_DATASETS + (INTEGRATED_DATASET,)

RULE_DATASET_SUPPORTED = "L-DATASET-001"
RULE_INPUT_PARQUET = "L-INPUT-001"
RULE_SCHEMA_CONFORMANCE = "L-SCHEMA-001"
RULE_REQUIRED_IDENTIFIER = "L-REQ-001"
RULE_PRIMARY_KEY = "L-PK-001"
RULE_UNIQUE_REFERENCE_KEY = "L-UNIQUE-001"
RULE_REFERENTIAL_INTEGRITY = "L-REF-001"
RULE_EXISTING_RECORDS = "L-EXIST-001"
RULE_RECORD_RECONCILIATION = "L-REC-001"
RULE_CSV_HEADER_ORDER = "L-CSV-001"
RULE_CSV_VALUE_FIDELITY = "L-VAL-001"

PROPERTY_LISTINGS_FIELDS: tuple[tuple[str, pa.DataType], ...] = (
    ("_id", pa.string()),
    ("name", pa.string()),
    ("owner", pa.string()),
    ("location", pa.string()),
    ("type", pa.string()),
    ("price", pa.int64()),
    ("status", pa.string()),
    ("lat", pa.float64()),
    ("lng", pa.float64()),
    ("lotSize", pa.int64()),
    ("documents", pa.string()),
    ("createdAt", pa.timestamp("us")),
    ("updatedAt", pa.timestamp("us")),
    ("__v", pa.int64()),
    ("images", pa.string()),
    ("pricePerSqm", pa.int64()),
    ("size", pa.int64()),
)

BUYER_LISTINGS_FIELDS: tuple[tuple[str, pa.DataType], ...] = (
    ("_id", pa.string()),
    ("userId", pa.string()),
    ("__v", pa.int64()),
    ("budgetMax", pa.int64()),
    ("budgetMin", pa.int64()),
    ("createdAt", pa.timestamp("us")),
    ("intendedUse", pa.string()),
    ("landType", pa.string()),
    ("location", pa.string()),
    ("minLotSize", pa.int64()),
    ("updatedAt", pa.timestamp("us")),
)

TRANSACTION_LISTINGS_FIELDS: tuple[tuple[str, pa.DataType], ...] = (
    ("_id", pa.string()),
    ("buyerId", pa.string()),
    ("propertyId", pa.string()),
    ("amount", pa.float64()),
    ("status", pa.string()),
    ("notes", pa.string()),
    ("createdBy", pa.string()),
    ("completedAt", pa.timestamp("us")),
    ("createdAt", pa.timestamp("us")),
    ("updatedAt", pa.timestamp("us")),
    ("__v", pa.int64()),
)

INTEGRATED_BUYER_FIELDS: tuple[tuple[str, pa.DataType], ...] = (
    ("buyer_userId", pa.string()),
    ("buyer_budgetMin", pa.int64()),
    ("buyer_budgetMax", pa.int64()),
    ("buyer_intendedUse", pa.string()),
    ("buyer_landType", pa.string()),
    ("buyer_location", pa.string()),
    ("buyer_minLotSize", pa.int64()),
)

INTEGRATED_PROPERTY_FIELDS: tuple[tuple[str, pa.DataType], ...] = (
    ("property_name", pa.string()),
    ("property_owner", pa.string()),
    ("property_location", pa.string()),
    ("property_type", pa.string()),
    ("property_price", pa.int64()),
    ("property_status", pa.string()),
    ("property_lat", pa.float64()),
    ("property_lng", pa.float64()),
    ("property_lotSize", pa.int64()),
    ("property_pricePerSqm", pa.int64()),
    ("property_size", pa.int64()),
)

INTEGRATED_TRANSACTIONS_FIELDS: tuple[tuple[str, pa.DataType], ...] = (
    TRANSACTION_LISTINGS_FIELDS + INTEGRATED_BUYER_FIELDS + INTEGRATED_PROPERTY_FIELDS
)

STAGE2_SCHEMAS: dict[str, pa.Schema] = {
    "property_listings": pa.schema(PROPERTY_LISTINGS_FIELDS),
    "buyer_listings": pa.schema(BUYER_LISTINGS_FIELDS),
    "transaction_listings": pa.schema(TRANSACTION_LISTINGS_FIELDS),
    "integrated_transactions": pa.schema(INTEGRATED_TRANSACTIONS_FIELDS),
}

STAGE2_FIELD_TYPES: dict[str, dict[str, pa.DataType]] = {
    dataset: {field.name: field.type for field in schema}
    for dataset, schema in STAGE2_SCHEMAS.items()
}

REQUIRED_IDENTIFIER_COLUMNS: dict[str, tuple[str, ...]] = {
    "property_listings": ("_id",),
    "buyer_listings": ("_id", "userId"),
    "transaction_listings": ("_id", "buyerId", "propertyId"),
    "integrated_transactions": ("_id", "buyerId", "propertyId", "buyer_userId"),
}

PRIMARY_KEY_COLUMNS: dict[str, str] = {
    "property_listings": "_id",
    "buyer_listings": "_id",
    "transaction_listings": "_id",
    "integrated_transactions": "_id",
}

UNIQUE_KEY_COLUMNS: dict[str, tuple[str, ...]] = {
    "property_listings": ("_id",),
    "buyer_listings": ("_id", "userId"),
    "transaction_listings": ("_id",),
    "integrated_transactions": ("_id",),
}


class LoadValidationError(RuntimeError):
    """Raised when a Stage 3 load validation check fails critically."""


@dataclass(frozen=True)
class LoadCheckResult:
    rule_id: str
    check_name: str
    dataset: str
    target: str
    purpose: str
    passed: bool
    affected_count: int
    severity: str  # "Critical" or "Non-critical"
    details: str = ""


@dataclass(frozen=True)
class LoadValidationReport:
    dataset: str
    input_count: int
    accepted_count: int
    rejected_count: int
    checks: tuple[LoadCheckResult, ...]

    @property
    def critical_failures(self) -> tuple[LoadCheckResult, ...]:
        return tuple(
            check
            for check in self.checks
            if check.severity == "Critical" and not check.passed
        )

    @property
    def passed(self) -> bool:
        return not self.critical_failures


@dataclass(frozen=True)
class ExistingRecordsReport:
    dataset: str
    csv_path: Path | None
    record_count: int
    key_column: str
    valid: bool
    checks: tuple[LoadCheckResult, ...]
    records: tuple[dict[str, str], ...]


@dataclass(frozen=True)
class RecordComparisonResult:
    dataset: str
    key_column: str
    existing_keys: tuple[str, ...]
    incoming_keys: tuple[str, ...]
    new_keys: tuple[str, ...]
    matching_keys: tuple[str, ...]
    absent_existing_keys: tuple[str, ...]
    unchanged_keys: tuple[str, ...]
    updated_keys: tuple[str, ...]
    new_records: tuple[dict[str, Any], ...]
    matching_records: tuple[dict[str, Any], ...]
    absent_existing_records: tuple[dict[str, str], ...]

    @property
    def existing_count(self) -> int:
        return len(self.existing_keys)

    @property
    def incoming_count(self) -> int:
        return len(self.incoming_keys)

    @property
    def new_count(self) -> int:
        return len(self.new_keys)

    @property
    def matching_count(self) -> int:
        return len(self.matching_keys)

    @property
    def absent_existing_count(self) -> int:
        return len(self.absent_existing_keys)


def _check(
    rule_id: str,
    check_name: str,
    dataset: str,
    target: str,
    purpose: str,
    passed: bool,
    affected_count: int,
    severity: str,
    details: str = "",
) -> LoadCheckResult:
    if severity not in {"Critical", "Non-critical"}:
        raise ValueError(f"Unsupported severity: {severity!r}")
    return LoadCheckResult(
        rule_id=rule_id,
        check_name=check_name,
        dataset=dataset,
        target=target,
        purpose=purpose,
        passed=passed,
        affected_count=affected_count,
        severity=severity,
        details=details,
    )


def ensure_supported_dataset(dataset_name: str) -> LoadCheckResult:
    """Verify that ``dataset_name`` is a supported Stage 2 -> Stage 3 dataset."""
    supported = dataset_name in SUPPORTED_DATASETS
    if not supported:
        raise LoadValidationError(
            f"Unsupported dataset {dataset_name!r}. Supported datasets: {', '.join(SUPPORTED_DATASETS)}."
        )
    return _check(
        RULE_DATASET_SUPPORTED,
        "supported_dataset",
        dataset_name,
        dataset_name,
        "Dataset name must belong to the approved Stage 2 handover contract.",
        True,
        0,
        "Critical",
    )


def read_and_validate_parquet_input(
    input_path: Path, dataset_name: str
) -> tuple[pa.Table, LoadCheckResult]:
    """Verify that the input Parquet file exists, is readable, and is valid Parquet."""
    ensure_supported_dataset(dataset_name)
    path = Path(input_path)
    if not path.exists():
        raise FileNotFoundError(
            f"Stage 2 Parquet input for {dataset_name!r} was not found at {path}."
        )
    if not path.is_file():
        raise LoadValidationError(
            f"Stage 2 Parquet input path for {dataset_name!r} is not a file: {path}."
        )
    try:
        table = pq.read_table(path)
    except (OSError, pa.ArrowException, ValueError) as exc:
        raise LoadValidationError(
            f"Invalid or unreadable Stage 2 Parquet file for {dataset_name!r} at {path}: {exc}"
        ) from exc

    check = _check(
        RULE_INPUT_PARQUET,
        "input_parquet_readable",
        dataset_name,
        str(path),
        "Stage 2 input file must exist and be a valid, readable Apache Parquet file.",
        True,
        0,
        "Critical",
    )
    return table, check


def validate_schema_contract(
    table: pa.Table,
    dataset_name: str,
    *,
    expected_schema: pa.Schema | None = None,
    require_all_contract_columns: bool = False,
) -> tuple[LoadCheckResult, LoadCheckResult]:
    """Validate table schema and required identifier columns against Stage 2 contracts."""
    ensure_supported_dataset(dataset_name)
    required_ids = REQUIRED_IDENTIFIER_COLUMNS[dataset_name]
    actual_names = tuple(table.column_names)
    missing_ids = [col for col in required_ids if col not in actual_names]
    req_check = _check(
        RULE_REQUIRED_IDENTIFIER,
        "required_identifier_columns",
        dataset_name,
        ",".join(required_ids),
        "Required identifier columns defined by the Stage 2 contract must be present.",
        not missing_ids,
        len(missing_ids),
        "Critical",
        f"missing required identifier columns: {missing_ids}" if missing_ids else "",
    )

    contract_schema = expected_schema or STAGE2_SCHEMAS[dataset_name]
    contract_types = {field.name: field.type for field in contract_schema}
    contract_order = [field.name for field in contract_schema]

    if dataset_name == INTEGRATED_DATASET or expected_schema is not None or require_all_contract_columns:
        schema_matches = table.schema == contract_schema
        details: list[str] = []
        if not schema_matches:
            missing_cols = [c for c in contract_order if c not in actual_names]
            unexpected_cols = [c for c in actual_names if c not in contract_types]
            type_mismatches = [
                f"{name}: expected {contract_types[name]}, got {table.schema.field(name).type}"
                for name in actual_names
                if name in contract_types and table.schema.field(name).type != contract_types[name]
            ]
            if missing_cols:
                details.append(f"missing columns={missing_cols}")
            if unexpected_cols:
                details.append(f"unexpected columns={unexpected_cols}")
            if type_mismatches:
                details.append(f"type mismatches={type_mismatches}")
            if not details and list(actual_names) != contract_order:
                details.append(
                    f"column order mismatch: expected {contract_order}, got {list(actual_names)}"
                )
        schema_check = _check(
            RULE_SCHEMA_CONFORMANCE,
            "schema_contract_conformance",
            dataset_name,
            "schema",
            "Input schema must conform to the Stage 2 data contract.",
            schema_matches,
            0 if schema_matches else max(1, len(details)),
            "Critical",
            "; ".join(details),
        )
        return req_check, schema_check

    # For the three base datasets, validate that every column belongs to the
    # documented Stage 2 schema, has the exact documented physical type, and
    # preserves relative contract column ordering.
    unexpected_cols = [name for name in actual_names if name not in contract_types]
    type_mismatches = [
        f"{name}: expected {contract_types[name]}, got {table.schema.field(name).type}"
        for name in actual_names
        if name in contract_types and table.schema.field(name).type != contract_types[name]
    ]
    known_in_actual = [name for name in actual_names if name in contract_types]
    expected_relative_order = [name for name in contract_order if name in contract_types and name in actual_names]
    order_mismatch = known_in_actual != expected_relative_order

    details = []
    if missing_ids:
        details.append(f"missing required identifiers={missing_ids}")
    if unexpected_cols:
        details.append(f"unexpected columns={unexpected_cols}")
    if type_mismatches:
        details.append(f"type mismatches={type_mismatches}")
    if order_mismatch:
        details.append(
            f"column order mismatch: expected {expected_relative_order}, got {known_in_actual}"
        )

    passed = not (missing_ids or unexpected_cols or type_mismatches or order_mismatch)
    affected = len(missing_ids) + len(unexpected_cols) + len(type_mismatches) + (1 if order_mismatch else 0)
    schema_check = _check(
        RULE_SCHEMA_CONFORMANCE,
        "schema_contract_conformance",
        dataset_name,
        "schema",
        "Columns and physical data types must match the Stage 2 data contract.",
        passed,
        affected,
        "Critical",
        "; ".join(details),
    )
    return req_check, schema_check


def _is_missing_identifier(value: Any) -> bool:
    return value is None or (isinstance(value, str) and value.strip() == "")


def validate_identifier_integrity(
    table: pa.Table, dataset_name: str
) -> tuple[LoadCheckResult, ...]:
    """Validate primary keys, unique reference keys, and required foreign-key fields."""
    ensure_supported_dataset(dataset_name)
    rows = table.to_pylist()
    checks: list[LoadCheckResult] = []
    pk_col = PRIMARY_KEY_COLUMNS[dataset_name]

    if pk_col not in table.column_names:
        checks.append(
            _check(
                RULE_PRIMARY_KEY,
                "primary_key_uniqueness",
                dataset_name,
                pk_col,
                "Primary key column must be present, non-null, and unique.",
                False,
                max(1, len(rows)),
                "Critical",
                f"missing primary key column: {pk_col}",
            )
        )
        return tuple(checks)

    seen_pk: set[Any] = set()
    missing_pk = 0
    duplicate_pk = 0
    for row in rows:
        val = row.get(pk_col)
        if _is_missing_identifier(val):
            missing_pk += 1
        elif val in seen_pk:
            duplicate_pk += 1
        else:
            seen_pk.add(val)

    pk_affected = missing_pk + duplicate_pk
    pk_details = []
    if missing_pk:
        pk_details.append(f"null/empty {pk_col}={missing_pk}")
    if duplicate_pk:
        pk_details.append(f"duplicate {pk_col}={duplicate_pk}")
    checks.append(
        _check(
            RULE_PRIMARY_KEY,
            "primary_key_uniqueness",
            dataset_name,
            pk_col,
            "Each record must have a non-null, unique primary identifier.",
            pk_affected == 0,
            pk_affected,
            "Critical",
            "; ".join(pk_details),
        )
    )

    # Check additional unique reference keys (e.g., buyer_listings.userId).
    for unique_col in UNIQUE_KEY_COLUMNS[dataset_name]:
        if unique_col == pk_col:
            continue
        if unique_col not in table.column_names:
            checks.append(
                _check(
                    RULE_UNIQUE_REFERENCE_KEY,
                    f"unique_reference_key_{unique_col}",
                    dataset_name,
                    unique_col,
                    f"Reference key {unique_col} must be present, non-null, and unique.",
                    False,
                    max(1, len(rows)),
                    "Critical",
                    f"missing unique reference key column: {unique_col}",
                )
            )
            continue
        seen_ref: set[Any] = set()
        missing_ref = 0
        duplicate_ref = 0
        for row in rows:
            val = row.get(unique_col)
            if _is_missing_identifier(val):
                missing_ref += 1
            elif val in seen_ref:
                duplicate_ref += 1
            else:
                seen_ref.add(val)
        ref_affected = missing_ref + duplicate_ref
        ref_details = []
        if missing_ref:
            ref_details.append(f"null/empty {unique_col}={missing_ref}")
        if duplicate_ref:
            ref_details.append(f"duplicate {unique_col}={duplicate_ref}")
        checks.append(
            _check(
                RULE_UNIQUE_REFERENCE_KEY,
                f"unique_reference_key_{unique_col}",
                dataset_name,
                unique_col,
                f"Foreign-key reference column {unique_col} must be non-null and unique.",
                ref_affected == 0,
                ref_affected,
                "Critical",
                "; ".join(ref_details),
            )
        )

    # Check required non-null foreign key identifier columns on transaction tables.
    non_pk_required = [
        col
        for col in REQUIRED_IDENTIFIER_COLUMNS[dataset_name]
        if col not in UNIQUE_KEY_COLUMNS[dataset_name]
    ]
    if non_pk_required:
        missing_fk_counts: dict[str, int] = {}
        affected_rows = 0
        for row in rows:
            row_missing = False
            for col in non_pk_required:
                if col not in table.column_names or _is_missing_identifier(row.get(col)):
                    missing_fk_counts[col] = missing_fk_counts.get(col, 0) + 1
                    row_missing = True
            if row_missing:
                affected_rows += 1
        # For integrated_transactions, also verify B-01 inner-join consistency: buyerId == buyer_userId.
        mismatch_buyer_join = 0
        if (
            dataset_name == INTEGRATED_DATASET
            and "buyerId" in table.column_names
            and "buyer_userId" in table.column_names
        ):
            for row in rows:
                b_id = row.get("buyerId")
                b_uid = row.get("buyer_userId")
                if not _is_missing_identifier(b_id) and not _is_missing_identifier(b_uid) and b_id != b_uid:
                    mismatch_buyer_join += 1
        total_affected = affected_rows + mismatch_buyer_join
        fk_details = []
        if missing_fk_counts:
            fk_details.append(f"null/empty required identifiers={missing_fk_counts}")
        if mismatch_buyer_join:
            fk_details.append(f"buyerId != buyer_userId rows={mismatch_buyer_join}")
        checks.append(
            _check(
                RULE_REQUIRED_IDENTIFIER,
                "required_identifier_values",
                dataset_name,
                ",".join(non_pk_required),
                "Required relationship identifier values must be non-null.",
                total_affected == 0,
                total_affected,
                "Critical",
                "; ".join(fk_details),
            )
        )

    return tuple(checks)


def validate_referential_integrity(
    table: pa.Table,
    dataset_name: str,
    reference_tables: dict[str, pa.Table] | None = None,
) -> tuple[LoadCheckResult, ...]:
    """Validate foreign-key relationships when reference datasets are available."""
    ensure_supported_dataset(dataset_name)
    if dataset_name not in {"transaction_listings", INTEGRATED_DATASET}:
        return ()

    reference_tables = reference_tables or {}
    rows = table.to_pylist()
    checks: list[LoadCheckResult] = []
    relationships = (
        ("propertyId", "property_listings", "_id"),
        ("buyerId", "buyer_listings", "userId"),
    )

    for child_field, parent_dataset, parent_field in relationships:
        target = f"{child_field} -> {parent_dataset}.{parent_field}"
        parent_table = reference_tables.get(parent_dataset)
        if parent_table is None:
            checks.append(
                _check(
                    RULE_REFERENTIAL_INTEGRITY,
                    f"referential_integrity_{child_field}",
                    dataset_name,
                    target,
                    "Check foreign-key relationship when the reference dataset is available.",
                    True,
                    0,
                    "Non-critical",
                    f"SKIPPED: reference dataset {parent_dataset!r} not available in current scope",
                )
            )
            continue

        if parent_field not in parent_table.column_names or child_field not in table.column_names:
            checks.append(
                _check(
                    RULE_REFERENTIAL_INTEGRITY,
                    f"referential_integrity_{child_field}",
                    dataset_name,
                    target,
                    "Reference and child columns must exist to verify referential integrity.",
                    False,
                    max(1, len(rows)),
                    "Critical",
                    f"missing column for relationship {target}",
                )
            )
            continue

        parent_keys = {
            row.get(parent_field)
            for row in parent_table.to_pylist()
            if not _is_missing_identifier(row.get(parent_field))
        }
        unmatched = 0
        for row in rows:
            val = row.get(child_field)
            if _is_missing_identifier(val) or val not in parent_keys:
                unmatched += 1

        checks.append(
            _check(
                RULE_REFERENTIAL_INTEGRITY,
                f"referential_integrity_{child_field}",
                dataset_name,
                target,
                "Every child foreign key must match an existing parent identifier.",
                unmatched == 0,
                unmatched,
                "Critical",
                f"unmatched {child_field} count={unmatched}" if unmatched else "",
            )
        )

    return tuple(checks)


def validate_table_for_loading(
    table: pa.Table,
    dataset_name: str,
    *,
    reference_tables: dict[str, pa.Table] | None = None,
    expected_schema: pa.Schema | None = None,
    require_all_contract_columns: bool = False,
) -> LoadValidationReport:
    """Run all pre-load validation checks on a Stage 2 Parquet table."""
    dataset_check = ensure_supported_dataset(dataset_name)
    req_check, schema_check = validate_schema_contract(
        table,
        dataset_name,
        expected_schema=expected_schema,
        require_all_contract_columns=require_all_contract_columns,
    )
    id_checks = validate_identifier_integrity(table, dataset_name)
    ref_checks = validate_referential_integrity(table, dataset_name, reference_tables)

    all_checks = (dataset_check, req_check, schema_check) + id_checks + ref_checks
    critical_failed = any(c.severity == "Critical" and not c.passed for c in all_checks)
    input_rows = table.num_rows
    accepted_rows = 0 if critical_failed else input_rows
    rejected_rows = input_rows if critical_failed else 0
    return LoadValidationReport(
        dataset=dataset_name,
        input_count=input_rows,
        accepted_count=accepted_rows,
        rejected_count=rejected_rows,
        checks=all_checks,
    )


def format_csv_value(value: Any) -> str:
    """Serialize a single Python/Arrow value into its deterministic CSV string form."""
    if value is None:
        return ""
    if isinstance(value, float) and math.isnan(value):
        return ""
    if isinstance(value, datetime):
        return value.isoformat()
    return str(value)


def parse_csv_value(cell: str, field_type: pa.DataType, original_was_empty_string: bool = False) -> Any:
    """Parse a CSV string cell back into a typed Python value using the Arrow field type."""
    if cell == "":
        if pa.types.is_string(field_type) and original_was_empty_string:
            return ""
        return None
    if pa.types.is_string(field_type):
        return cell
    if pa.types.is_integer(field_type):
        return int(cell)
    if pa.types.is_floating(field_type):
        return float(cell)
    if pa.types.is_timestamp(field_type):
        return datetime.fromisoformat(cell)
    if pa.types.is_boolean(field_type):
        if cell in {"True", "true", "1"}:
            return True
        if cell in {"False", "false", "0"}:
            return False
        raise ValueError(f"Invalid boolean CSV value: {cell!r}")
    return cell


def _values_equal(expected: Any, actual: Any, field_type: pa.DataType) -> bool:
    if expected is None and actual is None:
        return True
    if isinstance(expected, float) and math.isnan(expected) and actual is None:
        return True
    if expected is None or actual is None:
        return False
    if pa.types.is_floating(field_type):
        return math.isclose(float(expected), float(actual), rel_tol=1e-9, abs_tol=1e-12)
    return expected == actual


def verify_exported_csv(
    csv_path: Path,
    source_table: pa.Table,
    dataset_name: str,
) -> LoadValidationReport:
    """Read back a written CSV file and verify headers, row count, and typed values."""
    ensure_supported_dataset(dataset_name)
    path = Path(csv_path)
    if not path.exists() or not path.is_file():
        raise LoadValidationError(f"Exported CSV file does not exist: {path}")

    with path.open("r", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        try:
            header = next(reader)
        except StopIteration as exc:
            raise LoadValidationError(f"Exported CSV file {path} is empty (missing header row).") from exc
        csv_rows = list(reader)

    expected_columns = list(source_table.column_names)
    header_matches = header == expected_columns
    header_check = _check(
        RULE_CSV_HEADER_ORDER,
        "csv_header_and_column_order",
        dataset_name,
        str(path),
        "Exported CSV headers and column order must exactly match the input schema.",
        header_matches,
        0 if header_matches else 1,
        "Critical",
        "" if header_matches else f"expected header {expected_columns}, got {header}",
    )

    input_count = source_table.num_rows
    exported_count = len(csv_rows)
    count_matches = input_count == exported_count
    reconcile_check = _check(
        RULE_RECORD_RECONCILIATION,
        "record_count_reconciliation",
        dataset_name,
        str(path),
        "Exported CSV record count must reconcile with Stage 2 input record count.",
        count_matches,
        abs(input_count - exported_count),
        "Critical",
        "" if count_matches else f"input_rows={input_count}, exported_rows={exported_count}",
    )

    value_mismatches = 0
    mismatch_detail = ""
    if header_matches and count_matches:
        source_rows = source_table.to_pylist()
        field_types = [source_table.schema.field(name).type for name in expected_columns]
        for row_idx, (source_row, csv_row) in enumerate(zip(source_rows, csv_rows)):
            if len(csv_row) != len(expected_columns):
                value_mismatches += 1
                if not mismatch_detail:
                    mismatch_detail = (
                        f"row {row_idx} column count mismatch: expected {len(expected_columns)}, got {len(csv_row)}"
                    )
                continue
            for col_name, field_type, cell in zip(expected_columns, field_types, csv_row):
                expected_val = source_row.get(col_name)
                try:
                    parsed_val = parse_csv_value(
                        cell,
                        field_type,
                        original_was_empty_string=(expected_val == ""),
                    )
                except (ValueError, TypeError) as exc:
                    value_mismatches += 1
                    if not mismatch_detail:
                        mismatch_detail = (
                            f"row {row_idx} column {col_name!r} failed type conversion ({cell!r}): {exc}"
                        )
                    continue
                if not _values_equal(expected_val, parsed_val, field_type):
                    value_mismatches += 1
                    if not mismatch_detail:
                        mismatch_detail = (
                            f"row {row_idx} column {col_name!r} mismatch: expected {expected_val!r}, got {parsed_val!r}"
                        )
    else:
        value_mismatches = max(1, abs(input_count - exported_count))
        mismatch_detail = "skipped value comparison due to header or row-count mismatch"

    value_check = _check(
        RULE_CSV_VALUE_FIDELITY,
        "csv_value_verification",
        dataset_name,
        str(path),
        "Exported CSV values must match the Stage 2 input values after typed deserialization.",
        value_mismatches == 0,
        value_mismatches,
        "Critical",
        mismatch_detail,
    )

    checks = (header_check, reconcile_check, value_check)
    failed = any(not c.passed for c in checks)
    return LoadValidationReport(
        dataset=dataset_name,
        input_count=input_count,
        accepted_count=0 if failed else exported_count,
        rejected_count=input_count if failed else 0,
        checks=checks,
    )


def _load_existing_csv_rows(
    existing_source: Path | str | Iterable[dict[str, Any]],
) -> tuple[Path | None, list[str], list[dict[str, str]]]:
    if isinstance(existing_source, (Path, str)):
        path = Path(existing_source)
        if not path.exists():
            return path, [], []
        if not path.is_file():
            raise LoadValidationError(f"Existing CSV path is not a file: {path}")
        try:
            with path.open("r", encoding="utf-8", newline="") as handle:
                reader = csv.DictReader(handle)
                if reader.fieldnames is None:
                    raise LoadValidationError(f"Existing CSV file has no header row: {path}")
                fieldnames = list(reader.fieldnames)
                rows = [dict(row) for row in reader]
        except OSError as exc:
            raise LoadValidationError(f"Could not read existing CSV file {path}: {exc}") from exc
        return path, fieldnames, rows

    materialized = [
        {str(k): format_csv_value(v) for k, v in dict(item).items()}
        for item in existing_source
    ]
    fieldnames = list(materialized[0].keys()) if materialized else []
    return None, fieldnames, materialized


def validate_existing_records(
    existing_source: Path | str | Iterable[dict[str, Any]],
    dataset_name: str,
    *,
    key_column: str | None = None,
) -> ExistingRecordsReport:
    """Validate existing CSV records for key presence, non-null keys, and uniqueness."""
    ensure_supported_dataset(dataset_name)
    pk_col = key_column or PRIMARY_KEY_COLUMNS[dataset_name]
    csv_path, fieldnames, rows = _load_existing_csv_rows(existing_source)

    if csv_path is not None and not csv_path.exists():
        check = _check(
            RULE_EXISTING_RECORDS,
            "existing_records_validation",
            dataset_name,
            str(csv_path),
            "Validate existing target CSV records when an output file already exists.",
            True,
            0,
            "Non-critical",
            "no existing CSV output present",
        )
        return ExistingRecordsReport(dataset_name, csv_path, 0, pk_col, True, (check,), ())

    if fieldnames and pk_col not in fieldnames:
        check = _check(
            RULE_EXISTING_RECORDS,
            "existing_records_validation",
            dataset_name,
            pk_col,
            "Existing target CSV must contain the dataset primary identifier column.",
            False,
            max(1, len(rows)),
            "Critical",
            f"existing CSV is missing key column {pk_col!r}",
        )
        return ExistingRecordsReport(dataset_name, csv_path, len(rows), pk_col, False, (check,), tuple(rows))

    seen_keys: set[str] = set()
    missing_keys = 0
    duplicate_keys = 0
    for row in rows:
        key_val = row.get(pk_col, "")
        if _is_missing_identifier(key_val):
            missing_keys += 1
        elif key_val in seen_keys:
            duplicate_keys += 1
        else:
            seen_keys.add(str(key_val))

    # For buyer_listings, also check userId uniqueness if present in existing records.
    duplicate_ref = 0
    missing_ref = 0
    if dataset_name == "buyer_listings" and pk_col != "userId" and ("userId" in fieldnames or any("userId" in r for r in rows)):
        seen_ref: set[str] = set()
        for row in rows:
            ref_val = row.get("userId", "")
            if _is_missing_identifier(ref_val):
                missing_ref += 1
            elif ref_val in seen_ref:
                duplicate_ref += 1
            else:
                seen_ref.add(str(ref_val))

    affected = missing_keys + duplicate_keys + missing_ref + duplicate_ref
    details: list[str] = []
    if missing_keys:
        details.append(f"missing {pk_col}={missing_keys}")
    if duplicate_keys:
        details.append(f"duplicate {pk_col}={duplicate_keys}")
    if missing_ref:
        details.append(f"missing userId={missing_ref}")
    if duplicate_ref:
        details.append(f"duplicate userId={duplicate_ref}")

    check = _check(
        RULE_EXISTING_RECORDS,
        "existing_records_validation",
        dataset_name,
        pk_col,
        "Existing CSV records must have non-null, unique identifier keys.",
        affected == 0,
        affected,
        "Critical",
        "; ".join(details),
    )
    return ExistingRecordsReport(
        dataset=dataset_name,
        csv_path=csv_path,
        record_count=len(rows),
        key_column=pk_col,
        valid=(affected == 0),
        checks=(check,),
        records=tuple(rows),
    )


def identify_records(
    incoming_source: pa.Table | Iterable[dict[str, Any]],
    existing_source: Path | str | Iterable[dict[str, Any]] | None,
    dataset_name: str,
    *,
    key_column: str | None = None,
) -> RecordComparisonResult:
    """Compare incoming records against an existing CSV dataset by contract identifier key.

    Distinguishes new records (keys not present in existing CSV) from matching
    records (keys already present in existing CSV, split into unchanged and
    updated) and existing records absent from the incoming snapshot.
    """
    ensure_supported_dataset(dataset_name)
    pk_col = key_column or PRIMARY_KEY_COLUMNS[dataset_name]

    if isinstance(incoming_source, pa.Table):
        incoming_rows = incoming_source.to_pylist()
    else:
        incoming_rows = [dict(row) for row in incoming_source]

    if existing_source is None:
        existing_report = ExistingRecordsReport(dataset_name, None, 0, pk_col, True, (), ())
    else:
        existing_report = validate_existing_records(
            existing_source, dataset_name, key_column=pk_col
        )
        if not existing_report.valid:
            failure_details = "; ".join(c.details for c in existing_report.checks if c.details)
            raise LoadValidationError(
                f"Existing records in {dataset_name!r} failed validation: {failure_details}"
            )

    existing_by_key: dict[str, dict[str, str]] = {}
    existing_keys_order: list[str] = []
    for row in existing_report.records:
        key_val = str(row[pk_col])
        existing_by_key[key_val] = row
        existing_keys_order.append(key_val)

    incoming_keys_order: list[str] = []
    seen_incoming: set[str] = set()
    new_keys: list[str] = []
    matching_keys: list[str] = []
    unchanged_keys: list[str] = []
    updated_keys: list[str] = []
    new_records: list[dict[str, Any]] = []
    matching_records: list[dict[str, Any]] = []

    for row in incoming_rows:
        raw_key = row.get(pk_col)
        if _is_missing_identifier(raw_key):
            raise LoadValidationError(
                f"Incoming record in {dataset_name!r} is missing primary identifier {pk_col!r}."
            )
        key_val = str(raw_key)
        if key_val in seen_incoming:
            raise LoadValidationError(
                f"Incoming records in {dataset_name!r} contain duplicate identifier {pk_col}={key_val!r}."
            )
        seen_incoming.add(key_val)
        incoming_keys_order.append(key_val)

        if key_val not in existing_by_key:
            new_keys.append(key_val)
            new_records.append(row)
        else:
            matching_keys.append(key_val)
            matching_records.append(row)
            existing_formatted = existing_by_key[key_val]
            incoming_formatted = {str(k): format_csv_value(v) for k, v in row.items()}
            if incoming_formatted == existing_formatted:
                unchanged_keys.append(key_val)
            else:
                updated_keys.append(key_val)

    absent_existing_keys = [k for k in existing_keys_order if k not in seen_incoming]
    absent_existing_records = [existing_by_key[k] for k in absent_existing_keys]

    return RecordComparisonResult(
        dataset=dataset_name,
        key_column=pk_col,
        existing_keys=tuple(existing_keys_order),
        incoming_keys=tuple(incoming_keys_order),
        new_keys=tuple(new_keys),
        matching_keys=tuple(matching_keys),
        absent_existing_keys=tuple(absent_existing_keys),
        unchanged_keys=tuple(unchanged_keys),
        updated_keys=tuple(updated_keys),
        new_records=tuple(new_records),
        matching_records=tuple(matching_records),
        absent_existing_records=tuple(absent_existing_records),
    )
