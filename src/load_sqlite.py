"""Stage 3 SQLite reporting database loader for the TerraGuide ETL pipeline.

Loads approved Stage 2 processed Parquet datasets from ``data/processed/`` into
the SQLite reporting database (default: ``data/loaded/teraguide_reporting.db``)
using a whole-batch transactional FULL RELOAD strategy with ``PRAGMA
foreign_keys = ON``.

Core reporting tables (replaced atomically per approved batch):
- ``properties``
- ``buyers``
- ``transactions``
- ``integrated_transactions`` (from Stage 2 B-01 output; no joins repeated here)

Persistent monitoring and audit tables (preserved across reloads):
- ``load_log``
- ``rejected_records``
"""

from __future__ import annotations

import argparse
import json
import os
import sqlite3
import sys
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa

ROOT = Path(__file__).resolve().parent.parent
SRC_DIR = Path(__file__).resolve().parent
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

import load_logger
import load_validation
import quality_gate

PROCESSED_DIR = Path(os.getenv("PROCESSED_DATA_DIR", ROOT / "data" / "processed"))
DEFAULT_SQLITE_PATH = Path(
    os.getenv("SQLITE_DB_PATH", ROOT / "data" / "loaded" / "teraguide_reporting.db")
)
DEFAULT_LOG_PATH = load_logger.DEFAULT_LOG_PATH
LOAD_TYPE_FULL_RELOAD = "FULL_RELOAD"

DATASET_TO_TABLE: dict[str, str] = {
    "property_listings": "properties",
    "buyer_listings": "buyers",
    "transaction_listings": "transactions",
    "integrated_transactions": "integrated_transactions",
}

PARENT_LOAD_ORDER: tuple[str, ...] = (
    "property_listings",
    "buyer_listings",
    "transaction_listings",
    "integrated_transactions",
)

CHILD_DELETE_ORDER: tuple[str, ...] = (
    "integrated_transactions",
    "transactions",
    "buyers",
    "properties",
)

TABLE_COLUMNS: dict[str, tuple[str, ...]] = {
    "properties": (
        "_id",
        "name",
        "owner",
        "location",
        "type",
        "price",
        "status",
        "lat",
        "lng",
        "lotSize",
        "documents",
        "createdAt",
        "updatedAt",
        "__v",
        "images",
        "pricePerSqm",
        "size",
        "load_batch_id",
        "load_run_id",
        "loaded_at",
    ),
    "buyers": (
        "_id",
        "userId",
        "__v",
        "budgetMax",
        "budgetMin",
        "createdAt",
        "intendedUse",
        "landType",
        "location",
        "minLotSize",
        "updatedAt",
        "load_batch_id",
        "load_run_id",
        "loaded_at",
    ),
    "transactions": (
        "_id",
        "buyerId",
        "propertyId",
        "amount",
        "status",
        "notes",
        "createdBy",
        "completedAt",
        "createdAt",
        "updatedAt",
        "__v",
        "load_batch_id",
        "load_run_id",
        "loaded_at",
    ),
    "integrated_transactions": (
        "_id",
        "buyerId",
        "propertyId",
        "amount",
        "status",
        "notes",
        "createdBy",
        "completedAt",
        "createdAt",
        "updatedAt",
        "__v",
        "buyer_userId",
        "buyer_budgetMin",
        "buyer_budgetMax",
        "buyer_intendedUse",
        "buyer_landType",
        "buyer_location",
        "buyer_minLotSize",
        "property_name",
        "property_owner",
        "property_location",
        "property_type",
        "property_price",
        "property_status",
        "property_lat",
        "property_lng",
        "property_lotSize",
        "property_pricePerSqm",
        "property_size",
        "load_batch_id",
        "load_run_id",
        "loaded_at",
    ),
}

SCHEMA_DDL: tuple[str, ...] = (
    """
    CREATE TABLE IF NOT EXISTS properties (
        _id TEXT PRIMARY KEY NOT NULL,
        name TEXT,
        owner TEXT,
        location TEXT NOT NULL,
        type TEXT,
        price INTEGER NOT NULL,
        status TEXT NOT NULL,
        lat REAL,
        lng REAL,
        lotSize INTEGER,
        documents TEXT,
        createdAt TEXT,
        updatedAt TEXT,
        __v INTEGER,
        images TEXT,
        pricePerSqm INTEGER,
        size INTEGER,
        load_batch_id TEXT,
        load_run_id TEXT NOT NULL,
        loaded_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS buyers (
        _id TEXT PRIMARY KEY NOT NULL,
        userId TEXT NOT NULL UNIQUE,
        __v INTEGER,
        budgetMax INTEGER,
        budgetMin INTEGER,
        createdAt TEXT,
        intendedUse TEXT,
        landType TEXT,
        location TEXT,
        minLotSize INTEGER,
        updatedAt TEXT,
        load_batch_id TEXT,
        load_run_id TEXT NOT NULL,
        loaded_at TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS transactions (
        _id TEXT PRIMARY KEY NOT NULL,
        buyerId TEXT NOT NULL,
        propertyId TEXT NOT NULL,
        amount REAL NOT NULL,
        status TEXT NOT NULL,
        notes TEXT,
        createdBy TEXT,
        completedAt TEXT,
        createdAt TEXT,
        updatedAt TEXT,
        __v INTEGER,
        load_batch_id TEXT,
        load_run_id TEXT NOT NULL,
        loaded_at TEXT NOT NULL,
        FOREIGN KEY (buyerId) REFERENCES buyers(userId),
        FOREIGN KEY (propertyId) REFERENCES properties(_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS integrated_transactions (
        _id TEXT PRIMARY KEY NOT NULL,
        buyerId TEXT NOT NULL,
        propertyId TEXT NOT NULL,
        amount REAL NOT NULL,
        status TEXT NOT NULL,
        notes TEXT,
        createdBy TEXT,
        completedAt TEXT,
        createdAt TEXT,
        updatedAt TEXT,
        __v INTEGER,
        buyer_userId TEXT NOT NULL,
        buyer_budgetMin INTEGER,
        buyer_budgetMax INTEGER,
        buyer_intendedUse TEXT,
        buyer_landType TEXT,
        buyer_location TEXT,
        buyer_minLotSize INTEGER,
        property_name TEXT,
        property_owner TEXT,
        property_location TEXT,
        property_type TEXT,
        property_price INTEGER,
        property_status TEXT,
        property_lat REAL,
        property_lng REAL,
        property_lotSize INTEGER,
        property_pricePerSqm INTEGER,
        property_size INTEGER,
        load_batch_id TEXT,
        load_run_id TEXT NOT NULL,
        loaded_at TEXT NOT NULL,
        FOREIGN KEY (buyerId) REFERENCES buyers(userId),
        FOREIGN KEY (propertyId) REFERENCES properties(_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS load_log (
        log_id INTEGER PRIMARY KEY AUTOINCREMENT,
        load_run_id TEXT NOT NULL,
        transformation_run_id TEXT,
        batch_id TEXT,
        table_name TEXT NOT NULL,
        load_type TEXT NOT NULL,
        start_timestamp TEXT NOT NULL,
        end_timestamp TEXT NOT NULL,
        duration_seconds REAL NOT NULL,
        input_record_count INTEGER NOT NULL,
        loaded_record_count INTEGER NOT NULL,
        rejected_record_count INTEGER NOT NULL,
        validation_status TEXT NOT NULL,
        final_load_status TEXT NOT NULL,
        error_type TEXT,
        error_message TEXT,
        code_version TEXT
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS rejected_records (
        rejection_id INTEGER PRIMARY KEY AUTOINCREMENT,
        load_run_id TEXT NOT NULL,
        batch_id TEXT,
        table_name TEXT NOT NULL,
        source_record_id TEXT,
        rule_id TEXT,
        rejection_reason TEXT NOT NULL,
        raw_payload_json TEXT NOT NULL,
        rejected_at TEXT NOT NULL
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_transactions_buyerId ON transactions(buyerId)",
    "CREATE INDEX IF NOT EXISTS idx_transactions_propertyId ON transactions(propertyId)",
    "CREATE INDEX IF NOT EXISTS idx_transactions_status ON transactions(status)",
    "CREATE INDEX IF NOT EXISTS idx_transactions_completedAt ON transactions(completedAt)",
    "CREATE INDEX IF NOT EXISTS idx_integrated_buyerId ON integrated_transactions(buyerId)",
    "CREATE INDEX IF NOT EXISTS idx_integrated_propertyId ON integrated_transactions(propertyId)",
    "CREATE INDEX IF NOT EXISTS idx_load_log_batch_id ON load_log(batch_id)",
    """
    CREATE UNIQUE INDEX IF NOT EXISTS idx_load_log_unique_success_batch
    ON load_log(batch_id, table_name)
    WHERE batch_id IS NOT NULL AND final_load_status = 'SUCCESS'
    """,
)


class SQLiteLoadError(RuntimeError):
    """Raised when a Stage 3 SQLite load operation fails."""


class DuplicateBatchError(SQLiteLoadError):
    """Raised when attempting to reload a batch_id that already completed with SUCCESS."""


@dataclass(frozen=True)
class SQLiteTableLoadResult:
    dataset_name: str
    table_name: str
    input_rows: int
    loaded_rows: int
    rejected_rows: int


@dataclass(frozen=True)
class SQLiteBatchLoadResult:
    load_run_id: str
    batch_id: str | None
    db_path: Path
    load_type: str
    table_results: tuple[SQLiteTableLoadResult, ...]
    quality_gate_report: quality_gate.BatchQualityGateReport
    committed: bool
    transformation_run_id: str | None = None


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")


def _serialize_sqlite_value(value: Any) -> Any:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    return value


def connect_sqlite(db_path: Path) -> sqlite3.Connection:
    """Open a SQLite connection with foreign-key enforcement enabled and manual transactions."""
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(path), isolation_level=None)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON")
    return conn


def init_sqlite_database(db_path: Path = DEFAULT_SQLITE_PATH) -> Path:
    """Create the SQLite reporting database and initialize all six required tables and indexes."""
    path = Path(db_path)
    conn = connect_sqlite(path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        for statement in SCHEMA_DDL:
            conn.execute(statement)
        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()
    return path


def _has_successful_batch(conn: sqlite3.Connection, batch_id: str | None) -> bool:
    if not batch_id:
        return False
    row = conn.execute(
        """
        SELECT COUNT(*) AS cnt
        FROM load_log
        WHERE batch_id = ? AND final_load_status = 'SUCCESS'
        """,
        (batch_id,),
    ).fetchone()
    return bool(row and row["cnt"] > 0)


def _insert_load_log_row(
    conn: sqlite3.Connection,
    *,
    load_run_id: str,
    transformation_run_id: str | None,
    batch_id: str | None,
    table_name: str,
    load_type: str,
    start_timestamp: str,
    end_timestamp: str,
    duration_seconds: float,
    input_record_count: int,
    loaded_record_count: int,
    rejected_record_count: int,
    validation_status: str,
    final_load_status: str,
    error_type: str | None,
    error_message: str | None,
    code_version: str | None,
) -> None:
    conn.execute(
        """
        INSERT INTO load_log (
            load_run_id, transformation_run_id, batch_id, table_name, load_type,
            start_timestamp, end_timestamp, duration_seconds,
            input_record_count, loaded_record_count, rejected_record_count,
            validation_status, final_load_status, error_type, error_message, code_version
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            load_run_id,
            transformation_run_id,
            batch_id,
            table_name,
            load_type,
            start_timestamp,
            end_timestamp,
            duration_seconds,
            input_record_count,
            loaded_record_count,
            rejected_record_count,
            validation_status,
            final_load_status,
            error_type,
            error_message,
            code_version,
        ),
    )


def _record_failed_batch_audit(
    db_path: Path,
    *,
    load_run_id: str,
    transformation_run_id: str | None,
    batch_id: str | None,
    table_name: str,
    start_timestamp: str,
    input_record_count: int,
    rejected_record_count: int,
    final_load_status: str,
    error_type: str,
    error_message: str,
    code_version: str | None,
    rejected_payloads: list[dict[str, Any]] | None = None,
    log_path: Path | str | None = DEFAULT_LOG_PATH,
    input_parquet_path: Path | None = None,
) -> None:
    """Persist failure/rejection audit records in a separate transaction after rollback."""
    ended = _utc_now_iso()
    start_dt = datetime.fromisoformat(start_timestamp.replace("Z", "+00:00"))
    end_dt = datetime.fromisoformat(ended.replace("Z", "+00:00"))
    duration = (end_dt - start_dt).total_seconds()

    init_sqlite_database(db_path)
    conn = connect_sqlite(db_path)
    try:
        conn.execute("BEGIN IMMEDIATE")
        _insert_load_log_row(
            conn,
            load_run_id=load_run_id,
            transformation_run_id=transformation_run_id,
            batch_id=batch_id,
            table_name=table_name,
            load_type=LOAD_TYPE_FULL_RELOAD,
            start_timestamp=start_timestamp,
            end_timestamp=ended,
            duration_seconds=duration,
            input_record_count=input_record_count,
            loaded_record_count=0,
            rejected_record_count=rejected_record_count,
            validation_status="FAILED",
            final_load_status=final_load_status,
            error_type=error_type,
            error_message=error_message,
            code_version=code_version,
        )
        for item in rejected_payloads or ():
            conn.execute(
                """
                INSERT INTO rejected_records (
                    load_run_id, batch_id, table_name, source_record_id,
                    rule_id, rejection_reason, raw_payload_json, rejected_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    load_run_id,
                    batch_id,
                    item.get("table_name", table_name),
                    item.get("source_record_id"),
                    item.get("rule_id"),
                    item.get("rejection_reason", error_message),
                    json.dumps(item.get("payload", {}), default=str, ensure_ascii=False),
                    ended,
                ),
            )
        conn.execute("COMMIT")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        raise
    finally:
        conn.close()

    if log_path is not None:
        load_logger.log_load(
            table_name,
            load_run_id=load_run_id,
            transformation_run_id=transformation_run_id,
            batch_id=batch_id,
            input_parquet_path=input_parquet_path,
            output_csv_path=None,
            load_type=LOAD_TYPE_FULL_RELOAD,
            start_timestamp=start_timestamp,
            end_timestamp=ended,
            input_record_count=input_record_count,
            exported_record_count=0,
            rejected_record_count=rejected_record_count,
            validation_status="FAILED",
            final_load_status=final_load_status,
            error_type=error_type,
            error_message=error_message,
            code_version=code_version,
            log_path=log_path,
        )


def _post_load_verify_sqlite(
    conn: sqlite3.Connection,
    expected_counts: dict[str, int],
) -> None:
    """Run post-load SQLite reconciliation, FK check, PK uniqueness, and required NOT NULL checks."""
    fk_violations = conn.execute("PRAGMA foreign_key_check").fetchall()
    if fk_violations:
        details = [dict(row) for row in fk_violations]
        raise SQLiteLoadError(f"Post-load SQLite foreign key violations detected: {details}")

    for table_name, expected_count in expected_counts.items():
        actual_count = conn.execute(f"SELECT COUNT(*) AS cnt FROM {table_name}").fetchone()["cnt"]
        if actual_count != expected_count:
            raise SQLiteLoadError(
                f"Post-load record reconciliation failed for {table_name!r}: "
                f"expected={expected_count}, actual={actual_count}."
            )
        distinct_pks = conn.execute(
            f"SELECT COUNT(DISTINCT _id) AS cnt FROM {table_name}"
        ).fetchone()["cnt"]
        if distinct_pks != actual_count:
            raise SQLiteLoadError(
                f"Post-load primary key uniqueness failed for {table_name!r}: "
                f"rows={actual_count}, distinct_ids={distinct_pks}."
            )

    # Verify required non-null columns explicitly
    null_checks = (
        ("properties", ("_id", "location", "price", "status")),
        ("buyers", ("_id", "userId")),
        ("transactions", ("_id", "buyerId", "propertyId", "amount", "status")),
    )
    for table_name, cols in null_checks:
        if table_name not in expected_counts:
            continue
        for col in cols:
            null_cnt = conn.execute(
                f"SELECT COUNT(*) AS cnt FROM {table_name} WHERE {col} IS NULL"
            ).fetchone()["cnt"]
            if null_cnt > 0:
                raise SQLiteLoadError(
                    f"Post-load required-column null check failed: {table_name}.{col} has {null_cnt} NULL(s)."
                )


def load_sqlite_all(
    processed_dir: Path = PROCESSED_DIR,
    db_path: Path = DEFAULT_SQLITE_PATH,
    *,
    batch_id: str | None = None,
    load_run_id: str | None = None,
    transformation_run_id: str | None = None,
    code_version: str | None = None,
    log_path: Path | str | None = DEFAULT_LOG_PATH,
    quality_gate_report: quality_gate.BatchQualityGateReport | None = None,
    quality_gate_log_path: Path | str | None = None,
    post_insert_hook: Any | None = None,
) -> SQLiteBatchLoadResult:
    """Validate and atomically FULL RELOAD approved Stage 2 datasets into SQLite.

    - Enforces the 0.5% batch-wide quality gate and SHA-256 report integrity
      before opening any write transaction.
    - Rejects duplicate ``batch_id`` values that already completed with
      ``SUCCESS`` in ``load_log``.
    - Replaces ``properties``, ``buyers``, ``transactions``, and
      ``integrated_transactions`` inside one ``BEGIN IMMEDIATE`` transaction,
      deleting child tables before parents and inserting parents before
      children.
    - Preserves historical ``load_log`` and ``rejected_records`` rows.
    - Rolls back the entire reporting-data replacement on any critical failure
      and logs the failure in a separate transaction.
    """
    run_id = load_run_id or str(uuid.uuid4())
    started = _utc_now_iso()
    processed_dir = Path(processed_dir)
    db_path = Path(db_path)
    resolved_code_version = (
        code_version if code_version is not None else os.getenv("LOAD_CODE_VERSION")
    )

    init_sqlite_database(db_path)

    # 1. Verify Stage 2 0.5% batch-wide quality gate and report integrity.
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
        report_obj = exc.report
        rejected_trn_id = transformation_run_id or (
            report_obj.transformation_run_id if report_obj is not None else None
        )
        total_in = (
            sum(ev.total_input_records for ev in report_obj.datasets.values())
            if report_obj is not None and isinstance(report_obj.datasets, dict)
            else 0
        )
        total_rej = (
            sum(ev.rejected_records for ev in report_obj.datasets.values())
            if report_obj is not None and isinstance(report_obj.datasets, dict)
            else 0
        )
        _record_failed_batch_audit(
            db_path,
            load_run_id=run_id,
            transformation_run_id=rejected_trn_id,
            batch_id=batch_id or (report_obj.batch_id if report_obj is not None else None),
            table_name="batch_quality_gate",
            start_timestamp=started,
            input_record_count=total_in,
            rejected_record_count=total_rej,
            final_load_status="REJECTED",
            error_type=(
                "QUALITY_GATE_INTEGRITY_ERROR"
                if isinstance(exc, quality_gate.QualityGateIntegrityError)
                else "QUALITY_GATE_REJECTED"
            ),
            error_message=str(exc),
            code_version=resolved_code_version,
            log_path=log_path,
            input_parquet_path=processed_dir,
        )
        raise

    # Resolve transformation_run_id from explicit arg -> verified gate report -> verified handover JSON.
    resolved_transformation_run_id: str | None = transformation_run_id
    if not resolved_transformation_run_id and effective_gate_report.transformation_run_id:
        resolved_transformation_run_id = effective_gate_report.transformation_run_id
    if not resolved_transformation_run_id:
        handover = quality_gate.read_verified_stage2_handover(
            processed_dir,
            batch_id=batch_id,
        )
        if handover is not None:
            resolved_transformation_run_id = handover["transformation_run_id"]
    transformation_run_id = resolved_transformation_run_id

    # 2. Discover & pre-load validate all available Stage 2 Parquet datasets.
    datasets_to_load: list[str] = list(load_validation.BASE_DATASETS)
    if (processed_dir / f"{load_validation.INTEGRATED_DATASET}.parquet").exists():
        datasets_to_load.append(load_validation.INTEGRATED_DATASET)

    tables: dict[str, pa.Table] = {}
    rows_by_dataset: dict[str, list[dict[str, Any]]] = {}
    try:
        for dataset_name in datasets_to_load:
            path = processed_dir / f"{dataset_name}.parquet"
            table, _ = load_validation.read_and_validate_parquet_input(path, dataset_name)
            ref_tables = (
                {
                    "property_listings": tables["property_listings"],
                    "buyer_listings": tables["buyer_listings"],
                }
                if dataset_name in ("transaction_listings", "integrated_transactions")
                else None
            )
            report = load_validation.validate_table_for_loading(
                table,
                dataset_name,
                reference_tables=ref_tables,
            )
            if not report.passed:
                reasons = "; ".join(
                    f"{c.check_name} ({c.details})" if c.details else c.check_name
                    for c in report.critical_failures
                )
                raise load_validation.LoadValidationError(
                    f"Pre-load validation failed for {dataset_name!r}: {reasons}"
                )
            tables[dataset_name] = table
            rows_by_dataset[dataset_name] = table.to_pylist()
    except Exception as exc:
        total_in = sum(t.num_rows for t in tables.values())
        _record_failed_batch_audit(
            db_path,
            load_run_id=run_id,
            transformation_run_id=transformation_run_id,
            batch_id=batch_id,
            table_name="sqlite_batch",
            start_timestamp=started,
            input_record_count=total_in,
            rejected_record_count=total_in,
            final_load_status="FAILED",
            error_type=type(exc).__name__.upper(),
            error_message=str(exc),
            code_version=resolved_code_version,
            log_path=log_path,
            input_parquet_path=processed_dir,
        )
        raise

    # 3. Duplicate batch check against persistent load_log.
    conn = connect_sqlite(db_path)
    try:
        if _has_successful_batch(conn, batch_id):
            msg = f"Duplicate batch rejected: batch_id={batch_id!r} was already loaded with SUCCESS."
            conn.close()
            _record_failed_batch_audit(
                db_path,
                load_run_id=run_id,
                transformation_run_id=transformation_run_id,
                batch_id=batch_id,
                table_name="sqlite_batch",
                start_timestamp=started,
                input_record_count=sum(t.num_rows for t in tables.values()),
                rejected_record_count=sum(t.num_rows for t in tables.values()),
                final_load_status="REJECTED",
                error_type="DUPLICATE_BATCH_ERROR",
                error_message=msg,
                code_version=resolved_code_version,
                log_path=log_path,
                input_parquet_path=processed_dir,
            )
            raise DuplicateBatchError(msg)

        # 4. Whole-batch atomic FULL RELOAD transaction.
        loaded_at = _utc_now_iso()
        conn.execute("BEGIN IMMEDIATE")

        # Delete children first to satisfy PRAGMA foreign_keys = ON; preserve load_log & rejected_records.
        for table_name in CHILD_DELETE_ORDER:
            conn.execute(f"DELETE FROM {table_name}")

        expected_counts: dict[str, int] = {}
        table_results: list[SQLiteTableLoadResult] = []

        # Insert parents before dependent transaction tables.
        for dataset_name in PARENT_LOAD_ORDER:
            if dataset_name not in tables:
                continue
            table_name = DATASET_TO_TABLE[dataset_name]
            cols = TABLE_COLUMNS[table_name]
            placeholders = ", ".join("?" for _ in cols)
            col_list = ", ".join(cols)
            insert_sql = f"INSERT INTO {table_name} ({col_list}) VALUES ({placeholders})"

            rows = rows_by_dataset[dataset_name]
            data_cols = cols[:-3]  # exclude load_batch_id, load_run_id, loaded_at
            params = [
                tuple(_serialize_sqlite_value(row.get(c)) for c in data_cols)
                + (batch_id, run_id, loaded_at)
                for row in rows
            ]
            if params:
                conn.executemany(insert_sql, params)
            expected_counts[table_name] = len(rows)
            table_results.append(
                SQLiteTableLoadResult(
                    dataset_name=dataset_name,
                    table_name=table_name,
                    input_rows=len(rows),
                    loaded_rows=len(rows),
                    rejected_rows=0,
                )
            )

        # Optional test hook to simulate mid-transaction failures before commit.
        if post_insert_hook is not None:
            post_insert_hook(conn)

        # 5. Post-load validation & reconciliation inside transaction before COMMIT.
        _post_load_verify_sqlite(conn, expected_counts)

        ended = _utc_now_iso()
        start_dt = datetime.fromisoformat(started.replace("Z", "+00:00"))
        end_dt = datetime.fromisoformat(ended.replace("Z", "+00:00"))
        duration = (end_dt - start_dt).total_seconds()

        for res in table_results:
            _insert_load_log_row(
                conn,
                load_run_id=run_id,
                transformation_run_id=transformation_run_id,
                batch_id=batch_id,
                table_name=res.table_name,
                load_type=LOAD_TYPE_FULL_RELOAD,
                start_timestamp=started,
                end_timestamp=ended,
                duration_seconds=duration,
                input_record_count=res.input_rows,
                loaded_record_count=res.loaded_rows,
                rejected_record_count=res.rejected_rows,
                validation_status="PASSED",
                final_load_status="SUCCESS",
                error_type=None,
                error_message=None,
                code_version=resolved_code_version,
            )

        conn.execute("COMMIT")
    except DuplicateBatchError:
        raise
    except Exception as exc:
        if conn.in_transaction:
            conn.execute("ROLLBACK")
        conn.close()
        total_in = sum(t.num_rows for t in tables.values())
        _record_failed_batch_audit(
            db_path,
            load_run_id=run_id,
            transformation_run_id=transformation_run_id,
            batch_id=batch_id,
            table_name="sqlite_batch",
            start_timestamp=started,
            input_record_count=total_in,
            rejected_record_count=total_in,
            final_load_status="FAILED",
            error_type=type(exc).__name__.upper(),
            error_message=str(exc),
            code_version=resolved_code_version,
            log_path=log_path,
            input_parquet_path=processed_dir,
        )
        if isinstance(exc, SQLiteLoadError):
            raise
        raise SQLiteLoadError(f"SQLite transactional full reload failed and was rolled back: {exc}") from exc
    else:
        conn.close()

    # Mirror SUCCESS records into logs/loading/load_log.jsonl as well.
    if log_path is not None:
        ended_log = _utc_now_iso()
        for res in table_results:
            load_logger.log_load(
                res.dataset_name,
                load_run_id=run_id,
                transformation_run_id=transformation_run_id,
                batch_id=batch_id,
                input_parquet_path=processed_dir / f"{res.dataset_name}.parquet",
                output_csv_path=f"{db_path}#{res.table_name}",
                load_type=LOAD_TYPE_FULL_RELOAD,
                start_timestamp=started,
                end_timestamp=ended_log,
                input_record_count=res.input_rows,
                exported_record_count=res.loaded_rows,
                rejected_record_count=0,
                validation_status="PASSED",
                final_load_status="SUCCESS",
                error_type=None,
                error_message=None,
                code_version=resolved_code_version,
                log_path=log_path,
            )

    return SQLiteBatchLoadResult(
        load_run_id=run_id,
        batch_id=batch_id,
        db_path=db_path,
        load_type=LOAD_TYPE_FULL_RELOAD,
        table_results=tuple(table_results),
        quality_gate_report=effective_gate_report,
        committed=True,
        transformation_run_id=transformation_run_id,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="python -m src.load_sqlite",
        description="Stage 3 SQLite Loader: validate and full-reload Stage 2 Parquet datasets into SQLite.",
    )
    parser.add_argument(
        "--processed-dir",
        type=Path,
        default=PROCESSED_DIR,
        help="Directory containing Stage 2 processed Parquet files (default: data/processed).",
    )
    parser.add_argument(
        "--sqlite-path",
        type=Path,
        default=DEFAULT_SQLITE_PATH,
        help="Path to target SQLite database (default: data/loaded/teraguide_reporting.db).",
    )
    parser.add_argument(
        "--log-path",
        type=Path,
        default=DEFAULT_LOG_PATH,
        help="Path to Stage 3 JSONL load log (default: logs/loading/load_log.jsonl).",
    )
    parser.add_argument("--run-id", default=None)
    parser.add_argument("--transformation-run-id", default=None)
    parser.add_argument("--batch-id", default=None)
    args = parser.parse_args(argv)

    try:
        result = load_sqlite_all(
            processed_dir=args.processed_dir,
            db_path=args.sqlite_path,
            batch_id=args.batch_id,
            load_run_id=args.run_id,
            transformation_run_id=args.transformation_run_id,
            log_path=args.log_path,
        )
        for res in result.table_results:
            print(
                f"{res.table_name}: SUCCESS | input={res.input_rows} loaded={res.loaded_rows} -> {result.db_path}"
            )
        return 0
    except quality_gate.QualityGateRejectedError as exc:
        if exc.report is not None:
            print(exc.report.format_console_report(), file=sys.stderr)
        print(f"Stage 3 SQLite load rejected by quality gate: {exc}", file=sys.stderr)
        return 1
    except (
        SQLiteLoadError,
        load_validation.LoadValidationError,
        load_logger.LoadLoggingError,
        FileNotFoundError,
        OSError,
        ValueError,
    ) as exc:
        print(f"Stage 3 SQLite load failed: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
