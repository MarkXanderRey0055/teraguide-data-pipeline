"""Read-only SQLite access layer for the TerraGuide Analytics Reporting Dashboard.

Strictly enforces read-only SQLite URI connections (``mode=ro``) plus
``PRAGMA query_only = ON``. Never connects to MongoDB, never reads CSV files,
and never writes to or creates the SQLite reporting database.
"""

from __future__ import annotations

import os
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Sequence

import pandas as pd

from dashboard import queries

ROOT = Path(__file__).resolve().parent.parent
DEFAULT_SQLITE_PATH = Path(
    os.getenv("SQLITE_DB_PATH", ROOT / "data" / "loaded" / "teraguide_reporting.db")
)


class DashboardDatabaseError(RuntimeError):
    """Base error for read-only dashboard SQLite access failures."""


class MissingDatabaseError(DashboardDatabaseError):
    """Raised when the SQLite reporting database file does not exist."""


class MissingTablesError(DashboardDatabaseError):
    """Raised when one or more required Stage 3 reporting tables are absent."""


@dataclass(frozen=True)
class DatabaseStatus:
    db_path: Path
    exists: bool
    readable: bool
    existing_tables: tuple[str, ...]
    missing_tables: tuple[str, ...]
    core_row_counts: dict[str, int]
    error_message: str | None = None

    @property
    def has_all_required_tables(self) -> bool:
        return self.exists and self.readable and not self.missing_tables

    @property
    def is_empty(self) -> bool:
        return sum(self.core_row_counts.values()) == 0


def connect_readonly(db_path: Path | str = DEFAULT_SQLITE_PATH) -> sqlite3.Connection:
    """Open the SQLite reporting database strictly in read-only mode (``mode=ro``)."""
    path = Path(db_path)
    if not path.exists() or not path.is_file():
        raise MissingDatabaseError(
            f"SQLite reporting database not found at '{path}'. "
            "Run the approved Stage 1 -> Stage 2 -> Stage 3 SQLite ETL pipeline first."
        )
    uri = f"file:{path.resolve().as_posix()}?mode=ro"
    try:
        conn = sqlite3.connect(uri, uri=True)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA query_only = ON")
        conn.execute("PRAGMA foreign_keys = ON")
        return conn
    except sqlite3.Error as exc:
        raise DashboardDatabaseError(
            f"Unable to open SQLite reporting database at '{path}' in read-only mode: {exc}"
        ) from exc


def inspect_database_status(db_path: Path | str = DEFAULT_SQLITE_PATH) -> DatabaseStatus:
    """Inspect database existence, readability, required tables, and core table row counts."""
    path = Path(db_path)
    if not path.exists() or not path.is_file():
        return DatabaseStatus(
            db_path=path,
            exists=False,
            readable=False,
            existing_tables=(),
            missing_tables=queries.REQUIRED_TABLES,
            core_row_counts={t: 0 for t in queries.CORE_REPORTING_TABLES},
            error_message=(
                f"SQLite reporting database not found at '{path}'. "
                "Run the approved ETL pipeline with '--target sqlite' or '--target both' first."
            ),
        )

    try:
        conn = connect_readonly(path)
    except DashboardDatabaseError as exc:
        return DatabaseStatus(
            db_path=path,
            exists=True,
            readable=False,
            existing_tables=(),
            missing_tables=queries.REQUIRED_TABLES,
            core_row_counts={t: 0 for t in queries.CORE_REPORTING_TABLES},
            error_message=str(exc),
        )

    try:
        existing = tuple(
            row["name"] for row in conn.execute(queries.LIST_TABLES_SQL).fetchall()
        )
        missing = tuple(t for t in queries.REQUIRED_TABLES if t not in existing)
        counts: dict[str, int] = {}
        for tbl in queries.CORE_REPORTING_TABLES:
            if tbl in existing:
                counts[tbl] = int(conn.execute(f"SELECT COUNT(*) FROM {tbl}").fetchone()[0])
            else:
                counts[tbl] = 0
        error_msg = (
            f"Missing required reporting table(s): {', '.join(missing)}."
            if missing
            else None
        )
        return DatabaseStatus(
            db_path=path,
            exists=True,
            readable=True,
            existing_tables=existing,
            missing_tables=missing,
            core_row_counts=counts,
            error_message=error_msg,
        )
    except sqlite3.Error as exc:
        return DatabaseStatus(
            db_path=path,
            exists=True,
            readable=False,
            existing_tables=(),
            missing_tables=queries.REQUIRED_TABLES,
            core_row_counts={t: 0 for t in queries.CORE_REPORTING_TABLES},
            error_message=f"SQLite inspection error on '{path}': {exc}",
        )
    finally:
        conn.close()


def _query_df(
    db_path: Path | str,
    sql: str,
    params: Sequence[Any] = (),
) -> pd.DataFrame:
    conn = connect_readonly(db_path)
    try:
        return pd.read_sql_query(sql, conn, params=tuple(params))
    except sqlite3.Error as exc:
        raise DashboardDatabaseError(f"SQLite query failed: {exc}") from exc
    finally:
        conn.close()


def _query_one(
    db_path: Path | str,
    sql: str,
    params: Sequence[Any] = (),
) -> dict[str, Any] | None:
    conn = connect_readonly(db_path)
    try:
        row = conn.execute(sql, tuple(params)).fetchone()
        return dict(row) if row is not None else None
    except sqlite3.Error as exc:
        raise DashboardDatabaseError(f"SQLite query failed: {exc}") from exc
    finally:
        conn.close()


def fetch_overview_kpis(db_path: Path | str = DEFAULT_SQLITE_PATH) -> dict[str, Any]:
    """Fetch all dynamically calculated Overview KPIs from SQLite."""
    status = inspect_database_status(db_path)
    if not status.exists:
        raise MissingDatabaseError(status.error_message or f"Database not found: {db_path}")
    if status.missing_tables:
        raise MissingTablesError(status.error_message or "Missing required SQLite tables.")

    conn = connect_readonly(db_path)
    try:
        prop_row = dict(conn.execute(queries.OVERVIEW_PROPERTIES_SQL).fetchone())
        buyer_row = dict(conn.execute(queries.OVERVIEW_BUYERS_SQL).fetchone())
        tx_row = dict(conn.execute(queries.OVERVIEW_TRANSACTIONS_SQL).fetchone())
        int_row = dict(conn.execute(queries.OVERVIEW_INTEGRATED_SQL).fetchone())
        latest_log = conn.execute(queries.LATEST_LOAD_LOG_SQL).fetchone()
        latest_dict = dict(latest_log) if latest_log is not None else None

        return {
            "total_properties": int(prop_row["total_properties"] or 0),
            "avg_property_price": (
                float(prop_row["avg_property_price"])
                if prop_row["avg_property_price"] is not None
                else None
            ),
            "min_property_price": prop_row["min_property_price"],
            "max_property_price": prop_row["max_property_price"],
            "total_buyers": int(buyer_row["total_buyers"] or 0),
            "avg_budget_min": buyer_row["avg_budget_min"],
            "avg_budget_max": buyer_row["avg_budget_max"],
            "total_transactions": int(tx_row["total_transactions"] or 0),
            "total_transaction_volume": float(tx_row["total_transaction_volume"] or 0.0),
            "avg_transaction_amount": (
                float(tx_row["avg_transaction_amount"])
                if tx_row["avg_transaction_amount"] is not None
                else None
            ),
            "total_integrated_transactions": int(
                int_row["total_integrated_transactions"] or 0
            ),
            "latest_etl_status": (
                latest_dict["final_load_status"] if latest_dict is not None else "No runs logged"
            ),
            "latest_validation_status": (
                latest_dict["validation_status"] if latest_dict is not None else None
            ),
            "latest_batch_id": latest_dict["batch_id"] if latest_dict is not None else None,
            "latest_transformation_run_id": (
                latest_dict["transformation_run_id"] if latest_dict is not None else None
            ),
            "latest_load_run_id": latest_dict["load_run_id"] if latest_dict is not None else None,
            "latest_load_timestamp": (
                latest_dict["end_timestamp"] if latest_dict is not None else None
            ),
            "latest_load_table": latest_dict["table_name"] if latest_dict is not None else None,
        }
    except sqlite3.Error as exc:
        raise DashboardDatabaseError(f"Failed to query overview KPIs: {exc}") from exc
    finally:
        conn.close()


def fetch_property_filter_options(db_path: Path | str = DEFAULT_SQLITE_PATH) -> dict[str, Any]:
    """Fetch distinct filter values and price bounds from ``properties``."""
    conn = connect_readonly(db_path)
    try:
        bounds = dict(conn.execute(queries.PROPERTY_FILTER_OPTIONS_SQL).fetchone())
        locations = [r["value"] for r in conn.execute(queries.PROPERTY_DISTINCT_LOCATIONS_SQL)]
        types = [r["value"] for r in conn.execute(queries.PROPERTY_DISTINCT_TYPES_SQL)]
        statuses = [r["value"] for r in conn.execute(queries.PROPERTY_DISTINCT_STATUSES_SQL)]
        return {
            "locations": locations,
            "types": types,
            "statuses": statuses,
            "min_price": int(bounds["min_price"]) if bounds["min_price"] is not None else None,
            "max_price": int(bounds["max_price"]) if bounds["max_price"] is not None else None,
        }
    except sqlite3.Error as exc:
        raise DashboardDatabaseError(f"Failed to query property filter options: {exc}") from exc
    finally:
        conn.close()


def fetch_properties(
    db_path: Path | str = DEFAULT_SQLITE_PATH,
    *,
    locations: Sequence[str] | None = None,
    types: Sequence[str] | None = None,
    statuses: Sequence[str] | None = None,
    min_price: int | float | None = None,
    max_price: int | float | None = None,
) -> pd.DataFrame:
    """Fetch filtered property records from SQLite using parameterized SQL."""
    sql, params = queries.build_properties_query(
        locations=locations,
        types=types,
        statuses=statuses,
        min_price=min_price,
        max_price=max_price,
    )
    return _query_df(db_path, sql, params)


def fetch_buyers(db_path: Path | str = DEFAULT_SQLITE_PATH) -> pd.DataFrame:
    """Fetch buyer preference records from SQLite."""
    return _query_df(db_path, queries.BUYERS_ALL_SQL)


def fetch_transaction_filter_options(
    db_path: Path | str = DEFAULT_SQLITE_PATH,
) -> dict[str, Any]:
    """Fetch distinct statuses, date bounds, and amount bounds from ``transactions``."""
    conn = connect_readonly(db_path)
    try:
        bounds = dict(conn.execute(queries.TRANSACTION_FILTER_OPTIONS_SQL).fetchone())
        statuses = [r["value"] for r in conn.execute(queries.TRANSACTION_DISTINCT_STATUSES_SQL)]
        return {
            "statuses": statuses,
            "min_amount": (
                float(bounds["min_amount"]) if bounds["min_amount"] is not None else None
            ),
            "max_amount": (
                float(bounds["max_amount"]) if bounds["max_amount"] is not None else None
            ),
            "min_date": bounds["min_date"],
            "max_date": bounds["max_date"],
        }
    except sqlite3.Error as exc:
        raise DashboardDatabaseError(f"Failed to query transaction filter options: {exc}") from exc
    finally:
        conn.close()


def fetch_transactions(
    db_path: Path | str = DEFAULT_SQLITE_PATH,
    *,
    statuses: Sequence[str] | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    min_amount: float | None = None,
    max_amount: float | None = None,
) -> pd.DataFrame:
    """Fetch filtered transaction records from SQLite using parameterized SQL."""
    sql, params = queries.build_transactions_query(
        statuses=statuses,
        start_date=start_date,
        end_date=end_date,
        min_amount=min_amount,
        max_amount=max_amount,
    )
    return _query_df(db_path, sql, params)


def fetch_integrated_transactions(db_path: Path | str = DEFAULT_SQLITE_PATH) -> pd.DataFrame:
    """Fetch pre-joined Stage 2 B-01 ``integrated_transactions`` directly from SQLite."""
    return _query_df(db_path, queries.INTEGRATED_TRANSACTIONS_ALL_SQL)


def fetch_load_log(db_path: Path | str = DEFAULT_SQLITE_PATH) -> pd.DataFrame:
    """Fetch ETL load history from ``load_log``."""
    return _query_df(db_path, queries.LOAD_LOG_ALL_SQL)


def fetch_load_log_summary(db_path: Path | str = DEFAULT_SQLITE_PATH) -> pd.DataFrame:
    """Fetch aggregated ETL load status counts from ``load_log``."""
    return _query_df(db_path, queries.LOAD_LOG_STATUS_SUMMARY_SQL)


def fetch_rejected_records(db_path: Path | str = DEFAULT_SQLITE_PATH) -> pd.DataFrame:
    """Fetch Stage 3 rejected records from ``rejected_records``."""
    return _query_df(db_path, queries.REJECTED_RECORDS_ALL_SQL)


def fetch_rejected_records_summary(db_path: Path | str = DEFAULT_SQLITE_PATH) -> pd.DataFrame:
    """Fetch Stage 3 rejected record summary grouped by table and rule."""
    return _query_df(db_path, queries.REJECTED_RECORDS_SUMMARY_SQL)
