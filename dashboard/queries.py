"""Reusable, parameterized SQL queries for the TerraGuide Analytics Dashboard.

All queries target the actual Stage 3 SQLite reporting tables defined in
``src/load_sqlite.py`` and preserve exact Stage 2 camelCase column names.
User-controlled filter values are always bound via SQLite ``?`` parameters.
"""

from __future__ import annotations

from typing import Any, Sequence

REQUIRED_TABLES: tuple[str, ...] = (
    "properties",
    "buyers",
    "transactions",
    "integrated_transactions",
    "load_log",
    "rejected_records",
)

CORE_REPORTING_TABLES: tuple[str, ...] = (
    "properties",
    "buyers",
    "transactions",
    "integrated_transactions",
)

LIST_TABLES_SQL = (
    "SELECT name FROM sqlite_master "
    "WHERE type = 'table' AND name NOT LIKE 'sqlite_%' "
    "ORDER BY name"
)

OVERVIEW_PROPERTIES_SQL = """
SELECT
    COUNT(*) AS total_properties,
    AVG(price) AS avg_property_price,
    MIN(price) AS min_property_price,
    MAX(price) AS max_property_price
FROM properties
"""

OVERVIEW_BUYERS_SQL = """
SELECT
    COUNT(*) AS total_buyers,
    AVG(budgetMin) AS avg_budget_min,
    AVG(budgetMax) AS avg_budget_max
FROM buyers
"""

OVERVIEW_TRANSACTIONS_SQL = """
SELECT
    COUNT(*) AS total_transactions,
    COALESCE(SUM(amount), 0.0) AS total_transaction_volume,
    AVG(amount) AS avg_transaction_amount
FROM transactions
"""

OVERVIEW_INTEGRATED_SQL = """
SELECT COUNT(*) AS total_integrated_transactions
FROM integrated_transactions
"""

LATEST_LOAD_LOG_SQL = """
SELECT
    log_id,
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
    code_version
FROM load_log
ORDER BY log_id DESC
LIMIT 1
"""

PROPERTY_FILTER_OPTIONS_SQL = """
SELECT
    MIN(price) AS min_price,
    MAX(price) AS max_price
FROM properties
"""

PROPERTY_DISTINCT_LOCATIONS_SQL = (
    "SELECT DISTINCT COALESCE(NULLIF(TRIM(location), ''), 'Unspecified') AS value "
    "FROM properties ORDER BY value"
)

PROPERTY_DISTINCT_TYPES_SQL = (
    "SELECT DISTINCT COALESCE(NULLIF(TRIM(type), ''), 'Unspecified') AS value "
    "FROM properties ORDER BY value"
)

PROPERTY_DISTINCT_STATUSES_SQL = (
    "SELECT DISTINCT COALESCE(NULLIF(TRIM(status), ''), 'Unspecified') AS value "
    "FROM properties ORDER BY value"
)

TRANSACTION_FILTER_OPTIONS_SQL = """
SELECT
    MIN(amount) AS min_amount,
    MAX(amount) AS max_amount,
    MIN(SUBSTR(COALESCE(completedAt, createdAt, updatedAt), 1, 10)) AS min_date,
    MAX(SUBSTR(COALESCE(completedAt, createdAt, updatedAt), 1, 10)) AS max_date
FROM transactions
"""

TRANSACTION_DISTINCT_STATUSES_SQL = (
    "SELECT DISTINCT COALESCE(NULLIF(TRIM(status), ''), 'Unspecified') AS value "
    "FROM transactions ORDER BY value"
)

BUYERS_ALL_SQL = """
SELECT
    _id,
    userId,
    budgetMin,
    budgetMax,
    intendedUse,
    landType,
    location,
    minLotSize,
    createdAt,
    updatedAt,
    __v,
    load_batch_id,
    load_run_id,
    loaded_at
FROM buyers
ORDER BY _id
"""

INTEGRATED_TRANSACTIONS_ALL_SQL = """
SELECT
    _id,
    buyerId,
    propertyId,
    amount,
    status,
    notes,
    createdBy,
    completedAt,
    createdAt,
    updatedAt,
    __v,
    buyer_userId,
    buyer_budgetMin,
    buyer_budgetMax,
    buyer_intendedUse,
    buyer_landType,
    buyer_location,
    buyer_minLotSize,
    property_name,
    property_owner,
    property_location,
    property_type,
    property_price,
    property_status,
    property_lat,
    property_lng,
    property_lotSize,
    property_pricePerSqm,
    property_size,
    load_batch_id,
    load_run_id,
    loaded_at
FROM integrated_transactions
ORDER BY COALESCE(completedAt, createdAt, updatedAt) DESC, _id
"""

LOAD_LOG_ALL_SQL = """
SELECT
    log_id,
    batch_id,
    load_run_id,
    transformation_run_id,
    table_name,
    load_type,
    input_record_count,
    loaded_record_count,
    rejected_record_count,
    validation_status,
    final_load_status,
    start_timestamp,
    end_timestamp,
    duration_seconds,
    error_type,
    error_message,
    code_version
FROM load_log
ORDER BY log_id DESC
"""

LOAD_LOG_STATUS_SUMMARY_SQL = """
SELECT
    final_load_status,
    COUNT(*) AS run_entries,
    COUNT(DISTINCT COALESCE(batch_id, load_run_id)) AS distinct_batches,
    COALESCE(SUM(input_record_count), 0) AS total_input_records,
    COALESCE(SUM(loaded_record_count), 0) AS total_loaded_records,
    COALESCE(SUM(rejected_record_count), 0) AS total_rejected_records
FROM load_log
GROUP BY final_load_status
ORDER BY run_entries DESC
"""

REJECTED_RECORDS_ALL_SQL = """
SELECT
    rejection_id,
    load_run_id,
    batch_id,
    table_name,
    source_record_id,
    rule_id,
    rejection_reason,
    raw_payload_json,
    rejected_at
FROM rejected_records
ORDER BY rejection_id DESC
"""

REJECTED_RECORDS_SUMMARY_SQL = """
SELECT
    table_name,
    COALESCE(NULLIF(TRIM(rule_id), ''), 'UNSPECIFIED') AS rule_id,
    COUNT(*) AS rejected_count
FROM rejected_records
GROUP BY table_name, COALESCE(NULLIF(TRIM(rule_id), ''), 'UNSPECIFIED')
ORDER BY rejected_count DESC, table_name
"""


def _placeholders(values: Sequence[Any]) -> str:
    return ", ".join("?" for _ in values)


def build_properties_query(
    *,
    locations: Sequence[str] | None = None,
    types: Sequence[str] | None = None,
    statuses: Sequence[str] | None = None,
    min_price: int | float | None = None,
    max_price: int | float | None = None,
) -> tuple[str, tuple[Any, ...]]:
    """Build a parameterized SELECT query for ``properties``."""
    clauses: list[str] = []
    params: list[Any] = []

    if locations:
        clauses.append(
            f"COALESCE(NULLIF(TRIM(location), ''), 'Unspecified') IN ({_placeholders(locations)})"
        )
        params.extend(locations)
    if types:
        clauses.append(
            f"COALESCE(NULLIF(TRIM(type), ''), 'Unspecified') IN ({_placeholders(types)})"
        )
        params.extend(types)
    if statuses:
        clauses.append(
            f"COALESCE(NULLIF(TRIM(status), ''), 'Unspecified') IN ({_placeholders(statuses)})"
        )
        params.extend(statuses)
    if min_price is not None:
        clauses.append("price >= ?")
        params.append(min_price)
    if max_price is not None:
        clauses.append("price <= ?")
        params.append(max_price)

    where_sql = f" WHERE {' AND '.join(clauses)}" if clauses else ""
    sql = (
        "SELECT _id, name, owner, location, type, price, status, lat, lng, lotSize, "
        "pricePerSqm, size, createdAt, updatedAt, __v, load_batch_id, load_run_id, loaded_at "
        f"FROM properties{where_sql} ORDER BY price DESC, _id"
    )
    return sql, tuple(params)


def build_transactions_query(
    *,
    statuses: Sequence[str] | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    min_amount: float | None = None,
    max_amount: float | None = None,
) -> tuple[str, tuple[Any, ...]]:
    """Build a parameterized SELECT query for ``transactions``."""
    clauses: list[str] = []
    params: list[Any] = []

    date_expr = "SUBSTR(COALESCE(completedAt, createdAt, updatedAt), 1, 10)"

    if statuses:
        clauses.append(
            f"COALESCE(NULLIF(TRIM(status), ''), 'Unspecified') IN ({_placeholders(statuses)})"
        )
        params.extend(statuses)
    if start_date is not None:
        clauses.append(f"({date_expr} IS NOT NULL AND {date_expr} >= ?)")
        params.append(start_date)
    if end_date is not None:
        clauses.append(f"({date_expr} IS NOT NULL AND {date_expr} <= ?)")
        params.append(end_date)
    if min_amount is not None:
        clauses.append("amount >= ?")
        params.append(min_amount)
    if max_amount is not None:
        clauses.append("amount <= ?")
        params.append(max_amount)

    where_sql = f" WHERE {' AND '.join(clauses)}" if clauses else ""
    sql = (
        "SELECT _id, buyerId, propertyId, amount, status, notes, createdBy, "
        "completedAt, createdAt, updatedAt, __v, load_batch_id, load_run_id, loaded_at "
        f"FROM transactions{where_sql} "
        "ORDER BY COALESCE(completedAt, createdAt, updatedAt) DESC, _id"
    )
    return sql, tuple(params)
