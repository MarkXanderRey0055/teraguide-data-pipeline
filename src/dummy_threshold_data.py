"""Synthetic dummy dataset generator for 0.5% quality-gate threshold testing.

Generates schema-accurate synthetic datasets for ``property_listings``,
``buyer_listings``, and ``transaction_listings`` strictly using existing
project schemas and validation rules (no invented rules, no MongoDB access, and
no writes to production or six-file sample directories).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

import load_validation

DUMMY_SNAPSHOT_STAMP = "20261206T000000Z"


@dataclass(frozen=True)
class ThresholdScenarioSpec:
    scenario_id: str
    description: str
    property_total: int
    property_invalid: int
    buyer_total: int
    buyer_invalid: int
    transaction_total: int
    transaction_invalid: int
    expected_decision: str  # "PASS" or "REJECT"


# PRESENTATION: CONTROLLED 0.5% THRESHOLD SCENARIOS (SYNTHETIC DUMMY DATA ONLY)
# Demonstrates exact boundary behavior without touching production MongoDB or data/raw/:
# - A: 0/1000 (0.00%) PASS     | B: 5/1000 (0.50% boundary) PASS
# - C: 6/1000 (0.60%) REJECT   | D: 2/500  (0.40%) PASS
# - E: 3/500  (0.60%) REJECT
REQUIRED_THRESHOLD_SCENARIOS: tuple[ThresholdScenarioSpec, ...] = (
    ThresholdScenarioSpec(
        scenario_id="A",
        description="1,000 records per dataset, 0 failed (0.00%)",
        property_total=1000,
        property_invalid=0,
        buyer_total=1000,
        buyer_invalid=0,
        transaction_total=1000,
        transaction_invalid=0,
        expected_decision="PASS",
    ),
    ThresholdScenarioSpec(
        scenario_id="B",
        description="1,000 records per dataset, 5 failed in property_listings (0.50% exact boundary)",
        property_total=1000,
        property_invalid=5,
        buyer_total=1000,
        buyer_invalid=0,
        transaction_total=1000,
        transaction_invalid=0,
        expected_decision="PASS",
    ),
    ThresholdScenarioSpec(
        scenario_id="C",
        description="1,000 records per dataset, 6 failed in buyer_listings (0.60% > 0.5%)",
        property_total=1000,
        property_invalid=3,
        buyer_total=1000,
        buyer_invalid=6,
        transaction_total=1000,
        transaction_invalid=5,
        expected_decision="REJECT",
    ),
    ThresholdScenarioSpec(
        scenario_id="D",
        description="500 records per dataset, 2 failed per dataset (0.40% <= 0.5%)",
        property_total=500,
        property_invalid=2,
        buyer_total=500,
        buyer_invalid=2,
        transaction_total=500,
        transaction_invalid=2,
        expected_decision="PASS",
    ),
    ThresholdScenarioSpec(
        scenario_id="E",
        description="500 records per dataset, 3 failed in transaction_listings (0.60% > 0.5%)",
        property_total=500,
        property_invalid=0,
        buyer_total=500,
        buyer_invalid=0,
        transaction_total=500,
        transaction_invalid=3,
        expected_decision="REJECT",
    ),
)


def generate_dummy_properties(total: int, invalid_count: int) -> tuple[list[dict[str, Any]], pa.Table]:
    """Generate ``total`` property records with ``invalid_count`` missing required ``location``."""
    if invalid_count < 0 or invalid_count > total:
        raise ValueError(f"invalid_count ({invalid_count}) must be between 0 and total ({total})")
    base_time = datetime(2026, 11, 1, 8, 0, 0)
    rows: list[dict[str, Any]] = []
    for i in range(1, total + 1):
        is_invalid = i > (total - invalid_count)
        ts = base_time + timedelta(minutes=i)
        rows.append(
            {
                "_id": f"PROP-D{i:04d}",
                "name": f"Dummy Property {i}",
                "owner": f"OWNER-D{i:04d}",
                "location": None if is_invalid else "Taguig",
                "type": "Residential Lot",
                "price": 3500000 + (i * 1000),
                "status": "Available",
                "lat": 14.5176,
                "lng": 121.0509,
                "lotSize": 150,
                "documents": "[]",
                "createdAt": ts,
                "updatedAt": ts + timedelta(hours=1),
                "__v": 0,
                "images": "[]",
                "pricePerSqm": 23333,
                "size": 150,
            }
        )
    table = pa.Table.from_pylist(rows, schema=load_validation.STAGE2_SCHEMAS["property_listings"])
    return rows, table


def generate_dummy_buyers(total: int, invalid_count: int) -> tuple[list[dict[str, Any]], pa.Table]:
    """Generate ``total`` buyer records with ``invalid_count`` missing required ``userId``."""
    if invalid_count < 0 or invalid_count > total:
        raise ValueError(f"invalid_count ({invalid_count}) must be between 0 and total ({total})")
    base_time = datetime(2026, 11, 1, 8, 0, 0)
    rows: list[dict[str, Any]] = []
    for i in range(1, total + 1):
        is_invalid = i > (total - invalid_count)
        ts = base_time + timedelta(minutes=i)
        rows.append(
            {
                "_id": f"BUY-D{i:04d}",
                "userId": None if is_invalid else f"USER-D{i:04d}",
                "__v": 0,
                "budgetMax": 6000000,
                "budgetMin": 2500000,
                "createdAt": ts,
                "intendedUse": "Residential",
                "landType": "Residential Lot",
                "location": "Taguig",
                "minLotSize": 100,
                "updatedAt": ts + timedelta(hours=1),
            }
        )
    table = pa.Table.from_pylist(rows, schema=load_validation.STAGE2_SCHEMAS["buyer_listings"])
    return rows, table


def generate_dummy_transactions(
    total: int,
    invalid_count: int,
    valid_property_ids: list[str],
    valid_buyer_user_ids: list[str],
) -> tuple[list[dict[str, Any]], pa.Table]:
    """Generate ``total`` transaction records with ``invalid_count`` unmatched foreign keys."""
    if invalid_count < 0 or invalid_count > total:
        raise ValueError(f"invalid_count ({invalid_count}) must be between 0 and total ({total})")
    healthy_count = total - invalid_count
    if healthy_count > 0 and (not valid_property_ids or not valid_buyer_user_ids):
        raise ValueError("Valid property and buyer IDs are required to generate healthy transactions.")

    base_time = datetime(2026, 11, 2, 9, 0, 0)
    rows: list[dict[str, Any]] = []
    for i in range(1, total + 1):
        is_invalid = i > healthy_count
        ts = base_time + timedelta(minutes=i)
        if is_invalid:
            buyer_id = "USER-DOES-NOT-EXIST"
            property_id = "PROP-DOES-NOT-EXIST"
        else:
            buyer_id = valid_buyer_user_ids[(i - 1) % len(valid_buyer_user_ids)]
            property_id = valid_property_ids[(i - 1) % len(valid_property_ids)]
        rows.append(
            {
                "_id": f"TXN-D{i:04d}",
                "buyerId": buyer_id,
                "propertyId": property_id,
                "amount": float(1500000 + (i * 500)),
                "status": "Completed" if i % 2 == 1 else "Reserved",
                "notes": f"Dummy transaction {i}",
                "createdBy": "ADMIN-D001",
                "completedAt": ts + timedelta(hours=2) if i % 2 == 1 else None,
                "createdAt": ts,
                "updatedAt": ts + timedelta(hours=2),
                "__v": 0,
            }
        )
    table = pa.Table.from_pylist(
        rows, schema=load_validation.STAGE2_SCHEMAS["transaction_listings"]
    )
    return rows, table


def write_dummy_scenario_snapshots(
    spec: ThresholdScenarioSpec,
    raw_dir: Path,
    *,
    timestamp_stamp: str = DUMMY_SNAPSHOT_STAMP,
) -> tuple[dict[str, list[dict[str, Any]]], dict[str, pa.Table], dict[str, Path]]:
    """Generate and write timestamped Stage 1-style Parquet snapshots for a threshold scenario."""
    raw_dir = Path(raw_dir)
    raw_dir.mkdir(parents=True, exist_ok=True)

    prop_rows, prop_table = generate_dummy_properties(spec.property_total, spec.property_invalid)
    buyer_rows, buyer_table = generate_dummy_buyers(spec.buyer_total, spec.buyer_invalid)

    valid_prop_ids = [r["_id"] for r in prop_rows if r["location"] is not None]
    valid_buyer_ids = [r["userId"] for r in buyer_rows if r["userId"] is not None]
    txn_rows, txn_table = generate_dummy_transactions(
        spec.transaction_total,
        spec.transaction_invalid,
        valid_prop_ids,
        valid_buyer_ids,
    )

    records = {
        "property_listings": prop_rows,
        "buyer_listings": buyer_rows,
        "transaction_listings": txn_rows,
    }
    tables = {
        "property_listings": prop_table,
        "buyer_listings": buyer_table,
        "transaction_listings": txn_table,
    }
    paths: dict[str, Path] = {}
    for name, table in tables.items():
        path = raw_dir / f"{name}_{timestamp_stamp}.parquet"
        pq.write_table(table, path, compression="snappy")
        paths[name] = path

    return records, tables, paths
