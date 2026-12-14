# Author: Mark Xander Rey
# Date: 2026-12-12
# Test Suite: Dashboard
# Description: Unit and Streamlit AppTest tests for the read-only SQLite
#              TerraGuide Analytics Reporting Dashboard (dashboard/).

from __future__ import annotations

import os
import sqlite3
import sys
import tempfile
import unittest
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
from streamlit.testing.v1 import AppTest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

import load_sqlite
import load_validation
import transform_business
from dashboard import components, database


class DashboardTests(unittest.TestCase):
    """Tests covering read-only SQLite access, KPI reconciliation, filters, refresh, and Streamlit UI."""

    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.processed_dir = self.root / "processed"
        self.db_path = self.root / "loaded" / "test_reporting.db"
        self.log_path = self.root / "logs" / "load_log.jsonl"
        self.processed_dir.mkdir(parents=True, exist_ok=True)

    def _load_sample_snapshot(
        self,
        *,
        batch_id: str = "BATCH-DASH-001",
        extra_third: bool = False,
    ) -> None:
        ts1 = datetime(2026, 10, 10, 9, 0, 0)
        ts2 = datetime(2026, 11, 15, 14, 30, 0)
        prop_rows = [
            {
                "_id": "PROP-1",
                "name": "BGC Prime Lot",
                "owner": "OWN-1",
                "location": "Taguig",
                "type": "Residential Lot",
                "price": 3000000,
                "status": "Available",
                "lat": 14.55,
                "lng": 121.05,
                "lotSize": 150,
                "documents": "[]",
                "createdAt": ts1,
                "updatedAt": ts1,
                "__v": 0,
                "images": "[]",
                "pricePerSqm": 20000,
                "size": 150,
            },
            {
                "_id": "PROP-2",
                "name": "Makati Corner Lot",
                "owner": "OWN-2",
                "location": "Makati",
                "type": "Commercial Lot",
                "price": 6000000,
                "status": "Sold",
                "lat": 14.56,
                "lng": 121.02,
                "lotSize": 300,
                "documents": "[]",
                "createdAt": ts2,
                "updatedAt": ts2,
                "__v": 0,
                "images": "[]",
                "pricePerSqm": 20000,
                "size": 300,
            },
        ]
        buyer_rows = [
            {
                "_id": "BUY-1",
                "userId": "USER-1",
                "__v": 0,
                "budgetMax": 4000000,
                "budgetMin": 2000000,
                "createdAt": ts1,
                "intendedUse": "Residential",
                "landType": "Residential Lot",
                "location": "Taguig",
                "minLotSize": 120,
                "updatedAt": ts1,
            },
            {
                "_id": "BUY-2",
                "userId": "USER-2",
                "__v": 0,
                "budgetMax": 7000000,
                "budgetMin": 5000000,
                "createdAt": ts2,
                "intendedUse": None,
                "landType": "Commercial Lot",
                "location": None,
                "minLotSize": 250,
                "updatedAt": ts2,
            },
        ]
        tx_rows = [
            {
                "_id": "TXN-1",
                "buyerId": "USER-1",
                "propertyId": "PROP-1",
                "amount": 2950000.0,
                "status": "Pending",
                "notes": "Reservation",
                "createdBy": "ADMIN-1",
                "completedAt": None,
                "createdAt": ts1,
                "updatedAt": ts1,
                "__v": 0,
            },
            {
                "_id": "TXN-2",
                "buyerId": "USER-2",
                "propertyId": "PROP-2",
                "amount": 6000000.0,
                "status": "Completed",
                "notes": "Closed",
                "createdBy": "ADMIN-1",
                "completedAt": ts2,
                "createdAt": ts2,
                "updatedAt": ts2,
                "__v": 0,
            },
        ]

        if extra_third:
            prop_rows.append(
                {
                    "_id": "PROP-3",
                    "name": "Cebu Estate",
                    "owner": "OWN-3",
                    "location": "Cebu",
                    "type": "Residential Lot",
                    "price": 4500000,
                    "status": "Available",
                    "lat": 10.31,
                    "lng": 123.88,
                    "lotSize": 200,
                    "documents": "[]",
                    "createdAt": ts2,
                    "updatedAt": ts2,
                    "__v": 0,
                    "images": "[]",
                    "pricePerSqm": 22500,
                    "size": 200,
                }
            )
            buyer_rows.append(
                {
                    "_id": "BUY-3",
                    "userId": "USER-3",
                    "__v": 0,
                    "budgetMax": 5000000,
                    "budgetMin": 4000000,
                    "createdAt": ts2,
                    "intendedUse": "Investment",
                    "landType": "Residential Lot",
                    "location": "Cebu",
                    "minLotSize": 180,
                    "updatedAt": ts2,
                }
            )
            tx_rows.append(
                {
                    "_id": "TXN-3",
                    "buyerId": "USER-3",
                    "propertyId": "PROP-3",
                    "amount": 4500000.0,
                    "status": "Completed",
                    "notes": "Batch 2 deal",
                    "createdBy": "ADMIN-1",
                    "completedAt": ts2,
                    "createdAt": ts2,
                    "updatedAt": ts2,
                    "__v": 0,
                }
            )

        pq.write_table(
            pa.Table.from_pylist(prop_rows, schema=load_validation.STAGE2_SCHEMAS["property_listings"]),
            self.processed_dir / "property_listings.parquet",
        )
        pq.write_table(
            pa.Table.from_pylist(buyer_rows, schema=load_validation.STAGE2_SCHEMAS["buyer_listings"]),
            self.processed_dir / "buyer_listings.parquet",
        )
        pq.write_table(
            pa.Table.from_pylist(tx_rows, schema=load_validation.STAGE2_SCHEMAS["transaction_listings"]),
            self.processed_dir / "transaction_listings.parquet",
        )

        props_by_id = {r["_id"]: r for r in prop_rows}
        buyers_by_uid = {r["userId"]: r for r in buyer_rows}
        integrated_rows = [
            {
                **tx,
                "buyer_userId": buyers_by_uid[tx["buyerId"]]["userId"],
                "buyer_budgetMin": buyers_by_uid[tx["buyerId"]]["budgetMin"],
                "buyer_budgetMax": buyers_by_uid[tx["buyerId"]]["budgetMax"],
                "buyer_intendedUse": buyers_by_uid[tx["buyerId"]]["intendedUse"],
                "buyer_landType": buyers_by_uid[tx["buyerId"]]["landType"],
                "buyer_location": buyers_by_uid[tx["buyerId"]]["location"],
                "buyer_minLotSize": buyers_by_uid[tx["buyerId"]]["minLotSize"],
                "property_name": props_by_id[tx["propertyId"]]["name"],
                "property_owner": props_by_id[tx["propertyId"]]["owner"],
                "property_location": props_by_id[tx["propertyId"]]["location"],
                "property_type": props_by_id[tx["propertyId"]]["type"],
                "property_price": props_by_id[tx["propertyId"]]["price"],
                "property_status": props_by_id[tx["propertyId"]]["status"],
                "property_lat": props_by_id[tx["propertyId"]]["lat"],
                "property_lng": props_by_id[tx["propertyId"]]["lng"],
                "property_lotSize": props_by_id[tx["propertyId"]]["lotSize"],
                "property_pricePerSqm": props_by_id[tx["propertyId"]]["pricePerSqm"],
                "property_size": props_by_id[tx["propertyId"]]["size"],
            }
            for tx in tx_rows
        ]
        pq.write_table(
            pa.Table.from_pylist(integrated_rows, schema=transform_business.INTEGRATED_SCHEMA),
            self.processed_dir / "integrated_transactions.parquet",
        )

        load_sqlite.load_sqlite_all(
            processed_dir=self.processed_dir,
            db_path=self.db_path,
            batch_id=batch_id,
            log_path=self.log_path,
        )

    def test_01_readonly_connection_blocks_database_writes(self) -> None:
        self._load_sample_snapshot()
        conn = database.connect_readonly(self.db_path)
        try:
            with self.assertRaises(sqlite3.OperationalError):
                conn.execute("DELETE FROM properties")
            with self.assertRaises(sqlite3.OperationalError):
                conn.execute(
                    "INSERT INTO properties (_id, location, price, status, load_run_id, loaded_at) "
                    "VALUES ('HACK', 'X', 1, 'Available', 'r', '2026-12-12T00:00:00Z')"
                )
        finally:
            conn.close()

    def test_02_missing_database_and_missing_tables_handled_safely(self) -> None:
        missing_path = self.root / "does_not_exist.db"
        status = database.inspect_database_status(missing_path)
        self.assertFalse(status.exists)
        self.assertFalse(missing_path.exists())
        with self.assertRaises(database.MissingDatabaseError):
            database.connect_readonly(missing_path)

        partial_db = self.root / "partial.db"
        conn = sqlite3.connect(str(partial_db))
        conn.execute("CREATE TABLE properties (_id TEXT PRIMARY KEY)")
        conn.commit()
        conn.close()
        partial_status = database.inspect_database_status(partial_db)
        self.assertTrue(partial_status.exists)
        self.assertFalse(partial_status.has_all_required_tables)
        self.assertIn("buyers", partial_status.missing_tables)

    def test_03_empty_database_returns_zero_kpis_and_empty_state(self) -> None:
        load_sqlite.init_sqlite_database(self.db_path)
        status = database.inspect_database_status(self.db_path)
        self.assertTrue(status.has_all_required_tables)
        self.assertTrue(status.is_empty)
        kpis = database.fetch_overview_kpis(self.db_path)
        self.assertEqual(kpis["total_properties"], 0)
        self.assertEqual(kpis["total_buyers"], 0)
        self.assertEqual(kpis["total_transactions"], 0)
        self.assertEqual(kpis["total_transaction_volume"], 0.0)
        self.assertIsNone(kpis["avg_property_price"])
        self.assertEqual(components.format_php(kpis["avg_property_price"]), "—")

    def test_04_kpis_match_direct_sql_and_currency_formatting(self) -> None:
        self._load_sample_snapshot()
        kpis = database.fetch_overview_kpis(self.db_path)

        conn = database.connect_readonly(self.db_path)
        try:
            self.assertEqual(
                kpis["total_properties"],
                conn.execute("SELECT COUNT(*) FROM properties").fetchone()[0],
            )
            self.assertEqual(
                kpis["total_buyers"],
                conn.execute("SELECT COUNT(*) FROM buyers").fetchone()[0],
            )
            self.assertEqual(
                kpis["total_transactions"],
                conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0],
            )
            self.assertAlmostEqual(
                kpis["total_transaction_volume"],
                conn.execute("SELECT SUM(amount) FROM transactions").fetchone()[0],
            )
            self.assertAlmostEqual(
                kpis["avg_property_price"],
                conn.execute("SELECT AVG(price) FROM properties").fetchone()[0],
            )
        finally:
            conn.close()

        self.assertEqual(kpis["latest_etl_status"], "SUCCESS")
        self.assertEqual(kpis["latest_batch_id"], "BATCH-DASH-001")
        self.assertEqual(components.format_php(kpis["avg_property_price"]), "₱4,500,000.00")
        self.assertEqual(components.format_php(kpis["total_transaction_volume"]), "₱8,950,000.00")

    def test_05_filters_and_parameterized_queries(self) -> None:
        self._load_sample_snapshot()
        # Property filters
        taguig = database.fetch_properties(self.db_path, locations=["Taguig"])
        self.assertEqual(list(taguig["_id"]), ["PROP-1"])

        high_price = database.fetch_properties(self.db_path, min_price=5000000, max_price=7000000)
        self.assertEqual(list(high_price["_id"]), ["PROP-2"])

        # Parameterized safety against SQL injection attempt
        injected = database.fetch_properties(self.db_path, locations=["Taguig' OR '1'='1"])
        self.assertTrue(injected.empty)

        # Transaction filters (uses actual status values, not assuming all are Completed)
        pending_tx = database.fetch_transactions(self.db_path, statuses=["Pending"])
        self.assertEqual(list(pending_tx["_id"]), ["TXN-1"])

        nov_tx = database.fetch_transactions(
            self.db_path, start_date="2026-11-01", end_date="2026-11-30"
        )
        self.assertEqual(list(nov_tx["_id"]), ["TXN-2"])

    def test_06_refresh_displays_newly_loaded_batch_data(self) -> None:
        self._load_sample_snapshot(batch_id="BATCH-REFRESH-1", extra_third=False)
        kpis_v1 = database.fetch_overview_kpis(self.db_path)
        self.assertEqual(kpis_v1["total_properties"], 2)
        self.assertEqual(kpis_v1["latest_batch_id"], "BATCH-REFRESH-1")

        # Load a new batch into SQLite; dashboard queries must immediately reflect new data.
        self._load_sample_snapshot(batch_id="BATCH-REFRESH-2", extra_third=True)
        kpis_v2 = database.fetch_overview_kpis(self.db_path)
        self.assertEqual(kpis_v2["total_properties"], 3)
        self.assertEqual(kpis_v2["total_buyers"], 3)
        self.assertEqual(kpis_v2["total_transactions"], 3)
        self.assertEqual(kpis_v2["latest_batch_id"], "BATCH-REFRESH-2")
        self.assertAlmostEqual(kpis_v2["total_transaction_volume"], 13450000.0)

    def test_07_streamlit_apptest_renders_all_six_pages_and_empty_missing_states(self) -> None:
        app_file = str(ROOT / "dashboard" / "app.py")

        # 1. Missing database renders clear error without crashing.
        missing_db = str(self.root / "missing.db")
        with patch.object(database, "DEFAULT_SQLITE_PATH", Path(missing_db)):
            at_missing = AppTest.from_file(app_file).run(timeout=30)
            self.assertFalse(at_missing.exception)
            self.assertTrue(any("not found" in e.value.lower() for e in at_missing.error))

        # 2. Empty database renders empty state message without fabricated data.
        empty_db = self.root / "empty.db"
        load_sqlite.init_sqlite_database(empty_db)
        with patch.object(database, "DEFAULT_SQLITE_PATH", empty_db):
            at_empty = AppTest.from_file(app_file).run(timeout=30)
            self.assertFalse(at_empty.exception)
            self.assertTrue(
                any("No reporting data available" in info.value for info in at_empty.info)
            )

        # 3. Populated database renders all 6 pages cleanly with live DB metrics.
        self._load_sample_snapshot(batch_id="BATCH-UI-001", extra_third=True)
        with patch.object(database, "DEFAULT_SQLITE_PATH", self.db_path):
            at = AppTest.from_file(app_file).run(timeout=30)
            self.assertFalse(at.exception)
            metric_values = {m.label: m.value for m in at.metric}
            self.assertEqual(metric_values["Total Properties"], "3")
            self.assertEqual(metric_values["Total Buyers"], "3")
            self.assertEqual(metric_values["Total Transactions"], "3")
            self.assertEqual(metric_values["Total Transaction Volume"], "₱13,450,000.00")
            self.assertEqual(metric_values["Average Property Price"], "₱4,500,000.00")
            self.assertEqual(metric_values["Latest ETL Batch Status"], "SUCCESS")

            for page in (
                "Property Analytics",
                "Buyer Analytics",
                "Transaction Analytics",
                "Buyer–Property Integration",
                "ETL Monitoring & Data Quality",
            ):
                at.sidebar.radio[0].set_value(page).run(timeout=30)
                self.assertFalse(at.exception, f"Page {page!r} raised an exception: {at.exception}")


if __name__ == "__main__":
    unittest.main()
