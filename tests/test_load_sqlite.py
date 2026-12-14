# Author: Mark Xander Rey
# Date: 2026-12-12
# Test Suite: Loading
# Description: Unit and integration tests for Stage 3 SQLite full-reload loading
#              (src/load_sqlite.py and src/load.py --target sqlite|both) using
#              isolated temporary SQLite databases.

from __future__ import annotations

import io
import json
import sqlite3
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

import dummy_threshold_data
import load
import load_sqlite
import load_validation
import quality_gate
import transform_business


class SQLiteLoadingTests(unittest.TestCase):
    """Tests covering all 12 required Stage 3 SQLite integration test cases."""

    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.processed_dir = self.root / "processed"
        self.loaded_dir = self.root / "loaded"
        self.db_path = self.root / "sqlite" / "test_teraguide_reporting.db"
        self.log_path = self.root / "logs" / "load_log.jsonl"
        self.processed_dir.mkdir(parents=True, exist_ok=True)
        self.loaded_dir.mkdir(parents=True, exist_ok=True)

    def _write_snapshot(
        self,
        *,
        prop_ids: tuple[str, ...] = ("PROP-1", "PROP-2"),
        buyer_pairs: tuple[tuple[str, str], ...] = (("BUY-1", "USER-1"), ("BUY-2", "USER-2")),
        tx_specs: tuple[tuple[str, str, str, float], ...] = (
            ("TXN-1", "USER-1", "PROP-1", 1500000.0),
            ("TXN-2", "USER-2", "PROP-2", 2500000.0),
        ),
        include_integrated: bool = True,
        prop_price_offset: int = 0,
    ) -> dict[str, Path]:
        ts = datetime(2026, 11, 1, 8, 0, 0)
        prop_rows = [
            {
                "_id": pid,
                "name": f"Property {pid}",
                "owner": f"OWNER-{pid}",
                "location": "Taguig",
                "type": "Residential Lot",
                "price": 3000000 + prop_price_offset,
                "status": "Available",
                "lat": 14.5176,
                "lng": 121.0509,
                "lotSize": 150,
                "documents": "[]",
                "createdAt": ts,
                "updatedAt": ts,
                "__v": 0,
                "images": "[]",
                "pricePerSqm": 20000,
                "size": 150,
            }
            for pid in prop_ids
        ]
        buyer_rows = [
            {
                "_id": bid,
                "userId": uid,
                "__v": 0,
                "budgetMax": 6000000,
                "budgetMin": 2000000,
                "createdAt": ts,
                "intendedUse": "Residential",
                "landType": "Residential Lot",
                "location": "Taguig",
                "minLotSize": 100,
                "updatedAt": ts,
            }
            for bid, uid in buyer_pairs
        ]
        tx_rows = [
            {
                "_id": tid,
                "buyerId": uid,
                "propertyId": pid,
                "amount": amt,
                "status": "Completed",
                "notes": f"Note {tid}",
                "createdBy": "ADMIN-1",
                "completedAt": ts,
                "createdAt": ts,
                "updatedAt": ts,
                "__v": 0,
            }
            for tid, uid, pid, amt in tx_specs
        ]

        paths: dict[str, Path] = {}
        pq.write_table(
            pa.Table.from_pylist(prop_rows, schema=load_validation.STAGE2_SCHEMAS["property_listings"]),
            self.processed_dir / "property_listings.parquet",
        )
        paths["property_listings"] = self.processed_dir / "property_listings.parquet"
        pq.write_table(
            pa.Table.from_pylist(buyer_rows, schema=load_validation.STAGE2_SCHEMAS["buyer_listings"]),
            self.processed_dir / "buyer_listings.parquet",
        )
        paths["buyer_listings"] = self.processed_dir / "buyer_listings.parquet"
        pq.write_table(
            pa.Table.from_pylist(tx_rows, schema=load_validation.STAGE2_SCHEMAS["transaction_listings"]),
            self.processed_dir / "transaction_listings.parquet",
        )
        paths["transaction_listings"] = self.processed_dir / "transaction_listings.parquet"

        integrated_path = self.processed_dir / "integrated_transactions.parquet"
        if include_integrated:
            props_by_id = {r["_id"]: r for r in prop_rows}
            buyers_by_uid = {r["userId"]: r for r in buyer_rows}
            integrated_rows = []
            for tx in tx_rows:
                b = buyers_by_uid[tx["buyerId"]]
                p = props_by_id[tx["propertyId"]]
                integrated_rows.append(
                    {
                        **tx,
                        "buyer_userId": b["userId"],
                        "buyer_budgetMin": b["budgetMin"],
                        "buyer_budgetMax": b["budgetMax"],
                        "buyer_intendedUse": b["intendedUse"],
                        "buyer_landType": b["landType"],
                        "buyer_location": b["location"],
                        "buyer_minLotSize": b["minLotSize"],
                        "property_name": p["name"],
                        "property_owner": p["owner"],
                        "property_location": p["location"],
                        "property_type": p["type"],
                        "property_price": p["price"],
                        "property_status": p["status"],
                        "property_lat": p["lat"],
                        "property_lng": p["lng"],
                        "property_lotSize": p["lotSize"],
                        "property_pricePerSqm": p["pricePerSqm"],
                        "property_size": p["size"],
                    }
                )
            pq.write_table(
                pa.Table.from_pylist(integrated_rows, schema=transform_business.INTEGRATED_SCHEMA),
                integrated_path,
            )
            paths["integrated_transactions"] = integrated_path
        elif integrated_path.exists():
            integrated_path.unlink()

        return paths

    # 1. Database and table initialization
    def test_01_database_and_six_table_initialization(self) -> None:
        db = load_sqlite.init_sqlite_database(self.db_path)
        self.assertTrue(db.is_file())
        conn = load_sqlite.connect_sqlite(db)
        try:
            tables = {
                row["name"]
                for row in conn.execute(
                    "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
                ).fetchall()
            }
            self.assertEqual(
                tables,
                {
                    "properties",
                    "buyers",
                    "transactions",
                    "integrated_transactions",
                    "load_log",
                    "rejected_records",
                },
            )
            fk_enabled = conn.execute("PRAGMA foreign_keys").fetchone()[0]
            self.assertEqual(fk_enabled, 1)
        finally:
            conn.close()

    # 2. Primary-key and foreign-key enforcement
    def test_02_primary_key_and_foreign_key_enforcement(self) -> None:
        load_sqlite.init_sqlite_database(self.db_path)
        conn = load_sqlite.connect_sqlite(self.db_path)
        try:
            # Foreign key violation: inserting transaction without parent property/buyer fails.
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute(
                    """
                    INSERT INTO transactions (
                        _id, buyerId, propertyId, amount, status, load_batch_id, load_run_id, loaded_at
                    ) VALUES ('T1', 'NO-USER', 'NO-PROP', 100.0, 'Completed', 'b1', 'r1', '2026-12-12T00:00:00Z')
                    """
                )
            # Insert valid parent property and buyer, then verify duplicate PK and duplicate userId fail.
            conn.execute(
                """
                INSERT INTO properties (_id, location, price, status, load_batch_id, load_run_id, loaded_at)
                VALUES ('P1', 'Taguig', 1000, 'Available', 'b1', 'r1', '2026-12-12T00:00:00Z')
                """
            )
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute(
                    """
                    INSERT INTO properties (_id, location, price, status, load_batch_id, load_run_id, loaded_at)
                    VALUES ('P1', 'Makati', 2000, 'Available', 'b1', 'r1', '2026-12-12T00:00:00Z')
                    """
                )
            conn.execute(
                """
                INSERT INTO buyers (_id, userId, load_batch_id, load_run_id, loaded_at)
                VALUES ('B1', 'U1', 'b1', 'r1', '2026-12-12T00:00:00Z')
                """
            )
            with self.assertRaises(sqlite3.IntegrityError):
                conn.execute(
                    """
                    INSERT INTO buyers (_id, userId, load_batch_id, load_run_id, loaded_at)
                    VALUES ('B2', 'U1', 'b1', 'r1', '2026-12-12T00:00:00Z')
                    """
                )
        finally:
            conn.close()

    # 3, 4, 5. Successful full-snapshot loading, parent-before-child order, and record-count reconciliation
    def test_03_04_05_successful_full_load_order_and_reconciliation(self) -> None:
        self._write_snapshot()
        result = load_sqlite.load_sqlite_all(
            processed_dir=self.processed_dir,
            db_path=self.db_path,
            batch_id="batch-sqlite-001",
            load_run_id="run-sqlite-001",
            transformation_run_id="trn-001",
            log_path=self.log_path,
        )
        self.assertTrue(result.committed)
        self.assertEqual(
            [r.table_name for r in result.table_results],
            ["properties", "buyers", "transactions", "integrated_transactions"],
        )
        for tbl_res in result.table_results:
            self.assertEqual(tbl_res.input_rows, 2)
            self.assertEqual(tbl_res.loaded_rows, 2)
            self.assertEqual(tbl_res.rejected_rows, 0)

        conn = load_sqlite.connect_sqlite(self.db_path)
        try:
            for table in ("properties", "buyers", "transactions", "integrated_transactions"):
                cnt = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
                self.assertEqual(cnt, 2)
            self.assertEqual(conn.execute("PRAGMA foreign_key_check").fetchall(), [])
            log_rows = conn.execute(
                "SELECT table_name, final_load_status, loaded_record_count FROM load_log WHERE batch_id='batch-sqlite-001'"
            ).fetchall()
            self.assertEqual(len(log_rows), 4)
            self.assertTrue(all(r["final_load_status"] == "SUCCESS" for r in log_rows))
        finally:
            conn.close()

    # 6. Duplicate batch rejection
    def test_06_duplicate_batch_rejection(self) -> None:
        self._write_snapshot()
        load_sqlite.load_sqlite_all(
            processed_dir=self.processed_dir,
            db_path=self.db_path,
            batch_id="batch-dup-1",
            log_path=self.log_path,
        )
        with self.assertRaises(load_sqlite.DuplicateBatchError):
            load_sqlite.load_sqlite_all(
                processed_dir=self.processed_dir,
                db_path=self.db_path,
                batch_id="batch-dup-1",
                log_path=self.log_path,
            )

        conn = load_sqlite.connect_sqlite(self.db_path)
        try:
            rejected_logs = conn.execute(
                "SELECT * FROM load_log WHERE batch_id='batch-dup-1' AND error_type='DUPLICATE_BATCH_ERROR'"
            ).fetchall()
            self.assertEqual(len(rejected_logs), 1)
            self.assertEqual(rejected_logs[0]["final_load_status"], "REJECTED")
        finally:
            conn.close()

    # 7 & 8. Full reload replaces previous records, removes deleted source records, preserves load_log history
    def test_07_08_full_reload_replaces_records_removes_deleted_and_preserves_load_log(self) -> None:
        self._write_snapshot(
            prop_ids=("PROP-1", "PROP-2"),
            buyer_pairs=(("BUY-1", "USER-1"), ("BUY-2", "USER-2")),
            tx_specs=(
                ("TXN-1", "USER-1", "PROP-1", 1500000.0),
                ("TXN-2", "USER-2", "PROP-2", 2500000.0),
            ),
            prop_price_offset=0,
        )
        load_sqlite.load_sqlite_all(
            processed_dir=self.processed_dir,
            db_path=self.db_path,
            batch_id="batch-v1",
            log_path=self.log_path,
        )

        # Second snapshot deletes PROP-2/BUY-2/TXN-2, updates PROP-1 price, adds PROP-3/BUY-3/TXN-3.
        self._write_snapshot(
            prop_ids=("PROP-1", "PROP-3"),
            buyer_pairs=(("BUY-1", "USER-1"), ("BUY-3", "USER-3")),
            tx_specs=(
                ("TXN-1", "USER-1", "PROP-1", 1800000.0),
                ("TXN-3", "USER-3", "PROP-3", 3100000.0),
            ),
            prop_price_offset=500000,
        )
        load_sqlite.load_sqlite_all(
            processed_dir=self.processed_dir,
            db_path=self.db_path,
            batch_id="batch-v2",
            log_path=self.log_path,
        )

        conn = load_sqlite.connect_sqlite(self.db_path)
        try:
            prop_ids = [r["_id"] for r in conn.execute("SELECT _id FROM properties ORDER BY _id")]
            self.assertEqual(prop_ids, ["PROP-1", "PROP-3"])
            self.assertNotIn("PROP-2", prop_ids)
            p1_price = conn.execute("SELECT price FROM properties WHERE _id='PROP-1'").fetchone()[0]
            self.assertEqual(p1_price, 3500000)
            tx_ids = [r["_id"] for r in conn.execute("SELECT _id FROM transactions ORDER BY _id")]
            self.assertEqual(tx_ids, ["TXN-1", "TXN-3"])
            # Historical load_log entries from batch-v1 must remain intact alongside batch-v2.
            batches_logged = {
                r["batch_id"] for r in conn.execute("SELECT DISTINCT batch_id FROM load_log")
            }
            self.assertEqual(batches_logged, {"batch-v1", "batch-v2"})
        finally:
            conn.close()

    # 9 & 11. Rollback preserves previous reporting data after simulated failure & logs FAILED batch
    def test_09_11_rollback_preserves_previous_data_and_logs_failed_batch(self) -> None:
        self._write_snapshot(prop_ids=("PROP-1",), buyer_pairs=(("BUY-1", "USER-1"),), tx_specs=(("TXN-1", "USER-1", "PROP-1", 1500000.0),))
        load_sqlite.load_sqlite_all(
            processed_dir=self.processed_dir,
            db_path=self.db_path,
            batch_id="batch-good-prev",
            log_path=self.log_path,
        )

        # Prepare new snapshot, then inject a simulated critical failure mid-transaction before COMMIT.
        self._write_snapshot(
            prop_ids=("PROP-NEW",),
            buyer_pairs=(("BUY-NEW", "USER-NEW"),),
            tx_specs=(("TXN-NEW", "USER-NEW", "PROP-NEW", 9999999.0),),
        )

        def fail_before_commit(_conn: sqlite3.Connection) -> None:
            raise sqlite3.OperationalError("Simulated mid-batch disk I/O error")

        with self.assertRaises(load_sqlite.SQLiteLoadError):
            load_sqlite.load_sqlite_all(
                processed_dir=self.processed_dir,
                db_path=self.db_path,
                batch_id="batch-fail-mid",
                log_path=self.log_path,
                post_insert_hook=fail_before_commit,
            )

        conn = load_sqlite.connect_sqlite(self.db_path)
        try:
            # Previous reporting data MUST remain completely intact (rollback worked).
            self.assertEqual(
                [r["_id"] for r in conn.execute("SELECT _id FROM properties")],
                ["PROP-1"],
            )
            self.assertEqual(
                [r["_id"] for r in conn.execute("SELECT _id FROM transactions")],
                ["TXN-1"],
            )
            # Failed batch MUST be logged in load_log without committing partial reporting data.
            failed_rows = conn.execute(
                "SELECT final_load_status, error_type, error_message FROM load_log WHERE batch_id='batch-fail-mid'"
            ).fetchall()
            self.assertEqual(len(failed_rows), 1)
            self.assertEqual(failed_rows[0]["final_load_status"], "FAILED")
            self.assertIn("Simulated mid-batch disk I/O error", failed_rows[0]["error_message"])
        finally:
            conn.close()

    # 10. Quality-gate rejection prevents SQLite loading and preserves prior data
    def test_10_quality_gate_rejection_prevents_sqlite_loading(self) -> None:
        self._write_snapshot(prop_ids=("PROP-KEEP",), buyer_pairs=(("BUY-KEEP", "USER-KEEP"),), tx_specs=(("TXN-KEEP", "USER-KEEP", "PROP-KEEP", 1000.0),))
        load_sqlite.load_sqlite_all(
            processed_dir=self.processed_dir,
            db_path=self.db_path,
            batch_id="batch-prior-ok",
            log_path=self.log_path,
        )

        # Write a batch exceeding 0.5% (buyer_listings: 2/200 = 1.0% > 0.5%) into processed_dir.
        spec = dummy_threshold_data.ThresholdScenarioSpec(
            scenario_id="SQLITE_GATE_REJECT",
            description="2/200 invalid buyers (1.0%)",
            property_total=200,
            property_invalid=0,
            buyer_total=200,
            buyer_invalid=2,
            transaction_total=200,
            transaction_invalid=0,
            expected_decision="REJECT",
        )
        _, tables, _ = dummy_threshold_data.write_dummy_scenario_snapshots(
            spec, self.root / "bad_raw"
        )
        for name, table in tables.items():
            pq.write_table(table, self.processed_dir / f"{name}.parquet")
        (self.processed_dir / "integrated_transactions.parquet").unlink(missing_ok=True)

        with self.assertRaises(quality_gate.QualityGateRejectedError):
            load_sqlite.load_sqlite_all(
                processed_dir=self.processed_dir,
                db_path=self.db_path,
                batch_id="batch-gate-reject",
                log_path=self.log_path,
            )

        conn = load_sqlite.connect_sqlite(self.db_path)
        try:
            self.assertEqual(
                [r["_id"] for r in conn.execute("SELECT _id FROM properties")],
                ["PROP-KEEP"],
            )
            gate_log = conn.execute(
                "SELECT final_load_status, error_type FROM load_log WHERE batch_id='batch-gate-reject'"
            ).fetchone()
            self.assertIsNotNone(gate_log)
            self.assertEqual(gate_log["final_load_status"], "REJECTED")
            self.assertEqual(gate_log["error_type"], "QUALITY_GATE_REJECTED")
        finally:
            conn.close()

    # 12. Successful rerun after prior failed batch + dual CLI (--target both)
    def test_12_successful_rerun_after_failed_batch_and_dual_cli_target_both(self) -> None:
        self._write_snapshot()

        def fail_once(_conn: sqlite3.Connection) -> None:
            raise RuntimeError("Transient error on first attempt")

        with self.assertRaises(load_sqlite.SQLiteLoadError):
            load_sqlite.load_sqlite_all(
                processed_dir=self.processed_dir,
                db_path=self.db_path,
                batch_id="batch-retry-1",
                log_path=self.log_path,
                post_insert_hook=fail_once,
            )

        # Rerun the SAME batch_id after the cause is resolved: must succeed because prior status was FAILED.
        stdout = io.StringIO()
        stderr = io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            exit_code = load.main(
                [
                    "--target",
                    "both",
                    "--processed-dir",
                    str(self.processed_dir),
                    "--loaded-dir",
                    str(self.loaded_dir),
                    "--sqlite-path",
                    str(self.db_path),
                    "--log-path",
                    str(self.log_path),
                    "--batch-id",
                    "batch-retry-1",
                ]
            )
        self.assertEqual(exit_code, 0, stderr.getvalue())
        self.assertTrue((self.loaded_dir / "integrated_transactions.csv").is_file())

        conn = load_sqlite.connect_sqlite(self.db_path)
        try:
            self.assertEqual(
                conn.execute("SELECT COUNT(*) FROM integrated_transactions").fetchone()[0], 2
            )
            statuses = [
                r["final_load_status"]
                for r in conn.execute(
                    "SELECT final_load_status FROM load_log WHERE batch_id='batch-retry-1' ORDER BY log_id"
                )
            ]
            self.assertEqual(statuses[0], "FAILED")
            self.assertEqual(statuses.count("SUCCESS"), 4)
        finally:
            conn.close()

    # 13. CLI rejects --dataset when combined with --target sqlite or --target both
    def test_13_cli_rejects_dataset_with_sqlite_or_both_targets(self) -> None:
        self._write_snapshot()
        for target in ("sqlite", "both"):
            stdout = io.StringIO()
            stderr = io.StringIO()
            with redirect_stdout(stdout), redirect_stderr(stderr):
                exit_code = load.main(
                    [
                        "--dataset",
                        "property_listings",
                        "--target",
                        target,
                        "--processed-dir",
                        str(self.processed_dir),
                        "--loaded-dir",
                        str(self.loaded_dir),
                        "--sqlite-path",
                        str(self.db_path),
                        "--log-path",
                        str(self.log_path),
                    ]
                )
            self.assertEqual(exit_code, 1)
            self.assertIn("--dataset cannot be combined", stderr.getvalue())
            self.assertIn("whole-batch full reload", stderr.getvalue())
            self.assertFalse(self.db_path.exists())
            self.assertFalse((self.loaded_dir / "property_listings.csv").exists())

    # 14. Dual-target (--target both): CSV succeeds, SQLite fails -> CSV updated, SQLite rolled back
    def test_14_dual_target_csv_succeeds_then_sqlite_fails_preserves_prior_sqlite_snapshot(self) -> None:
        # Initial successful dual load with batch-v1 (PROP-1).
        self._write_snapshot(
            prop_ids=("PROP-1",),
            buyer_pairs=(("BUY-1", "USER-1"),),
            tx_specs=(("TXN-1", "USER-1", "PROP-1", 1500000.0),),
        )
        stdout = io.StringIO()
        stderr = io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            first_exit = load.main(
                [
                    "--target",
                    "both",
                    "--processed-dir",
                    str(self.processed_dir),
                    "--loaded-dir",
                    str(self.loaded_dir),
                    "--sqlite-path",
                    str(self.db_path),
                    "--log-path",
                    str(self.log_path),
                    "--batch-id",
                    "batch-dual-v1",
                ]
            )
        self.assertEqual(first_exit, 0, stderr.getvalue())

        # Prepare a new snapshot (PROP-2) but reuse the already-completed batch-dual-v1 ID:
        # CSV runs first and publishes PROP-2; SQLite runs second and rejects duplicate batch_id.
        self._write_snapshot(
            prop_ids=("PROP-2",),
            buyer_pairs=(("BUY-2", "USER-2"),),
            tx_specs=(("TXN-2", "USER-2", "PROP-2", 2500000.0),),
        )
        stdout2 = io.StringIO()
        stderr2 = io.StringIO()
        with redirect_stdout(stdout2), redirect_stderr(stderr2):
            second_exit = load.main(
                [
                    "--target",
                    "both",
                    "--processed-dir",
                    str(self.processed_dir),
                    "--loaded-dir",
                    str(self.loaded_dir),
                    "--sqlite-path",
                    str(self.db_path),
                    "--log-path",
                    str(self.log_path),
                    "--batch-id",
                    "batch-dual-v1",
                ]
            )

        self.assertEqual(second_exit, 1)
        self.assertIn("Duplicate batch rejected", stderr2.getvalue())

        # Documented behavior: CSV was published first and contains PROP-2,
        # while SQLite rolled back / preserved the previous snapshot (PROP-1).
        csv_text = (self.loaded_dir / "property_listings.csv").read_text(encoding="utf-8")
        self.assertIn("PROP-2", csv_text)
        self.assertNotIn("PROP-1", csv_text)

        conn = load_sqlite.connect_sqlite(self.db_path)
        try:
            self.assertEqual(
                [r["_id"] for r in conn.execute("SELECT _id FROM properties")],
                ["PROP-1"],
            )
            self.assertEqual(
                [r["_id"] for r in conn.execute("SELECT _id FROM integrated_transactions")],
                ["TXN-1"],
            )
            dup_logs = conn.execute(
                "SELECT final_load_status, error_type FROM load_log "
                "WHERE batch_id='batch-dual-v1' AND error_type='DUPLICATE_BATCH_ERROR'"
            ).fetchall()
            self.assertEqual(len(dup_logs), 1)
            self.assertEqual(dup_logs[0]["final_load_status"], "REJECTED")
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main()
