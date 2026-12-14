# Author: Mark Xander Rey
# Date: 2026-12-13
# Test Suite: Transformation & Loading Lineage
# Description: End-to-end unit and integration tests for transformation_run_id
#              generation, Stage 2 -> Stage 3 handover, SQLite load_log
#              traceability, failure/rollback preservation, SHA-256 integrity,
#              historical NULL compatibility, and Streamlit dashboard lineage.

from __future__ import annotations

import json
import sqlite3
import sys
import tempfile
import unittest
import uuid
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

import dummy_threshold_data
import load_sqlite
import load_validation
import quality_gate
from dashboard import database


class TransformationRunIdLineageTests(unittest.TestCase):
    """Covers all 12 transformation_run_id traceability and compatibility requirements."""

    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.raw_dir = self.root / "raw"
        self.processed_dir = self.root / "processed"
        self.quarantine_dir = self.root / "quarantine"
        self.loaded_dir = self.root / "loaded"
        self.db_path = self.root / "sqlite" / "test_lineage.db"
        self.transform_log = self.root / "logs" / "transformation_log.jsonl"
        self.load_log = self.root / "logs" / "load_log.jsonl"
        self.raw_dir.mkdir(parents=True, exist_ok=True)

    def _write_raw_snapshot(self, stamp: str = "20261213T000000Z") -> None:
        ts = datetime(2026, 12, 1, 10, 0, 0)
        props = [
            {
                "_id": f"PROP-{i}",
                "name": f"Lot {i}",
                "owner": f"OWN-{i}",
                "location": "Taguig",
                "type": "Residential Lot",
                "price": 3000000 + i * 500000,
                "status": "Available",
                "lat": 14.55,
                "lng": 121.05,
                "lotSize": 150,
                "documents": "[]",
                "createdAt": ts,
                "updatedAt": ts,
                "__v": 0,
                "images": "[]",
                "pricePerSqm": 20000,
                "size": 150,
            }
            for i in (1, 2)
        ]
        buyers = [
            {
                "_id": f"BUY-{i}",
                "userId": f"USER-{i}",
                "__v": 0,
                "budgetMax": 5000000,
                "budgetMin": 2000000,
                "createdAt": ts,
                "intendedUse": "Residential",
                "landType": "Residential Lot",
                "location": "Taguig",
                "minLotSize": 100,
                "updatedAt": ts,
            }
            for i in (1, 2)
        ]
        txs = [
            {
                "_id": f"TXN-{i}",
                "buyerId": f"USER-{i}",
                "propertyId": f"PROP-{i}",
                "amount": 3200000.0 + i * 100000.0,
                "status": "Completed",
                "notes": f"Deal {i}",
                "createdBy": "ADMIN-1",
                "completedAt": ts,
                "createdAt": ts,
                "updatedAt": ts,
                "__v": 0,
            }
            for i in (1, 2)
        ]
        pq.write_table(
            pa.Table.from_pylist(props, schema=load_validation.STAGE2_SCHEMAS["property_listings"]),
            self.raw_dir / f"property_listings_{stamp}.parquet",
        )
        pq.write_table(
            pa.Table.from_pylist(buyers, schema=load_validation.STAGE2_SCHEMAS["buyer_listings"]),
            self.raw_dir / f"buyer_listings_{stamp}.parquet",
        )
        pq.write_table(
            pa.Table.from_pylist(txs, schema=load_validation.STAGE2_SCHEMAS["transaction_listings"]),
            self.raw_dir / f"transaction_listings_{stamp}.parquet",
        )

    # Cases 1, 2, 3, 4: Unique UUID generation, shared across all Stage 2 datasets, distinct per run, handover persisted
    def test_01_02_03_04_stage2_generates_unique_shared_transformation_run_id_and_handover(self) -> None:
        self._write_raw_snapshot()
        res1 = quality_gate.run_quality_gated_stage2_to_stage3(
            "BATCH-TRN-001",
            raw_dir=self.raw_dir,
            processed_dir=self.processed_dir,
            quarantine_dir=self.quarantine_dir,
            loaded_dir=self.loaded_dir,
            transform_log_path=self.transform_log,
            load_log_path=self.load_log,
        )
        # Valid UUID
        parsed_uuid = uuid.UUID(res1.transformation_run_id)
        self.assertEqual(str(parsed_uuid), res1.transformation_run_id)
        self.assertEqual(res1.quality_gate_report.transformation_run_id, res1.transformation_run_id)
        self.assertEqual(res1.quality_gate_report.transformation_status, "SUCCESS")
        self.assertIsNotNone(res1.quality_gate_report.transformation_timestamp)
        self.assertIn("integrated_transactions", res1.quality_gate_report.processed_files)
        self.assertIsNotNone(res1.quality_gate_report.b01_output_path)

        # All 4 Stage 2 logged datasets share the exact same transformation_run_id
        trn_entries = [
            json.loads(line)
            for line in self.transform_log.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        self.assertEqual(len(trn_entries), 4)
        self.assertEqual({e["dataset_name"] for e in trn_entries}, {
            "property_listings", "buyer_listings", "transaction_listings", "integrated_transactions"
        })
        self.assertEqual({e["run_id"] for e in trn_entries}, {res1.transformation_run_id})

        # Stage 3 CSV load_run_id is distinct from Stage 2 transformation_run_id
        for csv_res in res1.stage3_results:
            self.assertNotEqual(csv_res.load_run_id, res1.transformation_run_id)
            self.assertEqual(csv_res.log_record["transformation_run_id"], res1.transformation_run_id)

        # Handover JSON persisted and verified
        handover = quality_gate.read_verified_stage2_handover(
            self.processed_dir, batch_id="BATCH-TRN-001"
        )
        self.assertIsNotNone(handover)
        self.assertEqual(handover["transformation_run_id"], res1.transformation_run_id)
        self.assertEqual(handover["batch_id"], "BATCH-TRN-001")
        self.assertEqual(handover["quality_gate_decision"], "PASS")
        self.assertEqual(handover["transformation_status"], "SUCCESS")

        # Separate Stage 2 execution generates a DIFFERENT transformation_run_id
        res2 = quality_gate.run_quality_gated_stage2_to_stage3(
            "BATCH-TRN-002",
            raw_dir=self.raw_dir,
            processed_dir=self.processed_dir,
            quarantine_dir=self.quarantine_dir,
            loaded_dir=self.loaded_dir,
            transform_log_path=self.transform_log,
            load_log_path=self.load_log,
        )
        self.assertNotEqual(res1.transformation_run_id, res2.transformation_run_id)

    # Cases 5, 6, 7: Stage 3 SQLite receives transformation_run_id via handover & records it across all 4 core tables
    def test_05_06_07_sqlite_records_consistent_batch_transformation_and_load_ids(self) -> None:
        self._write_raw_snapshot()
        s2_res = quality_gate.run_quality_gated_stage2_to_stage3(
            "BATCH-SQL-TRN-001",
            raw_dir=self.raw_dir,
            processed_dir=self.processed_dir,
            quarantine_dir=self.quarantine_dir,
            loaded_dir=self.loaded_dir,
            transform_log_path=self.transform_log,
            load_log_path=self.load_log,
        )

        # Invoke SQLite loader WITHOUT passing transformation_run_id explicitly —
        # must automatically inherit it from the verified Stage 2 handover in processed_dir!
        sql_res = load_sqlite.load_sqlite_all(
            processed_dir=self.processed_dir,
            db_path=self.db_path,
            batch_id="BATCH-SQL-TRN-001",
            log_path=self.load_log,
        )
        self.assertTrue(sql_res.committed)
        self.assertEqual(sql_res.transformation_run_id, s2_res.transformation_run_id)
        self.assertNotEqual(sql_res.load_run_id, sql_res.transformation_run_id)

        conn = load_sqlite.connect_sqlite(self.db_path)
        try:
            rows = conn.execute(
                "SELECT batch_id, transformation_run_id, load_run_id, table_name, final_load_status "
                "FROM load_log WHERE batch_id='BATCH-SQL-TRN-001'"
            ).fetchall()
            self.assertEqual(len(rows), 4)
            self.assertEqual(
                {r["table_name"] for r in rows},
                {"properties", "buyers", "transactions", "integrated_transactions"},
            )
            self.assertEqual({r["batch_id"] for r in rows}, {"BATCH-SQL-TRN-001"})
            self.assertEqual({r["transformation_run_id"] for r in rows}, {s2_res.transformation_run_id})
            self.assertEqual({r["load_run_id"] for r in rows}, {sql_res.load_run_id})
            self.assertEqual({r["final_load_status"] for r in rows}, {"SUCCESS"})
        finally:
            conn.close()

    # Case 8: Failed Stage 2 executions retain transformation_run_id in transformation logs
    def test_08_failed_stage2_retains_traceable_transformation_run_id(self) -> None:
        spec = dummy_threshold_data.ThresholdScenarioSpec(
            scenario_id="TRN_FAIL_TRACE",
            description="2/200 invalid buyers (1.0% > 0.5%)",
            property_total=200,
            property_invalid=0,
            buyer_total=200,
            buyer_invalid=2,
            transaction_total=200,
            transaction_invalid=0,
            expected_decision="REJECT",
        )
        dummy_threshold_data.write_dummy_scenario_snapshots(spec, self.raw_dir)
        res = quality_gate.run_quality_gated_stage2_to_stage3(
            "BATCH-TRN-REJECT",
            raw_dir=self.raw_dir,
            processed_dir=self.processed_dir,
            quarantine_dir=self.quarantine_dir,
            loaded_dir=self.loaded_dir,
            transform_log_path=self.transform_log,
            load_log_path=self.load_log,
        )
        self.assertTrue(res.stage3_skipped)
        self.assertIsNotNone(res.transformation_run_id)
        self.assertEqual(res.quality_gate_report.transformation_status, "REJECTED")
        entries = [
            json.loads(line)
            for line in self.transform_log.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]
        self.assertEqual(len(entries), 3)
        self.assertEqual({e["run_id"] for e in entries}, {res.transformation_run_id})

        # Missing raw input exception also logs FAILED with a valid transformation_run_id
        empty_raw = self.root / "empty_raw"
        empty_raw.mkdir()
        fail_log = self.root / "logs" / "fail_trn.jsonl"
        with self.assertRaises(Exception):
            quality_gate.run_quality_gated_stage2_to_stage3(
                "BATCH-TRN-CRASH",
                raw_dir=empty_raw,
                processed_dir=self.processed_dir,
                quarantine_dir=self.quarantine_dir,
                loaded_dir=self.loaded_dir,
                transform_log_path=fail_log,
            )
        crash_entries = [json.loads(l) for l in fail_log.read_text(encoding="utf-8").splitlines() if l.strip()]
        self.assertEqual(len(crash_entries), 1)
        self.assertEqual(crash_entries[0]["status"], "FAILED")
        uuid.UUID(crash_entries[0]["run_id"])

    # Case 9: Failed Stage 3 SQLite load rolls back and logs FAILED with transformation_run_id
    def test_09_failed_sqlite_load_preserves_rollback_and_logs_transformation_run_id(self) -> None:
        self._write_raw_snapshot()
        s2_res = quality_gate.run_quality_gated_stage2_to_stage3(
            "BATCH-RB-1",
            raw_dir=self.raw_dir,
            processed_dir=self.processed_dir,
            quarantine_dir=self.quarantine_dir,
            loaded_dir=self.loaded_dir,
            load_log_path=self.load_log,
        )
        load_sqlite.load_sqlite_all(
            processed_dir=self.processed_dir,
            db_path=self.db_path,
            batch_id="BATCH-RB-1",
            log_path=self.load_log,
        )

        def crash(_conn: sqlite3.Connection) -> None:
            raise sqlite3.OperationalError("Simulated mid-transaction crash")

        with self.assertRaises(load_sqlite.SQLiteLoadError):
            load_sqlite.load_sqlite_all(
                processed_dir=self.processed_dir,
                db_path=self.db_path,
                batch_id="BATCH-RB-2",
                transformation_run_id="trn-fail-test-123",
                log_path=self.load_log,
                post_insert_hook=crash,
            )

        conn = load_sqlite.connect_sqlite(self.db_path)
        try:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM properties").fetchone()[0], 2)
            fail_row = conn.execute(
                "SELECT final_load_status, transformation_run_id FROM load_log WHERE batch_id='BATCH-RB-2'"
            ).fetchone()
            self.assertEqual(fail_row["final_load_status"], "FAILED")
            self.assertEqual(fail_row["transformation_run_id"], "trn-fail-test-123")
            # Original batch audit remains intact
            ok_rows = conn.execute(
                "SELECT transformation_run_id FROM load_log WHERE batch_id='BATCH-RB-1'"
            ).fetchall()
            self.assertEqual({r["transformation_run_id"] for r in ok_rows}, {s2_res.transformation_run_id})
        finally:
            conn.close()

    # Case 11: Arbitrary transformation_run_id or tampered handover cannot bypass quality-gate / SHA-256
    def test_11_transformation_id_cannot_bypass_quality_gate_or_sha256(self) -> None:
        self._write_raw_snapshot()
        s2_res = quality_gate.run_quality_gated_stage2_to_stage3(
            "BATCH-SEC-1",
            raw_dir=self.raw_dir,
            processed_dir=self.processed_dir,
            quarantine_dir=self.quarantine_dir,
            loaded_dir=self.loaded_dir,
            load_log_path=self.load_log,
        )
        # Tamper with a processed Parquet file -> handover must become invalid (stale SHA-256)
        prop_path = self.processed_dir / "property_listings.parquet"
        prop_tbl = pq.read_table(prop_path)
        pq.write_table(prop_tbl.slice(0, 1), prop_path)

        # Handover verification rejects stale fingerprints
        self.assertIsNone(
            quality_gate.read_verified_stage2_handover(self.processed_dir, batch_id="BATCH-SEC-1")
        )
        # Passing the old report + arbitrary transformation_run_id still fails SHA-256 verification
        with self.assertRaises(quality_gate.QualityGateIntegrityError):
            load_sqlite.load_sqlite_all(
                processed_dir=self.processed_dir,
                db_path=self.db_path,
                batch_id="BATCH-SEC-1",
                transformation_run_id="arbitrary-id-cannot-bypass",
                quality_gate_report=s2_res.quality_gate_report,
                log_path=self.load_log,
            )

    # Cases 10 & 12: Historical NULL transformation_run_id compatibility + Streamlit dashboard lineage display
    def test_10_12_historical_null_compatibility_and_dashboard_lineage_display(self) -> None:
        self._write_raw_snapshot()
        s2_res = quality_gate.run_quality_gated_stage2_to_stage3(
            "BATCH-HIST-1",
            raw_dir=self.raw_dir,
            processed_dir=self.processed_dir,
            quarantine_dir=self.quarantine_dir,
            loaded_dir=self.loaded_dir,
            load_log_path=self.load_log,
        )
        # Simulate an older historical load_log entry with NULL transformation_run_id
        load_sqlite.init_sqlite_database(self.db_path)
        conn = load_sqlite.connect_sqlite(self.db_path)
        conn.execute(
            """
            INSERT INTO load_log (
                load_run_id, transformation_run_id, batch_id, table_name, load_type,
                start_timestamp, end_timestamp, duration_seconds,
                input_record_count, loaded_record_count, rejected_record_count,
                validation_status, final_load_status
            ) VALUES (
                'old-load-run', NULL, 'BATCH-OLD-NULL', 'properties', 'FULL_RELOAD',
                '2026-10-19T02:00:00Z', '2026-10-19T02:00:01Z', 1.0,
                12, 12, 0, 'PASSED', 'SUCCESS'
            )
            """
        )
        conn.close()

        # Dashboard renders historical NULL batch cleanly without error
        app_file = str(ROOT / "dashboard" / "app.py")
        with patch.object(database, "DEFAULT_SQLITE_PATH", self.db_path):
            at_old = AppTest.from_file(app_file).run(timeout=30)
            at_old.sidebar.radio[0].set_value("ETL Monitoring & Data Quality").run(timeout=30)
            self.assertFalse(at_old.exception)
            metrics_old = {m.label: m.value for m in at_old.metric}
            self.assertEqual(metrics_old["Latest Batch ID"], "BATCH-OLD-NULL")
            self.assertEqual(metrics_old["Latest Transformation Run ID"], "Not recorded (historical)")

        # Now load a new batch WITH transformation_run_id into the SAME existing DB
        load_sqlite.load_sqlite_all(
            processed_dir=self.processed_dir,
            db_path=self.db_path,
            batch_id="BATCH-HIST-1",
            log_path=self.load_log,
        )
        with patch.object(database, "DEFAULT_SQLITE_PATH", self.db_path):
            at_new = AppTest.from_file(app_file).run(timeout=30)
            self.assertFalse(at_new.exception)
            ov_metrics = {m.label: m.value for m in at_new.metric}
            self.assertEqual(ov_metrics["Latest Transformation Run ID"], s2_res.transformation_run_id)

            at_new.sidebar.radio[0].set_value("ETL Monitoring & Data Quality").run(timeout=30)
            self.assertFalse(at_new.exception)
            etl_metrics = {m.label: m.value for m in at_new.metric}
            self.assertEqual(etl_metrics["Latest Batch ID"], "BATCH-HIST-1")
            self.assertEqual(etl_metrics["Latest Transformation Run ID"], s2_res.transformation_run_id)
            self.assertEqual(etl_metrics["Quality Gate Decision"], "PASS")
            self.assertEqual(etl_metrics["Load Status"], "SUCCESS")


if __name__ == "__main__":
    unittest.main()
