# Author: Mark Xander Rey
# Date: 2026-11-29
# Test Suite: Sample Demonstration
# Description: Unit tests for the isolated Stage 1-3 sample CSV demonstration mode in src/sample_demo.py.

from __future__ import annotations

import csv
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

import extract
import sample_demo


class SampleDemoTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.staging_dir = self.root / "sample_staging"
        self.output_dir = self.root / "sample_output"
        self.log_dir = self.root / "sample_logs"
        self.sample_dir = ROOT / "data" / "sample"

    def test_success_scenario_runs_without_mongodb_and_produces_expected_outputs(self) -> None:
        with patch.object(extract, "MongoClient", side_effect=AssertionError("MongoDB must not be called")):
            result = sample_demo.run_success_scenario(
                sample_dir=self.sample_dir,
                staging_dir=self.staging_dir,
                output_dir=self.output_dir,
                log_dir=self.log_dir,
                batch_id="test-success-batch",
            )

        self.assertEqual(result.scenario, "success")
        for dataset_name, checks in result.stage1_validation.items():
            critical_fails = [
                k for k, v in checks.items()
                if v.get("severity") == "CRITICAL" and v.get("status") == "FAIL"
            ]
            self.assertEqual(critical_fails, [], f"Unexpected Stage 1 failure for {dataset_name}")

        for dataset_name, report in result.stage2_validation.items():
            self.assertEqual(report.critical_failures, (), f"Unexpected Stage 2 failure for {dataset_name}")
            self.assertEqual(report.rejected_count, 0)

        self.assertIsNotNone(result.b01_result)
        self.assertEqual(result.b01_result.input_transactions, 3)
        self.assertEqual(result.b01_result.integrated_transactions, 3)
        self.assertEqual(result.b01_result.quarantined_transactions, 0)
        self.assertTrue(result.b01_result.reconciliation_passed)

        loaded_names = {p.name for p in result.stage3_loaded_files}
        self.assertEqual(
            loaded_names,
            {
                "property_listings.csv",
                "buyer_listings.csv",
                "transaction_listings.csv",
                "integrated_transactions.csv",
            },
        )
        self.assertEqual(result.stage3_failures, {})

        integrated_csv = self.output_dir / "success" / "integrated_transactions.csv"
        with integrated_csv.open("r", encoding="utf-8", newline="") as handle:
            rows = list(csv.DictReader(handle))
        self.assertEqual(len(rows), 3)
        self.assertEqual([r["_id"] for r in rows], ["TXN-S001", "TXN-S002", "TXN-S003"])
        self.assertEqual(rows[1]["completedAt"], "")
        self.assertTrue((self.log_dir / "transformation_log.jsonl").is_file())
        self.assertTrue((self.log_dir / "load_log.jsonl").is_file())

    def test_failed_scenario_rejects_invalid_records_and_quarantines_unmatched_transactions(self) -> None:
        with patch.object(extract, "MongoClient", side_effect=AssertionError("MongoDB must not be called")):
            result = sample_demo.run_failed_scenario(
                sample_dir=self.sample_dir,
                staging_dir=self.staging_dir,
                output_dir=self.output_dir,
                log_dir=self.log_dir,
                batch_id="test-failed-batch",
            )

        # Stage 1 checks detect missing location & non-numeric price in properties,
        # and missing userId & duplicate _id in buyers.
        self.assertEqual(result.stage1_validation["property_listings"]["required_fields"]["status"], "FAIL")
        self.assertEqual(result.stage1_validation["property_listings"]["data_types"]["status"], "FAIL")
        self.assertEqual(result.stage1_validation["buyer_listings"]["required_fields"]["status"], "FAIL")
        self.assertEqual(result.stage1_validation["buyer_listings"]["primary_key"]["status"], "FAIL")

        # Stage 2 validation fails and quarantines invalid property and buyer records.
        self.assertTrue(result.stage2_validation["property_listings"].critical_failures)
        self.assertTrue(result.stage2_validation["buyer_listings"].critical_failures)
        self.assertIsNotNone(result.stage2_validation["property_listings"].quarantined_path)
        self.assertIsNotNone(result.stage2_validation["buyer_listings"].quarantined_path)

        # Stage 2 B-01 produces exact exclusion reasons for TXN-F001, TXN-F002, TXN-F003.
        self.assertIsNotNone(result.b01_result)
        self.assertEqual(result.b01_result.input_transactions, 3)
        self.assertEqual(result.b01_result.integrated_transactions, 0)
        self.assertEqual(result.b01_result.quarantined_transactions, 3)
        self.assertEqual(
            result.b01_result.exclusion_counts,
            {
                "MISSING_BUYER": 1,
                "MISSING_PROPERTY": 1,
                "MISSING_BUYER_AND_PROPERTY": 1,
            },
        )
        reasons_by_id = {row["_id"]: row["exclusion_reason"] for row in result.b01_quarantine_records}
        self.assertEqual(
            reasons_by_id,
            {
                "TXN-F001": "MISSING_BUYER",
                "TXN-F002": "MISSING_PROPERTY",
                "TXN-F003": "MISSING_BUYER_AND_PROPERTY",
            },
        )
        saved_quarantine = pq.read_table(result.b01_result.quarantine_path).to_pylist()
        self.assertEqual(len(saved_quarantine), 3)

        # Quality gate rejects the batch (> 0.5%) and skips Stage 3 completely.
        self.assertFalse(result.succeeded)
        self.assertEqual(result.quality_gate_report.batch_decision, "REJECT")
        self.assertTrue(result.stage3_skipped)
        self.assertEqual(result.stage3_loaded_files, ())
        self.assertEqual(result.stage3_failures, {})

    def test_sample_mode_does_not_touch_production_directories(self) -> None:
        raw_before = {
            p.name: p.read_bytes() for p in sorted((ROOT / "data" / "raw").glob("*.parquet"))
        }
        processed_existed = (ROOT / "data" / "processed").exists()
        quarantine_existed = (ROOT / "data" / "quarantine").exists()
        loaded_existed = (ROOT / "data" / "loaded").exists()

        sample_demo.run_success_scenario(
            sample_dir=self.sample_dir,
            staging_dir=self.staging_dir,
            output_dir=self.output_dir,
            log_dir=self.log_dir,
        )
        sample_demo.run_failed_scenario(
            sample_dir=self.sample_dir,
            staging_dir=self.staging_dir,
            output_dir=self.output_dir,
            log_dir=self.log_dir,
        )

        raw_after = {
            p.name: p.read_bytes() for p in sorted((ROOT / "data" / "raw").glob("*.parquet"))
        }
        self.assertEqual(raw_before, raw_after)
        self.assertEqual((ROOT / "data" / "processed").exists(), processed_existed)
        self.assertEqual((ROOT / "data" / "quarantine").exists(), quarantine_existed)
        self.assertEqual((ROOT / "data" / "loaded").exists(), loaded_existed)

    def test_blank_buyer_userid_in_success_input_quarantines_and_fails_cleanly(self) -> None:
        import io
        import shutil
        from contextlib import redirect_stderr, redirect_stdout

        temp_sample_dir = self.root / "custom_sample"
        temp_sample_dir.mkdir()
        for name in ("properties_success.csv", "buyers_success.csv", "transactions_success.csv"):
            shutil.copy2(self.sample_dir / name, temp_sample_dir / name)

        # Blank out userId on BUY-S001 in the temporary copy only.
        buyers_path = temp_sample_dir / "buyers_success.csv"
        buyers_text = buyers_path.read_text(encoding="utf-8").replace(
            "BUY-S001,USER-S001,", "BUY-S001,,"
        )
        buyers_path.write_text(buyers_text, encoding="utf-8")

        result = sample_demo.run_success_scenario(
            sample_dir=temp_sample_dir,
            staging_dir=self.staging_dir,
            output_dir=self.output_dir,
            log_dir=self.log_dir,
            batch_id="blank-userid-batch",
        )

        # Must fail cleanly (not succeed, not raise unhandled NullLookupKeyError).
        self.assertFalse(result.succeeded)
        self.assertIsNotNone(result.error_summary)
        self.assertEqual(
            result.stage1_validation["buyer_listings"]["required_fields"]["status"],
            "FAIL",
        )

        # Invalid buyer record must be quarantined by Stage 2 validation rules.
        buyer_report = result.stage2_validation["buyer_listings"]
        self.assertTrue(buyer_report.critical_failures)
        self.assertEqual(buyer_report.rejected_count, 1)
        self.assertIsNotNone(buyer_report.quarantined_path)
        quarantined_buyers = pq.read_table(buyer_report.quarantined_path).to_pylist()
        self.assertEqual(len(quarantined_buyers), 1)
        self.assertEqual(quarantined_buyers[0]["_id"], "BUY-S001")
        self.assertIn("userId", quarantined_buyers[0]["quarantine_reason"])

        # Pipeline must halt before B-01 integration and Stage 3 CSV publication.
        self.assertIsNone(result.b01_result)
        self.assertEqual(result.stage3_loaded_files, ())
        self.assertFalse((self.output_dir / "success" / "integrated_transactions.csv").exists())

        # CLI must return nonzero exit code with understandable summary and no traceback.
        stdout = io.StringIO()
        stderr = io.StringIO()
        with redirect_stdout(stdout), redirect_stderr(stderr):
            exit_code = sample_demo.main(
                [
                    "--scenario",
                    "success",
                    "--sample-dir",
                    str(temp_sample_dir),
                    "--staging-dir",
                    str(self.staging_dir),
                    "--output-dir",
                    str(self.output_dir),
                    "--log-dir",
                    str(self.log_dir),
                    "--batch-id",
                    "blank-userid-cli",
                ]
            )
        self.assertEqual(exit_code, 1)
        self.assertIn("BATCH DECISION: REJECT", stdout.getvalue())
        self.assertIn("Scenario Outcome: FAILED", stdout.getvalue())
        self.assertNotIn("Traceback", stdout.getvalue())
        self.assertNotIn("Traceback", stderr.getvalue())


if __name__ == "__main__":
    unittest.main()
