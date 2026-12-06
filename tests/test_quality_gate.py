# Author: Mark Xander Rey
# Date: 2026-12-06
# Test Suite: Loading
# Description: Unit and integration tests for the 0.5% batch-wide data-quality gate,
#              deduplicated record counting, Stage 3 blocking, and dummy threshold scenarios.

from __future__ import annotations

import csv
import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime
from pathlib import Path
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

import dummy_threshold_data
import extract
import load
import load_validation
import quality_gate
import sample_demo


class QualityGateUnitTests(unittest.TestCase):
    """Tests covering all 18 required quality-gate, deduplication, and dummy-data scenarios."""

    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)

    # 1. Zero rejected records: PASS
    def test_01_zero_rejected_records_passes(self) -> None:
        ev = quality_gate.evaluate_dataset_quality("property_listings", 1000, 0)
        self.assertEqual(ev.decision, "PASS")
        self.assertEqual(ev.failure_rate_percent, 0.0)
        self.assertEqual(ev.max_allowed_rejected, 5)

    # 2. Failure rate below 0.5%: PASS
    def test_02_failure_rate_below_threshold_passes(self) -> None:
        ev = quality_gate.evaluate_dataset_quality("property_listings", 500, 2)
        self.assertEqual(ev.decision, "PASS")
        self.assertAlmostEqual(ev.failure_rate_percent, 0.4)
        self.assertEqual(ev.max_allowed_rejected, 2)

    # 3. Failure rate exactly 0.5%: PASS
    def test_03_failure_rate_exactly_half_percent_passes(self) -> None:
        ev = quality_gate.evaluate_dataset_quality("property_listings", 1000, 5)
        self.assertEqual(ev.decision, "PASS")
        self.assertEqual(ev.failure_rate_percent, 0.5)
        self.assertEqual(ev.max_allowed_rejected, 5)

    # 4. Failure rate above 0.5% (exact unrounded comparison): REJECT
    def test_04_failure_rate_above_threshold_rejects_without_rounding(self) -> None:
        ev_1000 = quality_gate.evaluate_dataset_quality("property_listings", 1000, 6)
        self.assertEqual(ev_1000.decision, "REJECT")
        self.assertAlmostEqual(ev_1000.failure_rate_percent, 0.6)

        ev_500 = quality_gate.evaluate_dataset_quality("transaction_listings", 500, 3)
        self.assertEqual(ev_500.decision, "REJECT")
        self.assertAlmostEqual(ev_500.failure_rate_percent, 0.6)

        ev_100 = quality_gate.evaluate_dataset_quality("buyer_listings", 100, 1)
        self.assertEqual(ev_100.decision, "REJECT")
        self.assertEqual(ev_100.failure_rate_percent, 1.0)

        # Unrounded edge case: 11/2000 = 0.55% (> 0.5%) must REJECT even if rounded to 1% or 0.5%
        ev_unrounded = quality_gate.evaluate_dataset_quality("buyer_listings", 2000, 11)
        self.assertEqual(ev_unrounded.decision, "REJECT")

    # 5. One dataset exceeds threshold -> entire ETL batch rejected
    def test_05_one_dataset_exceeding_threshold_rejects_entire_batch(self) -> None:
        evals = {
            "property_listings": quality_gate.evaluate_dataset_quality("property_listings", 1000, 3),
            "buyer_listings": quality_gate.evaluate_dataset_quality("buyer_listings", 1000, 5),
            "transaction_listings": quality_gate.evaluate_dataset_quality("transaction_listings", 1000, 6),
        }
        report = quality_gate.evaluate_batch_quality(evals, batch_id="batch-reject-1")
        self.assertEqual(report.batch_decision, "REJECT")
        self.assertFalse(report.stage3_allowed)
        self.assertEqual(report.failed_datasets, ("transaction_listings",))
        self.assertIn("transaction_listings", report.reason)
        console = report.format_console_report()
        self.assertIn("BATCH DECISION: REJECT", console)
        self.assertIn("Stage 3 Loading: SKIPPED", console)

    # 6. All three datasets pass -> batch accepted
    def test_06_all_three_datasets_passing_accepts_batch(self) -> None:
        evals = {
            "property_listings": quality_gate.evaluate_dataset_quality("property_listings", 1000, 3),
            "buyer_listings": quality_gate.evaluate_dataset_quality("buyer_listings", 1000, 5),
            "transaction_listings": quality_gate.evaluate_dataset_quality("transaction_listings", 1000, 0),
        }
        report = quality_gate.evaluate_batch_quality(evals, batch_id="batch-pass-1")
        self.assertEqual(report.batch_decision, "PASS")
        self.assertTrue(report.stage3_allowed)
        self.assertEqual(report.failed_datasets, ())

    # 7. Multiple validation errors on one record count as one rejected record
    def test_07_multiple_errors_on_one_record_count_once(self) -> None:
        records = [
            {"_id": None, "location": None, "price": "not_a_number", "status": None},
            {"_id": "p2", "location": "Taguig", "price": 1000, "status": "Available"},
        ]
        stage1_rejected = quality_gate.find_stage1_rejected_indices(
            records, extract.DATASETS["property_listings"]
        )
        self.assertEqual(stage1_rejected, {0})
        ev = quality_gate.evaluate_dataset_quality("property_listings", len(records), stage1_rejected)
        self.assertEqual(ev.rejected_records, 1)

        # Two distinct records both lacking _id must count as TWO separate rejected records.
        two_missing_ids = [
            {"_id": None, "location": "Taguig", "price": 1000, "status": "Available"},
            {"_id": None, "location": "Pasig", "price": 2000, "status": "Available"},
        ]
        idx_two = quality_gate.find_stage1_rejected_indices(
            two_missing_ids, extract.DATASETS["property_listings"]
        )
        self.assertEqual(idx_two, {0, 1})
        ev_two = quality_gate.evaluate_dataset_quality("property_listings", 2, idx_two)
        self.assertEqual(ev_two.rejected_records, 2)

    # 8. Stage 1 and Stage 2 reporting the same rejected record does not double-count
    def test_08_stage1_and_stage2_same_rejected_record_not_double_counted(self) -> None:
        stage1_indices = {0, 2}
        stage2_indices = {2, 5}
        deduped = quality_gate.deduplicate_rejected_tokens(stage1_indices, stage2_indices)
        self.assertEqual(len(deduped), 3)
        ev = quality_gate.evaluate_dataset_quality("buyer_listings", 1000, deduped)
        self.assertEqual(ev.rejected_records, 3)
        self.assertAlmostEqual(ev.failure_rate_percent, 0.3)

    # 9. B-01 unmatched transactions are not counted twice if already counted in Stage 2
    def test_09_b01_unmatched_transactions_not_double_counted(self) -> None:
        stage2_ref_rejected = {1, 4}
        b01_unmatched = {1, 4}
        combined = quality_gate.deduplicate_rejected_tokens(stage2_ref_rejected, b01_unmatched)
        self.assertEqual(len(combined), 2)
        ev = quality_gate.evaluate_dataset_quality("transaction_listings", 500, combined)
        self.assertEqual(ev.rejected_records, 2)
        self.assertAlmostEqual(ev.failure_rate_percent, 0.4)
        self.assertEqual(ev.decision, "PASS")

    # 10 & 11. Invalid records within 0.5% are quarantined; valid records continue to B-01 & Stage 3
    def test_10_and_11_within_threshold_quarantines_invalid_and_loads_valid_records(self) -> None:
        spec = dummy_threshold_data.ThresholdScenarioSpec(
            scenario_id="PASS_BOUNDARY",
            description="200 records, 1 invalid per dataset (0.50%)",
            property_total=200,
            property_invalid=1,
            buyer_total=200,
            buyer_invalid=1,
            transaction_total=200,
            transaction_invalid=1,
            expected_decision="PASS",
        )
        raw_dir = self.root / "raw"
        processed_dir = self.root / "processed"
        quarantine_dir = self.root / "quarantine"
        loaded_dir = self.root / "loaded"
        log_dir = self.root / "logs"

        records, tables, _ = dummy_threshold_data.write_dummy_scenario_snapshots(spec, raw_dir)
        with patch.object(extract, "MongoClient", side_effect=AssertionError("No MongoDB allowed")):
            result = sample_demo.run_quality_gated_pipeline(
                scenario_name="pass_boundary",
                raw_dir=raw_dir,
                processed_dir=processed_dir,
                quarantine_dir=quarantine_dir,
                loaded_dir=loaded_dir,
                log_dir=log_dir,
                batch_id="pass-boundary-batch",
                staged_records=records,
                staged_tables=tables,
                timestamp_stamp=dummy_threshold_data.DUMMY_SNAPSHOT_STAMP,
            )

        self.assertTrue(result.succeeded)
        self.assertEqual(result.quality_gate_report.batch_decision, "PASS")
        self.assertFalse(result.stage3_skipped)
        self.assertEqual(len(result.stage3_loaded_files), 4)

        # Confirm invalid records were quarantined (not silently dropped).
        for name in quality_gate.LOGICAL_DATASETS:
            q_path = result.stage2_validation[name].quarantined_path
            self.assertIsNotNone(q_path)
            self.assertEqual(pq.read_table(q_path).num_rows, 1)

        # Confirm Stage 3 loaded only the 199 valid rows per dataset and B-01 integrated 199 transactions.
        with (loaded_dir / "property_listings.csv").open("r", encoding="utf-8", newline="") as fh:
            self.assertEqual(len(list(csv.DictReader(fh))), 199)
        with (loaded_dir / "buyer_listings.csv").open("r", encoding="utf-8", newline="") as fh:
            self.assertEqual(len(list(csv.DictReader(fh))), 199)
        with (loaded_dir / "integrated_transactions.csv").open("r", encoding="utf-8", newline="") as fh:
            self.assertEqual(len(list(csv.DictReader(fh))), 199)
        self.assertEqual(result.b01_result.quarantined_transactions, 1)

    # 12 & 13. Above threshold blocks Stage 3 and preserves previously successful CSV outputs
    def test_12_and_13_rejected_batch_blocks_stage3_and_preserves_prior_outputs(self) -> None:
        loaded_dir = self.root / "loaded"
        loaded_dir.mkdir(parents=True, exist_ok=True)
        prior_csv = loaded_dir / "property_listings.csv"
        prior_content = "_id,name\nPROP-PRIOR,Existing Good Output\n"
        prior_csv.write_text(prior_content, encoding="utf-8")

        spec = dummy_threshold_data.ThresholdScenarioSpec(
            scenario_id="REJECT_OVER",
            description="200 records, 2 invalid buyers (1.00% > 0.5%)",
            property_total=200,
            property_invalid=0,
            buyer_total=200,
            buyer_invalid=2,
            transaction_total=200,
            transaction_invalid=0,
            expected_decision="REJECT",
        )
        raw_dir = self.root / "raw"
        processed_dir = self.root / "processed"
        quarantine_dir = self.root / "quarantine"
        log_dir = self.root / "logs"

        records, tables, _ = dummy_threshold_data.write_dummy_scenario_snapshots(spec, raw_dir)
        with patch.object(load, "load_all", side_effect=AssertionError("Stage 3 must NOT be called")):
            result = sample_demo.run_quality_gated_pipeline(
                scenario_name="reject_over",
                raw_dir=raw_dir,
                processed_dir=processed_dir,
                quarantine_dir=quarantine_dir,
                loaded_dir=loaded_dir,
                log_dir=log_dir,
                batch_id="reject-over-batch",
                staged_records=records,
                staged_tables=tables,
                timestamp_stamp=dummy_threshold_data.DUMMY_SNAPSHOT_STAMP,
            )

        self.assertFalse(result.succeeded)
        self.assertTrue(result.stage3_skipped)
        self.assertEqual(result.quality_gate_report.batch_decision, "REJECT")
        self.assertEqual(result.quality_gate_report.failed_datasets, ("buyer_listings",))
        self.assertEqual(prior_csv.read_text(encoding="utf-8"), prior_content)
        self.assertFalse((loaded_dir / "buyer_listings.csv").exists())

        # Also verify load.load_all directly blocks when given a REJECT quality_gate_report.
        with self.assertRaises(quality_gate.QualityGateRejectedError):
            load.load_all(
                processed_dir=processed_dir,
                loaded_dir=loaded_dir,
                log_path=log_dir / "load_log.jsonl",
                quality_gate_report=result.quality_gate_report,
            )
        self.assertEqual(prior_csv.read_text(encoding="utf-8"), prior_content)

    # 14. Empty datasets do not divide by zero; missing files raise FileNotFoundError
    def test_14_empty_dataset_and_missing_file_behavior(self) -> None:
        empty_eval = quality_gate.evaluate_dataset_quality("property_listings", 0, 0)
        self.assertEqual(empty_eval.decision, "PASS")
        self.assertTrue(empty_eval.empty_dataset)
        self.assertEqual(empty_eval.failure_rate_percent, 0.0)

        with self.assertRaises(FileNotFoundError):
            sample_demo.read_sample_csv(self.root / "does_not_exist.csv", "property_listings")

    # 15. Dummy data generation uses the exact project schemas
    def test_15_dummy_data_generator_matches_project_schemas(self) -> None:
        _, prop_table = dummy_threshold_data.generate_dummy_properties(10, 1)
        _, buyer_table = dummy_threshold_data.generate_dummy_buyers(10, 1)
        _, tx_table = dummy_threshold_data.generate_dummy_transactions(
            10, 1, ["PROP-D0001"], ["USER-D0001"]
        )
        self.assertEqual(prop_table.schema, load_validation.STAGE2_SCHEMAS["property_listings"])
        self.assertEqual(buyer_table.schema, load_validation.STAGE2_SCHEMAS["buyer_listings"])
        self.assertEqual(tx_table.schema, load_validation.STAGE2_SCHEMAS["transaction_listings"])

    # 16, 17, 18. Dummy threshold CLI command runs all 5 required scenarios (A-E) without MongoDB
    def test_16_17_18_threshold_cli_runs_all_required_scenarios_without_mongodb(self) -> None:
        dummy_dir = self.root / "dummy_threshold"
        log_dir = self.root / "logs"
        stdout = io.StringIO()
        stderr = io.StringIO()

        with (
            patch.object(extract, "MongoClient", side_effect=AssertionError("No MongoDB allowed")),
            redirect_stdout(stdout),
            redirect_stderr(stderr),
        ):
            exit_code = sample_demo.main(
                [
                    "--threshold-test",
                    "--dummy-dir",
                    str(dummy_dir),
                    "--log-dir",
                    str(log_dir),
                ]
            )

        self.assertEqual(exit_code, 0)
        output = stdout.getvalue()
        for scenario_id in ("Scenario A", "Scenario B", "Scenario C", "Scenario D", "Scenario E"):
            self.assertIn(scenario_id, output)
        self.assertIn("MATCHED EXPECTED", output)
        self.assertNotIn("MISMATCH", output)

        gate_log = log_dir / "threshold_tests" / "quality_gate_log.jsonl"
        self.assertTrue(gate_log.is_file())
        logged = [json.loads(line) for line in gate_log.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(len(logged), 5)
        self.assertEqual(
            [entry["batch_decision"] for entry in logged],
            ["PASS", "PASS", "REJECT", "PASS", "REJECT"],
        )

    # 19. Regression tests: direct load_all() and direct CLI (--all / --dataset) cannot bypass 0.5% gate
    def test_19_direct_load_all_without_report_blocks_rejected_batch_and_adapter(self) -> None:
        processed_dir = self.root / "direct_processed"
        loaded_dir = self.root / "direct_loaded"
        log_path = self.root / "direct_logs" / "load_log.jsonl"
        processed_dir.mkdir(parents=True, exist_ok=True)
        loaded_dir.mkdir(parents=True, exist_ok=True)

        prior_csv = loaded_dir / "property_listings.csv"
        prior_content = "_id,name\nPROP-OLD,Previously Published\n"
        prior_csv.write_text(prior_content, encoding="utf-8")

        # Properties (0/200 = 0.0%) and Transactions (0/200 = 0.0%) pass,
        # but Buyers has 2/200 invalid (1.0% > 0.5%).
        spec = dummy_threshold_data.ThresholdScenarioSpec(
            scenario_id="DIRECT_BLOCK",
            description="Direct load_all without report",
            property_total=200,
            property_invalid=0,
            buyer_total=200,
            buyer_invalid=2,
            transaction_total=200,
            transaction_invalid=0,
            expected_decision="REJECT",
        )
        _, tables, _ = dummy_threshold_data.write_dummy_scenario_snapshots(
            spec, self.root / "tmp_raw"
        )
        for name, table in tables.items():
            pq.write_table(table, processed_dir / f"{name}.parquet")

        class NeverCalledAdapter(load.CSVStorageAdapter):
            def connect(self) -> None:
                raise AssertionError("Storage adapter connect() must never be called on rejected batch")

            def write_temporary(self, *args, **kwargs):
                raise AssertionError("Storage adapter write_temporary() must never be called")

            def commit(self, *args, **kwargs):
                raise AssertionError("Storage adapter commit() must never be called")

        # 19a: Direct load_all() without quality_gate_report rejects batch before touching adapter.
        with self.assertRaises(quality_gate.QualityGateRejectedError) as ctx:
            load.load_all(
                processed_dir=processed_dir,
                loaded_dir=loaded_dir,
                log_path=log_path,
                storage_adapter=NeverCalledAdapter(loaded_dir),
            )
        self.assertEqual(ctx.exception.report.batch_decision, "REJECT")
        self.assertEqual(ctx.exception.report.failed_datasets, ("buyer_listings",))
        self.assertEqual(prior_csv.read_text(encoding="utf-8"), prior_content)
        self.assertFalse((loaded_dir / "buyer_listings.csv").exists())

        # 19b: Direct CLI `python -m src.load` (no --dataset) rejects batch with exit code 1.
        stderr_all = io.StringIO()
        with (
            patch.object(load, "CSVStorageAdapter", side_effect=AssertionError("Adapter must not be created")),
            redirect_stdout(io.StringIO()),
            redirect_stderr(stderr_all),
        ):
            code_all = load.main(
                [
                    "--processed-dir",
                    str(processed_dir),
                    "--loaded-dir",
                    str(loaded_dir),
                    "--log-path",
                    str(log_path),
                ]
            )
        self.assertEqual(code_all, 1)
        self.assertIn("BATCH DECISION: REJECT", stderr_all.getvalue())
        self.assertEqual(prior_csv.read_text(encoding="utf-8"), prior_content)

        # 19c: Direct CLI `--dataset property_listings` cannot bypass batch gate when buyer_listings fails.
        stderr_single = io.StringIO()
        with (
            patch.object(load, "CSVStorageAdapter", side_effect=AssertionError("Adapter must not be created")),
            redirect_stdout(io.StringIO()),
            redirect_stderr(stderr_single),
        ):
            code_single = load.main(
                [
                    "--dataset",
                    "property_listings",
                    "--processed-dir",
                    str(processed_dir),
                    "--loaded-dir",
                    str(loaded_dir),
                    "--log-path",
                    str(log_path),
                ]
            )
        self.assertEqual(code_single, 1)
        self.assertIn("buyer_listings", stderr_single.getvalue())
        self.assertEqual(prior_csv.read_text(encoding="utf-8"), prior_content)

    # 20. Direct load_dataset() call with a rejected batch and with a passing batch
    def test_20_direct_load_dataset_enforces_batch_quality_gate(self) -> None:
        processed_dir = self.root / "ds_processed"
        loaded_dir = self.root / "ds_loaded"
        log_path = self.root / "ds_logs" / "load_log.jsonl"
        processed_dir.mkdir(parents=True, exist_ok=True)
        loaded_dir.mkdir(parents=True, exist_ok=True)

        prior_csv = loaded_dir / "property_listings.csv"
        prior_content = "_id,name\nPROP-KEEP,Must Not Change\n"
        prior_csv.write_text(prior_content, encoding="utf-8")

        # 20a: Rejected batch (buyer_listings 1.0% > 0.5%) blocks direct load_dataset("property_listings")
        reject_spec = dummy_threshold_data.ThresholdScenarioSpec(
            scenario_id="DS_REJECT",
            description="Rejected batch for direct load_dataset",
            property_total=200,
            property_invalid=0,
            buyer_total=200,
            buyer_invalid=2,
            transaction_total=200,
            transaction_invalid=0,
            expected_decision="REJECT",
        )
        _, reject_tables, _ = dummy_threshold_data.write_dummy_scenario_snapshots(
            reject_spec, self.root / "ds_reject_raw"
        )
        for name, table in reject_tables.items():
            pq.write_table(table, processed_dir / f"{name}.parquet")

        class NeverCalledAdapter(load.CSVStorageAdapter):
            def connect(self) -> None:
                raise AssertionError("Adapter must not be called when batch is rejected")

        with self.assertRaises(quality_gate.QualityGateRejectedError) as ctx:
            load.load_dataset(
                "property_listings",
                processed_dir=processed_dir,
                loaded_dir=loaded_dir,
                log_path=log_path,
                storage_adapter=NeverCalledAdapter(loaded_dir),
            )
        self.assertEqual(ctx.exception.report.batch_decision, "REJECT")
        self.assertEqual(prior_csv.read_text(encoding="utf-8"), prior_content)

        # 20b: Passing batch (0% invalid) succeeds on direct load_dataset("property_listings")
        pass_spec = dummy_threshold_data.ThresholdScenarioSpec(
            scenario_id="DS_PASS",
            description="Passing batch for direct load_dataset",
            property_total=10,
            property_invalid=0,
            buyer_total=10,
            buyer_invalid=0,
            transaction_total=10,
            transaction_invalid=0,
            expected_decision="PASS",
        )
        _, pass_tables, _ = dummy_threshold_data.write_dummy_scenario_snapshots(
            pass_spec, self.root / "ds_pass_raw"
        )
        for name, table in pass_tables.items():
            pq.write_table(table, processed_dir / f"{name}.parquet")

        result = load.load_dataset(
            "property_listings",
            processed_dir=processed_dir,
            loaded_dir=loaded_dir,
            log_path=log_path,
        )
        self.assertEqual(result.exported_rows, 10)
        self.assertTrue((loaded_dir / "property_listings.csv").is_file())

    # 21. Production Stage 2 -> quality gate -> B-01 -> Stage 3 quarantine & load behavior
    def test_21_production_flow_quarantines_within_threshold_and_blocks_above_threshold(self) -> None:
        # 21a: Exactly 0.5% (1/200) -> invalid quarantined, 199 valid rows loaded + B-01 reconciled
        pass_raw = self.root / "prod_pass_raw"
        pass_proc = self.root / "prod_pass_proc"
        pass_quar = self.root / "prod_pass_quar"
        pass_load = self.root / "prod_pass_load"
        pass_logs = self.root / "prod_pass_logs"

        pass_spec = dummy_threshold_data.ThresholdScenarioSpec(
            scenario_id="PROD_HALF_PCT",
            description="Production 0.5% exact boundary",
            property_total=200,
            property_invalid=1,
            buyer_total=200,
            buyer_invalid=1,
            transaction_total=200,
            transaction_invalid=1,
            expected_decision="PASS",
        )
        dummy_threshold_data.write_dummy_scenario_snapshots(pass_spec, pass_raw)

        pass_res = quality_gate.run_quality_gated_stage2_to_stage3(
            "prod-pass-batch",
            raw_dir=pass_raw,
            processed_dir=pass_proc,
            quarantine_dir=pass_quar,
            loaded_dir=pass_load,
            transform_log_path=pass_logs / "transform.jsonl",
            load_log_path=pass_logs / "load.jsonl",
            quality_gate_log_path=pass_logs / "gate.jsonl",
        )
        self.assertTrue(pass_res.passed)
        self.assertEqual(pass_res.quality_gate_report.batch_decision, "PASS")
        self.assertFalse(pass_res.stage3_skipped)
        self.assertEqual(len(pass_res.stage3_results), 4)
        self.assertEqual(pass_res.b01_result.input_transactions, 200)
        self.assertEqual(pass_res.b01_result.integrated_transactions, 199)
        self.assertEqual(pass_res.b01_result.quarantined_transactions, 1)
        self.assertTrue(pass_res.b01_result.reconciliation_passed)
        for name in quality_gate.LOGICAL_DATASETS:
            self.assertEqual(pq.read_table(pass_res.quarantine_paths[name]).num_rows, 1)
        with (pass_load / "integrated_transactions.csv").open("r", encoding="utf-8", newline="") as fh:
            self.assertEqual(len(list(csv.DictReader(fh))), 199)

        # 21b: Above 0.5% (2/200 = 1.0%) -> entire batch rejected, prior CSVs preserved, no partial output
        prior_prop_bytes = (pass_load / "property_listings.csv").read_bytes()
        reject_raw = self.root / "prod_reject_raw"
        reject_proc = self.root / "prod_reject_proc"
        reject_quar = self.root / "prod_reject_quar"
        reject_spec = dummy_threshold_data.ThresholdScenarioSpec(
            scenario_id="PROD_OVER_PCT",
            description="Production 1.0% exceeds threshold",
            property_total=200,
            property_invalid=0,
            buyer_total=200,
            buyer_invalid=2,
            transaction_total=200,
            transaction_invalid=0,
            expected_decision="REJECT",
        )
        dummy_threshold_data.write_dummy_scenario_snapshots(reject_spec, reject_raw)

        class NeverCalledAdapter(load.CSVStorageAdapter):
            def connect(self) -> None:
                raise AssertionError("Stage 3 adapter must never be called on rejected batch")

        reject_res = quality_gate.run_quality_gated_stage2_to_stage3(
            "prod-reject-batch",
            raw_dir=reject_raw,
            processed_dir=reject_proc,
            quarantine_dir=reject_quar,
            loaded_dir=pass_load,
            transform_log_path=pass_logs / "transform.jsonl",
            load_log_path=pass_logs / "load.jsonl",
            quality_gate_log_path=pass_logs / "gate.jsonl",
            storage_adapter=NeverCalledAdapter(pass_load),
        )
        self.assertFalse(reject_res.passed)
        self.assertTrue(reject_res.stage3_skipped)
        self.assertEqual(reject_res.quality_gate_report.batch_decision, "REJECT")
        self.assertEqual(reject_res.stage3_results, ())
        self.assertEqual((pass_load / "property_listings.csv").read_bytes(), prior_prop_bytes)
        self.assertEqual(pq.read_table(reject_res.quarantine_paths["buyer_listings"]).num_rows, 2)

    # 22. Report-integrity & fingerprint regression tests (fabricated, relaxed, cross-batch, stale, missing fp)
    def test_22_report_integrity_rejects_fabricated_relaxed_cross_batch_stale_and_missing_fp(self) -> None:
        proc_dir = self.root / "int_proc"
        load_dir = self.root / "int_load"
        log_path = self.root / "int_logs" / "load.jsonl"
        proc_dir.mkdir(parents=True, exist_ok=True)
        load_dir.mkdir(parents=True, exist_ok=True)

        prior_csv = load_dir / "property_listings.csv"
        prior_content = "_id,name\nPROP-SAFE,Original\n"
        prior_csv.write_text(prior_content, encoding="utf-8")

        spec = dummy_threshold_data.ThresholdScenarioSpec(
            scenario_id="INT_OK",
            description="Valid dataset for report integrity tests",
            property_total=10,
            property_invalid=0,
            buyer_total=10,
            buyer_invalid=0,
            transaction_total=10,
            transaction_invalid=0,
            expected_decision="PASS",
        )
        _, tables, _ = dummy_threshold_data.write_dummy_scenario_snapshots(
            spec, self.root / "int_raw"
        )
        for name, table in tables.items():
            pq.write_table(table, proc_dir / f"{name}.parquet")

        class NeverCalledAdapter(load.CSVStorageAdapter):
            def connect(self) -> None:
                raise AssertionError("Adapter must NEVER be called for invalid/stale/fabricated reports")

        # 1) Fabricated passing report is rejected by both load_all() and load_dataset().
        fabricated = quality_gate.BatchQualityGateReport(
            batch_id="batch-1",
            max_failure_rate_percent=0.5,
            datasets={},
            batch_decision="PASS",
            failed_datasets=(),
            reason="fabricated",
            dataset_fingerprints=quality_gate.compute_processed_directory_fingerprints(proc_dir),
        )
        with self.assertRaises(quality_gate.QualityGateIntegrityError):
            load.load_all(
                processed_dir=proc_dir,
                loaded_dir=load_dir,
                log_path=log_path,
                batch_id="batch-1",
                quality_gate_report=fabricated,
                storage_adapter=NeverCalledAdapter(load_dir),
            )
        with self.assertRaises(quality_gate.QualityGateIntegrityError):
            load.load_dataset(
                "property_listings",
                processed_dir=proc_dir,
                loaded_dir=load_dir,
                log_path=log_path,
                batch_id="batch-1",
                quality_gate_report=fabricated,
                storage_adapter=NeverCalledAdapter(load_dir),
            )

        # 2) Report generated with a threshold above 0.5% is rejected.
        relaxed_report = quality_gate.evaluate_processed_directory_quality_gate(
            proc_dir, batch_id="batch-1", max_failure_rate_percent=5.0
        )
        with self.assertRaises(quality_gate.QualityGateIntegrityError):
            load.load_all(
                processed_dir=proc_dir,
                loaded_dir=load_dir,
                log_path=log_path,
                batch_id="batch-1",
                quality_gate_report=relaxed_report,
                storage_adapter=NeverCalledAdapter(load_dir),
            )

        # 3) Valid report from another batch_id is rejected on cross-batch reuse.
        valid_report = quality_gate.evaluate_processed_directory_quality_gate(
            proc_dir, batch_id="batch-A"
        )
        with self.assertRaises(quality_gate.QualityGateIntegrityError):
            load.load_all(
                processed_dir=proc_dir,
                loaded_dir=load_dir,
                log_path=log_path,
                batch_id="batch-B",
                quality_gate_report=valid_report,
                storage_adapter=NeverCalledAdapter(load_dir),
            )
        with self.assertRaises(quality_gate.QualityGateIntegrityError):
            load.load_dataset(
                "property_listings",
                processed_dir=proc_dir,
                loaded_dir=load_dir,
                log_path=log_path,
                batch_id="batch-B",
                quality_gate_report=valid_report,
                storage_adapter=NeverCalledAdapter(load_dir),
            )

        # 4) Missing dataset fingerprint is rejected.
        missing_fp_report = quality_gate.evaluate_batch_quality(
            valid_report.datasets, batch_id="batch-A"
        )
        with self.assertRaises(quality_gate.QualityGateIntegrityError):
            load.load_all(
                processed_dir=proc_dir,
                loaded_dir=load_dir,
                log_path=log_path,
                batch_id="batch-A",
                quality_gate_report=missing_fp_report,
                storage_adapter=NeverCalledAdapter(load_dir),
            )

        # 5) Valid report for unchanged files is accepted by both load_dataset() and load_all().
        ds_res = load.load_dataset(
            "property_listings",
            processed_dir=proc_dir,
            loaded_dir=load_dir,
            log_path=log_path,
            batch_id="batch-A",
            quality_gate_report=valid_report,
        )
        self.assertEqual(ds_res.exported_rows, 10)
        all_res = load.load_all(
            processed_dir=proc_dir,
            loaded_dir=load_dir,
            log_path=log_path,
            batch_id="batch-A",
            quality_gate_report=valid_report,
        )
        self.assertEqual(len(all_res), 3)

        # 6) Modifying a processed Parquet file invalidates the previously valid report (stale).
        snapshot_before_stale = (load_dir / "property_listings.csv").read_bytes()
        modified_props = tables["property_listings"].slice(0, 9)
        pq.write_table(modified_props, proc_dir / "property_listings.parquet")
        with self.assertRaises(quality_gate.QualityGateIntegrityError):
            load.load_all(
                processed_dir=proc_dir,
                loaded_dir=load_dir,
                log_path=log_path,
                batch_id="batch-A",
                quality_gate_report=valid_report,
                storage_adapter=NeverCalledAdapter(load_dir),
            )
        with self.assertRaises(quality_gate.QualityGateIntegrityError):
            load.load_dataset(
                "property_listings",
                processed_dir=proc_dir,
                loaded_dir=load_dir,
                log_path=log_path,
                batch_id="batch-A",
                quality_gate_report=valid_report,
                storage_adapter=NeverCalledAdapter(load_dir),
            )
        self.assertEqual((load_dir / "property_listings.csv").read_bytes(), snapshot_before_stale)

    # 23. Production orchestration binds fingerprints to accepted-only Parquet outputs (not raw inputs)
    def test_23_production_orchestration_fingerprints_accepted_only_parquet_outputs(self) -> None:
        raw_dir = self.root / "fp_raw"
        proc_dir = self.root / "fp_proc"
        quar_dir = self.root / "fp_quar"
        load_dir = self.root / "fp_load"

        spec = dummy_threshold_data.ThresholdScenarioSpec(
            scenario_id="FP_ACCEPTED",
            description="200 rows with 1 invalid per dataset -> accepted-only Parquet fingerprints",
            property_total=200,
            property_invalid=1,
            buyer_total=200,
            buyer_invalid=1,
            transaction_total=200,
            transaction_invalid=1,
            expected_decision="PASS",
        )
        _, _, raw_paths = dummy_threshold_data.write_dummy_scenario_snapshots(spec, raw_dir)

        res = quality_gate.run_quality_gated_stage2_to_stage3(
            "fp-batch",
            raw_dir=raw_dir,
            processed_dir=proc_dir,
            quarantine_dir=quar_dir,
            loaded_dir=load_dir,
        )
        self.assertTrue(res.passed)
        actual_proc_fps = quality_gate.compute_processed_directory_fingerprints(proc_dir)
        self.assertEqual(res.quality_gate_report.dataset_fingerprints, actual_proc_fps)
        # Confirm fingerprints match the accepted-only processed files, NOT the raw snapshots.
        for name in quality_gate.LOGICAL_DATASETS:
            raw_fp = quality_gate.compute_file_sha256(raw_paths[name])
            self.assertNotEqual(res.quality_gate_report.dataset_fingerprints[name], raw_fp)


if __name__ == "__main__":
    unittest.main()
