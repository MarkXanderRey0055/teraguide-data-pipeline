# Author: Mark Xander Rey
# Date: 2026-11-29
# Test Suite: Loading
# Description: Unit tests for Stage 3 CSV data loading (src/load.py, src/load_validation.py,
#              and src/load_logger.py) covering the eight required Loading test cases,
#              B-01 integrated dataset loading, CLI execution, and metadata logging.

"""Stage 3 Loading unit test suite.

Adaptation Note for CSV Storage vs. Database-Oriented Rubric Cases:
The TerraGuide project selected local CSV files (``data/loaded/{dataset_name}.csv``)
as its Stage 3 target storage rather than a relational database server. No real
database connection or SQL insertion is implemented or claimed. To test the
instructor rubric's database-oriented cases (Case 4: Database Connection Error
Handling, Case 7: Loading Failure Handling, and Case 8: Successful Database
Insertion), this suite uses ``MockTransactionalStorageAdapter`` (subclassing
``load.CSVStorageAdapter``) to simulate target storage connection failures,
mid-load write/commit failures with rollback and temporary-file cleanup, and
verified transactional file publication. All tests run exclusively inside
``tempfile.TemporaryDirectory`` instances and never touch project data directories.
"""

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

import load
import load_logger
import load_validation
import transform_business as business


class MockTransactionalStorageAdapter(load.CSVStorageAdapter):
    """Mocked transactional storage writer adapting database rubric tests to CSV storage."""

    def __init__(
        self,
        loaded_dir: Path,
        *,
        fail_on_connect: bool = False,
        fail_on_write: bool = False,
        fail_on_commit: bool = False,
    ):
        super().__init__(loaded_dir)
        self.fail_on_connect = fail_on_connect
        self.fail_on_write = fail_on_write
        self.fail_on_commit = fail_on_commit
        self.connect_called = False
        self.write_called = False
        self.verify_called = False
        self.commit_called = False
        self.rollback_called = False
        self.close_called = False
        self.committed_files: list[Path] = []

    def connect(self) -> None:
        self.connect_called = True
        if self.fail_on_connect:
            raise load.StorageConnectionError(
                "Simulated storage connection failure: target CSV volume unavailable."
            )
        super().connect()

    def write_temporary(
        self,
        columns: tuple[str, ...],
        formatted_rows: tuple[tuple[str, ...], ...],
        output_path: Path,
    ) -> Path:
        self.write_called = True
        if self.fail_on_write:
            raise load.LoadError("Simulated storage write error while preparing temporary CSV.")
        return super().write_temporary(columns, formatted_rows, output_path)

    def verify(
        self,
        temporary_path: Path,
        source_table: pa.Table,
        dataset_name: str,
    ) -> load_validation.LoadValidationReport:
        self.verify_called = True
        return super().verify(temporary_path, source_table, dataset_name)

    def commit(self, temporary_path: Path, output_path: Path) -> Path:
        self.commit_called = True
        if self.fail_on_commit:
            raise load.LoadError("Simulated commit failure before publishing final CSV.")
        published = super().commit(temporary_path, output_path)
        self.committed_files.append(published)
        return published

    def rollback(self, temporary_path: Path | None) -> None:
        self.rollback_called = True
        super().rollback(temporary_path)

    def close(self) -> None:
        self.close_called = True
        super().close()


class Stage3LoadingTests(unittest.TestCase):
    """Unit tests covering the eight required Stage 3 Loading test cases."""

    def setUp(self) -> None:
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.processed_dir = self.root / "processed"
        self.loaded_dir = self.root / "loaded"
        self.log_path = self.root / "logs" / "load_log.jsonl"
        self.processed_dir.mkdir(parents=True, exist_ok=True)

    def read_log_records(self) -> list[dict]:
        if not self.log_path.exists():
            return []
        return [
            json.loads(line)
            for line in self.log_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]

    def write_base_stage2_files(self) -> dict[str, Path]:
        properties_table = pa.Table.from_pylist(
            [
                {
                    "_id": "p1",
                    "name": " Lot A ",
                    "owner": "owner-1",
                    "location": "North",
                    "type": "Residential",
                    "price": 1000,
                    "status": "Available",
                    "lat": 14.5,
                    "lng": 121.0,
                    "lotSize": 100,
                    "documents": "{}",
                    "createdAt": datetime(2026, 10, 1, 8, 0, 0),
                    "updatedAt": datetime(2026, 10, 2, 8, 0, 0),
                    "__v": 0,
                    "images": "[]",
                    "pricePerSqm": 10,
                    "size": 100,
                },
                {
                    "_id": "p2",
                    "name": "Lot B",
                    "owner": "owner-2",
                    "location": "South",
                    "type": "Commercial",
                    "price": 2500,
                    "status": "Sold",
                    "lat": 14.6,
                    "lng": 121.1,
                    "lotSize": 250,
                    "documents": "{}",
                    "createdAt": datetime(2026, 10, 3, 9, 0, 0),
                    "updatedAt": datetime(2026, 10, 4, 9, 0, 0),
                    "__v": 0,
                    "images": "[]",
                    "pricePerSqm": 10,
                    "size": 250,
                },
            ],
            schema=load_validation.STAGE2_SCHEMAS["property_listings"],
        )
        buyers_table = pa.Table.from_pylist(
            [
                {
                    "_id": "b1",
                    "userId": "u1",
                    "__v": 0,
                    "budgetMax": 2000,
                    "budgetMin": 500,
                    "createdAt": datetime(2026, 10, 1, 8, 0, 0),
                    "intendedUse": "Home",
                    "landType": "Residential",
                    "location": "North",
                    "minLotSize": 80,
                    "updatedAt": datetime(2026, 10, 2, 8, 0, 0),
                },
                {
                    "_id": "b2",
                    "userId": "u2",
                    "__v": 0,
                    "budgetMax": None,
                    "budgetMin": None,
                    "createdAt": datetime(2026, 10, 3, 8, 0, 0),
                    "intendedUse": None,
                    "landType": None,
                    "location": None,
                    "minLotSize": 120,
                    "updatedAt": datetime(2026, 10, 4, 8, 0, 0),
                },
            ],
            schema=load_validation.STAGE2_SCHEMAS["buyer_listings"],
        )
        transactions_table = pa.Table.from_pylist(
            [
                {
                    "_id": "t1",
                    "buyerId": "u1",
                    "propertyId": "p1",
                    "amount": 1000.5,
                    "status": "Completed",
                    "notes": None,
                    "createdBy": "system",
                    "completedAt": datetime(2026, 10, 5, 10, 30, 0),
                    "createdAt": datetime(2026, 10, 5, 10, 0, 0),
                    "updatedAt": datetime(2026, 10, 5, 10, 30, 0),
                    "__v": 0,
                },
                {
                    "_id": "t2",
                    "buyerId": "u2",
                    "propertyId": "p2",
                    "amount": 2500.0,
                    "status": "Reserved",
                    "notes": "pending completion",
                    "createdBy": "system",
                    "completedAt": None,
                    "createdAt": datetime(2026, 10, 6, 11, 0, 0),
                    "updatedAt": datetime(2026, 10, 6, 11, 0, 0),
                    "__v": 0,
                },
            ],
            schema=load_validation.STAGE2_SCHEMAS["transaction_listings"],
        )

        paths = {
            "property_listings": self.processed_dir / "property_listings.parquet",
            "buyer_listings": self.processed_dir / "buyer_listings.parquet",
            "transaction_listings": self.processed_dir / "transaction_listings.parquet",
        }
        pq.write_table(properties_table, paths["property_listings"])
        pq.write_table(buyers_table, paths["buyer_listings"])
        pq.write_table(transactions_table, paths["transaction_listings"])
        return paths

    def write_integrated_stage2_file(self) -> Path:
        integrated_rows = [
            {
                "_id": "t1",
                "buyerId": "u1",
                "propertyId": "p1",
                "amount": 1000.5,
                "status": "Completed",
                "notes": None,
                "createdBy": "system",
                "completedAt": datetime(2026, 10, 5, 10, 30, 0),
                "createdAt": datetime(2026, 10, 5, 10, 0, 0),
                "updatedAt": datetime(2026, 10, 5, 10, 30, 0),
                "__v": 0,
                "buyer_userId": "u1",
                "buyer_budgetMin": 500,
                "buyer_budgetMax": 2000,
                "buyer_intendedUse": "Home",
                "buyer_landType": "Residential",
                "buyer_location": "North",
                "buyer_minLotSize": 80,
                "property_name": " Lot A ",
                "property_owner": "owner-1",
                "property_location": "North",
                "property_type": "Residential",
                "property_price": 1000,
                "property_status": "Available",
                "property_lat": 14.5,
                "property_lng": 121.0,
                "property_lotSize": 100,
                "property_pricePerSqm": 10,
                "property_size": 100,
            }
        ]
        path = self.processed_dir / "integrated_transactions.parquet"
        pq.write_table(
            pa.Table.from_pylist(integrated_rows, schema=business.INTEGRATED_SCHEMA),
            path,
        )
        return path

    # -------------------------------------------------------------------------
    # Test Case 1: Successful Data Preparation for Loading
    # -------------------------------------------------------------------------
    def test_01_successful_data_preparation_for_loading(self) -> None:
        self.write_base_stage2_files()
        expected_columns = tuple(load_validation.STAGE2_SCHEMAS["buyer_listings"].names)
        expected_first_row = (
            "b1",
            "u1",
            "0",
            "2000",
            "500",
            "2026-10-01T08:00:00",
            "Home",
            "Residential",
            "North",
            "80",
            "2026-10-02T08:00:00",
        )
        expected_second_row = (
            "b2",
            "u2",
            "0",
            "",
            "",
            "2026-10-03T08:00:00",
            "",
            "",
            "",
            "120",
            "2026-10-04T08:00:00",
        )

        prepared = load.prepare_dataset_for_loading(
            "buyer_listings",
            processed_dir=self.processed_dir,
            loaded_dir=self.loaded_dir,
        )

        self.assertEqual(prepared.dataset_name, "buyer_listings")
        self.assertEqual(prepared.columns, expected_columns)
        self.assertEqual(len(prepared.formatted_rows), 2)
        self.assertEqual(prepared.formatted_rows[0], expected_first_row)
        self.assertEqual(prepared.formatted_rows[1], expected_second_row)
        self.assertTrue(prepared.pre_load_report.passed)
        self.assertEqual(prepared.comparison.new_count, 2)
        self.assertEqual(prepared.comparison.existing_count, 0)

    # -------------------------------------------------------------------------
    # Test Case 2: Existing Record Validation
    # -------------------------------------------------------------------------
    def test_02_existing_record_validation(self) -> None:
        self.loaded_dir.mkdir(parents=True, exist_ok=True)
        existing_csv = self.loaded_dir / "buyer_listings.csv"

        valid_existing_rows = [
            {"_id": "b1", "userId": "u1", "location": "North"},
            {"_id": "b2", "userId": "u2", "location": "South"},
        ]
        with existing_csv.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=["_id", "userId", "location"])
            writer.writeheader()
            writer.writerows(valid_existing_rows)

        expected_valid_count = 2
        valid_report = load_validation.validate_existing_records(
            existing_csv, "buyer_listings"
        )
        self.assertTrue(valid_report.valid)
        self.assertEqual(valid_report.record_count, expected_valid_count)
        self.assertEqual(valid_report.key_column, "_id")

        # Write duplicate primary key and duplicate userId into existing CSV.
        invalid_existing_rows = [
            {"_id": "b1", "userId": "u1", "location": "North"},
            {"_id": "b1", "userId": "u1", "location": "Duplicate"},
            {"_id": "", "userId": "", "location": "MissingKeys"},
        ]
        with existing_csv.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=["_id", "userId", "location"])
            writer.writeheader()
            writer.writerows(invalid_existing_rows)

        invalid_report = load_validation.validate_existing_records(
            existing_csv, "buyer_listings"
        )
        self.assertFalse(invalid_report.valid)
        self.assertEqual(invalid_report.checks[0].rule_id, load_validation.RULE_EXISTING_RECORDS)
        self.assertGreater(invalid_report.checks[0].affected_count, 0)

    # -------------------------------------------------------------------------
    # Test Case 3: New Record Identification
    # -------------------------------------------------------------------------
    def test_03_new_record_identification(self) -> None:
        self.loaded_dir.mkdir(parents=True, exist_ok=True)
        existing_csv = self.loaded_dir / "property_listings.csv"
        existing_rows = [
            {"_id": "p0", "name": "Legacy Lot", "price": "900"},
            {"_id": "p1", "name": "Lot A", "price": "1000"},
            {"_id": "p2", "name": "Lot B", "price": "2000"},
        ]
        with existing_csv.open("w", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=["_id", "name", "price"])
            writer.writeheader()
            writer.writerows(existing_rows)

        incoming_table = pa.table(
            {
                "_id": ["p1", "p2", "p3"],
                "name": ["Lot A", "Lot B", "Lot C"],
                "price": pa.array([1000, 2500, 3000], type=pa.int64()),
            }
        )

        expected_existing_keys = ("p0", "p1", "p2")
        expected_new_keys = ("p3",)
        expected_matching_keys = ("p1", "p2")
        expected_unchanged_keys = ("p1",)
        expected_updated_keys = ("p2",)
        expected_absent_keys = ("p0",)

        comparison = load_validation.identify_records(
            incoming_table, existing_csv, "property_listings"
        )

        self.assertEqual(comparison.existing_keys, expected_existing_keys)
        self.assertEqual(comparison.new_keys, expected_new_keys)
        self.assertEqual(comparison.matching_keys, expected_matching_keys)
        self.assertEqual(comparison.unchanged_keys, expected_unchanged_keys)
        self.assertEqual(comparison.updated_keys, expected_updated_keys)
        self.assertEqual(comparison.absent_existing_keys, expected_absent_keys)
        self.assertEqual(len(comparison.new_records), 1)
        self.assertEqual(comparison.new_records[0]["_id"], "p3")

    # -------------------------------------------------------------------------
    # Test Case 4: Database Connection Error Handling (Mocked Storage Adapter)
    # -------------------------------------------------------------------------
    def test_04_database_connection_error_handling_via_mock_storage_adapter(self) -> None:
        self.write_base_stage2_files()
        mock_adapter = MockTransactionalStorageAdapter(
            self.loaded_dir, fail_on_connect=True
        )
        expected_error_type = "STORAGE_CONNECTION_ERROR"

        with self.assertRaises(load.StorageConnectionError):
            load.load_dataset(
                "property_listings",
                processed_dir=self.processed_dir,
                loaded_dir=self.loaded_dir,
                log_path=self.log_path,
                load_run_id="run-conn-err",
                storage_adapter=mock_adapter,
            )

        self.assertTrue(mock_adapter.connect_called)
        self.assertFalse(mock_adapter.write_called)
        self.assertTrue(mock_adapter.close_called)
        self.assertFalse((self.loaded_dir / "property_listings.csv").exists())
        records = self.read_log_records()
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["final_load_status"], "FAILED")
        self.assertEqual(records[0]["error_type"], expected_error_type)
        self.assertIsNone(records[0]["output_csv_path"])

    # -------------------------------------------------------------------------
    # Test Case 5: Data Integrity Validation
    # -------------------------------------------------------------------------
    def test_05_data_integrity_validation(self) -> None:
        # 5a: Duplicate primary key and null userId in buyer_listings.
        bad_buyers = pa.table(
            {
                "_id": ["b1", "b1"],
                "userId": ["u1", None],
            }
        )
        buyer_report = load_validation.validate_table_for_loading(
            bad_buyers, "buyer_listings"
        )
        self.assertFalse(buyer_report.passed)
        failed_rules = {c.rule_id for c in buyer_report.critical_failures}
        self.assertIn(load_validation.RULE_PRIMARY_KEY, failed_rules)
        self.assertIn(load_validation.RULE_UNIQUE_REFERENCE_KEY, failed_rules)

        # 5b: Broken foreign-key referential integrity in transaction_listings.
        properties_ref = pa.table({"_id": ["p1"]})
        buyers_ref = pa.table({"_id": ["b1"], "userId": ["u1"]})
        bad_transactions = pa.table(
            {
                "_id": ["t1"],
                "buyerId": ["unmatched-user"],
                "propertyId": ["unmatched-property"],
            }
        )
        tx_report = load_validation.validate_table_for_loading(
            bad_transactions,
            "transaction_listings",
            reference_tables={
                "property_listings": properties_ref,
                "buyer_listings": buyers_ref,
            },
        )
        self.assertFalse(tx_report.passed)
        ref_failures = [
            c
            for c in tx_report.critical_failures
            if c.rule_id == load_validation.RULE_REFERENTIAL_INTEGRITY
        ]
        self.assertEqual(len(ref_failures), 2)

        # 5c: Invalid B-01 contract schema for integrated_transactions is rejected on load.
        self.write_base_stage2_files()
        pq.write_table(
            pa.table({"_id": ["t1"], "buyerId": ["u1"], "propertyId": ["p1"]}),
            self.processed_dir / "integrated_transactions.parquet",
        )
        with self.assertRaises(load_validation.LoadValidationError):
            load.load_dataset(
                "integrated_transactions",
                processed_dir=self.processed_dir,
                loaded_dir=self.loaded_dir,
                log_path=self.log_path,
            )
        self.assertFalse((self.loaded_dir / "integrated_transactions.csv").exists())

    # -------------------------------------------------------------------------
    # Test Case 6: Successful Loading Validation
    # -------------------------------------------------------------------------
    def test_06_successful_loading_validation(self) -> None:
        paths = self.write_base_stage2_files()
        source_table = pq.read_table(paths["transaction_listings"])

        result = load.load_dataset(
            "transaction_listings",
            processed_dir=self.processed_dir,
            loaded_dir=self.loaded_dir,
            log_path=self.log_path,
        )

        self.assertTrue(result.post_load_report.passed)
        self.assertEqual(result.input_rows, 2)
        self.assertEqual(result.exported_rows, 2)

        verification = load_validation.verify_exported_csv(
            result.output_path, source_table, "transaction_listings"
        )
        self.assertTrue(verification.passed)
        check_ids = {c.rule_id for c in verification.checks}
        self.assertEqual(
            check_ids,
            {
                load_validation.RULE_CSV_HEADER_ORDER,
                load_validation.RULE_RECORD_RECONCILIATION,
                load_validation.RULE_CSV_VALUE_FIDELITY,
            },
        )

        # Tamper with exported CSV value and confirm verification detects it.
        tampered_csv = self.loaded_dir / "tampered.csv"
        tampered_text = result.output_path.read_text(encoding="utf-8").replace(
            "1000.5", "9999.9"
        )
        tampered_csv.write_text(tampered_text, encoding="utf-8")
        tampered_report = load_validation.verify_exported_csv(
            tampered_csv, source_table, "transaction_listings"
        )
        self.assertFalse(tampered_report.passed)
        self.assertEqual(
            tampered_report.critical_failures[0].rule_id,
            load_validation.RULE_CSV_VALUE_FIDELITY,
        )

    # -------------------------------------------------------------------------
    # Test Case 7: Loading Failure Handling
    # -------------------------------------------------------------------------
    def test_07_loading_failure_handling_and_rollback(self) -> None:
        self.write_base_stage2_files()
        self.loaded_dir.mkdir(parents=True, exist_ok=True)
        existing_output = self.loaded_dir / "property_listings.csv"
        expected_prior_content = "_id,name,price\np_prior,Prior Lot,777\n"
        existing_output.write_text(expected_prior_content, encoding="utf-8")

        failing_adapter = MockTransactionalStorageAdapter(
            self.loaded_dir, fail_on_commit=True
        )

        with self.assertRaises(load.LoadError):
            load.load_dataset(
                "property_listings",
                processed_dir=self.processed_dir,
                loaded_dir=self.loaded_dir,
                log_path=self.log_path,
                load_run_id="run-fail-commit",
                storage_adapter=failing_adapter,
            )

        self.assertTrue(failing_adapter.write_called)
        self.assertTrue(failing_adapter.verify_called)
        self.assertTrue(failing_adapter.commit_called)
        self.assertTrue(failing_adapter.rollback_called)
        self.assertTrue(failing_adapter.close_called)
        # No temporary .tmp files left behind and pre-existing CSV preserved intact.
        self.assertEqual(list(self.loaded_dir.glob(".*.tmp")), [])
        self.assertEqual(existing_output.read_text(encoding="utf-8"), expected_prior_content)

        records = self.read_log_records()
        self.assertEqual(len(records), 1)
        self.assertEqual(records[0]["final_load_status"], "FAILED")
        self.assertEqual(records[0]["error_type"], "CSV_EXPORT_ERROR")
        self.assertEqual(records[0]["exported_record_count"], 0)

    # -------------------------------------------------------------------------
    # Test Case 8: Successful Database Insertion (Adapted via Transactional Adapter)
    # -------------------------------------------------------------------------
    def test_08_successful_database_insertion_via_transactional_storage_adapter(self) -> None:
        stage2_paths = self.write_base_stage2_files()
        integrated_path = self.write_integrated_stage2_file()
        all_stage2_paths = {**stage2_paths, "integrated_transactions": integrated_path}
        parquet_bytes_before = {
            name: path.read_bytes() for name, path in all_stage2_paths.items()
        }

        adapter = MockTransactionalStorageAdapter(self.loaded_dir)
        expected_datasets = [
            "property_listings",
            "buyer_listings",
            "transaction_listings",
            "integrated_transactions",
        ]
        expected_counts = {
            "property_listings": 2,
            "buyer_listings": 2,
            "transaction_listings": 2,
            "integrated_transactions": 1,
        }

        results = load.load_all(
            processed_dir=self.processed_dir,
            loaded_dir=self.loaded_dir,
            log_path=self.log_path,
            load_run_id="run-all-success",
            storage_adapter=adapter,
        )

        self.assertEqual([r.dataset_name for r in results], expected_datasets)
        self.assertEqual(len(adapter.committed_files), 4)
        self.assertEqual(list(self.loaded_dir.glob(".*.tmp")), [])

        for res in results:
            self.assertTrue(res.output_path.is_file())
            self.assertEqual(res.exported_rows, expected_counts[res.dataset_name])
            self.assertEqual(res.new_rows, expected_counts[res.dataset_name])
            self.assertEqual(res.rejected_rows, 0)

        # Stage 2 input Parquet files must remain completely untouched.
        self.assertEqual(
            parquet_bytes_before,
            {name: path.read_bytes() for name, path in all_stage2_paths.items()},
        )

        log_records = self.read_log_records()
        self.assertEqual(len(log_records), 4)
        self.assertTrue(all(r["final_load_status"] == "SUCCESS" for r in log_records))
        self.assertTrue(all(r["validation_status"] == "PASSED" for r in log_records))
        self.assertTrue(all(r["transformation_run_id"] is None for r in log_records))
        self.assertTrue(all(r["batch_id"] is None for r in log_records))

    # -------------------------------------------------------------------------
    # Additional Contract, CLI, and Logger Safeguard Tests
    # -------------------------------------------------------------------------
    def test_load_all_succeeds_when_optional_integrated_output_is_absent(self) -> None:
        self.write_base_stage2_files()
        results = load.load_all(
            processed_dir=self.processed_dir,
            loaded_dir=self.loaded_dir,
            log_path=self.log_path,
        )
        self.assertEqual(
            [r.dataset_name for r in results],
            ["property_listings", "buyer_listings", "transaction_listings"],
        )
        self.assertFalse((self.loaded_dir / "integrated_transactions.csv").exists())

    def test_cli_main_supports_all_and_single_dataset_and_error_exit_code(self) -> None:
        self.write_base_stage2_files()
        stdout = io.StringIO()
        stderr = io.StringIO()

        with redirect_stdout(stdout), redirect_stderr(stderr):
            code_single = load.main(
                [
                    "--dataset",
                    "property_listings",
                    "--processed-dir",
                    str(self.processed_dir),
                    "--loaded-dir",
                    str(self.loaded_dir),
                    "--log-path",
                    str(self.log_path),
                    "--run-id",
                    "cli-single",
                ]
            )
        self.assertEqual(code_single, 0)
        self.assertIn("property_listings: SUCCESS", stdout.getvalue())
        self.assertTrue((self.loaded_dir / "property_listings.csv").is_file())

        stdout_all = io.StringIO()
        with redirect_stdout(stdout_all), redirect_stderr(stderr):
            code_all = load.main(
                [
                    "--all",
                    "--processed-dir",
                    str(self.processed_dir),
                    "--loaded-dir",
                    str(self.loaded_dir),
                    "--log-path",
                    str(self.log_path),
                    "--run-id",
                    "cli-all",
                ]
            )
        self.assertEqual(code_all, 0)
        self.assertEqual(len(list(self.loaded_dir.glob("*.csv"))), 3)

        # Missing input directory returns nonzero exit status.
        stderr_fail = io.StringIO()
        with redirect_stdout(io.StringIO()), redirect_stderr(stderr_fail):
            code_fail = load.main(
                [
                    "--processed-dir",
                    str(self.root / "nonexistent"),
                    "--loaded-dir",
                    str(self.loaded_dir),
                    "--log-path",
                    str(self.log_path),
                ]
            )
        self.assertEqual(code_fail, 1)
        self.assertIn("Stage 3 load failed", stderr_fail.getvalue())

    def test_logging_failure_is_not_silently_reported_as_success(self) -> None:
        self.write_base_stage2_files()
        with patch.object(
            load_logger,
            "_write_jsonl",
            side_effect=load_logger.LoadLoggingError("disk full while writing load log"),
        ):
            with self.assertRaises(load_logger.LoadLoggingError):
                load.load_dataset(
                    "property_listings",
                    processed_dir=self.processed_dir,
                    loaded_dir=self.loaded_dir,
                    log_path=self.log_path,
                )


if __name__ == "__main__":
    unittest.main()
