# Lab 5 — Stage 3: Data Load Documentation

## Purpose and Scope

This document defines the **Stage 3: Data Load** specification and implemented CSV loading behavior for the TerraGuide data pipeline. The goal of Stage 3 is to load the validated, transformed datasets handed over from Stage 2 (Data Transformation) into the selected Stage 3 target storage, verify that exported data is complete and accurate, enforce the batch-wide 0.5% data-quality gate, and record structured load metadata for traceability.

This pipeline is **batch only**. Data is loaded in bounded batches; streaming, micro-batch, and real-time loading are out of scope. Stage 3 consumes **only** the processed Parquet outputs handed over from Stage 2 (`data/processed/`) and never connects to MongoDB Atlas, reads from `data/raw/`, or performs new extraction, data cleaning, standardization, or business transformations.

The project group supports **two Stage 3 output targets**:
1. **CSV file storage (`data/loaded/{dataset_name}.csv`)** via `src/load.py` (default CLI target, preserved for backward compatibility).
2. **SQLite reporting database (`data/loaded/teraguide_reporting.db`)** via `src/load_sqlite.py` and `python -m src.load --target sqlite|both` (whole-batch transactional `FULL RELOAD` with `PRAGMA foreign_keys = ON`, 4 core reporting tables + `load_log` + `rejected_records`).

MongoDB remains the operational application database; SQLite is strictly the downstream reporting target of Stage 3.

---

## Implementation Status Note

To distinguish implemented repository behavior from proposed operational policies and database-specific rubric concepts, this document uses the following statuses consistently across Sections 1–10:

| Status | Meaning |
|---|---|
| **Implemented (Stage 1 / Stage 2)** | Verified extraction and transformation modules (`src/extract.py`, `src/transform.py`, `src/transform_validation.py`, `src/transform_logger.py`, `src/transform_business.py`). |
| **Implemented (Stage 3 CSV & SQLite Loaders + 0.5% Quality Gate)** | Implemented and tested in `src/load.py`, `src/load_sqlite.py`, `src/load_validation.py`, `src/load_logger.py`, `src/quality_gate.py`, `src/sample_demo.py`, `src/dummy_threshold_data.py`, `tests/test_load.py`, `tests/test_load_sqlite.py`, `tests/test_quality_gate.py`, and `tests/test_sample_demo.py`. |
| **Not Applicable to CSV (Adapted in Tests)** | Relational database features from `lab-5.pdf` (live DBMS connections, SQL DDL constraints, multi-table ACID transactions) that do not literally exist in flat CSV files; adapted and tested via `CSVStorageAdapter` and `MockTransactionalStorageAdapter`. |
| **Proposed / Pending Policy** | Operational governance policies (such as automated scheduling, log retention periods, manual review sign-off workflows, automatic retries, or target backups) not yet automated in code. |

---

## 1. Load Source and Target Specification

### 1.1 Load Input

Stage 3 reads only the deterministic Stage 2 processed Parquet files from `data/processed/`:

| Dataset Name | Stage 2 Producer | Input Format | Stage 2 Handover Path | Required / Optional in Stage 3 | Observed Snapshot Volume (`20261019T020004Z`) |
|---|---|---|---|---|---|
| `property_listings` | `src/transform.py` (Issue #4) | Apache Parquet (Snappy) | `data/processed/property_listings.parquet` | Required base dataset | 12 rows, 17 columns |
| `buyer_listings` | `src/transform.py` (Issue #4) | Apache Parquet (Snappy) | `data/processed/buyer_listings.parquet` | Required base dataset | 12 rows, 11 columns |
| `transaction_listings` | `src/transform.py` (Issue #4) | Apache Parquet (Snappy) | `data/processed/transaction_listings.parquet` | Required base dataset | 3 rows, 11 columns |
| `integrated_transactions` | `src/transform_business.py` (Approved B-01) | Apache Parquet (Snappy) | `data/processed/integrated_transactions.parquet` | Loaded automatically when file exists and matches B-01 schema | 3 matched rows, 29 columns |

Stage 2 quarantine files (`data/quarantine/{batch_id}_{dataset}.parquet` and `data/quarantine/{batch_id}_unmatched_transactions.parquet`) remain excluded from Stage 3 loading. Stage 2 Parquet input files are read-only inputs to Stage 3 and are never modified or renamed by `src/load.py`.

#### Transformation Run ID, Batch ID, and Batch Window

| Metadata Item | Stage 3 Implementation Behavior (`src/load.py` / `src/load_logger.py`) | Handover Limitation / Status |
|---|---|---|
| **Load `load_run_id`** | Implemented: caller-supplied via `--run-id` or auto-generated UUID per load execution. | Recorded in every `logs/loading/load_log.jsonl` entry. |
| **Transformation `transformation_run_id`** | Implemented: recorded **only** when genuinely supplied (e.g., `--transformation-run-id`); defaults to `null` (`None`). | Never fabricated. Stage 2 Parquet files do not embed `run_id` inside file schemas. |
| **Transformation `batch_id`** | Implemented: recorded **only** when genuinely supplied (e.g., `--batch-id`); defaults to `null` (`None`). | Never fabricated. Stage 2 deterministic filenames (`data/processed/*.parquet`) do not encode a batch ID. |
| **Batch Window** | Not available (`extraction_window_start: null`, `extraction_window_end: null` in `logs/extraction_log.jsonl`). | Stage 1 performs full-snapshot extraction; no batch date window is fabricated by Stage 3. |

### 1.2 Target System

| Attribute | CSV Target (Implemented) | SQLite Reporting Target (Implemented) |
|---|---|---|
| **Target Storage Type** | File-based CSV (`UTF-8`, comma-delimited) | Embedded relational database (`sqlite3`, `PRAGMA foreign_keys = ON`) |
| **Target Location** | `data/loaded/{dataset_name}.csv` (`--loaded-dir` / `LOADED_DATA_DIR`) | `data/loaded/teraguide_reporting.db` (`--sqlite-path` / `SQLITE_DB_PATH`) |
| **Core Outputs / Tables** | `property_listings.csv`, `buyer_listings.csv`, `transaction_listings.csv`, `integrated_transactions.csv` | `properties`, `buyers`, `transactions`, `integrated_transactions` |
| **Audit / Metadata Tables** | JSONL log (`logs/loading/load_log.jsonl`) | `load_log`, `rejected_records` (+ mirrored JSONL `logs/loading/load_log.jsonl`) |
| **Transaction Scope** | Per-file atomic `os.replace` after `.tmp` verification | Whole-batch `BEGIN IMMEDIATE ... COMMIT` / `ROLLBACK` across all 4 core tables |

Both targets enforce the exact same 0.5% batch-wide quality gate (`quality_gate.verify_quality_gate_report()`) and Stage 3 pre-load validation (`src/load_validation.py`) before writing.

#### SQLite Reporting Schema (`src/load_sqlite.py`)

- **Column Naming:** Preserves exact Stage 2 camelCase column names (`_id`, `userId`, `buyerId`, `propertyId`, `createdAt`, `updatedAt`, `completedAt`, etc.) plus three explicit load-lineage columns (`load_batch_id`, `load_run_id`, `loaded_at`) on each of the four core reporting tables. Timestamps (`timestamp[us]`) are stored as ISO 8601 `TEXT`.
- **Primary & Foreign Keys (`PRAGMA foreign_keys = ON`):**
  - `properties(_id TEXT PRIMARY KEY NOT NULL)`
  - `buyers(_id TEXT PRIMARY KEY NOT NULL, userId TEXT NOT NULL UNIQUE)`
  - `transactions(_id TEXT PRIMARY KEY NOT NULL, buyerId REFERENCES buyers(userId), propertyId REFERENCES properties(_id))`
  - `integrated_transactions(_id TEXT PRIMARY KEY NOT NULL, buyerId REFERENCES buyers(userId), propertyId REFERENCES properties(_id))` (loaded directly from Stage 2 B-01 output without repeating B-01 joins)
- **Transactional Full Reload & Audit Persistence:** Inside `BEGIN IMMEDIATE`, Stage 3 deletes children before parents (`integrated_transactions` -> `transactions` -> `buyers` -> `properties`), inserts parents before children (`properties` -> `buyers` -> `transactions` -> `integrated_transactions`), runs post-load `PRAGMA foreign_key_check`, row-count reconciliation, PK uniqueness, and required `NOT NULL` checks, then commits. Historical `load_log` and `rejected_records` rows are never deleted on full reload; a partial unique index prevents reloading a `batch_id` that already finished with `SUCCESS` (`DuplicateBatchError`), while a previously `FAILED` batch may be safely rerun. If any error occurs before commit, `ROLLBACK` preserves all prior reporting data and records the failure in a separate transaction.
- **Dual-Target (`--target both`) Execution & Atomicity Caveat:** When invoked with `--target both`, `src/load.py` executes CSV export **first** and SQLite full reload **second**. The two targets do **not** share a single atomic transaction: if CSV publication succeeds and the subsequent SQLite load fails (for example, due to a duplicate `batch_id` or a SQLite I/O error), the newly published CSV files in `data/loaded/` remain updated while SQLite rolls back to its previous reporting snapshot and logs the failure/rejection. In addition, `--dataset` is supported only with `--target csv` and is rejected when combined with `--target sqlite` or `--target both` because SQLite always performs a whole-batch full reload across all core reporting tables.
- **Stage 2 → Stage 3 Lineage Handover (`batch_id`, `transformation_run_id`, `load_run_id`):**
  - `batch_id` identifies the logical ETL batch; `transformation_run_id` is a single UUID generated at the start of Stage 2 (`quality_gate.run_quality_gated_stage2_to_stage3`) and shared across all datasets + B-01 in that run; `load_run_id` is a separate UUID generated at the start of Stage 3.
  - When Stage 2 passes the 0.5% quality gate, `BatchQualityGateReport` and `data/processed/_stage2_handover.json` persist `batch_id`, `transformation_run_id`, `transformation_status`, `quality_gate_decision`, `processed_files`, `b01_output_path`, `transformation_timestamp`, and SHA-256 `dataset_fingerprints`.
  - Stage 3 (`src/load.py` and `src/load_sqlite.py`) adopts `transformation_run_id` only when the handover passes live SHA-256 and `batch_id` verification (never bypassing `verify_quality_gate_report()`), and writes the same `batch_id`, `transformation_run_id`, and `load_run_id` across all four core table entries in `load_log`. Historical `load_log` rows with `transformation_run_id IS NULL` remain readable without migration.

### 1.3 Load Method

- **Implemented Load Technology:** Python (`src/load.py`, `src/load_validation.py`, `src/load_logger.py`, `src/quality_gate.py`) using `pyarrow.parquet` to read Stage 2 Parquet inputs and Python's standard `csv` module + `tempfile` + `os.replace` via `CSVStorageAdapter` to write, verify, and publish target CSV files.
- **Batch Frequency and Schedule:** **Batch only.** Execution is invoked manually or via CLI after Stage 2 completes. No automated cron or Airflow scheduler is implemented (recurring scheduling remains a proposed future enhancement).
- **Safe CSV Publication Workflow (`CSVStorageAdapter`):**
  1. Enforce the 0.5% batch-wide data-quality gate and verify `BatchQualityGateReport` integrity (including SHA-256 fingerprints of the three base Parquet files) before invoking `CSVStorageAdapter`.
  2. Write the header and formatted rows to a hidden temporary file (`.{dataset_name}.csv.*.tmp`) inside the destination directory (`data/loaded/`).
  3. Read the temporary CSV file back from disk.
  4. Verify that the CSV header and column order match the input Parquet schema (`L-CSV-001`) and that the exported row count equals the input row count (`L-REC-001`).
  5. Verify every cell value across every row using typed deserialization against the Stage 2 Arrow field types (`L-VAL-001`: ISO 8601 timestamp parsing for `timestamp[us]`, `int` conversion for `int64`, `math.isclose` float comparison for `double`, string comparison for `string`, and empty-cell `""` mapping for `null`).
  6. Atomically publish the verified temporary file to `data/loaded/{dataset_name}.csv` using `os.replace`.
  7. Remove any temporary `.tmp` file in a `finally` block on both success and failure so no partially written final CSV is ever left behind.

#### Supported Command-Line Interface (`src/load.py` & `src/sample_demo.py`)

```bash
# Load all available Stage 2 datasets into CSV (default), SQLite, or both
.venv/bin/python -m src.load
.venv/bin/python -m src.load --all
.venv/bin/python -m src.load --target sqlite --batch-id BATCH_20261212
.venv/bin/python -m src.load --target both --batch-id BATCH_20261212
.venv/bin/python -m src.load_sqlite --batch-id BATCH_20261212

# Load a single dataset (still enforces the 0.5% batch-wide quality gate across all 3 base datasets)
.venv/bin/python -m src.load --dataset property_listings
.venv/bin/python -m src.load --dataset buyer_listings
.venv/bin/python -m src.load --dataset transaction_listings
.venv/bin/python -m src.load --dataset integrated_transactions

# Load with custom paths and explicit run/batch metadata
.venv/bin/python -m src.load \
  --processed-dir data/processed \
  --loaded-dir data/loaded \
  --log-path logs/loading/load_log.jsonl \
  --run-id LOAD_20261206_01 \
  --transformation-run-id TRN_20261206_01 \
  --batch-id BATCH_20261206

# Isolated sample demonstrations and 0.5% dummy threshold tests (no MongoDB)
.venv/bin/python -m src.sample_demo --scenario success
.venv/bin/python -m src.sample_demo --scenario failed
.venv/bin/python -m src.sample_demo --threshold-test
```

### 1.4 Load Scope

- **Datasets and Load Order (`discover_datasets_to_load`):**
  1. `property_listings` (`data/processed/property_listings.parquet` -> `data/loaded/property_listings.csv`)
  2. `buyer_listings` (`data/processed/buyer_listings.parquet` -> `data/loaded/buyer_listings.csv`)
  3. `transaction_listings` (`data/processed/transaction_listings.parquet` -> `data/loaded/transaction_listings.csv`)
  4. `integrated_transactions` (`data/processed/integrated_transactions.parquet` -> `data/loaded/integrated_transactions.csv`, loaded automatically when the Stage 2 B-01 file is present)
- **Parent-Before-Child Dependency Handling:** When running `load_all`, parent lookup datasets (`property_listings` and `buyer_listings`) are loaded first and passed as reference tables to validate foreign keys on `transaction_listings` (`propertyId -> property_listings._id` and `buyerId -> buyer_listings.userId`) and `integrated_transactions`.
- **Expected Batch Volume:** Verified baseline volume on snapshot `20261019T020004Z` is 12 rows (`property_listings`), 12 rows (`buyer_listings`), 3 rows (`transaction_listings`), and 3 rows (`integrated_transactions`). Production volume SLAs remain pending group definition.

### 1.5 Limitations, Assumptions, and Database-Specific Rubric Adaptation

- **Strict Stage Boundary:** Stage 3 never imports `pymongo`, never reads `.env` database credentials, never accesses `data/raw/`, and never alters Stage 2 Parquet files or applies unapproved cleaning/standardization rules (`C-01`–`C-05`, `S-01`–`S-05`).
- **Preserve Nullable Fields:** Observed Stage 2 nulls (e.g., 1/12 records in `buyer_listings` preference columns and 2/3 records in `transaction_listings.completedAt`) are preserved without rejection and serialized as empty CSV cells (`""`).
- **Publication and Recovery Guarantees (Single-File vs. Multi-File):** Each individual CSV file is published atomically via `os.replace` only after temporary-file verification passes; a failure leaves any pre-existing CSV file for that dataset untouched. However, because the target is a filesystem directory rather than a relational DBMS, **multiple CSV files are published sequentially and are not committed as a single multi-file transaction**.
- **Adaptation of Database-Specific Requirements (`tests/test_load.py`):**
  - *Database Connection Error Handling (Rubric Case 4):* Adapted via `CSVStorageAdapter.connect()` and tested with `MockTransactionalStorageAdapter(fail_on_connect=True)` raising `StorageConnectionError`.
  - *Loading Failure & Rollback (Rubric Case 7):* Adapted via `CSVStorageAdapter.rollback()` removing temporary `.tmp` files and preserving any prior `.csv` file when write, verification, or commit fails.
  - *Successful Database Insertion (Rubric Case 8):* Adapted via `MockTransactionalStorageAdapter` tracking `connect -> write_temporary -> verify -> commit -> close` across all datasets.

---

## 2. Target Tables and Column Specification

In Stage 3 CSV storage, each target table is materialized as a deterministic CSV file under `data/loaded/{dataset_name}.csv`. Column names, column order, values, and record counts are preserved 1:1 from the Stage 2 Parquet contract.

### 2.1 Target CSV Dataset Summary

| Target CSV File (`data/loaded/`) | Logical Role | Primary Key (Validated by `L-PK-001`) | Reference / Foreign Keys (Validated by `L-UNIQUE-001` & `L-REF-001`) | Application-Enforced Integrity Rules (`src/load_validation.py`) | Purpose |
|---|---|---|---|---|---|
| `property_listings.csv` | Dimension / Lookup CSV | `_id` | None | `_id` present, non-null, unique; columns & types match Stage 2 contract | Property listing records exported from `property_listings.parquet`. |
| `buyer_listings.csv` | Dimension / Lookup CSV | `_id` (FK reference key: `userId`) | None (referenced via `buyer_listings.userId`) | `_id` present, non-null, unique; `userId` present, non-null, unique to support `transactions.buyerId -> buyer_listings.userId` | Buyer preference records exported from `buyer_listings.parquet`. |
| `transaction_listings.csv` | Fact CSV (Normalized) | `_id` | `buyerId -> buyer_listings.userId`; `propertyId -> property_listings._id` | `_id` present, non-null, unique; `buyerId` and `propertyId` non-null and matched against available parent datasets | Transaction records exported from `transaction_listings.parquet`. |
| `integrated_transactions.csv` | Fact CSV (Approved B-01 Integrated) | `_id` | `buyerId -> buyer_listings.userId` (`buyerId == buyer_userId`); `propertyId -> property_listings._id` | Exact 29-column B-01 `INTEGRATED_SCHEMA` order and types; `_id` unique; `buyerId`, `propertyId`, `buyer_userId` non-null | Enriched B-01 transaction records exported when `integrated_transactions.parquet` exists. |

> **Note on `buyer_listings` Keys:** `_id` is validated as the primary document identifier (`L-PK-001`), while `userId` is validated as a required, non-null, unique foreign-key reference key (`L-UNIQUE-001`) to support the verified Stage 2 B-01 relationship `transactions.buyerId -> buyers.userId`. For the CSV target, these checks are enforced in Python by `src/load_validation.py`; for the SQLite reporting target (`src/load_sqlite.py`), they are enforced both by `src/load_validation.py` and by SQLite DDL (`_id TEXT PRIMARY KEY NOT NULL`, `userId TEXT NOT NULL UNIQUE`, and `FOREIGN KEY` constraints with `PRAGMA foreign_keys = ON`).

### 2.2 `data/loaded/integrated_transactions.csv` (Approved B-01 Output — 29 Columns)

Exported when `data/processed/integrated_transactions.parquet` exists. `src/load_validation.py` enforces exact conformance with the 29-column `INTEGRATED_SCHEMA`:

| Column Order & Name | Stage 2 Arrow Type | CSV Serialization | Key / Validation Role | Nullability in Stage 3 |
|---|---|---|---|---|
| 1. `_id` | `string` | String | Primary Key & Match Key (`L-PK-001`) | Required non-null, unique |
| 2. `buyerId` | `string` | String | Foreign Key (`buyer_listings.userId`, `L-REQ-001`, `L-REF-001`) | Required non-null (`buyerId == buyer_userId`) |
| 3. `propertyId` | `string` | String | Foreign Key (`property_listings._id`, `L-REQ-001`, `L-REF-001`) | Required non-null |
| 4. `amount` | `double` | Decimal string | Measure | Nullable (preserved) |
| 5. `status` | `string` | String | Attribute | Nullable (preserved) |
| 6. `notes` | `string` | String | Attribute | Nullable (preserved) |
| 7. `createdBy` | `string` | String | Attribute | Nullable (preserved) |
| 8. `completedAt` | `timestamp[us]` | ISO 8601 timestamp or `""` | Event Timestamp | Nullable (2/3 nulls preserved) |
| 9. `createdAt` | `timestamp[us]` | ISO 8601 timestamp or `""` | Audit Timestamp | Nullable (preserved) |
| 10. `updatedAt` | `timestamp[us]` | ISO 8601 timestamp or `""` | Audit Timestamp | Nullable (preserved) |
| 11. `__v` | `int64` | Integer string | Source Metadata | Nullable (preserved) |
| 12. `buyer_userId` | `string` | String | Matched Buyer Key (`L-REQ-001`) | Required non-null |
| 13–18. `buyer_budgetMin`, `buyer_budgetMax`, `buyer_intendedUse`, `buyer_landType`, `buyer_location`, `buyer_minLotSize` | `int64` / `string` | Integer/String or `""` | Buyer Context Attributes | Nullable (observed nulls preserved) |
| 19–29. `property_name`, `property_owner`, `property_location`, `property_type`, `property_price`, `property_status`, `property_lat`, `property_lng`, `property_lotSize`, `property_pricePerSqm`, `property_size` | `string` / `int64` / `double` | String/Number or `""` | Property Context Attributes | Nullable (preserved) |

### 2.3 Base CSV Outputs (`property_listings.csv`, `buyer_listings.csv`, `transaction_listings.csv`)

- **`data/loaded/property_listings.csv` (17 columns in Stage 2 snapshot):** `_id`, `name`, `owner`, `location`, `type`, `price`, `status`, `lat`, `lng`, `lotSize`, `documents`, `createdAt`, `updatedAt`, `__v`, `images`, `pricePerSqm`, `size`. Required identifier: `_id` (non-null, unique).
- **`data/loaded/buyer_listings.csv` (11 columns in Stage 2 snapshot):** `_id`, `userId`, `__v`, `budgetMax`, `budgetMin`, `createdAt`, `intendedUse`, `landType`, `location`, `minLotSize`, `updatedAt`. Required identifiers: `_id` (non-null, unique primary key) and `userId` (non-null, unique foreign-key reference key).
- **`data/loaded/transaction_listings.csv` (11 columns in Stage 2 snapshot):** `_id`, `buyerId`, `propertyId`, `amount`, `status`, `notes`, `createdBy`, `completedAt`, `createdAt`, `updatedAt`, `__v`. Required identifiers: `_id` (non-null, unique primary key), `buyerId` (non-null FK to `buyer_listings.userId`), and `propertyId` (non-null FK to `property_listings._id`).

---

## 3. Load Strategy and Rules

### 3.1 Load Type: Full-Snapshot Replacement (`FULL_REPLACEMENT`)

- **Implemented Strategy:** Stage 3 implements **Full-Snapshot Replacement (`FULL_REPLACEMENT`)** per dataset CSV file, aligned with Stage 1's full-snapshot extraction and Stage 2's deterministic full-snapshot Parquet outputs.
- **Not a Database Upsert or True Incremental Load:** Because CSV is flat file storage and upstream stages hand over complete snapshots rather than delta streams, Stage 3 does **not** perform a relational database `UPSERT` and is **not** true incremental loading.

### 3.2 Write Logic and Existing / New Record Identification

Before replacing an existing CSV file at `data/loaded/{dataset_name}.csv`, `src/load.py` and `src/load_validation.py` perform key-based inspection against the existing CSV using the dataset's contract primary identifier (`_id`):

1. **Existing Record Validation (`validate_existing_records` — Rule `L-EXIST-001`):**
   - If `data/loaded/{dataset_name}.csv` already exists, Stage 3 reads and validates the existing CSV file before writing.
   - Verifies that the existing CSV has a valid header containing `_id`, that every existing record has a non-null/non-empty unique `_id`, and (for `buyer_listings`) that `userId` is non-null and unique. If existing records are corrupted or invalid, the load fails explicitly rather than overwriting corrupt evidence silently.
2. **New vs. Existing Record Identification (`identify_records`):**
   - Compares incoming Stage 2 Parquet rows against existing CSV rows by `_id` without inventing new business keys:
     - `new_keys` / `new_records`: incoming records whose `_id` is not present in the existing CSV.
     - `matching_keys` / `matching_records`: incoming records whose `_id` is already present in the existing CSV (further classified into `unchanged_keys` and `updated_keys` by comparing serialized column values).
     - `absent_existing_keys` / `absent_existing_records`: keys present in the previous CSV that are absent from the incoming full snapshot.
3. **Traceable Full Replacement (No Silent Discarding):**
   - Upon passing the 0.5% quality gate, pre-load validation, and temporary-file verification, the verified temporary CSV atomically replaces `data/loaded/{dataset_name}.csv` so the exported CSV reconciles 1:1 with the Stage 2 Parquet handover (`exported_record_count == input_record_count`).
   - All four comparison counts (`existing_record_count`, `new_record_count`, `matching_record_count`, and `absent_existing_record_count`) are returned in `LoadResult` and persisted in `logs/loading/load_log.jsonl`.

### 3.3 Handling of Changing Data, Deleted Records, Late Data, and Schema Drift

- **Changing Data:** Reflected by replacing the CSV with the latest verified Stage 2 snapshot while recording `matching_record_count` (and identifying `unchanged_keys` vs. `updated_keys` via `identify_records`). No SCD Type 2 history columns (`effective_from`, `effective_to`, `is_current`) are added.
- **Deleted or Absent Records:** Any key present in a prior CSV that is absent from a new Stage 2 snapshot is explicitly identified in `absent_existing_keys` and logged via `absent_existing_record_count` in `logs/loading/load_log.jsonl`.
- **Late-Arriving Records:** Handled on the next full-snapshot Stage 1 -> Stage 2 -> Stage 3 batch; unmatched late transactions are quarantined by Stage 2 B-01 (`MISSING_BUYER`, `MISSING_PROPERTY`, `MISSING_BUYER_AND_PROPERTY`).
- **Schema Differences (`L-SCHEMA-001`, `L-REQ-001`):** Missing required identifier columns, unexpected columns outside the Stage 2 contract, column order drift, or incompatible Arrow data types cause pre-load validation to fail with `LoadValidationError` before any CSV file is written.

### 3.4 0.5% Batch-Wide Data-Quality Gate & Load Strategy Summary

Implemented in `src/quality_gate.py` and enforced across every public Stage 3 entry point (`load.load_all()`, `load.load_dataset()`, `python -m src.load`, `python -m src.load --dataset`, `quality_gate.run_quality_gated_stage2_to_stage3()`, and `src/sample_demo.py`):

- **Threshold:** `MAX_FAILURE_RATE_PERCENT = 0.5` (`0.005`), evaluated independently for `property_listings`, `buyer_listings`, and `transaction_listings` using exact unrounded rational arithmetic (`fractions.Fraction(rejected_records * 100, total_input_records) <= Fraction("0.5")`). Equivalent whole-record allowance: `floor(total_input_records * 0.005)`.
- **Deduplicated Counting:** Counts unique rejected source records by 0-based row index across Stage 1, Stage 2, and B-01 so a single record violating multiple rules or stages is never double-counted.
- **Batch-Wide Pass (`<= 0.5%` on all three datasets):** Invalid records are quarantined under `quarantine/{batch_id}_{dataset}.parquet`, accepted valid records only are passed to B-01 (`transform_business.transform_business`) and written to `processed/`, SHA-256 fingerprints of those accepted-only Parquet files are bound to the `BatchQualityGateReport`, and Stage 3 exports the valid CSV files.
- **Batch-Wide Rejection (`> 0.5%` on any dataset):** Entire batch is rejected (`BATCH DECISION: REJECT`), quarantine evidence is preserved, Stage 3 is skipped completely (`CSVStorageAdapter` is never invoked), previously published CSV outputs remain unchanged, and the CLI exits nonzero (`1`).
- **Report Integrity Protection (`verify_quality_gate_report`):** Rejects fabricated, malformed, relaxed-threshold (`> 0.5%`), cross-batch, missing-fingerprint, or stale (modified Parquet SHA-256) reports with `QualityGateIntegrityError` before invoking `CSVStorageAdapter`.
- **Empty Dataset vs. Missing File:** Missing input files raise `FileNotFoundError` (never treated as 0% failure). Present 0-row datasets evaluate to `0.00%` without division by zero (`PASS`; pending instructor confirmation if 0-row batches should instead be rejected).

| Target CSV File | Implemented Load Type | Write & Comparison Logic | Contract Match Key | On Failure Behavior |
|---|---|---|---|---|
| `property_listings.csv` | `FULL_REPLACEMENT` | Verify 0.5% batch gate -> validate existing CSV + identify new/matching keys -> temp CSV write -> read-back verify -> atomic `os.replace` | `_id` | Remove `.tmp` file, preserve prior `.csv`, log `FAILED`/`REJECTED`, exit nonzero |
| `buyer_listings.csv` | `FULL_REPLACEMENT` | Verify 0.5% batch gate -> validate existing CSV + identify new/matching keys (`_id`, unique `userId`) -> temp CSV write -> read-back verify -> atomic `os.replace` | `_id` (unique FK ref: `userId`) | Remove `.tmp` file, preserve prior `.csv`, log `FAILED`/`REJECTED`, exit nonzero |
| `transaction_listings.csv` | `FULL_REPLACEMENT` | Verify 0.5% batch gate -> validate FKs against parents + compare existing CSV -> temp CSV write -> read-back verify -> atomic `os.replace` | `_id` | Remove `.tmp` file, preserve prior `.csv`, log `FAILED`/`REJECTED`, exit nonzero |
| `integrated_transactions.csv` | `FULL_REPLACEMENT` (when B-01 file exists) | Verify 0.5% batch gate -> enforce 29-col B-01 schema + validate FKs + compare existing CSV -> temp CSV write -> read-back verify -> atomic `os.replace` | `_id` | Remove `.tmp` file, preserve prior `.csv`, log `FAILED`/`REJECTED`, exit nonzero |

- **Rerun and Idempotency:** Running `python -m src.load` repeatedly against the same Stage 2 Parquet outputs produces identical deterministic CSV files (`data/loaded/{dataset_name}.csv`) without duplicating rows. On an identical rerun, `new_record_count` is `0` and `matching_record_count` equals `input_record_count`.

---

## 4. Pre-Load Validation Checks

Pre-load validation ensures that the Stage 2 handover files, batch quality gate, and target CSV storage are ready before any records are written. Stage 3 validates only the transformed handover and target readiness; it does not repeat extraction, cleaning, standardization, or business transformation rules.

### 4.1 Pre-Load Validation Check Specification

| Rule ID / Check Name | Target | Purpose | Validation Criteria | Severity | Status |
|---|---|---|---|---|---|
| `0.5% Quality Gate` (`src/quality_gate.py`) | All 3 base processed Parquet datasets & `BatchQualityGateReport` | Block batches where any dataset exceeds `0.5%` rejected records and prevent fabricated/stale report reuse. | Every dataset has exact `failure_rate <= 0.5%`; report is gate-issued, matches `batch_id` (when supplied), and matches current SHA-256 Parquet fingerprints. | Critical | **Implemented** |
| `L-DATASET-001` (`supported_dataset`) | Dataset name | Restrict loading to approved Stage 2 datasets. | Dataset is one of `property_listings`, `buyer_listings`, `transaction_listings`, `integrated_transactions`. | Critical | **Implemented** |
| `L-INPUT-001` (`input_parquet_readable`) | `data/processed/{dataset}.parquet` | Ensure handover files exist and are valid Parquet. | File exists, is a regular file, and is readable by `pyarrow.parquet`. | Critical | **Implemented** |
| `L-REQ-001` (`required_identifier_columns` / `values`) | Contract identifier columns | Ensure required identifiers are present and non-null. | Required IDs (`_id`, `userId`, `buyerId`, `propertyId`, `buyer_userId`) exist and are non-null. | Critical | **Implemented** |
| `L-SCHEMA-001` (`schema_contract_conformance`) | Parquet schema | Prevent incompatible columns, column order drift, or type mismatches. | Exact 29-column B-01 schema for `integrated_transactions`; valid Stage 2 contract columns, order, and Arrow types for base datasets. | Critical | **Implemented** |
| `L-PK-001` (`primary_key_uniqueness`) | `_id` | Prevent duplicate or missing primary identifiers. | `_id` has 0 null/empty values and 0 duplicates. | Critical | **Implemented** |
| `L-UNIQUE-001` (`unique_reference_key_userId`) | `buyer_listings.userId` | Preserve B-01 foreign-key reference uniqueness. | `userId` has 0 null/empty values and 0 duplicates. | Critical | **Implemented** |
| `L-REF-001` (`referential_integrity_*`) | `propertyId -> property_listings._id`, `buyerId -> buyer_listings.userId` | Prevent orphan transaction references. | 100% match when parent dataset is available (`SKIPPED` / Non-critical when parent dataset is absent in isolated calls). | Critical | **Implemented** |
| `L-EXIST-001` (`existing_records_validation`) | Existing `data/loaded/{dataset}.csv` | Prevent silently overwriting corrupted target CSVs. | Existing CSV (when present) has valid header and non-null, unique `_id` (and `userId` for buyers). | Critical | **Implemented** |
| Target Storage Accessibility (`CSVStorageAdapter.connect`) | `data/loaded/` directory | Confirm target storage directory is writable. | Directory exists or can be created without `OSError`; raises `StorageConnectionError` on failure. | Critical | **Implemented** (adapted for CSV) |
| Handover `APPROVED` Manifest / Duplicate Batch Check / Storage Quota | Stage 2 handover manifest & `load_log.jsonl` | Confirm formal Stage 2 approval, prevent accidental duplicate `batch_id` loads, and verify disk quota. | Handover manifest status = `APPROVED`; `batch_id` not previously loaded with `SUCCESS`; sufficient disk space. | Critical | **Proposed / Pending Policy** |

### 4.2 Pre-Load Validation Failure Handling

- If any critical pre-load check or the 0.5% quality gate fails, Stage 3 stops **before** writing any CSV records.
- The failure is recorded in `logs/loading/load_log.jsonl` with `error_type` (such as `QUALITY_GATE_REJECTED`, `QUALITY_GATE_INTEGRITY_ERROR`, `LOAD_VALIDATION_ERROR`, `MISSING_INPUT_FILE`, or `STORAGE_CONNECTION_ERROR`) and actionable `error_message`.
- No incoming records are silently removed by Stage 3 to make a pre-load check pass.

---

## 5. Post-Load Validation and Reconciliation

Post-load (post-write) validation verifies that the records written to each temporary CSV file accurately match the Stage 2 input Parquet table before atomic publication via `os.replace`. These checks do not introduce new cleaning or business transformation rules.

### 5.1 Post-Load Validation Check Specification

| Rule ID / Check Name | Target | Purpose | Validation Criteria | Severity | Status |
|---|---|---|---|---|---|
| `L-CSV-001` (`csv_header_and_column_order`) | Temporary / exported CSV | Confirm exported headers and column order match the Stage 2 contract. | CSV header row exactly equals `source_table.column_names`. | Critical | **Implemented** |
| `L-REC-001` (`record_count_reconciliation`) | Input Parquet & exported CSV | Detect missing or extra rows during CSV serialization. | `Records Received = Records Loaded + Records Rejected` (`exported_record_count == input_record_count` on passing load). | Critical | **Implemented** |
| `L-VAL-001` (`csv_value_verification`) | Every row and cell of exported CSV | Confirm zero data corruption or value loss during CSV serialization. | Re-parsing every cell against the Arrow field type matches the source table value (`int`, `math.isclose` for `double`, ISO 8601 `timestamp[us]`, `string`, `""` for `null`). | Critical | **Implemented** |
| Aggregate Measure Reconciliation | Applicable numeric measures (e.g., sum of `amount`) | Detect aggregate value drift across a batch. | Incoming accepted batch total equals loaded target total when an aggregate check is approved. | Critical | **Proposed** (subsumed by exact row-by-row `L-VAL-001` in CSV mode) |

### 5.2 Record Reconciliation

The required reconciliation equation is:

```text
Records Received = Records Loaded + Records Rejected
```

- **Records Received (`input_record_count`):** Number of accepted records handed over by Stage 2 to Stage 3 for the dataset.
- **Records Loaded (`exported_record_count`):** Number of records successfully written, verified, and published to `data/loaded/{dataset_name}.csv`.
- **Records Rejected (`rejected_record_count`):** Number of records received by Stage 3 that were not exported due to load-stage validation or export failure.
- Records quarantined during Stage 2 (`data/quarantine/`) are tracked in Stage 2 validation reports and the 0.5% quality-gate report, and are not double-counted as Stage 3 rejections.
- Key-comparison metrics (`existing_record_count`, `new_record_count`, `matching_record_count`, `absent_existing_record_count`) are logged separately and are not added on top of `exported_record_count` in the reconciliation equation.

### 5.3 Referential Integrity & B-01 Considerations

- For normalized datasets, `transaction_listings.buyerId` references `buyer_listings.userId`, and `transaction_listings.propertyId` references `property_listings._id`.
- For `integrated_transactions.parquet`, Stage 2 B-01 (`src/transform_business.py`) performs inner joins (`buyerId == userId` and `propertyId == _id`), deduplicates lookup keys by latest `updatedAt`, quarantines unmatched transactions under `MISSING_BUYER`, `MISSING_PROPERTY`, or `MISSING_BUYER_AND_PROPERTY`, and reconciles `Input Transactions = Integrated Transactions + Quarantined Transactions`. Stage 3 never repeats B-01 joins or silently injects unmatched records.

### 5.4 Handling Post-Load Validation Failures

- Because verification (`CSVStorageAdapter.verify`) runs against the hidden `.tmp` file **before** `os.replace`, any `L-CSV-001`, `L-REC-001`, or `L-VAL-001` failure triggers `CSVStorageAdapter.rollback()`, deletes the `.tmp` file, preserves any pre-existing `data/loaded/{dataset_name}.csv` untouched, logs `final_load_status = "FAILED"`, and raises `LoadValidationError`.
- Original Stage 2 input Parquet files in `data/processed/` remain unchanged.

---

## 6. Load Metadata and Log Specification

Stage 3 maintains structured JSON Lines load metadata via `src/load_logger.py` (`logs/loading/load_log.jsonl`) and batch quality-gate decision logs via `src/quality_gate.py` (`quality_gate_log.jsonl`).

### 6.1 Implemented Load Metadata Fields (`src/load_logger.py`)

| Field Name | Purpose | Example Value / Format | Status |
|---|---|---|---|
| `load_run_id` | Unique identifier for the Stage 3 load run. | `LOAD_20261206_01` or UUID | **Implemented** |
| `transformation_run_id` | Links the load run to Stage 2 (recorded only when genuinely supplied; otherwise `null`). | `TRN_20261206_01` or `null` | **Implemented** |
| `batch_id` | Identifies the batch being loaded (recorded only when genuinely supplied; otherwise `null`). | `BATCH_20261206` or `null` | **Implemented** |
| `dataset_name` | Target dataset name (or `batch_quality_gate` on batch-level gate rejection). | `integrated_transactions` | **Implemented** |
| `input_parquet_path` | Path to the Stage 2 input Parquet file or directory. | `data/processed/integrated_transactions.parquet` | **Implemented** |
| `output_csv_path` | Path to the published CSV output (`null` on failure/rejection). | `data/loaded/integrated_transactions.csv` | **Implemented** |
| `load_type` | Load strategy applied. | `FULL_REPLACEMENT` | **Implemented** |
| `start_timestamp`, `end_timestamp` | UTC ISO 8601 execution boundaries ending in `Z`. | `2026-12-06T04:00:02Z` | **Implemented** |
| `duration_seconds` | Elapsed load duration in seconds. | `0.142` | **Implemented** |
| `input_record_count` | Number of rows read from Stage 2 Parquet. | `100` | **Implemented** |
| `exported_record_count` | Number of rows verified and published to CSV. | `100` | **Implemented** |
| `rejected_record_count` | Number of rows not exported due to failure/rejection. | `0` | **Implemented** |
| `existing_record_count`, `new_record_count`, `matching_record_count`, `absent_existing_record_count` | Key-based comparison counts against any prior CSV at `data/loaded/{dataset_name}.csv`. | `95`, `5`, `95`, `0` | **Implemented** |
| `validation_status`, `validation_checks` | Overall validation status (`PASSED` 
/ `FAILED`) and serialized `LoadCheckResult` details. | `PASSED`, `[...]` | **Implemented** |
| `final_load_status` | Final load outcome. | `SUCCESS`, `FAILED`, or `REJECTED` | **Implemented** |
| `error_type`, `error_message` | Structured error category and diagnostic text when applicable. | `QUALITY_GATE_REJECTED`, message | **Implemented** |
| `code_version` | Version from caller or `LOAD_CODE_VERSION` env var (`null` if unset). | `v1.0.0` or `null` | **Implemented** |
| `batch_window` | Date range covered by the batch. | `null` (not available from full-snapshot Stage 1) | **Unavailable Upstream** |

### 6.2 Logging Format, Storage, and Failure Behavior

- **Format & Location:** JSON Lines (`.jsonl`) written to `logs/loading/load_log.jsonl` (configurable via `--log-path`, `LOAD_LOG_PATH`, or `LOAD_LOG_DIR`). Sample demonstration logs are isolated under `logs/sample_demo/`.
- **Quality-Gate Log:** `quality_gate.write_quality_gate_log()` records batch-level `batch_id`, `max_failure_rate_percent`, `batch_decision`, `stage3_allowed`, `failed_datasets`, `reason`, `dataset_fingerprints` (SHA-256), and per-dataset counts/rates.
- **No Silent Logging Failures:** If writing to `load_log.jsonl` fails, `LoadLoggingError` is raised and propagated so a load whose status was not recorded is never silently reported as successful.
- **Security:** Logs must never contain passwords, MongoDB URIs, API keys, or other secrets.

### 6.3 Purpose of Load Metadata and Logs

| Purpose | Description |
|---|---|
| **Monitoring** | Tracks load status, execution duration, quality-gate failure rates, and exported record counts per batch. |
| **Troubleshooting** | Identifies quality-gate rejections, schema/type mismatches, FK violations, and CSV write/verification errors. |
| **Auditing** | Provides a timestamped history of every load execution, SHA-256 Parquet fingerprints, and key-comparison counts. |
| **Data Lineage** | Links `load_run_id` to `transformation_run_id`, `batch_id`, input Parquet path, and output CSV path. |
| **Recovery** | Identifies rejected or failed batches so operators can inspect quarantine files and rerun after correction. |

### 6.4 Relationship with Stage 2 Transformation Metadata

Stage 2 maintains its own JSONL log via `src/transform_logger.py` (`logs/transformation/transformation_log.jsonl`). Stage 3 keeps load metadata separate in `logs/loading/load_log.jsonl` and links to Stage 2 via `transformation_run_id` and `batch_id` when provided by the caller or orchestrator (`run_quality_gated_stage2_to_stage3`, `sample_demo.py`).

---

## 7. Log Retention, Rejected Data, and Access

This section defines operational retention, rejected-data management, access, archiving, deletion, and backup policies for Stage 3. While log writing (`logs/loading/load_log.jsonl`) and Stage 2 quarantine (`data/quarantine/`) are implemented, **retention periods, automated archiving/deletion, and formal backup schedules remain Proposed / Pending Group Policy**.

### 7.1 Log Retention

| Log Type | Storage Location | Retention Period | Justification |
|---|---|---|---|
| Operational load logs (`src/load_logger.py`) | `logs/loading/load_log.jsonl` *(Implemented)* | Pending group approval | Monitoring load execution, troubleshooting errors, and verifying batch outcomes. |
| Quality-gate decision logs (`src/quality_gate.py`) | `quality_gate_log.jsonl` *(Implemented)* | Pending group approval | Auditing 0.5% threshold decisions, failure rates, and SHA-256 Parquet fingerprints. |
| Audit archive records | Approved audit storage location *(Pending)* | Pending group approval | Long-term traceability of batch outcomes and target data updates. |

### 7.2 Rejected and Quarantined Data Management

- **Stage 2 Validation & B-01 Quarantine (Implemented):** Rejected rows within or above the 0.5% threshold are preserved in `data/quarantine/{batch_id}_{dataset}.parquet` and `data/quarantine/{batch_id}_unmatched_transactions.parquet` with rejection/exclusion reasons and `batch_id`. They are never silently discarded or mixed into valid Stage 3 CSV outputs.
- **Stage 3 Load-Stage Rejection Records (Proposed):** If future row-level Stage 3 rejections are stored separately from Stage 2 quarantine, the proposed location is `data/rejected/loading/{batch_id}_{dataset}_rejected.parquet` (not currently implemented because Stage 3 rejects failed datasets/batches atomically before publishing CSVs).

### 7.3 Access Permissions (Proposed Policy)

| Role | Read Access | Write Access | Delete Access |
|---|---|---|---|
| Data Engineer / Pipeline Operator | Load logs, quarantine files, and CSV outputs | Execute approved loads and write operational logs | Only through an approved retention or maintenance process |
| Project Members / Analysts | Approved CSV outputs (`data/loaded/`) and load reports | No direct modification of logs or quarantine files | No |
| System / Infrastructure Administrator | Storage directories and operational records | Maintenance and backup/recovery operations | Subject to approved retention and backup policies |

Credentials, passwords, connection strings, and secret keys must never be stored in Markdown documentation, CSV outputs, quarantine files, or log files.

### 7.4 Archiving and Deletion Rules (Proposed Policy)

1. Operational logs should be archived before removal when no longer needed for routine monitoring.
2. Audit records must be retained according to the approved retention policy.
3. Quarantine files and logs must not be deleted while their related batch is under investigation, audit, or recovery, or before their approved retention period expires.
4. Deletion must be performed through an authorized maintenance process recording affected files, deletion date, and responsible operator.

### 7.5 Target Output Backup (Proposed Policy)

Before major full-replacement loads, a backup or snapshot of `data/loaded/` should be considered so previous verified CSV outputs can be restored if an operational error occurs after publication. Automated backup scheduling is pending group approval.

---

## 8. Load Acceptance, Rollback, and Completion Rules

### 8.1 Automatic Approval (Implemented for 0.5% Gate & CSV Verification)

A Stage 3 batch is automatically approved and published when all critical checks pass:

| Validation Condition | Acceptance Criteria | Pipeline Action | Decision Type | Status |
|---|---|---|---|---|
| 0.5% Batch Quality Gate | Every logical dataset has exact `failure_rate <= 0.5%` and report passes `verify_quality_gate_report()` | Allow Stage 3 loading to proceed | Automatic | **Implemented** |
| Pre-load schema, key, FK, and existing-CSV checks | All critical checks (`L-DATASET-001` through `L-EXIST-001`) pass | Write temporary CSV file | Automatic | **Implemented** |
| Post-write CSV verification | `L-CSV-001`, `L-REC-001`, and `L-VAL-001` pass on `.tmp` file | Atomically publish CSV via `os.replace` and log `SUCCESS` | Automatic | **Implemented** |

### 8.2 Manual Review (Proposed Policy)

Manual review is proposed for non-critical warnings (such as skipped FK checks when an isolated parent dataset is absent, unexpected execution slowdowns, or an empty 0-row snapshot if the instructor requires review). Manual review workflows and reviewer assignments are not yet automated in code.

### 8.3 Rejection, Rollback, and Recovery

A batch is **automatically rejected** (`final_load_status = "REJECTED"` or `"FAILED"`, nonzero CLI exit code `1`) when:

| Failure Condition | Implemented / Required Action | Decision Type | Status |
|---|---|---|---|
| Any dataset exceeds `0.5%` failure rate | Reject entire batch (`QualityGateRejectedError`), preserve quarantine files, skip Stage 3 for all datasets, leave prior CSVs untouched | Automatic | **Implemented** |
| Fabricated, relaxed-threshold, cross-batch, or stale report | Reject before `CSVStorageAdapter` (`QualityGateIntegrityError`), log error, exit `1` | Automatic | **Implemented** |
| Missing or corrupt Stage 2 Parquet file | Fail explicitly (`FileNotFoundError` / `LoadValidationError`), skip CSV export | Automatic | **Implemented** |
| Pre-load or post-write CSV validation failure, write error, or commit error | Call `CSVStorageAdapter.rollback()`, delete `.tmp` file, preserve prior `.csv`, log `FAILED`, exit `1` | Automatic | **Implemented** |
| Load log write failure | Raise `LoadLoggingError` so unrecorded loads are never reported as `SUCCESS` | Automatic | **Implemented** |
| Automatic retry schedule & operator escalation | Retry recoverable failures per approved retry count/wait time; escalate repeated failures | Manual / Automatic | **Proposed / Pending Policy** |

### 8.4 Completion and Handover

A batch is complete when all target CSVs finish verification and `logs/loading/load_log.jsonl` records `final_load_status = "SUCCESS"` with `load_run_id`, `transformation_run_id`, `batch_id`, record counts, and timestamps. Automated downstream user notifications remain proposed; rejected batches are never announced as completed.

---

## 9. Common Load Problems and Mitigation

| Problem | Possible Cause | Impact on the Load Process | Mitigation (Implemented vs. Proposed) |
|---|---|---|---|
| Batch exceeds 0.5% data-quality threshold | One or more datasets contain excessive missing required fields, duplicate PKs, bad types, or orphan FKs | Publishing bad data would corrupt downstream analytics | **Implemented:** `src/quality_gate.py` rejects the entire batch, preserves quarantine files, and skips Stage 3 for all datasets. |
| Stale, cross-batch, or fabricated quality-gate report | Parquet files modified after evaluation or wrong report passed programmatically | Could allow unverified data to reach Stage 3 | **Implemented:** `verify_quality_gate_report()` checks gate origin, `<= 0.5%` ceiling, `batch_id`, dataset consistency, and live SHA-256 Parquet fingerprints. |
| Duplicate rows after a rerun | Same batch loaded repeatedly without idempotent logic | Inflated analytical totals | **Implemented:** `FULL_REPLACEMENT` atomically replaces `data/loaded/{dataset_name}.csv` and logs `new_record_count` / `matching_record_count`. |
| Foreign key violation | Child transactions reference missing buyer `userId` or property `_id` | Orphan transaction facts | **Implemented:** Parent datasets load first; `L-REF-001` validates FKs; B-01 quarantines unmatched transactions (`MISSING_BUYER`, `MISSING_PROPERTY`, `MISSING_BUYER_AND_PROPERTY`). |
| Partial or corrupted CSV file after write/commit failure | Disk full, I/O error, or interruption during export | Corrupt or truncated target CSV | **Implemented:** Write to hidden `.tmp` file, read-back verify (`L-CSV-001`, `L-REC-001`, `L-VAL-001`), atomic `os.replace`, and `rollback()` cleanup preserving prior `.csv`. |
| Multi-file partial state on mid-batch failure | Later dataset fails after earlier dataset CSV already published (on a *passing* batch) | Earlier CSV updated while later CSV stays at previous version | **Documented CSV Limitation:** Flat-file CSV lacks multi-file ACID transactions; rerun the full batch after fixing the failure (or adopt directory-swap/backup policy). |
| Schema or type mismatch | Stage 2 Parquet schema drifted from contract | Serialization errors or downstream dashboard breakage | **Implemented:** `L-SCHEMA-001` and `L-REQ-001` reject mismatched schemas before writing CSVs. |
| Unrecorded load status (log write failure) | Log directory unwritable or disk full | Missing audit/monitoring trail | **Implemented:** `LoadLoggingError` propagates explicitly so a load with unknown log status is never reported as `SUCCESS`. |
| Target storage inaccessible or locked | Missing permissions or external tool holding CSV file open | Export fails or times out | **Implemented / Proposed:** `CSVStorageAdapter.connect()` surfaces `StorageConnectionError`; schedule batch loads off-peak (proposed). |

### 9.1 General Error Handling Rules

1. Record every failure or quality-gate rejection in `logs/loading/load_log.jsonl` (and `quality_gate_log.jsonl`).
2. Preserve `load_run_id`, `transformation_run_id`, `batch_id`, and quarantine evidence for traceability.
3. Stop immediately on any critical failure or quality-gate rejection without publishing invalid CSVs.
4. Remove temporary `.tmp` files and preserve previously published CSV outputs on failure.
5. Never modify, re-extract, or re-transform Stage 2 Parquet inputs during Stage 3 recovery.

---

## 10. Verification, Unit Tests, and Sample Demonstrations

### 10.1 Instructor Loading Unit Test Suite (`tests/test_load.py`)

| Rubric Case | Test Method in `tests/test_load.py` | Verified Behavior |
|---|---|---|
| 1. Successful Data Preparation for Loading | `test_01_successful_data_preparation_for_loading` | Reads Stage 2 Parquet, validates contract, preserves nulls, and formats rows for CSV export. |
| 2. Existing Record Validation | `test_02_existing_record_validation` | Validates existing target CSV keys (`_id`, `userId`) and rejects duplicate or missing keys (`L-EXIST-001`). |
| 3. New Record Identification | `test_03_new_record_identification` | Compares incoming Parquet rows against existing CSV by `_id`, separating new, matching (unchanged/updated), and absent keys. |
| 4. Database Connection Error Handling | `test_04_database_connection_error_handling_via_mock_storage_adapter` | Simulates storage connection failure via `MockTransactionalStorageAdapter`, verifying cleanup, `STORAGE_CONNECTION_ERROR` logging, and zero partial output. |
| 5. Data Integrity Validation | `test_05_data_integrity_validation` | Rejects duplicate PKs, null `userId`, broken foreign keys (`propertyId`, `buyerId`), and invalid B-01 schemas before writing CSVs. |
| 6. Successful Loading Validation | `test_06_successful_loading_validation` | Verifies exported CSV header order (`L-CSV-001`), row reconciliation (`L-REC-001`), and typed cell values (`L-VAL-001`), and detects tampered CSV values. |
| 7. Loading Failure Handling | `test_07_loading_failure_handling_and_rollback` | Simulates commit failure via `MockTransactionalStorageAdapter`, verifying `rollback()`, `.tmp` cleanup, preservation of prior CSV file, and `FAILED` log entry. |
| 8. Successful Database Insertion | `test_08_successful_database_insertion_via_transactional_storage_adapter` | Verifies full transactional adapter lifecycle across all 4 datasets, confirming CSV publication, untouched Stage 2 Parquet inputs, and `SUCCESS` logs. |

### 10.2 Quality-Gate & Sample Demonstration Tests

- **`tests/test_quality_gate.py`:** Covers the 0.5% exact boundary (`0%`, `0.4%`, `0.5%`, `0.6%`, `1%`, unrounded `0.55%`), batch-wide rejection, deduplicated record counting across Stage 1/Stage 2/B-01, direct `load_all()` / `load_dataset()` / CLI protection, production quarantine-and-load (`run_quality_gated_stage2_to_stage3`), SHA-256 report-integrity checks (`verify_quality_gate_report`), and all 5 dummy threshold scenarios (A–E).
- **`tests/test_sample_demo.py`:** Covers MongoDB-free execution of the six sample CSV datasets (`data/sample/`), production directory isolation, blank `userId` failure handling, and B-01 quarantine verification.
- See `docs/testing/sample_demonstration.md` for full sample and dummy threshold demonstration instructions.
