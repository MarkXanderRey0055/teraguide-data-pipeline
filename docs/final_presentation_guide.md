# TerraGuide Analytics ETL — Final Examination Architecture, ERD, and Demonstration Guide

This document consolidates the architecture diagram, SQLite Entity Relationship Diagram (ERD), copy-ready demonstration commands, and final examination evidence checklist for the TerraGuide Analytics ETL pipeline.

> **Verification Scope Note:** All schemas, table columns, relationships, and CLI commands below are derived directly from the repository implementation (`src/extract.py`, `src/transform*.py`, `src/quality_gate.py`, `src/load.py`, `src/load_sqlite.py`, `src/sample_demo.py`). Automated unit tests (`113` passing), sample/threshold demonstrations, and isolated Stage 1–3 end-to-end validation have been executed and verified. Live MongoDB Atlas runs and visual screenshots remain **pending** manual capture during the final presentation.

---

## 1. End-to-End Pipeline Architecture Diagram

```mermaid
flowchart TD
    subgraph Source["Operational Database (Unchanged by ETL)"]
        MDB[("MongoDB Atlas\nCollections:\n• properties\n• buyerpreferences\n• transactions")]
    end

    subgraph Stage1["Stage 1 — Extraction (src/extract.py)"]
        EXT["Full-Snapshot Extractor\n(run_id, schema/required/PK/type checks)"]
        EXT_LOG[("logs/extraction_log.jsonl")]
        RAW[("Raw Parquet Snapshots\ndata/raw/{dataset}_{YYYYMMDDTHHMMSSZ}.parquet")]
        EXT -->|"Audit log"| EXT_LOG
        EXT -->|"Critical validation PASS"| RAW
        EXT -->|"Critical validation FAIL"| EXT_FAIL["Stage 1 Aborted\n(No partial raw Parquet published)"]
    end

    subgraph Stage2["Stage 2 — Transformation, Quarantine & 0.5% Quality Gate"]
        TRN["Transformation & Validation\n(src/transform.py, src/transform_validation.py)"]
        QUAR[("Stage 2 Quarantine\ndata/quarantine/{batch_id}_{dataset}.parquet")]
        GATE{"0.5% Batch-Wide Quality Gate\n(src/quality_gate.py)\nEvery dataset failure_rate <= 0.5%?"}
        B01["Approved B-01 Integration\n(src/transform_business.py)\nInner joins on accepted records"]
        B01_QUAR[("B-01 Unmatched Quarantine\ndata/quarantine/{batch_id}_unmatched_transactions.parquet")]
        PROC[("Approved Processed Parquet\ndata/processed/*.parquet\n+ integrated_transactions.parquet\n(SHA-256 Fingerprinted)")]
        GATE_REJECT["BATCH REJECTED\n• Stage 3 Skipped\n• Prior outputs preserved\n• Quarantine & rejection logged"]

        TRN -->|"Invalid rows"| QUAR
        TRN --> GATE
        GATE -->|"NO (any dataset > 0.5%)"| GATE_REJECT
        GATE -->|"YES (all datasets <= 0.5%)"| B01
        B01 -->|"MISSING_BUYER /\nMISSING_PROPERTY /\nMISSING_BUYER_AND_PROPERTY"| B01_QUAR
        B01 --> PROC
    end

    subgraph Stage3["Stage 3 — Loading (src/load.py & src/load_sqlite.py)"]
        VERIFY["Gate Report & SHA-256 Integrity Check\n+ Pre-Load Validation (src/load_validation.py)"]
        CSV["CSV Target (Default)\nCSVStorageAdapter (.tmp -> verify -> os.replace)\ndata/loaded/{dataset}.csv"]
        SQLITE["SQLite Target (Transactional FULL RELOAD)\nPRAGMA foreign_keys = ON\nBEGIN IMMEDIATE -> Delete Children -> Insert Parents\n-> Post-Load FK/Count/PK/NOT NULL Check"]
        SQL_DB[("SQLite Reporting DB\ndata/loaded/teraguide_reporting.db\n• properties, buyers, transactions, integrated_transactions\n• load_log, rejected_records")]
        SQL_RB["ROLLBACK Transaction\n• Prior reporting data preserved\n• FAILED/REJECTED written in separate audit tx"]
        LOAD_LOG[("logs/loading/load_log.jsonl")]

        VERIFY -->|"--target csv or both"| CSV
        VERIFY -->|"--target sqlite or both"| SQLITE
        VERIFY -->|"Gate/Validation/Duplicate batch FAIL"| LOAD_LOG
        CSV --> LOAD_LOG
        SQLITE -->|"All checks PASS -> COMMIT"| SQL_DB
        SQLITE -->|"Critical error -> ROLLBACK"| SQL_RB
        SQL_RB --> SQL_DB
        SQL_DB --> LOAD_LOG
        SQL_RB --> LOAD_LOG
    end

    MDB -->|"Read-only full snapshot"| EXT
    RAW --> TRN
    PROC --> VERIFY
```

---

## 2. Entity Relationship Diagram (SQLite Reporting Database)

### 2.1 MongoDB Source Collections to SQLite Reporting Tables Mapping

| MongoDB Operational Collection | Stage 1/2 Logical Dataset | Stage 3 SQLite Reporting Table | Stage 3 CSV Output | Notes |
|---|---|---|---|---|
| `properties` | `property_listings` | `properties` | `property_listings.csv` | Dimension / lookup table (`_id` PK) |
| `buyerpreferences` | `buyer_listings` | `buyers` | `buyer_listings.csv` | Dimension / lookup table (`_id` PK, `userId` UNIQUE FK target) |
| `transactions` | `transaction_listings` | `transactions` | `transaction_listings.csv` | Normalized fact table referencing `buyers(userId)` & `properties(_id)` |
| *(Derived in Stage 2 B-01)* | `integrated_transactions` | `integrated_transactions` | `integrated_transactions.csv` | Pre-joined Stage 2 B-01 output; loaded directly without repeating joins in Stage 3 |
| *(Pipeline Audit)* | — | `load_log` | *(Mirrored in `logs/loading/load_log.jsonl`)* | Persistent batch/table load history (preserved across full reloads) |
| *(Stage 3 Rejection Audit)* | — | `rejected_records` | — | Persistent Stage 3 load-time rejections (separate from Stage 2 Parquet quarantine) |

### 2.2 SQLite 6-Table ERD (`data/loaded/teraguide_reporting.db`)

Schema source of truth: `SCHEMA_DDL` in `src/load_sqlite.py` (`PRAGMA foreign_keys = ON`).

```mermaid
erDiagram
    properties {
        TEXT _id PK "NOT NULL"
        TEXT name
        TEXT owner
        TEXT location "NOT NULL"
        TEXT type
        INTEGER price "NOT NULL"
        TEXT status "NOT NULL"
        REAL lat
        REAL lng
        INTEGER lotSize
        TEXT documents
        TEXT createdAt "ISO-8601"
        TEXT updatedAt "ISO-8601"
        INTEGER __v
        TEXT images
        INTEGER pricePerSqm
        INTEGER size
        TEXT load_batch_id "Lineage"
        TEXT load_run_id "NOT NULL Lineage"
        TEXT loaded_at "NOT NULL ISO-8601"
    }

    buyers {
        TEXT _id PK "NOT NULL"
        TEXT userId UK "NOT NULL UNIQUE"
        INTEGER __v
        INTEGER budgetMax
        INTEGER budgetMin
        TEXT createdAt "ISO-8601"
        TEXT intendedUse
        TEXT landType
        TEXT location
        INTEGER minLotSize
        TEXT updatedAt "ISO-8601"
        TEXT load_batch_id "Lineage"
        TEXT load_run_id "NOT NULL Lineage"
        TEXT loaded_at "NOT NULL ISO-8601"
    }

    transactions {
        TEXT _id PK "NOT NULL"
        TEXT buyerId FK "NOT NULL -> buyers.userId"
        TEXT propertyId FK "NOT NULL -> properties._id"
        REAL amount "NOT NULL"
        TEXT status "NOT NULL"
        TEXT notes
        TEXT createdBy
        TEXT completedAt "ISO-8601"
        TEXT createdAt "ISO-8601"
        TEXT updatedAt "ISO-8601"
        INTEGER __v
        TEXT load_batch_id "Lineage"
        TEXT load_run_id "NOT NULL Lineage"
        TEXT loaded_at "NOT NULL ISO-8601"
    }

    integrated_transactions {
        TEXT _id PK "NOT NULL"
        TEXT buyerId FK "NOT NULL -> buyers.userId"
        TEXT propertyId FK "NOT NULL -> properties._id"
        REAL amount "NOT NULL"
        TEXT status "NOT NULL"
        TEXT notes
        TEXT createdBy
        TEXT completedAt "ISO-8601"
        TEXT createdAt "ISO-8601"
        TEXT updatedAt "ISO-8601"
        INTEGER __v
        TEXT buyer_userId "NOT NULL"
        INTEGER buyer_budgetMin
        INTEGER buyer_budgetMax
        TEXT buyer_intendedUse
        TEXT buyer_landType
        TEXT buyer_location
        INTEGER buyer_minLotSize
        TEXT property_name
        TEXT property_owner
        TEXT property_location
        TEXT property_type
        INTEGER property_price
        TEXT property_status
        REAL property_lat
        REAL property_lng
        INTEGER property_lotSize
        INTEGER property_pricePerSqm
        INTEGER property_size
        TEXT load_batch_id "Lineage"
        TEXT load_run_id "NOT NULL Lineage"
        TEXT loaded_at "NOT NULL ISO-8601"
    }

    load_log {
        INTEGER log_id PK "AUTOINCREMENT"
        TEXT load_run_id "NOT NULL"
        TEXT transformation_run_id
        TEXT batch_id "Partial UK w/ table_name on SUCCESS"
        TEXT table_name "NOT NULL"
        TEXT load_type "NOT NULL (FULL_RELOAD)"
        TEXT start_timestamp "NOT NULL"
        TEXT end_timestamp "NOT NULL"
        REAL duration_seconds "NOT NULL"
        INTEGER input_record_count "NOT NULL"
        INTEGER loaded_record_count "NOT NULL"
        INTEGER rejected_record_count "NOT NULL"
        TEXT validation_status "NOT NULL"
        TEXT final_load_status "NOT NULL"
        TEXT error_type
        TEXT error_message
        TEXT code_version
    }

    rejected_records {
        INTEGER rejection_id PK "AUTOINCREMENT"
        TEXT load_run_id "NOT NULL"
        TEXT batch_id
        TEXT table_name "NOT NULL"
        TEXT source_record_id
        TEXT rule_id
        TEXT rejection_reason "NOT NULL"
        TEXT raw_payload_json "NOT NULL"
        TEXT rejected_at "NOT NULL"
    }

    buyers ||--o{ transactions : "userId -> buyerId"
    properties ||--o{ transactions : "_id -> propertyId"
    buyers ||--o{ integrated_transactions : "userId -> buyerId"
    properties ||--o{ integrated_transactions : "_id -> propertyId"
```

**Key Integrity & Index Details:**
- **Cardinality:** One `buyers` record (`userId`) can be referenced by zero or many `transactions` / `integrated_transactions`; one `properties` record (`_id`) can be referenced by zero or many `transactions` / `integrated_transactions`.
- **Duplicate-Batch Guard:** Partial unique index `idx_load_log_unique_success_batch` on `load_log(batch_id, table_name) WHERE batch_id IS NOT NULL AND final_load_status = 'SUCCESS'` prevents reloading an already-succeeded `batch_id` while permitting retries of previously `FAILED` or `REJECTED` batches.
- **Query Indexes:** `idx_transactions_buyerId`, `idx_transactions_propertyId`, `idx_transactions_status`, `idx_transactions_completedAt`, `idx_integrated_buyerId`, `idx_integrated_propertyId`, `idx_load_log_batch_id`.

---

## 3. Copy-Ready Demonstration Guide

Run all commands from the repository root (`/home/pogi3/Videos/teraguide-data-pipeline`) using the project virtual environment (`.venv/bin/python`).

### Part A — Isolated Sample & Automated Demonstrations (No MongoDB Required)

These commands never connect to MongoDB Atlas and never modify production directories (`data/raw/`, `data/processed/`, `data/quarantine/`, `data/loaded/`).

#### 1. Run the Successful Sample Scenario
```bash
.venv/bin/python -m src.sample_demo --scenario success
```
- **Purpose:** Runs the three valid sample CSVs (`data/sample/*_success.csv`) through Stage 1 validation, Stage 2 validation/transformation, 0.5% quality gate, B-01 integration, and Stage 3 CSV export into `data/sample_output/success/`.
- **Expected Result:** Exit `0`; all 3 datasets `PASS` (`0.00%` failure); `3` integrated transactions produced; `4` CSV files loaded under `data/sample_output/success/`.

#### 2. Run the Failed Sample Scenario
```bash
.venv/bin/python -m src.sample_demo --scenario failed
```
- **Purpose:** Runs the three invalid sample CSVs (`data/sample/*_failed.csv`) to demonstrate validation failures, quarantine, B-01 exclusion categories, and batch-wide quality-gate rejection.
- **Expected Result:** Exit `1`; `BATCH DECISION: REJECT` (`100%` / `66.67%` / `100%`); B-01 quarantines `TXN-F001` (`MISSING_BUYER`), `TXN-F002` (`MISSING_PROPERTY`), and `TXN-F003` (`MISSING_BUYER_AND_PROPERTY`); Stage 3 loading is **SKIPPED**.

#### 3. Run the 0.5% Threshold Scenarios (Scenarios A–E)
```bash
.venv/bin/python -m src.sample_demo --threshold-test
```
- **Purpose:** Executes synthetic 1,000-row and 500-row datasets testing exact unrounded 0.5% boundary decisions (`0.00%` PASS, `0.50%` PASS, `0.60%` REJECT, `0.40%` PASS, `0.60%` REJECT) in `data/dummy_threshold/`.
- **Expected Result:** Exit `0`; all 5 scenarios print `[MATCHED EXPECTED]`; Stage 3 loads 4 CSVs for Scenarios A, B, and D, and is skipped for Scenarios C and E.

#### 8. Run the Complete Unit Test Suite
```bash
.venv/bin/python -m unittest discover -s tests -p 'test*.py' -v
```
- **Purpose:** Runs all Extraction, Transformation, B-01, Quality Gate, Sample Demo, CSV Loading, and SQLite Loading unit/integration tests using mocks and isolated temporary directories.
- **Expected Result:** Exit `0`; `Ran 113 tests ... OK` (`0` failures, `0` errors, `0` skipped).

---

### Part B — Live MongoDB Atlas End-to-End Pipeline Demonstration

> **Prerequisite:** Configure `.env` with valid read-only MongoDB Atlas credentials (`MONGODB_URI`, `MONGODB_DATABASE`). Never display `.env` or print credentials during the demonstration.

#### 4. Run Stage 1 Extraction (MongoDB Atlas → Raw Parquet)
```bash
.venv/bin/python -m src.extract
```
- **Purpose:** Connects to MongoDB Atlas, reads full snapshots of `properties`, `buyerpreferences`, and `transactions`, validates schema/required fields/PKs/types/counts, and writes timestamped Parquet files to `data/raw/`.
- **Expected Result:** Exit `0`; three new timestamped Parquet files in `data/raw/` and `SUCCESS` entries in `logs/extraction_log.jsonl`.

#### 5. Run Stage 2 Transformation & Quality-Gated Processing
- **Option 5a — Direct Stage 2 lossless Parquet staging:**
  ```bash
  .venv/bin/python -m src.transform
  ```
  - **Purpose:** Reads the latest timestamped snapshots from `data/raw/` and writes deterministic Parquet files to `data/processed/`.
  - **Expected Result:** Exit `0`; `property_listings.parquet`, `buyer_listings.parquet`, and `transaction_listings.parquet` updated in `data/processed/`.
- **Option 5b — Full quality-gated Stage 2 (Validation + Quarantine + 0.5% Gate + B-01 + Stage 3 CSV):**
  ```bash
  .venv/bin/python -c "from pathlib import Path; import sys; sys.path.insert(0, 'src'); import quality_gate; r = quality_gate.run_quality_gated_stage2_to_stage3('BATCH_DEMO_001', raw_dir=Path('data/raw'), processed_dir=Path('data/processed'), quarantine_dir=Path('data/quarantine'), loaded_dir=Path('data/loaded')); print(r.quality_gate_report.format_console_report()); print('B-01:', r.b01_result)"
  ```
  - **Purpose:** Executes the full Stage 2 validation, quarantine, 0.5% batch-wide quality gate, approved B-01 integration (`data/processed/integrated_transactions.parquet`), and CSV loading in one coordinated batch.
  - **Expected Result:** Prints the `ETL DATA QUALITY GATE` report (`PASS` or `REJECT`), quarantine paths if any rows were rejected within `<= 0.5%`, and B-01 reconciliation counts.

#### 6. Run Stage 3 SQLite Loading Only
```bash
.venv/bin/python -m src.load --target sqlite --batch-id BATCH_DEMO_001
```
*(Equivalent standalone entry point: `.venv/bin/python -m src.load_sqlite --batch-id BATCH_DEMO_001`)*
- **Purpose:** Evaluates/verifies the 0.5% batch-wide quality gate on `data/processed/`, validates schemas/PKs/FKs, rejects duplicate `SUCCESS` batch IDs, and atomically full-reloads `properties`, `buyers`, `transactions`, and `integrated_transactions` into `data/loaded/teraguide_reporting.db`.
- **Expected Result:** Exit `0`; prints `sqlite.<table>: SUCCESS | input=<N> loaded=<N> -> data/loaded/teraguide_reporting.db` for each table. Running the same `--batch-id` again exits `1` with `Duplicate batch rejected`.

#### 7. Run Stage 3 Dual CSV + SQLite Loading
```bash
.venv/bin/python -m src.load --target both --batch-id BATCH_DEMO_002
```
- **Purpose:** Enforces the 0.5% quality gate once, exports CSV files to `data/loaded/{dataset}.csv`, and then performs the transactional SQLite full reload into `data/loaded/teraguide_reporting.db`.
- **Expected Result:** Exit `0`; both CSV files and SQLite tables are updated and reconciled. *(Note: `--target both` runs CSV first and SQLite second; they do not share a single atomic transaction, and `--dataset` is rejected when `--target` is `sqlite` or `both`.)*

#### 9. Inspect SQLite Tables, Foreign-Key Integrity, and Load Logs
```bash
.venv/bin/python -c "import sqlite3; c = sqlite3.connect('data/loaded/teraguide_reporting.db'); c.execute('PRAGMA foreign_keys = ON'); print('Tables:', [r[0] for r in c.execute(\"SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%' ORDER BY name\")]); print('Counts:', {t: c.execute(f'SELECT COUNT(*) FROM {t}').fetchone()[0] for t in ('properties','buyers','transactions','integrated_transactions','load_log','rejected_records')}); print('FK violations:', c.execute('PRAGMA foreign_key_check').fetchall()); print('Recent load_log:'); [print(' ', r) for r in c.execute('SELECT log_id, batch_id, table_name, final_load_status, input_record_count, loaded_record_count, error_type FROM load_log ORDER BY log_id DESC LIMIT 10')]"
```
- **Purpose:** Verifies all 6 SQLite tables, row counts, zero foreign-key violations (`[]`), and recent `load_log` audit history (`SUCCESS`, `FAILED`, `REJECTED`).
- **Expected Result:** Prints all 6 table names, exact row counts matching `data/processed/*.parquet`, `FK violations: []`, and audit rows showing batch/run IDs and statuses.

### Part C — Tracing a Loaded SQLite Table Back to Stage 2 (`transformation_run_id`)

| Identifier | Scope | Generated When |
|---|---|---|
| `batch_id` | Identifies the ETL batch and its datasets | Batch creation |
| `transformation_run_id` | Identifies one complete Stage 2 execution (shared by all 3 datasets + B-01) | Start of Stage 2 (`run_quality_gated_stage2_to_stage3`) |
| `load_run_id` | Identifies one Stage 3 loading execution | Start of Stage 3 (`src/load.py` / `src/load_sqlite.py`) |

**Sample Lineage Record (`load_log`):**
```json
{
  "batch_id": "BATCH_20261213_01",
  "transformation_run_id": "7c2f5b4a-9e12-4b6d-8a11-3c4d5e6f7a8b",
  "load_run_id": "f1a9c3d2-4b78-4e21-9c05-8d7e6f5a4b3c",
  "table_name": "integrated_transactions",
  "load_type": "FULL_RELOAD",
  "validation_status": "PASSED",
  "final_load_status": "SUCCESS"
}
```
An instructor can trace any loaded SQLite table back to its originating Stage 2 transformation by matching `transformation_run_id` from SQLite `load_log` (or the Streamlit **ETL Monitoring & Data Quality** page) against `data/processed/_stage2_handover.json` and Stage 2 transformation JSONL logs.

---

## 4. Final Examination Evidence Checklist

| Evidence Item | Category | Verification Status | Capture Notes |
|---|---|---|---|
| Architecture diagram (Section 1 above) | Diagram | **Ready** | Export/render Mermaid diagram for slides/report |
| 6-table SQLite ERD & MongoDB mapping (Section 2 above) | Diagram | **Ready** | Export/render Mermaid ERD for slides/report |
| Full unit test suite output (`113` passed, `0` failed) | Terminal output | **Verified** (re-run for screenshot) | Capture terminal screenshot of `unittest discover` summary |
| Sample `success` & `failed` demo outputs | Terminal output | **Verified** (re-run for screenshot) | Shows `PASS` (`0.00%`), `REJECT`, B-01 exclusion reasons, Stage 3 skipped |
| 0.5% threshold demo output (Scenarios A–E) | Terminal output | **Verified** (re-run for screenshot) | Shows `0.50%` PASS vs `0.60%` REJECT boundary enforcement |
| Isolated E2E reconciliation + rollback + retry + duplicate batch output | Terminal output | **Verified** in Phase 4 | Shows `200`/`200`/`199`/`199` reconciliation, `PRAGMA foreign_key_check == []`, rollback, retry, duplicate rejection |
| Live MongoDB Atlas Stage 1 → Stage 2 → Stage 3 (`--target both`) run | Live demo | **Pending manual capture** | Run with `.env` configured; redact/hide credentials before screenshotting |
| SQLite inspection query output (`teraguide_reporting.db` counts, `PRAGMA foreign_key_check`, `load_log`) | DB query screenshot | **Pending manual capture** | Run Command 9 above after live load |
| JSONL audit logs (`logs/extraction_log.jsonl`, `logs/loading/load_log.jsonl`) | Log evidence | **Pending manual capture** | Show last few JSONL lines (no secrets) |
| Final presentation screenshots | Screenshots | **Pending manual capture** | Capture live terminal & SQLite viewer screenshots during rehearsal |
