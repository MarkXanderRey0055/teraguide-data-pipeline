# TerraGuide Analytics ETL Pipeline

Batch ETL pipeline for TerraGuide real estate analytics (`properties`, `buyers`, and `transactions`).

## Architecture

```text
MongoDB Atlas (Operational DB)
  └─► Stage 1 (src/extract.py)         ─► data/raw/*.parquet
        └─► Stage 2 (src/transform*.py + src/quality_gate.py)
              ├─► data/processed/*.parquet (+ B-01 integrated_transactions.parquet)
              └─► data/quarantine/{batch_id}_*.parquet
                    └─► Stage 3 (src/load.py / src/load_sqlite.py)
                          ├─► CSV Target:    data/loaded/{dataset}.csv
                          └─► SQLite Target: data/loaded/teraguide_reporting.db
                                └─► Analytics Dashboard (dashboard/app.py, Read-Only)
```

- **MongoDB** remains the operational application database (`properties`, `buyerpreferences`, and `transactions` collections).
- **Apache Parquet** is the intermediate staging format between Stage 1, Stage 2, and Stage 3.
- **0.5% Batch-Wide Quality Gate (`src/quality_gate.py`)** enforces `MAX_FAILURE_RATE_PERCENT = 0.5` independently per dataset and rejects the entire batch if any dataset exceeds `0.5%`.
- **Stage 3 Targets:** Supports both CSV (`data/loaded/{dataset}.csv`) and the **SQLite reporting database** (`data/loaded/teraguide_reporting.db` with `properties`, `buyers`, `transactions`, `integrated_transactions`, `load_log`, and `rejected_records`).
- **Analytics Reporting Dashboard (`dashboard/`):** Separate read-only Streamlit dashboard (`mode=ro`) that queries `data/loaded/teraguide_reporting.db` dynamically for KPIs, Property/Buyer/Transaction analytics, B-01 Buyer–Property Integration, and ETL Monitoring without connecting to MongoDB.

## Installation

```bash
.venv/bin/pip install -r requirements.txt
```

## Quick Commands

```bash
# Run the complete unit test suite (ETL + SQLite + Dashboard)
.venv/bin/python -m unittest discover -s tests -p 'test*.py' -v

# Stage 1 & Stage 2 (live MongoDB Atlas requires .env; see docs/final_presentation_guide.md)
.venv/bin/python -m src.extract
.venv/bin/python -m src.transform

# Stage 3: Load into CSV (default), SQLite, or both (all enforce the 0.5% quality gate)
.venv/bin/python -m src.load --target csv
.venv/bin/python -m src.load --target sqlite --batch-id BATCH_001
.venv/bin/python -m src.load --target both --batch-id BATCH_001
.venv/bin/python -m src.load_sqlite --batch-id BATCH_001

# Launch the Read-Only Streamlit Analytics Dashboard
streamlit run dashboard/app.py

# Isolated sample and 0.5% dummy threshold demonstrations (no MongoDB)
.venv/bin/python -m src.sample_demo --scenario success
.venv/bin/python -m src.sample_demo --scenario failed
.venv/bin/python -m src.sample_demo --threshold-test
```

### Refreshing the Dashboard After an ETL Load
The dashboard reads live from `data/loaded/teraguide_reporting.db` in read-only mode (`mode=ro`). After Stage 3 successfully loads a new batch into SQLite, click **Refresh Data** in the dashboard sidebar to display the updated reporting snapshot immediately.

### End-to-End Lineage Identifiers
Every Stage 2 → Stage 3 execution tracks three distinct identifiers in `load_log` and JSONL audit logs:
- **`batch_id`**: Identifies the logical ETL batch and its associated datasets.
- **`transformation_run_id`**: UUID generated once at the start of Stage 2 (`run_quality_gated_stage2_to_stage3`) and shared across all datasets (`property_listings`, `buyer_listings`, `transaction_listings`, and B-01 `integrated_transactions`) in that Stage 2 run, handed over via `BatchQualityGateReport` and `data/processed/_stage2_handover.json` (verified by SHA-256 fingerprints).
- **`load_run_id`**: Distinct UUID generated at the start of Stage 3 (`src/load.py` / `src/load_sqlite.py`) for that specific load execution.

To trace any loaded SQLite table back to its Stage 2 transformation, inspect `load_log` for the table's `batch_id`, `transformation_run_id`, and `load_run_id` (or view the **ETL Monitoring & Data Quality** page in the dashboard). Historical rows loaded prior to this enhancement retain `NULL` (`Not recorded (historical)`) without fabricated IDs.

## Documentation

- Final Exam Architecture, ERD & Demo Guide: [docs/final_presentation_guide.md](docs/final_presentation_guide.md)
- Analytics Reporting Dashboard Guide: [docs/dashboard/dashboard_guide.md](docs/dashboard/dashboard_guide.md)
- Stage 1 Extraction: [docs/extraction/data_extraction.md](docs/extraction/data_extraction.md)
- Stage 2 Transformation: [docs/transformation/data_transformation.md](docs/transformation/data_transformation.md)
- Stage 3 Loading (CSV & SQLite): [docs/loading/data_loading.md](docs/loading/data_loading.md)
- Sample & Threshold Demos: [docs/testing/sample_demonstration.md](docs/testing/sample_demonstration.md)
