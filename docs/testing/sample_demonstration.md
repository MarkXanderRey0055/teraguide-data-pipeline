# Sample ETL Demonstration & 0.5% Quality-Gate Testing Guide

This guide explains how to run the isolated **Sample Demonstration Mode** (`src/sample_demo.py`) and the **0.5% Batch-Wide Data-Quality Gate** (`src/quality_gate.py`, `src/dummy_threshold_data.py`) for the TerraGuide ETL pipeline without connecting to MongoDB Atlas or modifying production data directories.

---

## 1. The 0.5% Batch-Wide Data-Quality Gate (`src/quality_gate.py`)

### Formula and Threshold
- **Configurable Constant:** `MAX_FAILURE_RATE_PERCENT = 0.5`
- **Formula (calculated independently per logical dataset):**
  $$\text{failure\_rate} = \frac{\text{rejected\_records}}{\text{total\_input\_records}} \times 100$$
- **Exact Unrounded Comparison:** Uses exact rational arithmetic (`fractions.Fraction`) so percentages are never rounded before comparison. The equivalent maximum whole-record allowance is $\lfloor \text{total\_input\_records} \times 0.005 \rfloor$.
- **Per-Dataset Decision:**
  - `failure_rate <= 0.5%` -> `PASS`
  - `failure_rate > 0.5%` -> `REJECT`
- **Batch-Wide Decision:**
  - Every dataset (`property_listings`, `buyer_listings`, `transaction_listings`) must pass for the batch to pass.
  - If **even one dataset** exceeds `0.5%`, the **entire ETL batch is rejected** (`BATCH DECISION: REJECT`), Stage 3 CSV loading is **skipped for all datasets**, previously successful CSV output files remain untouched, and the CLI exits with status `1`.
- **Empty Dataset vs. Missing File Policy:**
  - A missing input file raises `FileNotFoundError` explicitly (never silently treated as empty).
  - A valid 0-row dataset does not divide by zero: `failure_rate = 0.00%`, `empty_dataset = True`, `decision = PASS`.

### Deduplicated Record Counting
- Counts **unique rejected source records**, not individual validation errors.
- Each source record is tracked by its deterministic 0-based source row index (`idx:<row_index>`), ensuring:
  1. One record failing multiple validation rules counts as **1** rejected record.
  2. The same record reported by both Stage 1 (`extract.validate_documents`) and Stage 2 (`transform_validation.validate_dataset`) is **not double-counted**.
  3. B-01 unmatched transactions already counted by Stage 2 referential integrity (`V-REF-001`) are **not double-counted**.
  4. Two distinct records that both lack `_id` remain tracked as **2 separate records** and are never accidentally merged.

### Passing vs. Rejected Batch Behavior
- **When `BATCH DECISION: PASS`:** Invalid records within the `<= 0.5%` allowance are quarantined to `quarantine/{batch_id}_{dataset}.parquet`; accepted valid records only are passed to B-01 (`transform_business.transform_business`) and Stage 3 (`load.load_all`).
- **When `BATCH DECISION: REJECT`:** Validation reports and quarantine files are preserved for auditability, the batch rejection is logged to `quality_gate_log.jsonl`, and `load.load_all` blocks Stage 3 via `QualityGateRejectedError` (never publishing partial or new CSVs).

---

## 2. Six-File Sample Demonstration (`data/sample/`)

The six unmodified sample CSV datasets live in `data/sample/`:

```text
data/sample/
├── properties_success.csv
├── properties_failed.csv
├── buyers_success.csv
├── buyers_failed.csv
├── transactions_success.csv
└── transactions_failed.csv
```

### Commands

```bash
# Run only the successful six-file demonstration (exits 0 when all datasets <= 0.5%)
.venv/bin/python -m src.sample_demo --scenario success

# Run only the failed six-file demonstration (rejects batch, skips Stage 3, exits 1)
.venv/bin/python -m src.sample_demo --scenario failed

# Run both six-file scenarios
.venv/bin/python -m src.sample_demo
```

- **Success Scenario:** 0/3 rejected (`0.00%`) across all three datasets -> `BATCH DECISION: PASS` -> B-01 produces 3 integrated transactions -> Stage 3 writes 4 CSV files to `data/sample_output/success/`.
- **Failed Scenario:** Calculated failure rates exceed `0.5%` (`property_listings`: 2/2 = `100.00%`, `buyer_listings`: 2/3 = `66.67%`, `transaction_listings`: 3/3 = `100.00%`) -> `BATCH DECISION: REJECT` -> preserves Stage 2 validation quarantine and B-01 unmatched transaction quarantine (`TXN-F001`: `MISSING_BUYER`, `TXN-F002`: `MISSING_PROPERTY`, `TXN-F003`: `MISSING_BUYER_AND_PROPERTY`) -> **Stage 3 Loading: SKIPPED**.

---

## 3. Separate Dummy-Dataset 0.5% Threshold Testing (`--threshold-test`)

`src/dummy_threshold_data.py` generates temporary synthetic Parquet datasets matching the exact Stage 2 schemas (17 Property columns, 11 Buyer columns, 11 Transaction columns) using only existing project validation rules (missing required `location`, missing required `userId`, and unmatched transaction foreign keys).

### Command

```bash
.venv/bin/python -m src.sample_demo --threshold-test
```

### Scenarios Executed

| Scenario | Total Records / Dataset | Deliberately Invalid Records | Highest Failure Rate | Expected Batch Decision | Stage 3 Loading |
|---|---:|---|---:|---|---|
| **A** | 1,000 | 0 across all datasets | `0.00%` | `PASS` | Executed (4 CSVs) |
| **B** | 1,000 | 5 in `property_listings` | `0.50%` (exact boundary) | `PASS` | Executed (4 CSVs; 5 invalid quarantined) |
| **C** | 1,000 | 3 properties, 6 buyers, 5 transactions | `0.60%` (`buyer_listings`) | `REJECT` | **SKIPPED** |
| **D** | 500 | 2 per dataset | `0.40%` | `PASS` | Executed (4 CSVs; 2 invalid quarantined per dataset) |
| **E** | 500 | 3 in `transaction_listings` | `0.60%` (`transaction_listings`) | `REJECT` | **SKIPPED** |

---

## 4. Isolated Output & Log Locations

All sample and dummy threshold artifacts are excluded from Git via `.gitignore` and never touch `data/raw/`, `data/processed/`, `data/quarantine/`, `data/loaded/`, or `data/sample/`:

| Purpose | Location |
|---|---|
| Sample staging & quarantine | `data/sample_staging/{success,failed}/` |
| Sample Stage 3 CSV outputs | `data/sample_output/{success,failed}/` |
| Dummy threshold staging & outputs | `data/dummy_threshold/scenario_{a..e}/` |
| Sample & quality-gate logs | `logs/sample_demo/transformation_log.jsonl`, `logs/sample_demo/load_log.jsonl`, `logs/sample_demo/quality_gate_log.jsonl` |
| Dummy threshold quality-gate logs | `logs/sample_demo/threshold_tests/quality_gate_log.jsonl` |
