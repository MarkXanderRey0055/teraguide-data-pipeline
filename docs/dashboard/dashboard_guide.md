# TerraGuide Analytics Reporting Dashboard Guide

This guide documents the read-only **Streamlit Analytics Reporting Dashboard** (`dashboard/`) that visualizes approved TerraGuide ETL reporting data stored in SQLite (`data/loaded/teraguide_reporting.db`).

---

## 1. Architecture and Data Flow

```text
MongoDB Atlas (Operational Database — untouched by dashboard)
  └─► Stage 1: Extraction (src/extract.py) -> data/raw/*.parquet
        └─► Stage 2: Transformation, Validation, 0.5% Quality Gate & B-01 Integration
              └─► Stage 3: SQLite Reporting Database (src/load_sqlite.py)
                    └─► data/loaded/teraguide_reporting.db
                          └─► Streamlit Analytics Dashboard (dashboard/app.py, mode=ro)
```

- **Read-Only Access:** `dashboard/database.py` opens SQLite strictly with URI `mode=ro` plus `PRAGMA query_only = ON`. Any write attempt raises `sqlite3.OperationalError`.
- **No Direct MongoDB or CSV Dependency:** The dashboard never connects to MongoDB Atlas, never reads `.env` credentials, and never uses CSV files as its primary data source.
- **100% Database-Driven:** All KPIs, charts, filters, and tables are generated dynamically from parameterized SQL queries (`dashboard/queries.py`). No hardcoded figures or synthetic fallback data are displayed when the database is empty or missing.

---

## 2. Launch & Refresh Workflow

### Installation
```bash
.venv/bin/pip install -r requirements.txt
```

### Launch Command
```bash
streamlit run dashboard/app.py
```
*(Or explicitly with the project virtual environment: `.venv/bin/streamlit run dashboard/app.py`)*

### Target Database Path
- Default: `data/loaded/teraguide_reporting.db` (overridable via `SQLITE_DB_PATH` environment variable or the sidebar input box).

### Refreshing After a New ETL Load
1. Run the approved ETL pipeline with `--target sqlite` or `--target both` (e.g., `.venv/bin/python -m src.load --target sqlite --batch-id BATCH_002`).
2. In the dashboard sidebar, click **Refresh Data** (clears cache and re-runs live read-only SQL queries against the latest committed SQLite snapshot).

---

## 3. Dashboard Pages, KPIs, SQL Data Sources, and Filters

| Page | SQLite Table(s) | Dynamic KPIs & Visualizations | Interactive Filters |
|---|---|---|---|
| **Overview** | `properties`, `buyers`, `transactions`, `integrated_transactions`, `load_log` | Total Properties, Total Buyers, Total Transactions, Total Transaction Volume (₱), Average Property Price (₱), Latest ETL Batch Status, Latest Batch Lineage, Properties by Location, Transactions by Status | Database path & Refresh button |
| **Property Analytics** | `properties` | Filtered Property Listings, Average Price (₱), Median Price (₱), Price Spread; distributions by Location, Type, Status; Average Price by Location; Price Histogram; Property Records table | Location, Property Type, Property Status, Price Range (₱) — all parameterized (`?`) |
| **Buyer Analytics** | `buyers` | Total Buyers, Avg Min/Max Budget (₱), Avg Min Lot Size; Max Budget histogram; Intended-Use, Land-Type, and Location preferences (nulls displayed as `Unspecified`); Buyer Records table | Database path & Refresh |
| **Transaction Analytics** | `transactions` | Total Transactions, Transaction Volume (₱), Avg Transaction Amount (₱); actual Status distribution; Monthly Transaction Volume & Count trend (when usable dates exist); Transaction Records table | Transaction Status, Date Range, Amount Range (₱) — all parameterized (`?`) |
| **Buyer–Property Integration** | `integrated_transactions` | Total Integrated Transactions, Integrated Volume (₱), Avg Matched Property Price (₱), Within-Budget count; Buyer Budget Range vs. Matched Property Price chart; Integrated Matches table (reads Stage 2 B-01 directly without re-joining) | Database path & Refresh |
| **ETL Monitoring & Data Quality** | `load_log`, `rejected_records` | Total Load Log Entries, Successful Entries, Failed/Rejected Entries, Stage 3 Rejected Records; Load Status chart & summary; Filterable `load_log` history; `rejected_records` summary & detail; explicit distinction between Stage 2 Parquet quarantine (`data/quarantine/`) and Stage 3 `rejected_records` | Filter `load_log` by `final_load_status` |

---

## 4. Empty & Error State Handling

- **Missing Database File:** Displays a clear error banner explaining that `teraguide_reporting.db` was not found and instructing the user to run the approved ETL pipeline. Does not create an empty database file.
- **Missing Required Tables:** Displays an error listing the missing table names.
- **Empty Reporting Tables (`0` rows):** Displays `"No reporting data available. Run the approved ETL pipeline first."` without showing placeholder metrics. Users can still inspect `ETL Monitoring & Data Quality` to review failed or rejected load attempts.

---

## 5. Testing Procedures

Run the dashboard unit & Streamlit `AppTest` suite (uses isolated temporary SQLite databases; never connects to MongoDB or modifies production data):
```bash
.venv/bin/python -m unittest discover -s tests -p 'test_dashboard.py' -v
```

Run the complete repository test suite (ETL + SQLite + Dashboard):
```bash
.venv/bin/python -m unittest discover -s tests -p 'test*.py' -v
```
