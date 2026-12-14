# TerraGuide ETL — Final Examination Evidence Directory

This directory contains **genuine captured terminal text evidence** executed directly against the repository implementation in isolated mode (no live MongoDB Atlas connection and no production data modified). These are text transcripts, not fabricated screenshots.

## Captured Evidence Files

| File | Command / Scope | Expected & Actual Outcome |
|---|---|---|
| [01_sample_demo_success.txt](01_sample_demo_success.txt) | `.venv/bin/python -m src.sample_demo --scenario success` | Exit `0` — All 3 datasets `PASS` (`0.00%`), `3` B-01 integrated transactions, `4` CSVs loaded |
| [02_sample_demo_failed.txt](02_sample_demo_failed.txt) | `.venv/bin/python -m src.sample_demo --scenario failed` | Exit `1` — `BATCH DECISION: REJECT`, B-01 quarantines `TXN-F001/F002/F003`, Stage 3 skipped |
| [03_threshold_test_scenarios.txt](03_threshold_test_scenarios.txt) | `.venv/bin/python -m src.sample_demo --threshold-test` | Exit `0` — All 5 boundary scenarios (A–E: `0.00%`, `0.50%`, `0.60%`, `0.40%`, `0.60%`) matched expected |
| [04_unit_test_suite.txt](04_unit_test_suite.txt) | `.venv/bin/python -m unittest discover -s tests -p 'test*.py' -v` | Exit `0` — `113` tests passed, `0` failed, `0` errors, `0` skipped |
| [05_sqlite_e2e_inspection_rollback_retry.txt](05_sqlite_e2e_inspection_rollback_retry.txt) | Isolated Stage 1–3 E2E + SQLite inspection harness | Exit `0` — `200`/`200`/`199`/`199` Parquet/SQLite/CSV reconciliation, `PRAGMA foreign_key_check == []`, duplicate batch rejection, rollback preserving prior data, retry succeeding, full reload deletion, and full `load_log` + `rejected_records` inspection |

## Remaining Evidence Pending Manual Capture

- Live MongoDB Atlas Stage 1 → Stage 2 → Stage 3 (`--target both`) execution output (with `.env` configured and credentials redacted).
- Live SQLite inspection query screenshot on `data/loaded/teraguide_reporting.db` after a live Atlas run.
- Live JSONL audit log excerpts (`logs/extraction_log.jsonl`, `logs/loading/load_log.jsonl`).
- Visual terminal / SQLite viewer screenshots for presentation slides.
