# Medallion Lakehouse Pipeline

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![SQLite](https://img.shields.io/badge/SQL-SQLite%203.45-003B57?logo=sqlite&logoColor=white)
![Architecture](https://img.shields.io/badge/Architecture-Bronze%20%E2%86%92%20Silver%20%E2%86%92%20Gold-D97706)
![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)

## 1. Overview

`medallion-lakehouse-pipeline` is an end-to-end Bronze-Silver-Gold ELT data pipeline implemented in Python and SQL for commercial real estate (CRE) property, lease, and facilities work-order operations. It implements incremental file watermarking, audit metadata enrichment, deterministic deduplication, quarantine isolation for invalid records, SQL CTE/window-function Gold marts, and automated table-level lineage tracking, paired with a Databricks PySpark/Delta Lake reference job.

## 2. Objectives

- Demonstrate production-aligned Medallion Architecture layering (`Landing -> Bronze -> Silver -> Gold`) with zero third-party cloud lock-in for local evaluation.
- Enforce idempotent incremental ingestion via SHA-256 file checkpointing while supporting full `--backfill` reprocessing.
- Isolate schema, null-key, and domain-rule violations into a structured Quarantine zone without halting healthy records.
- Deliver curated analytical marts in SQLite and CSV exports backed by auditable pipeline run history and lineage edges.

## 3. Key Features

- **Incremental Watermarking & Backfill:** Tracks ingested landing files by `(source_name, file_name, file_sha256)` in a SQLite metadata catalog so re-runs skip already processed files while `backfill` cleanly rebuilds layers.
- **Bronze Audit Enrichment:** Appends `_source_name`, `_source_file`, `_source_row_num`, `_batch_id`, `_ingested_at`, and `_record_hash` to every raw record stored in partitioned JSONL (`source=<name>/ingest_date=YYYY-MM-DD/`).
- **Silver Cleaning & Deduplication:** Normalizes currency formatting (`$24,000.00 -> 24000.0`), whitespace, status casing, and ISO timestamps; resolves duplicate primary keys by keeping the latest `updated_at` watermark.
- **Quarantine Diagnostics:** Routes malformed rows (missing keys, negative square footage/rent/cost, invalid status) into `quarantine_<source>.jsonl` with failure timestamps and reasons.
- **SQL Gold Marts:** Computes property occupancy, market revenue rollups, and facilities SLA compliance using SQL CTEs and `RANK() OVER (...)` window functions.
- **Cloud Reference Parity:** Includes `spark_reference/delta_medallion_job.py` illustrating the equivalent PySpark + Delta Lake `MERGE INTO` pattern.

## 4. Technologies and Tools Used

| Component | Technology | Role |
| --------- | ---------- | ---- |
| Core Pipeline | Python 3.11+ | Modular Bronze/Silver/Gold orchestration and CLI |
| Analytical Engine & Catalog | SQLite 3 (`sqlite3`) | Metadata catalog, Silver tables, SQL Gold marts |
| Configuration | PyYAML | Declarative source schemas and path configuration |
| CLI Reporting | `tabulate` | Formatted markdown/terminal tables |
| Quality & CI | `pytest`, `flake8`, GitHub Actions | Automated unit/integration testing and PEP 8 linting |
| Cloud Reference (Template) | PySpark / Delta Lake | Illustrative Databricks migration script (not run locally) |

## 5. System Architecture & Data Flow

1. **Landing Zone (`data/sample/landing/`):** Raw CSV batches arrive per domain (`properties`, `leases`, `work_orders`).
2. **Bronze Layer (`bronze/`):** Uncheckpointed files are hashed (SHA-256), enriched with ingestion metadata, and written into partitioned JSONL files; checkpoints are persisted in `catalog.db`.
3. **Silver Layer (`silver/` & `quarantine/`):** Records are validated against required columns and domain constraints. Valid rows are normalized and deduplicated by primary key + `updated_at`; invalid rows are written to `quarantine/`.
4. **Gold Layer (`warehouse.db` & `gold/`):** SQL transformations populate `gold_property_occupancy`, `gold_market_revenue_summary`, and `gold_facilities_sla`, exported as CSVs with full lineage recorded in `table_lineage`.

## 6. Project Architecture Diagram

```mermaid
flowchart LR
    L["Landing CSV Batches<br/>(properties, leases, work_orders)"] --> B["Bronze Layer<br/>(Partitioned JSONL + Audit Columns)"]
    B -->|Valid & Deduplicated| S["Silver Layer<br/>(Normalized Canonical Entities)"]
    B -->|Schema / Domain Errors| Q["Quarantine Zone<br/>(JSONL + Rejection Reasons)"]
    S --> G1["Gold: property_occupancy"]
    S --> G2["Gold: facilities_sla"]
    G1 --> G3["Gold: market_revenue_summary"]
    CAT["SQLite Metadata Catalog<br/>(Checkpoints, Runs, Lineage)"] -.-> B
    CAT -.-> S
    CAT -.-> G1
```

## 7. Repository Structure

```text
medallion-lakehouse-pipeline/
├── .github/workflows/ci.yml
├── config/
│   └── pipeline.yaml
├── data/sample/landing/
│   ├── leases/
│   │   ├── batch_01_leases.csv
│   │   └── batch_02_leases.csv
│   ├── properties/
│   │   ├── batch_01_properties.csv
│   │   └── batch_02_properties.csv
│   └── work_orders/
│       ├── batch_01_work_orders.csv
│       └── batch_02_work_orders.csv
├── spark_reference/
│   └── delta_medallion_job.py
├── src/medallion_lakehouse/
│   ├── __init__.py
│   ├── __main__.py
│   ├── bronze.py
│   ├── catalog.py
│   ├── cli.py
│   ├── config.py
│   ├── gold.py
│   └── silver.py
├── tests/
│   └── test_medallion_pipeline.py
├── .gitignore
├── LICENSE
├── pyproject.toml
├── README.md
└── requirements.txt
```

## 8. Dataset Information and Source

All CSV files under `data/sample/landing/` are **synthetic commercial real estate sample datasets** crafted to represent realistic multi-batch operational feeds:
- `properties` (9 raw rows across 2 batches): includes 1 missing-key row, 1 negative square-footage row, and 2 incremental property updates.
- `leases` (11 raw rows across 2 batches): includes currency/whitespace variations (`"$24,000.00"`, `" active "`), 2 incremental lease updates, and 1 negative-rent violation.
- `work_orders` (9 raw rows across 2 batches): includes open vs completed timestamps, SLA windows, 1 status update, and 1 negative-cost violation.

## 9. Prerequisites

- Python `3.11+` (verified locally on Python `3.13.0` and SQLite `3.45.3`)
- `pip` and `git`

## 10. Installation and Setup

```bash
git clone https://github.com/shaikyaseenm/medallion-lakehouse-pipeline.git
cd medallion-lakehouse-pipeline
python -m venv .venv
# Linux/macOS: source .venv/bin/activate
# Windows PowerShell: .venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt pytest flake8
```

## 11. Configuration

Pipeline paths and source definitions live in [config/pipeline.yaml](config/pipeline.yaml). Any directory or date setting can also be overridden via environment variables without editing YAML:
- `MEDALLION_INGEST_DATE` (default: `2026-02-01`)
- `MEDALLION_LANDING_DIR`, `MEDALLION_BRONZE_DIR`, `MEDALLION_SILVER_DIR`, `MEDALLION_QUARANTINE_DIR`, `MEDALLION_GOLD_DIR`
- `MEDALLION_CATALOG_DB`, `MEDALLION_WAREHOUSE_DB`

## 12. Database Setup

No manual database setup is required. Running the pipeline automatically initializes two SQLite databases in `runtime/lakehouse/`:
- `catalog.db`: `processed_files`, `pipeline_runs`, `table_lineage`
- `warehouse.db`: `silver_properties`, `silver_leases`, `silver_work_orders`, `gold_property_occupancy`, `gold_market_revenue_summary`, `gold_facilities_sla`

## 13. Step-by-Step Execution Instructions

Ensure `src` is on `PYTHONPATH` (or install in editable mode via `python -m pip install -e .`):

```bash
# 1. Run incremental ingestion & full Bronze -> Silver -> Gold build
PYTHONPATH=src python -m medallion_lakehouse run --config config/pipeline.yaml

# 2. Re-run incrementally (verifies checkpoint skipping of identical files)
PYTHONPATH=src python -m medallion_lakehouse run --config config/pipeline.yaml

# 3. Inspect run history and Gold marts
PYTHONPATH=src python -m medallion_lakehouse status --config config/pipeline.yaml

# 4. Inspect automated dataset lineage
PYTHONPATH=src python -m medallion_lakehouse inspect-lineage --config config/pipeline.yaml

# 5. Force full backfill reprocessing
PYTHONPATH=src python -m medallion_lakehouse backfill --config config/pipeline.yaml
```

*(On Windows PowerShell, set `$env:PYTHONPATH = "src"` before running `python -m medallion_lakehouse ...`.)*

## 14. Usage Examples

Inspecting quarantined records after a run:

```bash
python -c "
import pathlib
for p in sorted(pathlib.Path('runtime/lakehouse/quarantine').glob('*.jsonl')):
    print('===', p.name, '===')
    print(p.read_text(encoding='utf-8').strip())
"
```

## 15. Data Processing and Transformation Logic

- **Deduplication:** Silver reads all Bronze partitions for each entity, validates required schema columns and numeric/date types, and retains only the row with the latest `updated_at` timestamp per primary key.
- **Occupancy & Revenue Rank:** `gold_property_occupancy` aggregates active leases via a CTE (`WHERE status = 'ACTIVE'`), left-joins to `silver_properties`, computes `occupancy_pct`, and applies `RANK() OVER (PARTITION BY p.market ORDER BY monthly_rent_usd DESC)`.
- **Facilities SLA Compliance:** `gold_facilities_sla` calculates resolution duration via `(julianday(completed_at) - julianday(created_at)) * 24.0` and measures percentage completed within `sla_hours`.

## 16. Testing and Validation

```bash
python -m flake8 src tests spark_reference --max-line-length=100
PYTHONPATH=src python -m pytest -v
```

*(Note: On Windows environments where an optional `hypothesis` pytest plugin DLL is blocked by Application Control, run `python -m pytest -p no:hypothesispytest -v`.)*

Verified local test results:
- `flake8`: exited `0` (0 errors/warnings)
- `pytest`: `4 passed` (`test_full_pipeline_dedup_quarantine_and_gold_marts`, `test_incremental_skip_and_backfill_reprocess`, `test_invalid_config_raises_error`, `test_cli_run_status_and_lineage`)

## 17. Expected Results

Verified output from executing `python -m medallion_lakehouse run --config config/pipeline.yaml`:

```text
Run batch-2fc4e609b3 (incremental) complete: scanned=6, ingested=6, skipped=0, bronze_rows=29, silver_rows=20, deduplicated=5, quarantined=4, gold_marts={'gold_property_occupancy': 5, 'gold_market_revenue_summary': 5, 'gold_facilities_sla': 5}
```

## 18. Workflow & Output Examples

Actual verified Gold mart outputs produced on the sample dataset:

### `gold_property_occupancy` (5 rows)
| property_id | property_name | market | asset_class | total_sqft | active_lease_count | leased_sqft | occupancy_pct | monthly_rent_usd | market_revenue_rank |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PROP-101 | Austin Tech Plaza | Austin | Office | 120000 | 2 | 80000 | 66.67 | 45300 | 1 |
| PROP-102 | Dallas Logistics Hub | Dallas | Industrial | 250000 | 1 | 165000 | 66.0 | 44500 | 1 |
| PROP-103 | Houston Galleria Tower | Houston | Office | 185000 | 2 | 116000 | 62.7 | 59500 | 1 |
| PROP-104 | San Antonio Retail Walk | San Antonio | Retail | 85000 | 1 | 26000 | 30.59 | 14500 | 1 |
| PROP-105 | Fort Worth Distribution Center | Fort Worth | Industrial | 310000 | 1 | 220000 | 70.97 | 52000 | 1 |

### `gold_facilities_sla` (5 rows)
| property_id | market | total_work_orders | completed_orders | within_sla_orders | sla_compliance_pct | avg_resolution_hours | total_maintenance_cost_usd |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| PROP-101 | Austin | 2 | 2 | 2 | 100.0 | 7.5 | 1670.0 |
| PROP-102 | Dallas | 1 | 1 | 0 | 0.0 | 30.0 | 2400.5 |
| PROP-103 | Houston | 2 | 2 | 1 | 50.0 | 31.5 | 3820.0 |
| PROP-104 | San Antonio | 1 | 1 | 1 | 100.0 | 4.0 | 980.0 |
| PROP-105 | Fort Worth | 1 | 1 | 1 | 100.0 | 5.0 | 1850.0 |

## 19. Troubleshooting

- **`ModuleNotFoundError: No module named 'medallion_lakehouse'`:** Ensure `PYTHONPATH=src` is set or install locally with `python -m pip install -e .`.
- **Cloud Reference Template (`spark_reference/delta_medallion_job.py`):** This script demonstrates Databricks PySpark + Delta Lake syntax and is **not executed locally** since PySpark/Delta clusters are outside the local SQLite runtime.
- **Re-running without skipping files:** Use `backfill` instead of `run` when reprocessing unchanged landing files.

## 20. Future Improvements

- Add schema evolution handling for additive columns in Silver JSONL/SQLite tables.
- Add Parquet / Delta Lake optional writer backend when running in Spark environments.
- Emit OpenLineage-compatible JSON events alongside the SQLite `table_lineage` table.

## 21. License

This project is licensed under the MIT License — see [LICENSE](LICENSE) for details.
