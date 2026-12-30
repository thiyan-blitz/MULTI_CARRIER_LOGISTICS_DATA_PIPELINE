# Multi-Carrier B2B Logistics & SLA Compliance Data Platform

[![Python 3.13](https://img.shields.io/badge/Python-3.13-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-Source%20DB-4169E1?logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![SQLite](https://img.shields.io/badge/SQLite-Control%20Store-003B57?logo=sqlite&logoColor=white)](https://www.sqlite.org/)
[![Apache Parquet](https://img.shields.io/badge/Parquet-Medallion%20Lakehouse-503E9D?logo=apache&logoColor=white)](https://parquet.apache.org/)
[![pytest](https://img.shields.io/badge/pytest-Reliability%20Suite-0A9EDC?logo=pytest&logoColor=white)](https://docs.pytest.org/)

A local-first, metadata-driven B2B logistics and SLA compliance data platform that ingests incremental PostgreSQL tables, partner carrier scan CSVs, and SLA tier JSON snapshots into a Medallion Parquet lakehouse with quarantine routing, SCD Type 2 history, GDPR/DPDP erasure, masked views, and automated reliability tests.

## 1. Project Overview & Business Value

B2B logistics operations fail analytics trust when late carrier scans, schema drift, duplicate CDC rows, or silent deletes corrupt SLA penalty calculations.

This platform separates control metadata from operational data and enforces deterministic replay semantics across Bronze, Silver, Gold, and Governance layers.

- **Financial accuracy:** Computes SLA breaches, grace windows, and INR penalties strictly from business event timestamps (`promised_delivery_at`, `actual_delivery_at`), never ingestion clocks.
- **Incident resilience:** Isolates drifted CSV headers and invalid rows in quarantine partitions without halting downstream marts.
- **Compliance readiness:** Applies salted SHA-256 PII hashing in Silver, idempotent GDPR/DPDP customer tombstoning, and PII-free masked Gold views while preserving historical aggregates.
- **Auditability:** Tracks watermarks, batch counts, run summaries, and erasure requests in SQLite and JSON run reports.

## 2. System Architecture

```text
Sources                                  Medallion Lakehouse (Parquet)

+--------------------------------+
| PostgreSQL (logistics_src)     |---+
|   customers, carriers,         |   |
|   shipments (updated_at CDC)   |   |
+--------------------------------+   |
                                     |
+--------------------------------+   |    +-----------------------------+
| Carrier Scans CSV drops        |---+--->| Bronze (atomic staged swap) |---+
+--------------------------------+   |    | ingest_date=YYYY-MM-DD      |   |
                                     |    +-----------------------------+   |
+--------------------------------+   |                    |                |
| sla_tiers.json snapshot        |---+                    v                |
+--------------------------------+        +-----------------------------+  |
                                          | Quarantine (schema drift)   |  |
                                          +-----------------------------+  |
                                                                            v
+--------------------------------+        +-----------------------------+  |
| Control DB (SQLite)            |<------>| Silver                      |--+
|   pipeline_control             |        | dedup, salted PII hash,     |
|   pipeline_audit_log           |        | SCD2 dim_customer,          |
|   erasure_audit_log            |        | bad-row quarantine          |
+--------------------------------+        +-----------------------------+
                                                     |
                                                     v
                                          +-----------------------------+
                                          | Gold (star schema & marts)  |
                                          | dim_date, fact_shipment_sla,|
                                          | mart_daily_carrier_sla      |
                                          +-----------------------------+
                                                     |
                                                     v
                                          +-----------------------------+
                                          | Governance & Views          |
                                          | GDPR/DPDP erasure tombstone |
                                          | vw_gold_*_masked.parquet    |
                                          | masked_reporting_views.sql  |
                                          +-----------------------------+
```

## 3. Tech Stack

- **Languages & Core Libraries:** Python 3.13, SQL, pandas, pyarrow, numpy, psycopg (v3).
- **Storage & Formats:** PostgreSQL (source OLTP/CDC schema), Apache Parquet (Bronze/Silver/Gold/Governance), SQLite (local control & audit store).
- **Orchestration & Governance:** Custom CLI orchestrator (`src/run_pipeline.py`), 3-day sliding lookback windows, atomic staging swaps, salted SHA-256 hashing, GDPR/DPDP tombstone erasure.
- **Testing & Tooling:** pytest, synthetic chaos generators (`seed_postgres.py`, `chaos_postgres.py`, `seed_file_sources.py`), JSON run reports.

## 4. Key Engineering & Reliability Decisions

- **Strict timestamp separation:** Keeps business event time (`created_at`, `promised_delivery_at`, `actual_delivery_at`, `event_timestamp`), CDC watermark time (`updated_at`), and ingestion metadata (`_ingested_at`, `_batch_id`, `_source_name`, `_source_file`) distinct.
- **Overlap-safe incremental ingestion:** Queries PostgreSQL with `WHERE updated_at >= watermark - overlap_minutes` and advances `last_watermark` only after successful atomic writes and SQLite commits.
- **Schema-drift & row-level quarantine:** Validates required CSV columns (`scan_id`, `shipment_id`, `event_timestamp`, `status`, `hub_code`) before Bronze promotion; isolates missing keys or negative shipment weights in Silver quarantine with `_quarantine_reason`.
- **Atomic Parquet writes:** Stages outputs under `data/audit/_staging/` and swaps into target paths to prevent partial reads on failure.
- **SCD Type 2 & soft-delete handling:** Tracks `customer_name_hash`, `contact_email_hash`, `delivery_address_hash`, `segment`, and `is_active` in `dim_customer` (closing prior rows with `valid_to` and `is_current = False`); filters soft-deleted shipments (`is_deleted = True`) before Gold and falls back to `customer_sk = "-1"` for unknown keys.
- **Idempotent erasure & masked views:** Redacts PII hashes in `dim_customer` using `ERASED_GDPR_DPDP` tombstones, skips already-erased rows on retries (`rows_purged = 0`), and drops raw `customer_id` in masked Gold views.
- **Automated pytest suite:** Verifies schema-drift quarantine, SCD Type 2 version closure, idempotent erasure, soft-delete filtering, SLA penalty math, and masked view output without requiring a live database.

## 5. Data Schema / Control Tables

Control database path:

```text
data/audit/logistics_control.sqlite
```

| Table | Key Columns | Purpose |
|---|---|---|
| `pipeline_control` | `source_name` (PK), `load_type`, `last_watermark`, `updated_at` | Tracks `INCREMENTAL`, `INCREMENTAL_FILE`, and `FULL` watermarks (`pg_customers`, `pg_shipments`, `carrier_scans`, `sla_tiers`). |
| `pipeline_audit_log` | `batch_id` (PK), `run_date`, `source_name`, `rows_read`, `rows_quarantined`, `rows_written`, `status`, `error_message`, `created_at` | Records per-stage ingestion/transformation outcomes (`SUCCESS`, `QUARANTINED`, `SKIPPED`, `FAILED`). |
| `erasure_audit_log` | `request_id` (PK), `customer_id`, `reason`, `rows_purged`, `executed_at` | Immutable audit trail for GDPR/DPDP customer erasure requests and retry counts. |

### Key Analytical Outputs

**Silver Layer**
- `dim_customer` (SCD2 + salted hashes)
- `shipments_clean`
- `carrier_scans_clean`
- `dim_carrier_sla`

**Gold Layer**
- `dim_date`
- `fact_shipment_sla`
- `mart_daily_carrier_sla`

**Governance Layer**
- `vw_gold_shipment_sla_masked.parquet`
- `vw_gold_daily_carrier_sla_masked.parquet`
- `masked_reporting_views.sql`

**Run Summaries**

```text
data/audit/runs/pipeline_summary_<run_date>_<timestamp>.json
```

## 6. Project Structure

```text
logistics_pipeline/
├── config/
│   ├── pipeline_config.yaml
│   └── data_catalog.yaml
├── sql/
│   └── postgres_source_schema.sql
├── src/
│   ├── init_control_sqlite.py
│   ├── run_pipeline.py
│   ├── generators/
│   │   ├── seed_postgres.py
│   │   ├── chaos_postgres.py
│   │   └── seed_file_sources.py
│   ├── ingestion/
│   │   └── ingest_to_bronze.py
│   ├── transformations/
│   │   ├── bronze_to_silver.py
│   │   └── silver_to_gold.py
│   └── governance/
│       └── erasure_and_views.py
├── tests/
│   └── test_pipeline_reliability.py
└── data/                       # Generated locally (gitignored)
    ├── sources/
    ├── bronze/
    ├── silver/
    ├── gold/
    ├── quarantine/
    ├── governance/
    └── audit/
        ├── logistics_control.sqlite
        └── runs/
```

## 7. Getting Started (Local Setup & Testing)

### Prerequisites

- Python 3.13
- PostgreSQL
- Git
- pip

### Step 1: Clone the Repository

```bash
git clone https://github.com/thiyan-blitz/MULTI_CARRIER_LOGISTICS_DATA_PIPELINE
cd logistics_pipeline
```

### Step 2: Create a Virtual Environment

```bash
python -m venv .venv
```

**Windows PowerShell:**

```powershell
.venv\Scripts\Activate.ps1
```

**macOS/Linux:**

```bash
source .venv/bin/activate
```

### Step 3: Install Dependencies

```bash
pip install -r requirements.txt
```

Alternatively:

```bash
pip install "psycopg[binary]" pandas pyarrow numpy pytest
```

### Step 4: Configure Environment Variables

Set the PostgreSQL connection details and PII hashing salt.

**Linux/macOS:**

```bash
export PG_HOST=localhost
export PG_PORT=5432
export PG_DB=logistics_dev
export PG_USER=postgres
export PG_PASSWORD=postgres
export PII_HASH_SALT="replace-with-a-strong-local-secret"
```

**Windows PowerShell:**

```powershell
$env:PG_HOST="localhost"
$env:PG_PORT="5432"
$env:PG_DB="logistics_dev"
$env:PG_USER="postgres"
$env:PG_PASSWORD="postgres"
$env:PII_HASH_SALT="replace-with-a-strong-local-secret"
```

### Step 5: Initialize Databases and Seed Sources

Initialize the SQLite control database:

```bash
python src/init_control_sqlite.py
```

Apply the PostgreSQL source schema:

```bash
psql "$DATABASE_URL" -f sql/postgres_source_schema.sql
```

Seed PostgreSQL source data:

```bash
python src/generators/seed_postgres.py
```

Seed carrier scan CSV and SLA JSON sources:

```bash
python src/generators/seed_file_sources.py --run-date 2026-12-28 --shipments 300 --seed 42
```

Generate a schema-drift scenario:

```bash
python src/generators/seed_file_sources.py --run-date 2026-12-29 --shipments 100 --seed 99 --schema-drift
```

Generate PostgreSQL chaos scenarios:

```bash
python src/generators/chaos_postgres.py
```

### Step 6: Run the Pipeline

First, execute a dry run:

```bash
python src/run_pipeline.py --run-date 2026-12-30 --lookback-days 3 --dry-run
```

Execute the actual pipeline:

```bash
python src/run_pipeline.py --run-date 2026-12-30 --lookback-days 3
```

### Step 7: Test GDPR/DPDP Erasure and Rebuild Masked Views

```bash
python src/governance/erasure_and_views.py --erase-customer-id CUST_00001 --reason DPDP_REQUEST --build-views
```

### Step 8: Run Automated Reliability Tests

```bash
pytest -v tests/test_pipeline_reliability.py
```
