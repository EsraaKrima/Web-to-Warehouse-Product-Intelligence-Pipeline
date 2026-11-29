# Web-to-Warehouse Product Intelligence Pipeline

End-to-end data engineering pipeline ingesting raw marketplace CSV files into **Microsoft SQL Server (`PriceDWH`)**, transforming them into a Star Schema Data Warehouse using **dbt (`dbt-sqlserver`)**, and orchestrating the full workflow via **Apache Airflow (Docker)**.

## Architecture

`Raw CSVs (data/raw/)` ➔ `ingest.py (SQL Server dbo.stg_products)` ➔ `dbt Staging (stg_prices)` ➔ `dbt Marts (dim_date, dim_product, dim_seller, fact_price, rejected_rows)` ➔ `dbt Data Quality Tests`

All steps are orchestrated by the Airflow DAG `price_intelligence_pipeline`:
`check_source_files` ➔ `ingest_raw_to_sqlserver` ➔ `dbt_run_staging` ➔ `dbt_run_marts` ➔ `dbt_test_warehouse`

## Prerequisites

- Python 3.11+ & Microsoft ODBC Driver 17/18 for SQL Server
- Microsoft SQL Server (TCP/IP enabled on port `1433` + Mixed Mode Authentication enabled)
- Docker Desktop (for Apache Airflow)

## Quick Start

### 1. Database Setup

Run `sql/init_db.sql` in SSMS to create `PriceDWH`, `dbo.stg_products`, and the `airflow_user` login (update the password before running).

### 2. Environment & Data Setup

1. Copy `.env.example` to `.env` and fill in your SQL Server settings and `AIRFLOW_SQL_PASSWORD`.
2. Place the raw `*bird_food*.csv` files inside `data/raw/`.

### 3. Run Locally (Optional Verification)

```bash
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
python ingest.py
cd pricedwh
dbt run --profiles-dir .
dbt test --profiles-dir .
```
