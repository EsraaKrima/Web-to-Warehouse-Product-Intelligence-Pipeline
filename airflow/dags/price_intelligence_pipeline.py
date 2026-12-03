# ----------------------------New Content for adding incremental---------------------------

from datetime import datetime, timedelta
from pathlib import Path
import os
from urllib.parse import quote_plus

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import ShortCircuitOperator
from sqlalchemy import create_engine, text

PROJECT_DIR = Path("/opt/project")
BATCH_DIR = PROJECT_DIR / "data" / "raw" / "batch_weeks"
DBT_VENV_BIN = "/opt/dbt_venv/bin"


def check_pending_batch_patch(**context) -> bool:
    """Checks if there is at least one un-ingested weekly CSV patch in batch_weeks."""
    if not BATCH_DIR.exists():
        raise FileNotFoundError(f"Batch directory not found: {BATCH_DIR}")

    all_files = sorted(BATCH_DIR.glob("bird_food_SYNTHETIC_*.csv"))
    if not all_files:
        raise FileNotFoundError(f"No batch CSV files found in {BATCH_DIR}")

    driver = os.getenv("SQL_DRIVER", "ODBC Driver 18 for SQL Server")
    server = os.getenv("SQL_SERVER", "host.docker.internal")
    port = os.getenv("SQL_PORT", "1433")
    database = os.getenv("SQL_DATABASE", "PriceDWH")
    user = os.getenv("SQL_USER")
    password = os.getenv("SQL_PASSWORD")

    print(
        f"Connecting via ODBC -> driver={driver}, server={server}, port={port}, db={database}, user={user}"
    )

    conn_str = (
        f"DRIVER={{{driver}}};SERVER={server},{port};DATABASE={database};"
        f"UID={user};PWD={password};Encrypt=yes;TrustServerCertificate=yes;"
        f"Connection Timeout=15;LoginTimeout=15;"
    )
    engine = create_engine(
        f"mssql+pyodbc:///?odbc_connect={quote_plus(conn_str)}",
        pool_pre_ping=True,
        connect_args={"timeout": 15},
    )

    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT DISTINCT source_file FROM dbo.stg_products WHERE source_file IS NOT NULL"
            )
        ).fetchall()
    ingested = {r[0] for r in rows}

    pending = [f.name for f in all_files if f.name not in ingested]
    print(
        f"Total batch files: {len(all_files)} | Already ingested: {len(ingested)} | Pending: {len(pending)}"
    )

    if not pending:
        print("All weekly batch patches have been ingested. Skipping downstream tasks.")
        return False

    next_patch = pending[0]
    print(f"Next patch queued for this DAG run: {next_patch}")
    context["ti"].xcom_push(key="next_patch_file", value=next_patch)
    return True


default_args = {
    "owner": "data-engineering-team",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="price_intelligence_pipeline",
    default_args=default_args,
    description="Incremental weekly batch pipeline: 1 CSV patch -> SQL Server -> dbt -> Tests",
    start_date=datetime(2025, 1, 31),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["price-intelligence", "incremental", "dbt", "sqlserver"],
) as dag:

    check_next_patch = ShortCircuitOperator(
        task_id="check_next_patch",
        python_callable=check_pending_batch_patch,
    )

    ingest_single_patch = BashOperator(
        task_id="ingest_single_patch",
        bash_command=f"{DBT_VENV_BIN}/python {PROJECT_DIR}/ingest.py",
    )

    dbt_run_staging = BashOperator(
        task_id="dbt_run_staging",
        bash_command=f"cd {PROJECT_DIR}/pricedwh && {DBT_VENV_BIN}/dbt run --select path:models/staging --profiles-dir . --target docker",
    )

    dbt_run_marts = BashOperator(
        task_id="dbt_run_marts",
        bash_command=f"cd {PROJECT_DIR}/pricedwh && {DBT_VENV_BIN}/dbt run --select path:models/marts --profiles-dir . --target docker",
    )

    dbt_test_warehouse = BashOperator(
        task_id="dbt_test_warehouse",
        bash_command=f"cd {PROJECT_DIR}/pricedwh && {DBT_VENV_BIN}/dbt test --profiles-dir . --target docker",
    )

    (
        check_next_patch
        >> ingest_single_patch
        >> dbt_run_staging
        >> dbt_run_marts
        >> dbt_test_warehouse
    )


# --------------------Old Content For initial load only--------------------
"""
Apache Airflow DAG: Price Intelligence Pipeline (SQL Server + dbt)
Orchestrates:
  1. check_source_files      -> Verifies raw bird_food CSVs exist (fail-fast gate)
  2. ingest_raw_to_sqlserver -> Runs ingest.py into PriceDWH.dbo.stg_products
  3. dbt_run_staging         -> Builds dbt staging views (stg_prices)
  4. dbt_run_marts           -> Builds dbt star schema tables (dims, fact_price, rejected_rows)
  5. dbt_test_warehouse      -> Executes dbt data quality & referential integrity tests
"""

# from __future__ import annotations

# import glob
# import os
# from datetime import datetime, timedelta

# from airflow import DAG
# from airflow.operators.bash import BashOperator
# from airflow.operators.python import PythonOperator

# # Paths inside the Docker container (mounted via docker-compose.yml)
# DBT_VENV_PYTHON = "/opt/dbt_venv/bin/python"
# DBT_VENV_BIN = "/opt/dbt_venv/bin/dbt"
# PROJECT_DIR = "/opt/project"
# DBT_PROJECT_DIR = "/opt/project/pricedwh"
# DATA_FOLDER = os.getenv("DATA_FOLDER", "/opt/project/data/raw")


# def validate_source_files(**context) -> int:
#     """Fail fast if no bird_food CSV files exist before truncating the staging table."""
#     files = sorted(glob.glob(os.path.join(DATA_FOLDER, "**", "*bird_food*.csv"), recursive=True))
#     if not files:
#         raise FileNotFoundError(f"No *bird_food*.csv files found in {DATA_FOLDER}")

#     print(f"Found {len(files)} source CSV files ready for ingestion:")
#     for path in files:
#         print(f"  - {path} ({os.path.getsize(path):,} bytes)")

#     # Returning a value automatically pushes it to Airflow XCom for downstream visibility
#     return len(files)


# # Default arguments applied to every Task in this DAG
# default_args = {
#     "owner": "data_engineering_team",
#     "depends_on_past": False,
#     "retries": 2,
#     "retry_delay": timedelta(minutes=1),
# }

# with DAG(
#     dag_id="price_intelligence_pipeline",
#     description="End-to-end batch pipeline: Raw CSVs -> SQL Server ODS -> dbt Staging -> dbt DWH Star Schema -> dbt Tests",
#     default_args=default_args,
#     start_date=datetime(2025, 1, 1),
#     schedule="@daily",          # Runs once a day automatically (and can be triggered manually anytime)
#     catchup=False,              # Never backfill historical missed runs from start_date
#     max_active_runs=1,          # Prevent two overlapping runs from truncating dbo.stg_products at the same time!
#     tags=["depi", "sqlserver", "dbt", "product-intelligence"],
# ) as dag:

#     # Task 1: Pre-flight check on raw files (PythonOperator)
#     check_source_files = PythonOperator(
#         task_id="check_source_files",
#         python_callable=validate_source_files,
#     )

#     # Task 2: Ingest CSVs into SQL Server PriceDWH.dbo.stg_products (BashOperator using isolated venv)
#     ingest_raw_to_sqlserver = BashOperator(
#         task_id="ingest_raw_to_sqlserver",
#         bash_command=f"{DBT_VENV_PYTHON} {PROJECT_DIR}/ingest.py",
#     )

#     # Task 3: Build dbt Staging layer
#     dbt_run_staging = BashOperator(
#         task_id="dbt_run_staging",
#         bash_command=(
#             f"{DBT_VENV_BIN} run "
#             f"--project-dir {DBT_PROJECT_DIR} "
#             f"--profiles-dir {DBT_PROJECT_DIR} "
#             f"--target docker "
#             f"--select path:models/staging"
#         ),
#     )

#     # Task 4: Build dbt Data Warehouse Marts (Dimensions & Facts)
#     dbt_run_marts = BashOperator(
#         task_id="dbt_run_marts",
#         bash_command=(
#             f"{DBT_VENV_BIN} run "
#             f"--project-dir {DBT_PROJECT_DIR} "
#             f"--profiles-dir {DBT_PROJECT_DIR} "
#             f"--target docker "
#             f"--select path:models/marts"
#         ),
#     )

#     # Task 5: Run dbt Data Quality Tests
#     dbt_test_warehouse = BashOperator(
#         task_id="dbt_test_warehouse",
#         bash_command=(
#             f"{DBT_VENV_BIN} test "
#             f"--project-dir {DBT_PROJECT_DIR} "
#             f"--profiles-dir {DBT_PROJECT_DIR} "
#             f"--target docker"
#         ),
#     )

#     # Define execution order (DAG Dependencies)
#     check_source_files >> ingest_raw_to_sqlserver >> dbt_run_staging >> dbt_run_marts >> dbt_test_warehouse
