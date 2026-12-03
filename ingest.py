#---------------------------------------1 Patch per Run code-------------------------------------

import os
import sys
from pathlib import Path
from urllib.parse import quote_plus

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

PROJECT_ROOT = Path(__file__).resolve().parent
BATCH_DIR = Path(os.getenv("BATCH_DATA_DIR", PROJECT_ROOT / "data" / "raw" / "batch_weeks"))

TARGET_COLUMNS = [
    "source_file",
    "url",
    "name",
    "brandName",
    "price",
    "regularPrice",
    "ratingValue",
    "reviewCount",
    "seller_name",
    "dateDownloaded",
    "availability",
    "images",
    "descriptionHtml",
    "is_synthetic",
    "asin",
    "snapshot_date",
]


def get_engine():
    driver = os.getenv("SQL_DRIVER", "ODBC Driver 17 for SQL Server")
    server = os.getenv("SQL_SERVER", "localhost")
    port = os.getenv("SQL_PORT", "1433")
    database = os.getenv("SQL_DATABASE", "PriceDWH")
    user = os.getenv("SQL_USER")
    password = os.getenv("SQL_PASSWORD")

    if user and password:
        conn_str = (
            f"DRIVER={{{driver}}};"
            f"SERVER={server},{port};"
            f"DATABASE={database};"
            f"UID={user};"
            f"PWD={password};"
            "Encrypt=yes;TrustServerCertificate=yes;"
        )
    else:
        conn_str = (
            f"DRIVER={{{driver}}};"
            f"SERVER={server},{port};"
            f"DATABASE={database};"
            "Trusted_Connection=yes;Encrypt=yes;TrustServerCertificate=yes;"
        )

    return create_engine(f"mssql+pyodbc:///?odbc_connect={quote_plus(conn_str)}", fast_executemany=True)


def get_already_ingested_files(engine) -> set[str]:
    query = text("SELECT DISTINCT source_file FROM dbo.stg_products WHERE source_file IS NOT NULL")
    with engine.connect() as conn:
        rows = conn.execute(query).fetchall()
    return {row[0] for row in rows}


def get_next_patch_file(batch_dir: Path, ingested_files: set[str]) -> Path | None:
    if not batch_dir.exists():
        raise FileNotFoundError(f"Batch directory not found: {batch_dir}")

    # Sorted chronologically because filenames follow bird_food_SYNTHETIC_YYYY_MM_DD.csv
    all_files = sorted(batch_dir.glob("bird_food_SYNTHETIC_*.csv"))
    for file_path in all_files:
        if file_path.name not in ingested_files:
            return file_path
    return None


def main():
    engine = get_engine()
    ingested_files = get_already_ingested_files(engine)
    next_file = get_next_patch_file(BATCH_DIR, ingested_files)

    if next_file is None:
        print("NO_NEW_PATCHES: All batch_weeks files have already been ingested.")
        sys.exit(0)

    print(f"Processing next weekly patch: {next_file.name}")
    df = pd.read_csv(next_file, dtype=str)

    # Normalize column variations if any exist
    rename_map = {"salePrice": "price", "inStock": "availability"}
    df = df.rename(columns={k: v for k, v in rename_map.items() if k in df.columns})

    # Attach exact filename as source_file for composite key (ASIN + scrapedDate + source_file)
    df["source_file"] = next_file.name

    # Default is_synthetic to 'True' for synthetic batch files if missing
    if "is_synthetic" not in df.columns:
        df["is_synthetic"] = "True"

    # Ensure all target columns exist in exact order
    for col in TARGET_COLUMNS:
        if col not in df.columns:
            df[col] = None
    df = df[TARGET_COLUMNS]

    # APPEND mode (never TRUNCATE) to preserve historical weekly patches
    df.to_sql("stg_products", con=engine, schema="dbo", if_exists="append", index=False, chunksize=500)
    print(f"SUCCESS: Appended {len(df)} rows from {next_file.name} into dbo.stg_products.")


if __name__ == "__main__":
    main()










#--------------------------------Initial Only
# import glob
# import os
# import re
# import urllib.parse

# import pandas as pd
# from dotenv import load_dotenv
# from sqlalchemy import create_engine, text

# load_dotenv()

# BASE_DIR = os.path.dirname(os.path.abspath(__file__))
# FOLDER = os.getenv("DATA_FOLDER", os.path.join(BASE_DIR, "data", "raw"))
# SQL_DRIVER = os.getenv("SQL_DRIVER", "ODBC Driver 17 for SQL Server")
# SQL_SERVER = os.getenv("SQL_SERVER", "localhost")
# SQL_DATABASE = os.getenv("SQL_DATABASE", "PriceDWH")
# SQL_USER = os.getenv("SQL_USER", "")
# SQL_PASSWORD = os.getenv("SQL_PASSWORD", "")

# if SQL_USER and SQL_PASSWORD:
#     # SQL Authentication (for Docker / Linux Airflow later)
#     conn = (
#         f"DRIVER={{{SQL_DRIVER}}};SERVER={SQL_SERVER};DATABASE={SQL_DATABASE};"
#         f"UID={SQL_USER};PWD={SQL_PASSWORD};Encrypt=yes;TrustServerCertificate=yes;"
#     )
# else:
#     # Windows Authentication (for local Windows run now)
#     conn = (
#         f"DRIVER={{{SQL_DRIVER}}};SERVER={SQL_SERVER};DATABASE={SQL_DATABASE};"
#         "Trusted_Connection=yes;TrustServerCertificate=yes;"
#     )

# engine = create_engine("mssql+pyodbc:///?odbc_connect=" + urllib.parse.quote_plus(conn))

# RENAME = {
#     "salePrice": "price",
#     "rating": "ratingValue",
#     "listedPrice": "regularPrice",
#     "scrapedDate": "dateDownloaded",
#     "sellerName": "seller_name",
#     "inStock": "availability",
#     "imageUrls": "images",
#     "descriptionRaw": "descriptionHtml",
# }


# def run_ingest() -> None:
#     files = sorted(glob.glob(os.path.join(FOLDER, "**", "*bird_food*.csv"), recursive=True))
#     if not files:
#         raise FileNotFoundError(f"No *bird_food*.csv files found under: {FOLDER}")

#     with engine.begin() as c:
#         cols = [
#             r[0]
#             for r in c.execute(
#                 text(
#                     "select column_name from information_schema.columns "
#                     "where table_schema='dbo' and table_name='stg_products'"
#                 )
#             )
#         ]
#         if not cols:
#             raise RuntimeError("Table dbo.stg_products does not exist in PriceDWH.")
#         c.execute(text("truncate table dbo.stg_products"))

#     total_rows = 0
#     for f in files:
#         df = pd.read_csv(f, dtype=str)
#         df = df.rename(columns=RENAME)
#         match = re.search(r"\d{4}_\d{2}_\d{2}", os.path.basename(f))
#         df["source_file"] = match.group(0) if match else os.path.basename(f)
#         df = df[[x for x in df.columns if x in cols]]
#         df.to_sql("stg_products", engine, schema="dbo", if_exists="append", index=False, chunksize=200)
#         total_rows += len(df)
#         print(f"Loaded {os.path.basename(f)} -> {len(df)} rows")

#     print(f"Total rows loaded into dbo.stg_products: {total_rows}")


# if __name__ == "__main__":
#     run_ingest()