import glob
import os
import re
import urllib.parse

import pandas as pd
from dotenv import load_dotenv
from sqlalchemy import create_engine, text

load_dotenv()

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
FOLDER = os.getenv("DATA_FOLDER", os.path.join(BASE_DIR, "data", "raw"))
SQL_DRIVER = os.getenv("SQL_DRIVER", "ODBC Driver 17 for SQL Server")
SQL_SERVER = os.getenv("SQL_SERVER", "localhost")
SQL_DATABASE = os.getenv("SQL_DATABASE", "PriceDWH")
SQL_USER = os.getenv("SQL_USER", "")
SQL_PASSWORD = os.getenv("SQL_PASSWORD", "")

if SQL_USER and SQL_PASSWORD:
    # SQL Authentication (for Docker / Linux Airflow later)
    conn = (
        f"DRIVER={{{SQL_DRIVER}}};SERVER={SQL_SERVER};DATABASE={SQL_DATABASE};"
        f"UID={SQL_USER};PWD={SQL_PASSWORD};Encrypt=yes;TrustServerCertificate=yes;"
    )
else:
    # Windows Authentication (for local Windows run now)
    conn = (
        f"DRIVER={{{SQL_DRIVER}}};SERVER={SQL_SERVER};DATABASE={SQL_DATABASE};"
        "Trusted_Connection=yes;TrustServerCertificate=yes;"
    )

engine = create_engine("mssql+pyodbc:///?odbc_connect=" + urllib.parse.quote_plus(conn))

RENAME = {
    "salePrice": "price",
    "rating": "ratingValue",
    "listedPrice": "regularPrice",
    "scrapedDate": "dateDownloaded",
    "sellerName": "seller_name",
    "inStock": "availability",
    "imageUrls": "images",
    "descriptionRaw": "descriptionHtml",
}


def run_ingest() -> None:
    files = sorted(glob.glob(os.path.join(FOLDER, "**", "*bird_food*.csv"), recursive=True))
    if not files:
        raise FileNotFoundError(f"No *bird_food*.csv files found under: {FOLDER}")

    with engine.begin() as c:
        cols = [
            r[0]
            for r in c.execute(
                text(
                    "select column_name from information_schema.columns "
                    "where table_schema='dbo' and table_name='stg_products'"
                )
            )
        ]
        if not cols:
            raise RuntimeError("Table dbo.stg_products does not exist in PriceDWH.")
        c.execute(text("truncate table dbo.stg_products"))

    total_rows = 0
    for f in files:
        df = pd.read_csv(f, dtype=str)
        df = df.rename(columns=RENAME)
        match = re.search(r"\d{4}_\d{2}_\d{2}", os.path.basename(f))
        df["source_file"] = match.group(0) if match else os.path.basename(f)
        df = df[[x for x in df.columns if x in cols]]
        df.to_sql("stg_products", engine, schema="dbo", if_exists="append", index=False, chunksize=200)
        total_rows += len(df)
        print(f"Loaded {os.path.basename(f)} -> {len(df)} rows")

    print(f"Total rows loaded into dbo.stg_products: {total_rows}")


if __name__ == "__main__":
    run_ingest()