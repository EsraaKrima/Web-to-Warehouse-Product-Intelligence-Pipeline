import glob, os, re, urllib.parse
import pandas as pd
from sqlalchemy import create_engine, text

FOLDER = r"G:\UserData\Desktop\PriceETL"  

conn = ("DRIVER={ODBC Driver 17 for SQL Server};SERVER=HENDSAAD\\SQLSERVER;"
        "DATABASE=PriceDWH;Trusted_Connection=yes;TrustServerCertificate=yes")
engine = create_engine("mssql+pyodbc:///?odbc_connect=" + urllib.parse.quote_plus(conn))


RENAME = {"salePrice": "price", "rating": "ratingValue", "listedPrice": "regularPrice",
          "scrapedDate": "dateDownloaded", "sellerName": "seller_name",
          "inStock": "availability", "imageUrls": "images", "descriptionRaw": "descriptionHtml"}

with engine.begin() as c:
    cols = [r[0] for r in c.execute(text(
        "select column_name from information_schema.columns "
        "where table_schema='dbo' and table_name='stg_products'"))]
    c.execute(text("truncate table dbo.stg_products"))

files = sorted(glob.glob(os.path.join(FOLDER, "**", "*bird_food*.csv"), recursive=True))
for f in files:
    df = pd.read_csv(f, dtype=str)
    df = df.rename(columns=RENAME)
    df["source_file"] = re.search(r"\d{4}_\d{2}_\d{2}", os.path.basename(f)).group(0)
    df = df[[x for x in df.columns if x in cols]]
    df.to_sql("stg_products", engine, schema="dbo", if_exists="append", index=False, chunksize=200)
    print(f, len(df))