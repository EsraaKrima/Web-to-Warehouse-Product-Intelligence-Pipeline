import json
import os

import pyodbc
from confluent_kafka import Consumer, KafkaError


# Kafka configuration
KAFKA_CONFIG = {
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
    "group.id": os.getenv("KAFKA_GROUP_ID", "price-sql-consumer-validation-20261207"),
    "auto.offset.reset": os.getenv("KAFKA_AUTO_OFFSET_RESET", "latest"),
    "enable.auto.commit": False,
}


def build_sql_connection_string() -> str:
    driver = os.getenv("SQL_DRIVER", "ODBC Driver 18 for SQL Server")
    server = os.getenv("SQL_SERVER", "localhost")
    port = os.getenv("SQL_PORT", "1433")
    database = os.getenv("SQL_DATABASE", "PriceDWH")
    user = os.getenv("SQL_USER")
    password = os.getenv("SQL_PASSWORD")

    if user and password:
        auth_part = f"UID={user};PWD={password};"
    else:
        auth_part = "Trusted_Connection=yes;"

    return (
        f"DRIVER={{{driver}}};"
        f"SERVER={server},{port};"
        f"DATABASE={database};"
        f"{auth_part}"
        f"Encrypt=yes;"
        f"TrustServerCertificate=yes;"
    )


SQL_CONNECTION = build_sql_connection_string()


# Insert only if price_key does not already exist
INSERT_SQL = """
INSERT INTO dbo.stg_products (
    price_key,
    source_file,
    url,
    name,
    brandName,
    price,
    regularPrice,
    ratingValue,
    reviewCount,
    seller_name,
    dateDownloaded,
    availability,
    asin,
    snapshot_date,
    is_synthetic
)
SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
WHERE NOT EXISTS (
    SELECT 1
    FROM dbo.stg_products
    WHERE price_key = ?
);
"""


def normalize_is_synthetic(value):
    if value is None:
        return 0
    return 1 if str(value).strip().lower() in ("true", "1") else 0


def main():
    conn = None
    cursor = None
    consumer = None

    inserted_count = 0
    duplicate_count = 0
    error_count = 0
    processed_count = 0

    try:
        conn = pyodbc.connect(SQL_CONNECTION)
        cursor = conn.cursor()
        print("Connected to SQL Server: PriceDWH")

        consumer = Consumer(KAFKA_CONFIG)
        topic = os.getenv("KAFKA_TOPIC", "price_updates")
        consumer.subscribe([topic])

        print("Consumer started.")
        print("Processing messages individually.")
        print(f"Waiting for messages from {topic}...\n")

        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print("[KAFKA ERROR]", msg.error())
                continue

            try:
                record = json.loads(msg.value().decode("utf-8"))

                price_key = record.get("price_key")
                asin = record.get("asin")

                if not price_key or not asin:
                    raise ValueError("Message is missing price_key or ASIN")

                values = (
                    price_key,
                    record.get("source_file"),
                    record.get("url"),
                    record.get("name"),
                    record.get("brandName"),
                    record.get("price"),
                    record.get("regularPrice"),
                    record.get("ratingValue"),
                    record.get("reviewCount"),
                    record.get("seller_name"),
                    record.get("dateDownloaded"),
                    record.get("availability"),
                    asin,
                    record.get("snapshot_date"),
                    normalize_is_synthetic(record.get("is_synthetic")),
                    price_key,
                )

                cursor.execute(INSERT_SQL, values)
                inserted = cursor.rowcount > 0

                conn.commit()
                consumer.commit(message=msg, asynchronous=False)

                processed_count += 1
                if inserted:
                    inserted_count += 1
                    status = "INSERTED"
                else:
                    duplicate_count += 1
                    status = "DUPLICATE"

                print(f"[{status}] {price_key}")

            except Exception as e:
                conn.rollback()
                error_count += 1

                print("\n[PROCESSING ERROR]", e)
                print(f"Failed message offset: {msg.offset()}")
                print("Kafka offset was not committed.")
                print("Stopping consumer for investigation.")
                break

    except KeyboardInterrupt:
        print("\nStopping consumer...")

    except Exception as e:
        print("\nConsumer startup/runtime error:", e)

    finally:
        if consumer is not None:
            consumer.close()
        if cursor is not None:
            cursor.close()
        if conn is not None:
            conn.close()

        print("\n========== CONSUMER SUMMARY ==========")
        print(f"Processed: {processed_count}")
        print(f"Inserted: {inserted_count}")
        print(f"Duplicates: {duplicate_count}")
        print(f"Errors: {error_count}")
        print("Consumer stopped.")


if __name__ == "__main__":
    main()