import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from confluent_kafka import Producer


# Configuration
DATA_DIR = Path(os.getenv("STREAM_DATA_DIR", Path(__file__).parent / "data" / "stream_weeks"))
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "price_updates")
RATE = int(os.getenv("PRODUCE_RATE", "300"))
EXPECTED_FILES = int(os.getenv("EXPECTED_STREAM_FILES", "12"))

producer = Producer({
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "acks": "all",
    "enable.idempotence": True,
})

files = sorted(DATA_DIR.glob("*.csv"))

if len(files) != EXPECTED_FILES:
    raise ValueError(
        f"Expected {EXPECTED_FILES} CSV files in {DATA_DIR}, found {len(files)}"
    )


results = {
    "processed": 0,
    "delivered": 0,
    "failed": 0,
    "skipped": 0,
}


def delivery_report(error, message):
    if error:
        results["failed"] += 1
        print(f"Delivery failed: {error}")
    else:
        results["delivered"] += 1


def build_price_key(record, source_file):
    """
    Match the dbt key:
    ASIN|YYYYMMDD|source_file

    SQL uses dateDownloaded converted to datetimeoffset,
    then casts it to date.
    """
    asin = record.get("asin")
    date_downloaded = record.get("dateDownloaded")

    if not asin or not date_downloaded:
        return None

    try:
        observation_date = pd.Timestamp(date_downloaded)
        if pd.isna(observation_date):
            return None
        date_part = observation_date.strftime("%Y%m%d")
    except (ValueError, TypeError, OverflowError):
        return None

    return f"{asin}|{date_part}|{source_file}"


print(f"Starting streaming simulation: {len(files)} files")
print(f"Publishing rate: {RATE} messages/second")
print(f"Kafka topic: {TOPIC}")

interval = 1 / RATE
start_time = time.monotonic()
total_sent = 0

try:
    for file_index, file in enumerate(files):
        week_no = 41 + file_index

        print(f"\nWeek {week_no}: {file.name}")

        df = pd.read_csv(file)

        # Normalize is_synthetic flag (default to 1 if missing in a stream file)
        if "is_synthetic" not in df.columns:
            df["is_synthetic"] = 1
        else:
            df["is_synthetic"] = (
                df["is_synthetic"]
                .fillna(False)
                .astype(int)
            )

        df["source_file"] = file.name

        records = (
            df.astype(object)
            .where(pd.notna(df), None)
            .to_dict(orient="records")
        )

        week_sent = 0
        week_skipped = 0

        for record in records:
            price_key = build_price_key(record, file.name)

            if not price_key:
                results["skipped"] += 1
                week_skipped += 1
                print(
                    "Skipped record: missing or invalid "
                    "ASIN/dateDownloaded"
                )
                continue

            record["price_key"] = price_key
            record["produced_at"] = datetime.now(timezone.utc).isoformat()

            message_value = json.dumps(
                record,
                ensure_ascii=False,
                default=str,
            )

            while True:
                try:
                    producer.produce(
                        topic=TOPIC,
                        key=str(record["asin"]),
                        value=message_value,
                        callback=delivery_report,
                    )
                    break
                except BufferError:
                    producer.poll(0.1)

            producer.poll(0)

            total_sent += 1
            week_sent += 1
            results["processed"] += 1

            target_time = start_time + total_sent * interval
            remaining = target_time - time.monotonic()

            if remaining > 0:
                time.sleep(remaining)

        print(
            f"Week {week_no}: queued={week_sent}, "
            f"skipped={week_skipped}"
        )

    print("\nWaiting for Kafka delivery confirmations...")

    remaining = producer.flush(120)

    print("\n========== PUBLISHING SUMMARY ==========")
    print(f"Processed: {results['processed']}")
    print(f"Successfully delivered: {results['delivered']}")
    print(f"Failed deliveries: {results['failed']}")
    print(f"Skipped records: {results['skipped']}")
    print(f"Messages still queued: {remaining}")

    if results["failed"] > 0 or remaining > 0:
        print("\nWARNING: Not all messages were delivered successfully.")
    else:
        print("\nAll queued messages were delivered successfully.")

except KeyboardInterrupt:
    print("\nProducer interrupted. Flushing pending messages...")
    remaining = producer.flush(120)
    print(f"Messages still queued: {remaining}")