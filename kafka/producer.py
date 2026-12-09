
import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from confluent_kafka import Producer
from dotenv import load_dotenv


# =====================================================
# 1. Load environment variables
# =====================================================

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")


# =====================================================
# 2. Configuration
# =====================================================

DATA_DIR = Path(__file__).parent / "data" / "stream_weeks"

TOPIC = "price_updates"
RATE = 300
EXPECTED_FILES = 12

# Supported modes: local, cloud, both
KAFKA_MODE = os.getenv("KAFKA_MODE", "local").lower()

if KAFKA_MODE not in ("local", "cloud", "both"):
    raise ValueError(
        "KAFKA_MODE must be local, cloud, or both"
    )


# =====================================================
# 3. Producer configurations
# =====================================================

producers = {}

results = {
    "processed": 0,
    "skipped": 0,
    "local": {"delivered": 0, "failed": 0},
    "cloud": {"delivered": 0, "failed": 0}
}


def delivery_report(target):
    def callback(error, message):
        if error:
            results[target]["failed"] += 1
            print(f"[{target.upper()} FAILED] {error}")
        else:
            results[target]["delivered"] += 1

    return callback


def create_producers():

    # Local Kafka
    if KAFKA_MODE in ("local", "both"):

        producers["local"] = Producer({
            "bootstrap.servers": "localhost:9092",
            "acks": "all",
            "enable.idempotence": True
        })

    # Confluent Cloud
    if KAFKA_MODE in ("cloud", "both"):

        cloud_bootstrap = os.getenv(
            "CONFLUENT_BOOTSTRAP_SERVERS"
        )
        cloud_api_key = os.getenv("CONFLUENT_API_KEY")
        cloud_api_secret = os.getenv("CONFLUENT_API_SECRET")

        missing = [
            name
            for name, value in {
                "CONFLUENT_BOOTSTRAP_SERVERS": cloud_bootstrap,
                "CONFLUENT_API_KEY": cloud_api_key,
                "CONFLUENT_API_SECRET": cloud_api_secret
            }.items()
            if not value
        ]

        if missing:
            raise ValueError(
                "Missing Confluent Cloud settings: "
                + ", ".join(missing)
            )

        producers["cloud"] = Producer({
            "bootstrap.servers": cloud_bootstrap,
            "security.protocol": "SASL_SSL",
            "sasl.mechanisms": "PLAIN",
            "sasl.username": cloud_api_key,
            "sasl.password": cloud_api_secret,
            "acks": "all",
            "enable.idempotence": True
        })


create_producers()


# =====================================================
# 4. Read CSV files
# =====================================================

files = sorted(DATA_DIR.glob("*.csv"))

if len(files) != EXPECTED_FILES:
    raise ValueError(
        f"Expected {EXPECTED_FILES} CSV files, found {len(files)}"
    )


# =====================================================
# 5. Build unique price key
# =====================================================

def build_price_key(record, source_file):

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


# =====================================================
# 6. Publish one event to one destination
# =====================================================

def publish_event(target, message_value, message_key):

    producer = producers[target]

    while True:
        try:
            producer.produce(
                topic=TOPIC,
                key=message_key,
                value=message_value,
                callback=delivery_report(target)
            )
            break

        except BufferError:
            # Process callbacks and free queue space
            for active_producer in producers.values():
                active_producer.poll(0.1)

    producer.poll(0)


# =====================================================
# 7. Start streaming
# =====================================================

print("\n========== STREAMING CONFIGURATION ==========")
print(f"Mode: {KAFKA_MODE}")
print(f"Files: {len(files)}")
print(f"Topic: {TOPIC}")
print(f"Target rate: {RATE} events/second")
print(f"Destinations: {', '.join(producers.keys())}")

interval = 1 / RATE
start_time = time.monotonic()
total_sent = 0


try:

    for file_index, file in enumerate(files):

        week_no = 41 + file_index

        print(f"\nWeek {week_no}: {file.name}")

        df = pd.read_csv(file)

        # All streaming records are synthetic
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

            record["produced_at"] = datetime.now(
                timezone.utc
            ).isoformat()

            message_value = json.dumps(
                record,
                ensure_ascii=False,
                default=str
            )

            # Keep ASIN as Kafka message key.
            # This groups events for the same product
            # in the same partition.
            message_key = str(record["asin"])

            # Send the SAME event to each selected destination
            for target in producers:

                publish_event(
                    target,
                    message_value,
                    message_key
                )

            # Poll all producers
            for producer in producers.values():
                producer.poll(0)

            total_sent += 1
            week_sent += 1
            results["processed"] += 1

            # Rate limit: 300 events/second
            # In "both" mode, each event goes to both destinations.
            target_time = start_time + total_sent * interval
            remaining = target_time - time.monotonic()

            if remaining > 0:
                time.sleep(remaining)

        print(
            f"Week {week_no}: queued={week_sent}, "
            f"skipped={week_skipped}"
        )


    # =================================================
    # 8. Flush all destinations
    # =================================================

    print("\nWaiting for delivery confirmations...")

    remaining_messages = {}

    for target, producer in producers.items():

        print(f"Flushing {target.upper()} producer...")

        remaining_messages[target] = producer.flush(120)


    # =================================================
    # 9. Final summary
    # =================================================

    print("\n========== PUBLISHING SUMMARY ==========")

    print(f"Processed events: {results['processed']}")
    print(f"Skipped records: {results['skipped']}")

    for target in producers:

        print(f"\n{target.upper()} Kafka:")
        print(f"Delivered: {results[target]['delivered']}")
        print(f"Failed: {results[target]['failed']}")
        print(
            f"Messages still queued: "
            f"{remaining_messages[target]}"
        )

    all_successful = all(
        results[target]["failed"] == 0
        and remaining_messages[target] == 0
        and results[target]["delivered"] == results["processed"]
        for target in producers
    )

    if all_successful:
        print("\nAll events delivered successfully.")
    else:
        print("\nWARNING: Some events were not delivered successfully.")


except KeyboardInterrupt:

    print("\nProducer interrupted. Flushing pending messages...")

    for target, producer in producers.items():

        remaining = producer.flush(120)

        print(
            f"{target.upper()}: "
            f"{remaining} messages still queued"
        )

