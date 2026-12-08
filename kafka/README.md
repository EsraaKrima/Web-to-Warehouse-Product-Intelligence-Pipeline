# Kafka Streaming Module

Local Kafka streaming integration for the Web-to-Warehouse Product Intelligence Pipeline.

## Architecture

The local streaming pipeline works as follows:

1. Python Producer reads the weekly CSV files.
2. Each CSV record is published as an individual Kafka message.
3. Messages are sent to the `price_updates` topic.
4. Python Consumer receives and processes messages individually.
5. Each record is inserted into SQL Server `PriceDWH.dbo.stg_products`.
6. Duplicate records are detected using `price_key`.

The Producer targets 300 messages per second.

## Project Structure

```text
kafka/
├── data/
│   └── stream_weeks/
├── producer.py
├── consumer.py
├── docker-compose.kafka.yml
└── README.md
```

The CSV dataset is not included in Git. Obtain the 12 weekly CSV files separately and place them in `kafka/data/stream_weeks/`.

## Requirements

- Python 3.11
- Docker Desktop
- SQL Server
- Microsoft ODBC Driver 18 for SQL Server
- Python packages from the root `requirements.txt`

## 1. Install Python Dependencies

Run from the project root:

```powershell
python -m pip install -r requirements.txt
```

## 2. Prepare SQL Server

Open SQL Server Management Studio (SSMS).

1. Connect to your local SQL Server instance.
2. Open `sql/kafka_setup.sql`.
3. Execute the script.

This creates the `PriceDWH` database and the `dbo.stg_products` table if they do not already exist.

The Consumer currently uses Windows Authentication and expects SQL Server at `localhost,1433`.

If your SQL Server uses another server name or port, update `SQL_CONNECTION` in `kafka/consumer.py`.

## 3. Prepare the CSV Dataset

Place all 12 weekly CSV files inside:

`kafka/data/stream_weeks/`

The Producer expects 12 CSV files in this directory.

## 4. Start Docker Desktop and Kafka

If another Kafka container is already using port 9092, stop it before starting this setup.

For example, if the existing container is named `local-kafka`:

```powershell
docker stop local-kafka
```

Start Kafka from the project root:

```powershell
docker compose -f kafka/docker-compose.kafka.yml up -d
```

Check the container:

```powershell
docker ps
```

## 5. Start the Consumer

Open Terminal 1 from the project root:

```powershell
python .\kafka\consumer.py
```

Wait until the Consumer displays:

`Waiting for messages from price_updates...`

## 6. Start the Producer

Open Terminal 2 from the project root:

```powershell
python .\kafka\producer.py
```

The Producer sends individual messages to Kafka at a target rate of 300 messages per second.

Keep the Consumer running while the Producer publishes the records.

## 7. Verify the SQL Data

Run this query in SSMS:

```sql
USE PriceDWH;

SELECT
    COUNT(*) AS total_rows,
    COUNT(price_key) AS rows_with_price_key,
    COUNT(DISTINCT price_key) AS unique_price_keys,
    SUM(CASE WHEN is_synthetic = 1 THEN 1 ELSE 0 END) AS synthetic_rows
FROM dbo.stg_products;
```

## 8. Stop Kafka

```powershell
docker compose -f kafka/docker-compose.kafka.yml down
```

The Docker volume preserves Kafka data between normal container shutdowns.

To delete the Kafka volume and its stored data, use `down -v` only when you intentionally want a clean Kafka environment.
