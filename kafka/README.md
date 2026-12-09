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

### dbt Database Connection Configuration

Before running dbt commands, configure your local database connection in `pricedwh/profiles.yml`.

- Update the `dev` target according to your local SQL Server setup.
- Update the `docker` target if you are running the project through Docker.
- Each team member should configure the connection settings according to their own environment.
- Database credentials should be provided through environment variables, not hardcoded in the profile file.

The `profiles.yml` file is shared as a template, so make sure your local settings are correct before running dbt commands.

Run the following command from the `pricedwh` directory to verify your connection:

```bash
dbt debug --target dev
```

$env:SQL_SERVER = "localhost"
$env:SQL_PORT = "1433"
$env:SQL_DATABASE = "PriceDWH"
$env:SQL_DRIVER = "ODBC Driver 17 for SQL Server"

cd .\pricedwh
dbt compile --target dev
cd ..


##### Cloud Kafka Streaming (Confluent Cloud + Microsoft Fabric)

1. Architecture

The cloud streaming pipeline extends the project using Confluent Cloud and Microsoft Fabric.

The architecture works as follows:

Python Cloud Producer publishes product price updates to Confluent Cloud.

Messages are sent to the price_updates topic.

Microsoft Fabric Eventstream connects to the Confluent Cloud Kafka topic.

Eventstream receives the streaming messages and routes them to a Microsoft Fabric Lakehouse.

The incoming data is organized into the Bronze layer.

Dataflow Gen2 processes and transforms the data into Silver tables.

Additional Dataflow Gen2 transformations create the Gold analytical tables.

Microsoft Fabric Data Pipeline orchestrates the data processing workflow.

Cloud Architecture Components


Message Producer: Python ,Publishes product price updates

Cloud Message Broker: Confluent Cloud ,Manages Kafka topics and messages

Streaming Integration: Microsoft Fabric Eventstream, Connects Kafka streaming to Fabric

Storage: Microsoft Fabric Lakehouse, Stores incoming streaming data

Bronze Layer: Dataflow Gen2, Initial staging and ingestion

Silver Layer: Dataflow Gen2, Data cleaning and transformation

Gold Layer: Dataflow Gen2, Analytical dimensions and fact tables

Orchestration: Microsoft Fabric Pipeline, Coordinates data processing

Dataflow:

staging_bronze.pq

Silver Layer

The Silver layer transforms and organizes the staged data into structured tables.

Dataflows:

date.pq

seller.pq

product.pq

price.pq

price1.pq

The transformations organize the incoming product and price information into separate datasets for analytical processing.

Gold Layer

The Gold layer contains the final analytical tables and is organized into two groups.

Gold Dimensions

Dataflows:

dim_date.pq

dim_product.pq

dim_seller.pq

fact_price1.pq

Gold Fact Processing

Dataflows:

merge1.pq

merge2.pq

fact_price.pq

These transformations combine the required datasets and prepare the final analytical fact table.

Pipeline Orchestration

Microsoft Fabric Data Pipeline coordinates the execution of the Bronze, Silver, and Gold processing stages.

The pipeline organizes the dependencies between Dataflow Gen2 activities to support the end-to-end cloud data processing workflow.


2. Security and Configuration

Confluent Cloud API keys and secrets must not be committed to Git.

Use environment variables or local environment configuration for sensitive connection settings.

Do not upload .env files containing actual credentials.

Use .env.example to document the required configuration variables without exposing secret values.

Each user should configure their own Confluent Cloud and Microsoft Fabric connections.

3. Technologies Used

Python, Apache Kafka, Docker Desktop, Cloud Kafka Platform: Confluent Cloud

Microsoft Fabric Eventstream, Microsoft Fabric Lakehouse

Power Query (M), Dataflow Gen2

Data Orchestration:Microsoft Fabric Data Pipeline

Local Data Warehouse: Microsoft SQL Server

dbt

4. Project Results

The project demonstrates two independent Kafka streaming implementations within one product intelligence pipeline.

Local Environment

Weekly CSV ingestion through Python Producer.

Individual Kafka message processing.

Local SQL Server integration.

Duplicate detection using price_key.

dbt-based data transformations.

Cloud Environment

Cloud-based Kafka message ingestion using Confluent Cloud.

Real-time streaming integration through Microsoft Fabric Eventstream.

Lakehouse-based data storage.

Medallion architecture implementation using Bronze, Silver, and Gold layers.

Analytical dimension and fact table preparation.

Workflow orchestration using Microsoft Fabric Data Pipeline.

5. Notes

Local Kafka and Confluent Cloud are separate streaming environments.

Both environments use the price_updates topic.

The local environment uses SQL Server as its ingestion destination.

The cloud environment uses Microsoft Fabric Lakehouse as its streaming destination.

Data transformation and orchestration are handled independently in each environment.

The cloud Dataflow .pq files are provided as Power Query M source documentation.

Fabric workspace resources and Confluent Cloud resources must be configured separately by anyone reproducing the project.

6. Architecture

![Project Architecture](docs/architecture/architecture.png)