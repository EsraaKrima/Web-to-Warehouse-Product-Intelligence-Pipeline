# Azure Cloud – Bird Food Data Warehouse

## 1. Project Overview

This project implements a cloud-based Data Warehouse solution using Microsoft Fabric and Azure cloud technologies to process, transform, and analyze bird food product data.

The solution integrates original product datasets with 40 weekly synthetic CSV files to demonstrate batch-based ingestion, incremental data processing, data quality validation, dimensional modeling, and analytical reporting.

The architecture follows the Medallion Architecture, organizing data into Bronze, Silver, and Gold layers.

## 2. Project Objectives

- Build a structured cloud-based Data Warehouse.
- Ingest and preserve original source datasets.
- Support incremental ingestion of weekly synthetic data.
- Prevent duplicate loading during pipeline reruns.
- Apply data cleansing and standardization.
- Implement dimensional modeling using fact and dimension tables.
- Validate data integrity and referential consistency.
- Prepare analytical data for reporting and business intelligence.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Microsoft Fabric | Cloud data engineering platform |
| Fabric Lakehouse | Data storage |
| Dataflow Gen2 | Low-code data transformation |
| Fabric Notebooks | Batch processing and automation logic |
| Fabric Data Pipelines | Workflow orchestration |
| SQL | Data validation and querying |
| Python / PySpark | Data processing and automation |

## 4. Architecture – Medallion Layers

### 4.1 Bronze Layer – Raw Data Ingestion

The Bronze layer stores ingested source data while preserving the original data structure and source information.

Two separate Bronze datasets are maintained:

**Original Bronze**
- Ingests three original product CSV datasets.
- Combines the original datasets into `bronze_bird_food_ALL`.
- Preserves the original source data separately from synthetic records.

**Synthetic Bronze**
- Handles 40 weekly synthetic CSV files.
- Uses batch-based ingestion.
- Processes six files per batch, with four files in the final batch.
- Combines each batch into a staging CSV.
- Loads staged data into a dedicated synthetic Bronze table.
- Uses append loading while maintaining source-file lineage.

### 4.2 Silver Layer – Data Cleansing and Transformation

The Silver layer transforms raw data into standardized and structured datasets.

Main transformations include:
- Data type standardization.
- Handling missing and invalid values.
- Data cleansing and filtering.
- Duplicate business key validation.
- Source-file lineage preservation.
- Separation of product, price, seller, and date information.
- Incremental processing to avoid unnecessary reprocessing of existing records.

Main Silver tables:
- `silver_product`
- `silver_price`
- `silver_seller`
- `silver_date`

### 4.3 Gold Layer – Dimensional Modeling

The Gold layer prepares analytical datasets using a dimensional model.

**Dimension tables:**
- `dim_product`
- `dim_seller`
- `dim_date`

**Fact table:**
- `Fact_price_NEW`

The fact table integrates price-related transactional data with product, seller, and date dimensions using surrogate keys.

This structure supports analytical queries and product price trend analysis.

## 5. Incremental Data Ingestion

The synthetic ingestion process is designed around 40 weekly CSV files.

The process includes:

1. Identify files that have not been loaded.
2. Select pending files for batch processing.
3. Combine selected files into one staging CSV per batch.
4. Load staged data into the synthetic Bronze table.
5. Validate loaded row counts.
6. Check for duplicate business keys.
7. Update load control records only after successful validation.

The load control mechanism tracks:
- `file_name`
- `snapshot_date`
- `status`
- `rows_loaded`
- `loaded_at`
- `error_message`

The expected control statuses are `Pending` and `Loaded`.

This approach supports controlled incremental ingestion and helps prevent duplicate loading during reruns.

## 6. Data Quality and Validation

Data quality checks are applied throughout the processing workflow.

Examples include:
- Row count validation.
- Duplicate business key checks.
- Null key validation.
- Referential integrity checks.
- Orphan dimension key checks.
- Negative price checks.
- Rating range validation.
- Negative review count checks.

The Gold Fact validation confirmed:
- 76,564 total fact rows.
- 76,564 distinct fact IDs.
- No null fact IDs or dimension keys.
- No orphan dimension keys.
- No negative prices.
- No invalid ratings.
- No negative review counts.

## 7. Data Warehouse Results

The final recorded table counts are:

| Table | Rows |
|---|---:|
| bronze_bird_food_ALL | 4,405 |
| bronze_bird_food_SYNTHETIC | 72,702 |
| silver_price | 76,564 |
| dim_product | 2,112 |
| dim_seller | 264 |
| dim_date | 43 |
| Fact_price_NEW | 76,564 |

The load control process tracks the original 40 synthetic files individually.

Note: Bronze and Silver counts are not identical because Silver transformations include filtering and data quality rules. Exact row-level reconciliation should be documented alongside the final validation evidence.

## 8. Orchestration and Automation

The project uses Microsoft Fabric Data Pipelines to orchestrate processing activities.

The Silver incremental pipeline is named:

`PL_silver_incremental_load`

Its workflow includes:
- Silver incremental processing.
- Gold dimension processing.
- Gold fact processing.
- Failure notification configuration.

Notebooks support batch selection, staging, load control, and validation where required.

The project is designed to support repeatable incremental execution. A recurring schedule should only be considered configured when it has been explicitly enabled and verified in Fabric.

## 9. Future Improvements

- Configure and verify scheduled pipeline execution.
- Complete end-to-end automated batch orchestration.
- Improve monitoring and failure recovery.
- Add documented Bronze-to-Silver row reconciliation.
- Connect the Gold model to Power BI dashboards.

## 10. Conclusion

This project demonstrates an end-to-end cloud Data Engineering workflow, from raw data ingestion to analytical Data Warehouse modeling.

It combines low-code transformations, notebook-based processing, incremental loading, data quality controls, and pipeline orchestration to create a structured and repeatable analytical data solution.
