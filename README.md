# Azure Data Engineering — E-commerce Medallion Pipeline

An end-to-end Data Engineering project built with **Azure Data Factory, Azure Data Lake Storage Gen2, Azure Databricks, PySpark, and Delta Lake**.

The project implements an incremental ETL pipeline using the Medallion Architecture (Bronze, Silver, Gold), with data quality validation, audit logging, and automated orchestration.


## Architecture

```mermaid
flowchart TD
    A["Source Data"] --> B["Azure Data Factory"]
    B --> C["ADLS Gen2 - Bronze"]
    C --> D["Azure Databricks Job"]
    D --> E["Silver Layer"]
    E --> F["Data Quality Validation"]
    F --> G["Gold Layer"]
    G --> H["Gold Aggregations"]
    H --> I["ADLS Gen2 Export"]
    E --> J["Delta Lake Tables"]
    G --> J
    E --> K["SCD Type 2"]
    F --> L["Data Quality Audit"]
    G --> L
    L --> M["Notebook Monitoring"]
    B --> N["Azure Monitor Alert"]
```

## Technology Stack

- **Azure Data Factory** — pipeline orchestration and ingestion.
- **Azure Data Lake Storage Gen2** — data lake storage.
- **Azure Databricks** — distributed data processing.
- **PySpark** — transformation and validation.
- **Delta Lake** — ACID transactions and MERGE operations.
- **Azure Monitor** — pipeline failure alert configuration.
- **Python / SQL** — data processing and validation.

## Medallion Architecture

### Bronze Layer
- Stores ingested source data.
- Uses incremental loading.
- Tracks processed records with a watermark.
- Uses Delta MERGE to support idempotent loading.

### Silver Layer
- Cleans and transforms Bronze data.
- Detects duplicates, NULL values, invalid records, and orphan keys.
- Validates sales amount calculations.
- Applies fail-fast data quality validation.
- Uses Delta MERGE for Silver tables.

### Gold Layer
Contains business-ready analytical tables:

- `gold_customer_sales`
- `gold_city_sales`
- `gold_product_sales`

Includes aggregation validation and reconciliation against Silver data.

## Additional Engineering Features

- Incremental ETL with watermark management.
- Idempotent data loading.
- Delta Lake MERGE operations.
- Slowly Changing Dimension Type 2 (SCD Type 2).
- Data quality audit logging.
- Fail-fast validation gates.
- Silver and Gold data quality checks.
- ADF pipeline orchestration with Databricks Jobs.
- Notebook-based data quality monitoring.

## Data Quality Results

Latest recorded validation results:

| Layer | Checks | Passed | Failed |
|---|---:|---:|---:|
| Silver | 8 | 8 | 0 |
| Gold | 12 | 12 | 0 |

**Recorded quality score: 100%** for both layers' latest audit runs.

These results represent the latest recorded audit runs, not necessarily one synchronized execution.

## Orchestration

Azure Data Factory pipeline:

`PL_Ingest_To_Bronze`

Databricks Job:

`ecommerce_medallion_pipeline`

Pipeline flow:

1. Copy source data to Bronze.
2. Trigger Databricks Job.
3. Capture the Databricks run ID.
4. Wait for job completion.
5. Retrieve and evaluate the final execution status.

A daily ADF trigger is configured.

## Monitoring

- Delta-based data quality audit table: `ecommerce_dw.data_quality_audit`
- Tracks check name, execution timestamp, failed count, and status.
- Notebook visualization displays quality score history.
- Azure Monitor failure alert is configured; email delivery has not yet been independently verified.

## Project Status

Core ETL pipeline, Silver and Gold transformations, data quality validation, audit logging, and Databricks orchestration have been implemented and successfully tested.

## Security

Credentials, access tokens, connection strings, and other secrets must not be committed to this repository.
## Project Screenshots

### Gold Data Quality Validation
![Gold Data Quality](screenshots/gold-data-quality-results.png)

### Azure Data Factory Pipeline
![ADF Pipeline Success](screenshots/adf-pipeline-success.png)

### Databricks Job Execution
![Databricks Job Success](screenshots/databricks-job-success.png)
