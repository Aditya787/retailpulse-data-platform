# RetailPulse — Retail Data Engineering Platform

An end-to-end retail data engineering project built with Python and Apache Spark (PySpark). RetailPulse processes over 5 million synthetic retail records through a batch-based data pipeline, implementing data validation, quality checks, layered storage, business transformations, analytics and pipeline monitoring.

## Project Overview

RetailPulse simulates a retail company's data platform, processing customer, product, order, payment and return data.

The pipeline follows a layered architecture:

**Source → Landing → Validation → Bronze → Silver → Gold → Analytics**

Key capabilities:
- Batch-based data ingestion and processing
- Schema and referential integrity validation
- Data quality checks and quarantine handling
- Bronze, Silver and Gold data layers
- Sales and product analytics
- Gold-layer reconciliation
- Pipeline orchestration with retries and timeouts
- Batch execution tracking and JSON reports
- Streamlit monitoring dashboard

## Dataset

The synthetic dataset contains approximately 5.17 million records across six datasets.

| Dataset | Records |
|---|---:|
| Customers | 100,000 |
| Products | 10,000 |
| Orders | 1,000,000 |
| Order Items | 2,998,666 |
| Payments | 1,000,000 |
| Returns | 67,173 |
| **Total** | **5,175,839** |

The data is generated using Python and Faker. Generated datasets and pipeline outputs are excluded from Git to keep the repository lightweight.

## Architecture

```mermaid
flowchart TD
    A[Source CSV Datasets] --> B[Landing Zone]
    B --> C[Source Validation]
    C --> D[Integrity Validation]
    D --> E[Quality Engine]
    E --> F[Quarantine and Valid Records]
    F --> G[Bronze Layer - Parquet]
    G --> H[Silver Transformations]
    H --> I[Gold Transformations]
    I --> J[Monthly Sales Analytics]
    I --> K[Product Analytics]
    J --> L[Gold Reconciliation]
    K --> L
    L --> M[Pipeline Reports and Batch Registry]
    M --> N[Streamlit Dashboard]
```

## Pipeline Stages

The master orchestrator executes the following ten stages:

| # | Stage | Responsibility |
|---:|---|---|
| 1 | Ingestion | Loads source datasets into batch-specific landing folders |
| 2 | Source Validation | Validates source data |
| 3 | Integrity Validation | Checks relationships between datasets |
| 4 | Quality Engine | Applies quality rules and handles rejected records |
| 5 | Bronze Ingestion | Writes validated data in Parquet format |
| 6 | Silver Transformations | Cleans and transforms data |
| 7 | Gold Transformations | Builds business-ready analytical datasets |
| 8 | Monthly Analytics | Produces monthly sales analytics |
| 9 | Product Analytics | Produces product-level analytics |
| 10 | Gold Reconciliation | Validates Gold-layer outputs |

## Technology Stack

| Area | Technology |
|---|---|
| Programming | Python |
| Distributed processing | Apache Spark, PySpark |
| Data manipulation | Pandas |
| Data generation | Faker |
| Storage formats | CSV, Parquet |
| Data architecture | Landing, Bronze, Silver, Gold |
| Database connectivity | PostgreSQL driver, SQLAlchemy |
| Orchestration | Python, subprocess, argparse |
| Monitoring | Python logging, JSON reports, batch registry |
| Dashboard | Streamlit |
| Testing | Pytest |
| Version control | Git, GitHub |

## Monitoring Dashboard

RetailPulse includes a Streamlit dashboard for monitoring pipeline execution.

Dashboard sections:
- **Overview:** batch status, record counts, datasets and stage execution
- **Pipeline Monitor:** stage-level execution status and history
- **Batch History:** previously recorded batch runs
- **Data Quality:** quality reports and ingestion audit information
- **Architecture:** pipeline data flow and technology stack

Run the dashboard:

```bash
streamlit run dashboard/app.py
```

Open `http://localhost:8501` in your browser.

## Project Structure

```text
retailpulse-data-platform/
│
├── config/
├── dashboard/
│   └── app.py
│
├── data/
│   ├── source/
│   ├── landing/
│   ├── processed/
│   ├── quarantine/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── docs/
├── logs/
│   ├── batch_registry/
│   ├── ingestion/
│   ├── pipeline/
│   ├── quality/
│   └── reports/
│
├── notebooks/
├── sql/
│
├── src/
│   ├── ingestion/
│   ├── quality/
│   ├── bronze/
│   ├── silver/
│   └── gold/
│
├── tests/
├── requirements.txt
├── run_pipeline.py
└── README.md
```

Generated data and runtime logs are excluded from version control.

## Prerequisites

- Python 3.13
- Java 17
- Apache Spark / PySpark 4.2.0
- Git

## Setup

Clone the repository:

```bash
git clone <YOUR_GITHUB_REPOSITORY_URL>
cd retailpulse-data-platform
```

Create and activate a virtual environment:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

Install dependencies:

```bash
pip install -r requirements.txt
```

## Running the Pipeline

Execute the complete pipeline:

```bash
python3 run_pipeline.py
```

The orchestrator:
- Generates a unique batch ID.
- Executes pipeline stages sequentially.
- Passes the batch ID to each stage.
- Applies configured retries and timeouts.
- Stops downstream execution after a stage failure.
- Records batch status and stage history.
- Generates pipeline logs and JSON execution reports.

## Execution Tracking

The project records batch execution information, including:
- Batch ID
- Pipeline status
- Current stage
- Completed stages
- Failed stage
- Stage execution history
- Start and end timestamps

Execution reports and registry information are stored under `logs/`.

## Sample Execution Results

A successful development batch produced the following results:

| Metric | Result |
|---|---:|
| Batch ID | `batch_20261201_231738` |
| Pipeline status | SUCCESS |
| Total records processed across source datasets | 5,175,839 |
| Pipeline stages passed | 10 / 10 |
| Datasets ingested | 6 |
| Gold fact sales records | 2,246,726 |
| Monthly analytics records | 36 |

These are results from a recorded local execution, not a benchmark of a distributed production cluster.

## Engineering Concepts Demonstrated

- Batch-oriented ETL processing
- Data validation and referential integrity
- Data quality rules and rejected-record handling
- Medallion architecture
- Spark DataFrame transformations
- Parquet-based storage
- Analytical fact and aggregate datasets
- Pipeline orchestration and failure handling
- Batch metadata and execution monitoring
- Data reconciliation

## Current Limitations and Future Enhancements

The current version is a local batch-processing implementation. Planned improvements include:

- Delta Lake tables and transaction management
- Databricks deployment
- Azure Data Lake Storage integration
- Cloud-based orchestration
- Apache Airflow integration
- More comprehensive automated tests
- Safe, restartable pipeline recovery

Delta Lake is included in the Python environment but is not yet implemented in the current pipeline.

## Project Status

**Version 1.0 — Local end-to-end batch pipeline and monitoring dashboard.**

This project is an ongoing learning and portfolio project. Future development will focus on cloud deployment, Delta Lake and production orchestration.
