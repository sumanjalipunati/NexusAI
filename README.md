# NexusAI

## Enterprise Data & AI Intelligence Platform

NexusAI is an end-to-end data engineering and AI platform
designed to integrate structured operational data and
unstructured enterprise knowledge.

The initial use case focuses on industrial equipment
monitoring and predictive maintenance using the public
synthetic UCI AI4I 2020 dataset.

## Project Objectives

- Build reliable data ingestion pipelines.
- Implement automated data quality validation.
- Detect and quarantine invalid records.
- Standardize operational data.
- Establish data lineage and traceability.
- Implement batch and streaming architectures.
- Integrate analytics, machine learning and RAG.
- Deploy selected components using Microsoft Azure.

## WP1: Data Foundation

Status: Completed - Local Prototype

### Implemented Components

- Dataset acquisition and profiling
- 13 automated data quality rules
- Row-level validation
- Invalid record quarantine
- Detailed validation error reporting
- Record count reconciliation
- Data transformation and standardization
- Feature engineering
- UUID-based transformation run identification
- UTC processing timestamps

### Verified Results

| Metric | Result |
|---|---:|
| Source records | 10000 |
| Standardized records | 10000 |
| Source columns | 14 |
| Standardized columns | 21 |
| Validation rules | 13 |
| Automated tests | 45 |
| Passing tests | 45 |
| Failed tests | 0 |

## Technology Stack

### Currently Implemented

- Python 3.11
- Pandas
- NumPy
- Pytest
- Git
- CSV-based intermediate storage

### Planned Technologies

- PostgreSQL
- Docker
- Apache Airflow
- Apache Kafka
- Apache Spark
- Delta Lake
- Databricks
- dbt
- Power BI
- pgvector
- RAG
- MLflow
- Microsoft Azure

## Execution

Run commands from the project root.

### Data Profiling

```bash
python -m src.profiling.profile_dataset
```

### Batch Validation

```bash
python -m src.validation.validate_dataset
```

### Row-Level Validation

```bash
python -m src.validation.row_validation
```

### Data Transformation

```bash
python -m src.transformation.transform_dataset
```

### Automated Testing

```bash
python -m pytest tests/ -v
```

## Data Source

UCI AI4I 2020 Predictive Maintenance Dataset.

The dataset contains synthetic industrial observations.
It does not represent live industrial equipment data.

## Current Limitations

- Local CSV-based storage.
- No live sensor integration.
- No source observation timestamps.
- No persistent execution history.
- No distributed processing.
- No production database integration.
- No automated cloud deployment.

## Development Roadmap

| Work Package | Description | Status |
|---|---|---|
| WP1 | Data foundation | Completed |
| WP2 | PostgreSQL and ingestion | Planned |
| WP3 | ETL and Airflow | Planned |
| WP4 | Kafka streaming | Planned |
| WP5 | Distributed processing | Planned |
| WP6 | Lakehouse architecture | Planned |
| WP7 | Analytics engineering | Planned |
| WP8 | RAG and vector search | Planned |
| WP9 | SQL and RAG integration | Planned |
| WP10 | Machine learning and MLflow | Planned |
| WP11 | Reliability and security | Planned |
| WP12 | Azure and CI/CD | Planned |