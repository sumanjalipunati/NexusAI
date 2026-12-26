# NexusAI

## Enterprise Data & AI Intelligence Platform

**Latest tagged baseline v0.6.0 | Local candidate v0.7.0**

[WP7 technical handbook](docs/wp7-handbook.md) | [Verification evidence](docs/verification/wp7-final.md) | [Release notes](docs/release-v0.7.0.md) | [Power BI project](powerbi/NexusAI.pbip)

WP7 adds private dbt models, verified Delta synchronization, a pinned
Power BI project and a manual Airflow workflow. The original ingestion
examples below describe individual work packages. See the handbook for
the end-to-end analytics entry points.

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

## Local stack

Windows Python 3.11 runs the original application and a separate dbt
environment. Docker Compose provides PostgreSQL 17, Kafka 4.1 and Airflow
3.1. Ubuntu on WSL2 runs Python 3.12, Spark 4.0.1 and Delta 4.0.0.
The local Power BI project imports published summaries from PostgreSQL.
See [dependencies and setup](docs/wp7-dependencies.md).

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

## Scope

All inputs are synthetic or simulated. AI4I has no measurement timestamps.
Operational, Delta batch and simulated populations have different counts.
No cloud deployment or production availability guarantee is implied.

## Development Roadmap

| Work Package | Description | Status |
|---|---|---|
| WP1 | Data foundation | Completed |
| WP2 | PostgreSQL and ingestion | Completed locally |
| WP3 | ETL and Airflow | Completed locally |
| WP4 | Kafka streaming | Completed locally |
| WP5 | Distributed processing | Completed locally |
| WP6 | Lakehouse architecture | Completed locally |
| WP7 | Analytics engineering | Release candidate |
| WP8 | RAG and vector search | Local sparse, dense and hybrid search verified |
| WP9 | SQL and RAG integration | Planned |
| WP10 | Machine learning and MLflow | Planned |
| WP11 | Reliability and security | Planned |
| WP12 | Azure and CI/CD | Planned |
## WP2 - PostgreSQL and Reliable Batch Ingestion

**Status:** Completed

### Technologies

Python, PostgreSQL 17, Docker, Docker Compose,
SQLAlchemy, Pandas, psycopg2 and Pytest.

### Database Architecture

| Schema | Responsibility |
|---|---|
| metadata | Source registration and execution tracking |
| staging | Standardized incoming records |
| core | Persistent validated business records |
| analytics | Business-facing analytical views |

### Implemented Features

- SHA-256 source fingerprinting
- Automated batch ingestion
- Row-level validation and quarantine
- Idempotent core loading
- Historical record conflict detection
- Database integrity constraints
- Source-level transaction locking
- Atomic database transactions
- Record-count reconciliation
- Execution duration tracking
- Failure metadata and quality reports

### Verified Results

| Metric | Result |
|---|---:|
| Dataset records | 10,000 |
| Core products | 10,000 |
| Core observations | 10,000 |
| Machine failures | 339 |
| Failure rate | 3.39% |
| Duplicate observations skipped | 10,000 |
| Invalid records quarantined | 3 |
| Conflicting observations detected | 1 |
| Python regression tests passed | 45 |
| SQL integrity checks passed | 5 |

### Database Setup

Configure a local .env file using .env.example.

Start PostgreSQL:

    docker compose up -d

Initialize the database using SQL scripts 01 through 07
and 09 in infrastructure/postgres.

Script 08 contains transactional integrity tests.

### Run Ingestion

    python -m src.ingestion.ingest_dataset

### Generate Test Data

    python -m src.ingestion.create_test_data

### Test Invalid Records

    python -m src.ingestion.ingest_dataset --file data/raw/test_data/invalid_records.csv

### Test Conflicting Records

    python -m src.ingestion.ingest_dataset --file data/raw/test_data/conflicting_records.csv

The conflict test intentionally returns a nonzero exit code.

### Run Regression Tests

    python -m pytest tests/ -v

### Known Limitations

- Synthetic source dataset.
- Local batch processing only.
- Staging retention policy not implemented.
- Automated stale-run recovery not implemented.
- Production security hardening remains pending.
- Integration scenarios require manual execution.
- Initial two execution durations predate the timestamp fix.
- Rollback after actual core insertion requires further testing.

### Next Work Package

WP3 - Automated ETL Pipelines and Apache Airflow.

Release: v0.2.0


---

## WP3 - ETL Orchestration with Apache Airflow

Status: Completed implementation and local verification

### Objective

Automate the existing NexusAI ingestion pipeline using Apache Airflow,
with task dependencies, scheduling, retries, data quality verification
and operational monitoring.

### Technology Stack

- Apache Airflow 3.1.0
- Python 3.11
- PostgreSQL 17
- Docker and Docker Compose
- LocalExecutor
- SQLAlchemy
- Pytest

### Pipeline Architecture

1. Check source file availability.
2. Verify PostgreSQL connectivity.
3. Execute the existing ingestion pipeline.
4. Verify ingestion results against PostgreSQL.
5. Generate the execution summary.

### Implemented Capabilities

- Automated workflow orchestration
- Parameterized ingestion scenarios
- Task dependency management
- Automatic retry and recovery
- Execution timeouts
- Data quality validation and quarantine
- Idempotent database ingestion
- Transaction rollback on conflicting records
- Scheduled execution
- Interrupted workflow recovery
- Infrastructure health monitoring
- Container resource monitoring
- DAG version tracking

### Failure and Recovery Testing

| Scenario | Result |
|---|---|
| Missing source file | PASS |
| Empty source file | PASS |
| Invalid records | PASS |
| Conflicting records | PASS |
| Simulated temporary connection failure | PASS |
| Repeated ingestion | PASS |
| Downstream failure propagation | PASS |

All seven planned scenarios passed.

Two automatically scheduled runs completed successfully.
An interrupted scheduled run resumed without repeating its
previously completed ingestion task.

### Automated Regression Testing

- Dataset validation: 20 tests
- Row-level validation: 10 tests
- Data transformation: 15 tests
- Scenario selection: 15 tests

Total: 60 passed in 1.51 seconds.

### Cumulative Database Results - WP2 and WP3

| Metric | Result |
|---|---:|
| Total ingestion runs | 13 |
| Successful ingestion runs | 9 |
| Intentional failed ingestion runs | 4 |
| Total records read across runs | 130000 |
| Accepted records in successful runs | 89994 |
| Quarantined records in successful runs | 6 |
| Unique core products | 10000 |
| Unique core observations | 10000 |
| Persistent staging records | 89994 |
| Core insertions from failed runs | 0 |

Repeated processing preserved the unique core observation count.

### Resource Monitoring Snapshot

| Component | Memory Usage | Memory Limit | CPU |
|---|---|---|---|
| Airflow | 1.459 GiB | 2.5 GiB | 4.38% |
| PostgreSQL | 108.9 MiB | 512 MiB | 1.74% |

All four Airflow health components reported healthy.

### Deployment

See infrastructure/airflow/README.md for metadata database
provisioning and Airflow deployment instructions.

### Scheduling

The business DAG is configured for daily execution at 06:00 UTC.
Catchup is disabled and concurrent active runs are limited to one.

The DAG remains intentionally paused because the current source
dataset is static.

### Known Limitations

- Local development deployment, not production infrastructure.
- Static synthetic dataset without source event timestamps.
- No genuine incremental ingestion or historical backfill.
- Retry recovery tested using a simulated connection failure.
- Resource measurements are snapshots, not load benchmarks.
- Persistent staging requires a retention policy.
- Production secret management and access controls remain pending.
- Airflow integration scenarios were verified manually.
- Fresh-installation reproducibility has not been independently tested.
- Duplicate CLI DAG listing observed despite unique DAG registrations.
- One historical failed run has incomplete acceptance-count metadata.
- Stale ingestion run recovery remains a future improvement.


---

# WP4 - Event-Driven Data Engineering with Apache Kafka

Status: Implementation and testing completed.

## Objective

Extend NexusAI from scheduled batch ingestion to event-driven
streaming ingestion using Apache Kafka and PostgreSQL.

The implementation replays the synthetic UCI AI4I 2020 dataset
as simulated equipment observations.

## Technology Stack

- Apache Kafka 4.1.0
- KRaft architecture
- Docker and Docker Compose
- Python 3.11
- confluent-kafka 2.16.2
- PostgreSQL 17
- SQLAlchemy
- JSON and SHA-256
- pytest and unittest.mock

## Streaming Architecture

    AI4I Dataset
        |
    Event Simulator
        |
    Kafka Producer
        |
    Equipment Events Topic
        |
    Operational Consumer
        |
    Event Validation
        |
        +-- Valid Events --> PostgreSQL
        |
        +-- Invalid or Conflicting Events --> Dead-Letter Topic

The existing batch ingestion architecture remains independent.

## Implemented Capabilities

- Containerized Kafka infrastructure using KRaft.
- Persistent Kafka storage and configurable retention.
- Three-partition equipment event topic.
- Dedicated dead-letter topic.
- Simulation of ten equipment units.
- Versioned event schema with strict validation.
- Deterministic UUID5 event identities.
- Configurable event publishing rates.
- Idempotent Kafka producer configuration.
- Delivery acknowledgment reconciliation.
- Consumer groups and manual offset management.
- Dead-letter routing with original payload preservation.
- Transactional PostgreSQL persistence.
- SHA-256 payload hashing.
- Duplicate detection and conflict handling.
- Database outage recovery.
- Consumer crash recovery.
- Field-level batch and streaming reconciliation.

## Benchmark Results

| Metric | Verified Result |
| --- | ---: |
| Benchmark events published | 10000 |
| Benchmark events persisted | 10000 |
| Producer delivery failures | 0 |
| Producer duration | 1.26 seconds |
| Producer throughput | 7913.89 events/sec |
| Consumer duration | 127.39 seconds |
| Consumer throughput | 78.50 events/sec |
| Missing benchmark records | 0 |
| Unexpected benchmark records | 0 |
| Field-level mismatches | 0 |
| Duplicate stored event IDs | 0 |
| Benchmark machine failure records | 339 |
| Final consumer lag | 0 |
| Total stored streaming events | 10016 |

Producer and consumer measurements were performed separately
on local infrastructure using simulated data.

These measurements do not represent sustained production
throughput.

## Reliability Verification

| Experiment | Result |
| --- | --- |
| Producer delivery acknowledgment | PASS |
| Invalid event rejection | PASS |
| Dead-letter payload preservation | PASS |
| Consumer offset continuation | PASS |
| Duplicate replay protection | PASS |
| Conflicting payload detection | PASS |
| Database outage recovery | PASS |
| Consumer crash recovery | PASS |
| Field-level reconciliation | PASS |
| Final regression testing | PASS |

Database transactions complete before Kafka offset commitment.

Rejected events require confirmed dead-letter delivery before
offset commitment.

The pipeline provides at-least-once processing with idempotent
database persistence, not end-to-end exactly-once delivery.

## Automated Testing

| Component | Passed Tests |
| --- | ---: |
| Event schema | 78 |
| Event simulator | 34 |
| Consumer validation | 21 |
| Dead-letter queue | 16 |
| Producer | 21 |
| Persistence | 19 |
| Operational consumer | 22 |
| WP4 total | 211 |
| Previous work packages | 60 |
| Full regression suite | 271 |

Final regression result: 271 passed in 5.10 seconds.

## Resource Usage

Post-benchmark container memory snapshot:

- Kafka: 380.3 MiB
- PostgreSQL: 39.03 MiB
- Combined: 419.33 MiB

These are post-benchmark measurements, not peak memory usage.

## Known Limitations

- Synthetic data rather than live equipment measurements.
- Single Kafka broker without high availability.
- Local plaintext communication.
- Manual consumer restart after infrastructure failure.
- Per-event database transactions and offset commits.
- Uneven partition distribution.
- Potential duplicate dead-letter records during replay.
- No concurrent production-scale load testing.
- No end-to-end exactly-once delivery guarantee.

## Infrastructure Documentation

See [Kafka Infrastructure Guide](infrastructure/kafka/README.md)
for configuration, deployment, topic creation, monitoring,
recovery behavior and operational commands.

## Next Work Package

WP5 - Distributed Data Processing with Apache Spark.


---

## WP5 - Apache Spark Batch and Streaming Processing

**Status: Implementation and verification completed**

WP5 extends NexusAI with Apache Spark for batch processing,
streaming validation, analytical aggregation and controlled
performance benchmarking.

### Implemented capabilities

- Explicit Spark schemas and CSV ingestion
- Thirteen batch data quality rules
- Record quarantine and validation reporting
- Bronze, Silver and Gold Parquet storage
- Execution metadata and data lineage
- Business KPI aggregation
- Partitioning, caching and broadcast join experiments
- Benchmark datasets containing up to one million records
- Kafka integration through Spark Structured Streaming
- Thirteen streaming validation rules
- Checkpoint-based graceful restart recovery
- Stateful deduplication experiments
- Event-time watermarks and window aggregation

### Verified results

| Metric | Result |
| --- | ---: |
| Original dataset | 10,000 observations |
| Machine failures | 339 |
| Failure rate | 3.39% |
| Pandas-Spark transformation mismatches | 0 |
| Largest benchmark dataset | 1,000,000 rows |
| Classified streaming messages | 125 |
| Accepted streaming messages | 120 |
| Quarantined streaming messages | 5 |
| New WP5 automated tests | 195 |
| Full regression tests passed | 466/466 |

### Performance benchmark

| Dataset size | Pandas median | Spark median |
| ---: | ---: | ---: |
| 10,000 | 0.0142 s | 0.5581 s |
| 100,000 | 0.0247 s | 0.4580 s |
| 1,000,000 | 0.6231 s | 0.4386 s |

Spark was approximately 1.42 times faster for the measured
one-million-row aggregation workload.

These results are specific to the local hardware, synthetic
dataset and benchmark configuration.

### Technology

Apache Spark 4.0.1, Python 3.12, Java 17, PyArrow,
Parquet, Kafka and WSL2 Ubuntu.

Spark dependencies are maintained in requirements-spark.txt.

Detailed documentation:
[WP5 Spark Technical Guide](infrastructure/spark/README.md)

### Scope

WP5 demonstrates locally tested batch and streaming processing.
Distributed cluster execution, production fault tolerance and
transactional lakehouse storage remain outside the verified scope.


## WP6 - Transactional Data Lakehouse with Delta Lake

**Status: Implementation and verification completed**

WP6 extends NexusAI with transactional Lakehouse storage,
incremental batch processing, Kafka integration, data lineage,
recovery mechanisms and consistent analytical publication.

### Implemented capabilities

- Delta Lake Bronze, Silver and Gold architecture
- ACID table transactions and schema enforcement
- Schema evolution and CHECK constraints
- Incremental ingestion with SHA-256 file fingerprints
- Insert-only MERGE and immutable observation policies
- Duplicate, invalid and conflicting record handling
- Version-based and timestamp-based time travel
- Historical table restoration
- Change Data Feed and incremental audit processing
- Kafka-to-Delta streaming ingestion
- Transactional streaming processing outcomes
- Checkpoint-based and idempotent recovery
- Version-pinned Gold publication manifests
- OPTIMIZE and VACUUM retention safeguards

### Verified results

| Metric | Result |
| --- | ---: |
| Batch Bronze records | 11,115 |
| Batch Silver observations | 11,000 |
| Identical batch records skipped | 100 |
| Conflicting batch records quarantined | 10 |
| Invalid batch records quarantined | 5 |
| Streaming messages processed | 43 |
| Accepted streaming events | 33 |
| Duplicate streaming events | 3 |
| Conflicting streaming events | 1 |
| Invalid streaming events | 6 |
| Compaction experiment file count | 40 to 1 |
| Active file size reduction | 51.02% |
| New WP6 automated tests | 85 |
| Project regression tests passed | 551/551 |

### Reliability and recovery

Controlled experiments verified recovery from interrupted
Silver processing, Change Data Feed audit persistence,
streaming outcome persistence and partial Gold publication.

Batch Silver recovery requires evidence-based manual
reconciliation for unresolved executions.

Gold publication manifests provide consistent logical
snapshots across analytical tables.

### Technology

Delta Lake 4.0.0, Apache Spark 4.0.1, Apache Kafka,
Python 3.12, Java 17 and WSL2 Ubuntu.

Dependencies are maintained in requirements-lakehouse.txt.

### Detailed documentation

[WP6 Lakehouse Technical Guide](infrastructure/lakehouse/README.md)

### Scope and limitations

WP6 uses public synthetic data, simulated equipment events
and local single-writer Spark execution.

Production-scale concurrency, distributed cloud execution,
physical multi-table atomicity and disaster recovery
remain outside the verified scope.

Databricks and Azure deployment have not been completed.

## WP7 - Analytics Engineering with dbt and Power BI

**Status: Implementation and local verification completed (release candidate)**

WP7 extends NexusAI with dimensional modelling in dbt, automated data
quality checks and a five-page Power BI report. The report presents
batch observations and simulated equipment messages from WP6 side by side.

### Implemented capabilities

- Five staging views and five intermediate views for reusable calculations
- Nine dimensional views and seven reporting views
- Operational failure rates based on distinct observations
- dbt tests for keys, relationships, missing values and business rules
- Independent SQL checks of operational metrics and WP6 Gold summaries
- Versioned publication of paired batch and simulation summaries
- Read-only PostgreSQL access to complete reporting editions
- Power BI semantic model and DAX measures pinned to a reviewed edition
- Manually triggered Apache Airflow workflow for validation and publication

### Verified results

| Metric | Result |
|---|---:|
| dbt views built | 26/26 |
| dbt tests passed | 204/204 |
| Test fixture groups passed | 6/6 |
| Operational reference observations | 10,000 |
| Observations with a failure in the reference data | 339 (3.39%) |
| WP6 batch observations in edition 1 | 11,000 |
| Simulated messages in edition 1 | 43 |
| Power BI pages matching edition 1 after refresh | 5/5 |
| Existing project regression tests passed across two runs | 551/551 |

### Reporting consistency and recovery

The publisher checks both sets of WP6 Gold summaries before making an
edition visible to the BI reader. Replaying the same inputs verifies
the full content before reusing an existing edition.

If publication fails, the report stays on its previously reviewed
edition. After correcting the failure, the operator can rerun the
workflow with the same verified inputs.

Power BI Desktop refresh, displayed DAX results and selected report
interactions passed local verification on 25 December 2026.

### Technology

dbt Core 1.12.8, dbt-postgres 1.11.0, PostgreSQL, Apache Airflow,
Delta Lake and Power BI Desktop.

dbt dependencies are maintained in [requirements-dbt.txt](requirements-dbt.txt).

### Detailed documentation

- [WP7 Technical Handbook](docs/wp7-handbook.md)
- [Power BI Setup and Verification](powerbi/README.md)
- [WP7 Verification Results](docs/verification/wp7-final.md)

### Scope and limitations

WP7 uses synthetic data. The operational reference, WP6 batch and
simulated message counts describe separate populations and must not
be added together. The 3.39% failure rate applies only to the operational
reference data.

Verification covered local execution and Power BI Desktop. Two Desktop
JSON schema versions were unavailable for external validation.
Production deployment and scheduled refresh remain outside the verified scope.

## WP8 - Retrieval-Augmented Generation and Vector Search

**Status: Local implementation and evaluation**

WP8 searches NexusAI documentation and returns passages with file and line
references. It runs offline by default. An optional local model can generate
an answer using the retrieved evidence.

### Implemented capabilities

- Markdown indexing with source tracking and stale index detection
- Sparse TF-IDF vectors ranked by cosine similarity and query coverage
- Optional Nomic embeddings, PostgreSQL pgvector storage and hybrid ranking
- Edition filtering to distinguish published metrics from reference data
- Extractive answers and optional local generation with citation checks
- Retrieval evaluation against 54 questions with labelled reference passages

### Verified results

| Local check | Result |
|---|---:|
| Documents indexed | 11 |
| Top-ranked answer examples passed | 8/8 |
| Unsupported or empty query examples declined | 4/4 |

### Reliability and recovery

The local index uses atomic file replacement. PostgreSQL commits the vector
refresh in one transaction. If the two snapshots disagree, dense and hybrid
queries stop until the operator rebuilds the vectors. Sparse search can run
independently of Docker and Ollama.

### Technology

Python 3.13, PostgreSQL 17, pgvector, psycopg, Ollama, Nomic Embed Text
and Qwen 2.5 3B. Optional dependencies are in [requirements-wp8.txt](requirements-wp8.txt).

### Detailed documentation

- [WP8 setup and example queries](docs/wp8-guide.md)
- [Retrieval metrics, recovery drills and limitations](docs/verification/wp8-results.md)

### Scope and limitations

These examples cover the bundled documentation. Unit tests use a model
test double. Separate local Qwen checks returned the two expected failure
rates with citations. See the [local comparison](docs/wp8-guide.md) for
retrieval results. Production evaluation and WP9 SQL integration remain open.
