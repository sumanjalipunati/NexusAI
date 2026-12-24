# WP6 - Transactional Data Lakehouse

## 1. Objective

Extend NexusAI with reliable transactional storage for batch
and streaming data using Apache Spark and Delta Lake.

The implementation addresses:

- Duplicate data ingestion
- Invalid and conflicting records
- Schema inconsistencies
- Historical data recovery
- Incremental processing
- Interrupted pipeline executions
- Consistent analytical publication
- Small-file storage inefficiency

## 2. Technology Stack

- Python 3.12
- Java 17
- Apache Spark 4.0.1
- Delta Lake 4.0.0
- Apache Kafka 4.1.0
- PySpark
- Pytest
- WSL2 Ubuntu

## 3. Architecture

### Batch Processing

Source CSV -> Bronze -> Validation -> Silver -> Gold

Invalid and conflicting records are retained in quarantine.
Metadata tables track ingestion, processing and publication.

### Streaming Processing

Kafka -> Streaming Bronze -> Validation and Classification
-> Transactional Processing Outcomes -> Streaming Gold

Kafka messages are retained with their original binary payload
and source coordinates.

## 4. Storage Layers

### Bronze

- Typed source records
- Source file SHA-256 fingerprints
- Ingestion identifiers and timestamps
- Source lineage
- Incremental append operations

### Silver

- Validated and standardized observations
- Derived engineering measurements
- Immutable observation policy
- Insert-only MERGE operations
- Duplicate and conflict detection
- Bronze-to-Silver lineage

### Gold

- Equipment performance indicators
- Product-type summaries
- Failure-category summaries
- Streaming equipment summaries
- Streaming data quality indicators
- Version-pinned publication manifests

### Quarantine

- Invalid source records
- Conflicting observations
- Validation reasons
- Deterministic rejection identifiers

### Metadata

- Ingestion registry
- Silver processing checkpoints
- Gold publication registry
- Change Data Feed checkpoints
- Streaming table identity registry

## 5. Delta Lake Capabilities

Implemented and tested:

- Transactional table writes
- Schema enforcement
- Schema evolution
- CHECK constraints
- UPDATE and DELETE
- MERGE
- Table history
- Version-based time travel
- Timestamp-based time travel
- RESTORE
- Change Data Feed
- OPTIMIZE
- VACUUM retention safeguards

## 6. Batch Processing Results

| Metric | Result |
| --- | ---: |
| Original source observations | 10,000 |
| Additional incoming records | 1,115 |
| Total Bronze records | 11,115 |
| Total Silver observations | 11,000 |
| Identical records skipped | 100 |
| Conflicting records quarantined | 10 |
| Invalid records quarantined | 5 |
| Successful ingestion batches | 5 |

Reconciliation:

11,115 = 11,000 + 100 + 10 + 5

Historical observations were preserved without modification.

Repeated processing did not create additional Silver records.

## 7. Batch Analytical Results

After incremental processing:

| Metric | Result |
| --- | ---: |
| Observations | 11,000 |
| Machine failures | 362 |
| Failure rate | 3.29% |
| Average air temperature | 26.63 C |
| Average process temperature | 36.70 C |
| Average torque | 39.97 Nm |
| Average mechanical power | 6.28 kW |

The dataset includes synthetic incremental test observations.
These results are not live industrial measurements.

## 8. Streaming Lakehouse

Kafka topic:

nexusai.lakehouse.events.v1

Implemented capabilities:

- Native Spark Kafka integration
- Delta Bronze storage
- Binary payload preservation
- Checkpoint-based incremental ingestion
- Strict JSON and UTF-8 validation
- Event contract validation
- Deterministic event identity
- Canonical payload hashing
- Duplicate event detection
- Conflicting event detection
- Source-position reconciliation
- Transactional outcome persistence
- Table identity verification

Each Kafka source position receives one authoritative outcome.

Supported outcomes:

- ACCEPTED
- DUPLICATE
- CONFLICT
- INVALID

## 9. Streaming Results

| Outcome | Records |
| --- | ---: |
| Accepted | 33 |
| Duplicate | 3 |
| Conflict | 1 |
| Invalid | 6 |
| Total | 43 |

All 43 source positions were reconciled with persisted outcomes.

Repeated processing preserved existing outcomes and did not
create additional records.

## 10. Recovery and Reliability

Verified recovery scenarios:

- Repeated batch ingestion
- Repeated streaming processing
- Unresolved Silver checkpoints
- Silver crash after data commit
- Evidence-based manual Silver reconciliation
- Change Data Feed crash after audit commit
- Automatic Change Data Feed replay recovery
- Streaming outcome crash after persistence
- Partial Gold publication failure
- Replacement table identity mismatch

Recovery experiments used isolated test tables.

Batch Silver recovery requires manual reconciliation for
unresolved executions.

Change Data Feed and streaming outcome replay demonstrated
idempotent recovery in the tested failure scenarios.

These experiments do not establish universal exactly-once
processing or recovery from every possible infrastructure failure.

## 11. Change Data Feed

The Change Data Feed consumer tracks processed Delta versions
and persists changes using deterministic audit identifiers.

Supported change types:

- insert
- update_preimage
- update_postimage
- delete

The checkpoint advances after successful audit persistence.

Metadata-only versions can advance the checkpoint without
creating additional audit records.

## 12. Consistent Gold Publication

Gold outputs are published through versioned manifests.

Readers access the table versions referenced by the latest
successful publication rather than independently selecting
the latest physical version of each table.

A controlled partial-write failure demonstrated that readers
could continue accessing the previous complete publication.

This provides logical snapshot consistency, not physical
multi-table atomicity.

## 13. Storage Optimization

An isolated synthetic compaction experiment used 10,000 rows.

| Metric | Before | After |
| --- | ---: | ---: |
| Active files | 40 | 1 |
| Active file bytes | 105126 | 51492 |
| Logical records | 10000 | 10000 |

File count reduction: 97.50%.

Active file size reduction: 51.02%.

Current and historical table contents were verified.

VACUUM retention safeguards were tested without disabling
the minimum retention safety check.

No obsolete files were deleted during the retention-safe test.
No query-speed improvement is claimed from this experiment.

## 14. Automated Testing

| Test suite | Tests passed |
| --- | ---: |
| Storage configuration | 15 |
| Streaming validation | 18 |
| Source positions | 9 |
| Streaming identity | 6 |
| Silver MERGE | 8 |
| Record classification | 8 |
| Change Data Feed | 5 |
| Streaming Gold | 8 |
| Gold publication | 8 |
| WP6 total | 85 |
| Previous work packages | 466 |
| Project total | 551 |

Spark and Delta regression suites are executed separately
to avoid incompatible shared Spark session configurations.

## 15. Installation

Use a Python 3.12 environment with Java 17.

From the repository root:

    python -m pip install -r requirements-lakehouse.txt
    python -m pip check

Run regression tests:

    python -m pytest tests --ignore=tests/lakehouse -q
    python -m pytest tests/lakehouse -q

Spark may require network access during initial JVM dependency
resolution.

Some project tests may require the original source dataset.

## 16. Storage Configuration

The default batch Lakehouse storage location is:

    ~/nexusai-data/lakehouse

Override it using the NEXUSAI_LAKEHOUSE_ROOT environment
variable when isolated storage is required.

Keep generated data and Delta transaction logs outside
the Git repository.

## 17. Known Limitations

- Local Spark execution rather than a distributed cluster.
- Public synthetic dataset and simulated Kafka events.
- Single-writer processing assumptions.
- No physical multi-table transaction guarantee.
- Manual reconciliation for unresolved batch Silver executions.
- Full recomputation of Gold analytical outputs.
- No continuous end-to-end streaming deployment.
- No production-scale concurrency or throughput benchmark.
- No storage-level disaster recovery validation.
- No verified clean-environment installation.
- No Databricks or Azure cloud deployment.

## 18. Conclusion

WP6 demonstrates a locally tested transactional Lakehouse
with incremental batch ingestion, streaming event processing,
data quality controls, lineage, versioned analytical publication
and controlled recovery experiments.

The implementation provides a foundation for subsequent
analytics, business intelligence and cloud integration.
