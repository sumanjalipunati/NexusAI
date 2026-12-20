# NexusAI - Kafka Streaming Infrastructure

## 1. Purpose

WP4 introduces event-driven data ingestion using Apache Kafka.

The pipeline replays the synthetic UCI AI4I 2020 predictive
maintenance dataset as simulated equipment events.

It does not connect to real industrial equipment.

## 2. Architecture

Dataset -> Simulator -> Kafka Producer -> Equipment Topic
-> Operational Consumer -> PostgreSQL

Invalid or conflicting events are routed to a dead-letter topic.

The streaming pipeline operates separately from the existing
batch ingestion pipeline.

## 3. Infrastructure Configuration

- Kafka image: apache/kafka:4.1.0
- Architecture: KRaft
- Brokers: 1
- Controllers: 1 combined with the broker
- External listener: 127.0.0.1:9092
- Internal listener: kafka:29092
- Kafka memory limit: 1024 MiB
- Kafka CPU limit: 1 CPU
- JVM heap: 256-512 MiB
- Persistent volume: kafka_data
- Python client: confluent-kafka 2.16.2
- Automatic topic creation: disabled

## 4. Start Infrastructure

Run from the NexusAI project root.

    docker compose -f docker-compose.yml -f docker-compose.kafka.yml up -d

Check container status:

    docker compose -f docker-compose.yml -f docker-compose.kafka.yml ps

Check Kafka connectivity:

    docker exec nexusai-kafka /opt/kafka/bin/kafka-broker-api-versions.sh --bootstrap-server kafka:29092

## 5. Kafka Topics

Equipment topic:

- Name: nexusai.equipment.events.v1
- Partitions: 3
- Replication factor: 1
- Message key: equipment_id

Dead-letter topic:

- Name: nexusai.equipment.dlq.v1
- Partitions: 1
- Replication factor: 1
- Message key: dlq_id

Both topics use delete-based retention.

- Retention time: 24 hours
- Retention bytes: 104857600 per partition
- Segment bytes: 16777216

Retention is not a strict disk usage limit.

Create the equipment topic:

    docker exec nexusai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic nexusai.equipment.events.v1 --partitions 3 --replication-factor 1 --config retention.ms=86400000 --config retention.bytes=104857600 --config segment.bytes=16777216 --config cleanup.policy=delete

Create the dead-letter topic:

    docker exec nexusai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic nexusai.equipment.dlq.v1 --partitions 1 --replication-factor 1 --config retention.ms=86400000 --config retention.bytes=104857600 --config segment.bytes=16777216 --config cleanup.policy=delete

Inspect topics:

    docker exec nexusai-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe

## 6. PostgreSQL Streaming Schema

Complete the WP2 database initialization before applying:

    infrastructure/postgres/10_create_streaming_tables.sql

Apply the streaming schema from PowerShell:

    Get-Content .\infrastructure\postgres\10_create_streaming_tables.sql -Raw | docker exec -i nexusai-postgres psql -U nexusai_user -d nexusai -v ON_ERROR_STOP=1

The streaming.equipment_events table stores validated events,
Kafka coordinates, payload hashes and processing timestamps.

Existing batch tables remain separate.

## 7. Publish Events

Install project dependencies and prepare the original AI4I dataset.

Publish 10 simulated events:

    python -m src.streaming.producer --limit 10 --rate 5

Publish the full dataset without intentional throttling:

    python -m src.streaming.producer --limit 10000 --rate 0

Each producer execution creates a new simulation run.

## 8. Consume Events

    python -m src.streaming.operational_consumer --limit 10 --idle-timeout 20

The consumer uses manual offset management.

Valid events are committed to PostgreSQL before Kafka offsets
are committed.

Invalid and conflicting events are delivered to the dead-letter
topic before their offsets are committed.

## 9. Monitor Consumer Lag

    docker exec nexusai-kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:29092 --describe --group nexusai-equipment-ingestion-v1

A lag of zero means that the group has committed offsets up to
the currently available end offsets.

## 10. Reliability Design

- Deterministic UUID5 event identities
- Strict event schema validation
- Producer idempotence
- Delivery acknowledgment reconciliation
- SHA-256 payload hashing
- PostgreSQL uniqueness constraints
- Duplicate detection
- Conflicting payload detection
- Transactional database persistence
- Manual synchronous offset commits
- Dead-letter delivery confirmation

The system uses at-least-once processing with idempotent
database persistence.

End-to-end exactly-once delivery is not guaranteed.

## 11. Verified Benchmark

Benchmark date: 2026-12-20

- Published events: 10000
- Persisted benchmark events: 10000
- Producer duration: 1.26 seconds
- Producer throughput: 7913.89 events/second
- Consumer duration: 127.39 seconds
- Consumer throughput: 78.50 events/second
- Missing benchmark records: 0
- Unexpected benchmark records: 0
- Field-level mismatches: 0
- Duplicate database event IDs: 0
- Final consumer lag: 0
- Total stored streaming events: 10016
- Benchmark machine failure records: 339
- WP4 automated tests: 211
- Full regression suite: 271 passed in 5.10 seconds

The producer and consumer benchmarks were executed separately.
These results do not establish sustained concurrent throughput.

## 12. Recovery Experiments

Database outage:

- Five events published while testing database availability.
- Database connection failure prevented offset advancement.
- All five events were persisted after database restart
  and manual consumer restart.

Consumer crash:

- Database transaction committed successfully.
- Consumer deliberately terminated before offset commitment.
- Restart replayed the same event.
- Duplicate insertion was prevented.
- Offset was committed successfully.

## 13. Known Limitations

- Synthetic rather than live equipment data.
- Single broker with replication factor one.
- No high availability or broker failover.
- Local plaintext communication.
- No production authentication or authorization.
- Manual consumer restart after infrastructure failures.
- Finite consumer execution rather than continuous deployment.
- Per-event database transactions and offset commits.
- Uneven Kafka partition distribution.
- No persistent producer outbox.
- Possible duplicate dead-letter records during replay.
- No concurrent consumer load testing.
- No automated infrastructure failure testing.
- No peak resource usage measurements.
- Some automated tests require the local AI4I dataset.

## 14. Stop Infrastructure

    docker compose -f docker-compose.yml -f docker-compose.kafka.yml stop

Stopping containers preserves persistent volumes.

Do not use down -v unless intentional deletion of stored data
is required.

Do not use --remove-orphans because other NexusAI services may
belong to separate Compose configurations.

## 15. Future Improvements

- Batch database transactions.
- Batched offset management with safe failure handling.
- Continuous consumer deployment.
- Automated restart and monitoring.
- Schema registry and schema evolution.
- Authentication and encrypted communication.
- Multi-broker replication.
- Concurrent throughput and recovery testing.
- Streaming analytics with Apache Spark.
