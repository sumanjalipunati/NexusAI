# WP8 verification record

Local Windows and Ubuntu WSL run on 26 December 2026. The indexed corpus
contained 703 passages from 11 project Markdown files. The ordered source
digest was `ce8dd5ebd56259d693cfec176eeb6977e15a6782faeeaaf2d3d6d1d8a9a582b8`.
The [setup guide](../wp8-guide.md) includes the reproduction commands.

## WP8.8 • Retrieval

The [54 questions](../../tests/rag/relevance.json) each identify one passage
by file and the start of its text. The [benchmark](../../src/rag/benchmark.py)
requires a unique match before scoring. The labels were written from the
corpus and overlap with earlier examples. They favour project terminology.
An unlabelled answer may also be correct. These results describe development
queries only.

| Mode | Recall@1 | Recall@3 | Recall@5 | Precision@3 | Precision@5 | MRR@5 |
|---|---:|---:|---:|---:|---:|---:|
| Sparse | 42/54 | 53/54 | 54/54 | 32.72% | 20.00% | 0.872 |
| Dense | 44/54 | 49/54 | 52/54 | 30.25% | 19.26% | 0.873 |
| Hybrid | 47/54 | 54/54 | 54/54 | 33.33% | 20.00% | 0.932 |

Recall counts questions whose reference appeared by rank K. Precision
divides labelled hits by 54 × K, counting unused slots as misses. With one
label per question, precision at three is capped at one third. Precision
at one equals recall at one. MRR averages reciprocal ranks, assigning zero
to misses beyond five. The hybrid result includes six second-place matches
and one third-place match, the question about Desktop stuck at Evaluating.

| Local retrieval time | Median | 95th percentile |
|---|---:|---:|
| Sparse | 1.86 ms | 3.06 ms |
| Dense | 112.10 ms | 195.04 ms |
| Hybrid | 118.32 ms | 230.63 ms |

One sequential pass per mode measured from an already loaded JSON index.
Dense and hybrid include local query embedding, connection and exact
pgvector scoring. Generation is excluded. Other regression tasks were
running. The CLI keeps sparse as its offline default. Hybrid achieved the
highest first-place count in this run.

## Live answer checks

[Seven workflow checks](../../src/rag/live_check.py) passed with hybrid
retrieval and local Ollama. Nomic Embed Text used model 0a109f422b47,
Qwen 2.5 3B used 357c53fb659c, and PostgreSQL 17 used pgvector 1.0.0.

| Question topic | Observed outcome | End-to-end time |
|---|---|---:|
| Edition 1 batch failure rate | 3.29% with a matching quote | 22.78 s |
| Operational reference failure rate | 3.39% with a matching quote | 17.56 s |
| Kafka dead-letter topic | nexusai.equipment.dlq.v1 with a matching quote | 15.07 s |
| Failure rate without a population | Requested clarification | 1.23 s |
| Edition 999 | Declined | 0.27 s |
| Capital of France | Declined | 0.22 s |
| Kafka team payroll budget | Declined | 0.45 s |

These measure the whole workflow. Early exits can bypass generation.
A previous model answer used an edition number as a rate. The revised
guard checks percentage support and limits evidence to closely ranked
passages. The checks cannot detect every incorrect interpretation or
resolve every ambiguous query. No general hallucination rate is inferred.

## WP8.9 • Reliability

- The [database drill](../../src/rag/recovery.py) copied the live vectors
  into a PostgreSQL temporary table before starting a replacement. A
  simulated interruption after 16 inserts rolled the transaction back.
  All 703 original rows including embeddings compared equal. The persistent
  table was never the target of the drill.
- A simulated file replacement error preserved the previous readable
  JSON index. Changing the source order invalidated its fingerprint.
- Unit tests simulated refused database and model connections. The
  application surfaced the failure. No live services were stopped.
- The two storage systems have separate commits. After an interrupted
  refresh run the dense build again. Keep the existing volume and
  credentials. The CLI rejects missing or mismatched vector positions.
- No host crash, concurrent failover, backup restore or production load
  test was performed.

## Regression accounting

| Environment and selection | Passed | Time |
|---|---:|---:|
| Ubuntu pytest excluding tests/lakehouse | 478 | 425.77 s |
| Ubuntu pytest tests/lakehouse | 85 | 395.62 s |
| Ubuntu pytest tests/rag, final focused run | 20 | 2.13 s |
| Windows unittest tests/rag, final focused run | 20 | 1.00 s |

The first run collected 466 earlier tests plus the initial 12 WP8 tests.
The focused rerun covered all 20 WP8 tests after eight reliability tests
were added. The union is **571 distinct tests** (466 + 85 + 20).
Subtests, repeated platform runs, retrieval examples and model checks are
excluded from that total. The two main pytest processes exited with status
zero. These runs cover the repository Python suites. They do not rerun
the separate WP7 dbt, Airflow or Power BI acceptance workflows.

To repeat in the existing Ubuntu WSL environment, activate
`~/nexusai-venv` and run each pytest command in its own Python process.

~~~bash
python -B -m pytest tests --ignore=tests/lakehouse -q -p no:cacheprovider --tb=short
python -B -m pytest tests/lakehouse -q -p no:cacheprovider --tb=short
~~~
