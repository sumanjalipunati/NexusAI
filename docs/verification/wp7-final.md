# WP7 local verification record — 24 December 2026

**Release candidate only.** This evidence covers a local Windows workstation,
Ubuntu WSL, Docker Compose and synthetic inputs. The [technical handbook](../wp7-handbook.md)
defines the calculations. The [dependency record](../wp7-dependencies.md)
describes the separate runtimes. Results below have different units and
should not be summed into a single test count.

## Regression and access

| Check | Observed result |
|---|---|
| Ubuntu pytest excluding tests/lakehouse | 466 passed in 340.70 seconds, exit 0 |
| Ubuntu pytest tests/lakehouse | 85 passed in 1119.65 seconds, exit 0 |
| Original regression baseline | 551 passed across the two runs |
| Windows isolated environment | pip check found no broken requirements |
| dbt debug, parse and read-only show | Passed. Operational source 1 reconciled 339 / 10,000 = 3.39% |
| Actual restricted PostgreSQL sessions | Allowed operations succeeded. SQLSTATE 42501 for 19 dbt, 26 exporter, 25 reader and 26 publisher probes |
| Reader visibility | One complete paired edition. Zero rows in the separate legacy synthetic_batch_kpis view |
| Credential check | .env and .env.wp7 ignored. No generated WP7 password matches among tracked and unignored files at scan time |

Use the same WSL Python as WP6 with python -B -m pytest tests
--ignore=tests/lakehouse -q -p no:cacheprovider --tb=short, then run
tests/lakehouse separately with the same flags and without the exclusion.
WP7 uses standalone scripts, live SQL probes and dbt tests outside pytest.

## WP7.7 and WP7.9

The complete Airflow build returned 26 successful views and 204 passing
dbt tests. Keys, nulls, accepted values, parent relationships, join grain,
date roles and business rules are tested. The six fixture groups passed
with 0, 2, 7, 5, 3 and 1 input rows. These cover empty wear data, missing
or unknown values, numeric limits and ties, incomplete runs, overlapping
or contradictory flags, and elapsed time crossing midnight.

mart_independent.sql computes counts, failure percentage, power and flags
from operational source columns. gold_independent.sql reconciles product and
machine totals to the corresponding population and balances message counts.
The trusted reader also recomputes all six summaries from the pinned input
versions. This reuses WP6 Spark logic, so a shared formula bug could pass
that comparison. SQL and known-answer checks provide additional evidence.

A later standalone rebuild reached 200 passes, one statement timeout in
dimensional_time_links and 29 skipped nodes under fail-fast. No edition was
promoted by that build. It overlapped the long Spark regression run. The
test expanded the calendar view three times. It now shares one materialized
calendar within the test query. The 60-second statement limit and all
assertions remain in place. Host contention is plausible but unproven.

The subsequent standalone rebuild passed 26 models, 204 tests and all six
fixture groups. Before and after mappings matched for 10,000 products,
10,000 observations and 26 equipment identities. dbt docs generate produced
an index and catalog covering all 26 models and seven sources. For 10,000
original records, air and process temperatures in Celsius, temperature
difference and mechanical power matched both the WP1 pandas and WP5 Spark
transformations. That is 80,000 metric comparisons with zero differences.

## WP7.8 — publication evidence

| Edition 1 input | Gold run | Source table identity | Source version | Three output versions |
|---|---|---|---|---|
| Batch | f0b936b5-0d14-4cba-a463-3b95009b48ac | e721bfa9-53bb-4848-afe0-76796d6c8302 | Silver 1 | 1, 1, 1 |
| Simulation | 4b8c0adf-9e26-49b3-b730-86d9905f27c8 | 7b729b7d-bd32-44aa-9ef1-f105d7ca271d | Outcomes 2 | 0, 0, 0 |

Standalone publication and replay returned edition 1. Every normalized dbt
row and output version was compared with the source bundle. The BI login
read back the full pair after commit. Rollback probes exercised incomplete,
conflicting, stale, uncommitted and rolled-back editions. Replaying a verified
pair reused its ID. Missing bundles and false zeros failed. A zero-accepted
simulation fixture passed. This does not establish an empty WP6 batch or
a real empty Desktop refresh.

## WP7.10 — report evidence

The [project verifier](../../powerbi/verify_report.py) resolved ten Microsoft
schema documents, checked five pages, synthetic labels, 35 bound data
visuals, six release relationships and seven native queries. The BI login
executed those queries in one repeatable-read, read-only transaction.
Additional SQL recomputed failure percentages from disjoint product and
equipment groups and rejection percentage from the two rejected outcomes.
The results were 3.29%, 0.00% and 16.28% respectively. The relationship
check requires one-way filtering from Release through EditionId.

| Query | Rows | Independent check or observed value |
|---|---:|---|
| Release | 1 | Both run IDs joined on edition 1 |
| Batch | 1 | 362 / 11,000 = 3.29%. Average power 6.28 kW, air 26.63 °C, process 36.70 °C, torque 39.97 Nm |
| Products | 3 | Summed observations and failures match Batch |
| Categories | 5 | 397 occurrences. Each code uses 11,000 as denominator |
| Simulation | 1 | 33 accepted observations, zero failures, 6.3472 kW average |
| Equipment | 10 | Summed observations and failures match Simulation |
| Quality | 1 | 43 = 33 accepted + 3 duplicate + 6 invalid + 1 conflict. Rejected 7 / 43 = 16.28% |

Desktop opened NexusAI and exposed all five named tabs and seven tables
through Windows UI Automation. Refresh remained at Evaluating. A blank
modal blocked the Load dialog. Cancel did not clear it and Windows returned
a quota error when asked to close the modal. The process was left intact.
The first attempt stopped before authentication. Schema checks and native
SQL execution alone cannot verify M or DAX.

On 25 December the local Docker engine and Desktop session were no longer
running. After a Docker Desktop restart, the existing PostgreSQL container
served the same edition, row counts and all three SQL percentages. A fresh
Desktop session reproduced the seven Evaluating states. Automation found
a blank 2 × 2 window and a disabled Load parent. Dismissing the TMDL
introduction did not clear it. No separate database authentication or
native-query prompt was visible to automation. The engine restart also
resumed the existing rabbitmq and registry
containers. No container data was reset.

### Desktop acceptance passed on 25 December 2026

Power BI Desktop 2.161.851.0 connected through the local PostgreSQL connector
with the approved read-only account. The navigator preview showed the paired
edition. The report then identified EvaluateNativeQueryUnpermitted for Batch,
Categories and Equipment. All seven Power Query previews returned the expected
row counts. After individual query approval the report refreshed successfully.
Global query security was unchanged. The earlier blank modal's cause remains
uncertain. See the [Desktop guide](../../powerbi/README.md) for future refreshes.

Windows UI Automation read the following rendered values directly from the
open report. The seven PostgreSQL queries were rerun for comparison.

- Executive overview showed 11K, 362 failures, 3.29% and 6.28 kW.
- Product performance showed an exact total of 11,000. Selecting H changed
  the cards to 1,117 observations, 21 failures and 1.88%. Clearing the
  selection restored the full batch.
- Failure patterns showed 397 occurrences. Selecting HDF gave 115 and
  1.05% while overall failures stayed at 362 and 3.29%. Clearing the
  selection restored 397 and the combined category rate was blank.
- Quality and lineage showed 43 messages, 33 accepted, seven rejected and
  16.28% rejected. Both run IDs matched the table above, as did versions 1 and 2.
- Equipment simulation showed 33 observations, ten machines, zero failures
  and 6.3472 kW. The report was returned to the executive page.

These are local refresh and interaction checks. They do not cover every
visual state, persistence after reopening or a Power BI Service refresh.

### Post-save check

Desktop saved the project at 18:58 local time on 25 December, converting
the generated model.bim to TMDL. The local cache.abf is ignored by Git.
The updated verifier compared the saved seven SQL expressions, DAX formulas,
source columns and six relationship definitions against the reviewed model.
All passed, along with five pages, 35 data visual bindings and the live SQL
checks. The generator now refuses to overwrite a Desktop TMDL project.

The original JSON schema result above predates the Desktop save. The optional
post-save --schemas run failed because the report 3.5.0 schema returned HTTP
404. Separate checks also returned 404 for visualContainer 2.16.0 at both
the Microsoft schema endpoint and the corresponding public repository path.
Full external JSON schema validation remains open for the saved version.

## WP7.11 — Airflow

The manual nexusai_analytics DAG test used the existing Compose image and
a Windows worker. With --probe-retry the worker deliberately interrupted
landing after commit. Airflow marked the task for retry and the next
attempt succeeded. Worker times in seconds were 486.75 for read, 1.52 for
the interrupted attempt, 1.05 for retry, 187.83 for build, 0.17 for
publication and 0.14 for verification. The DAG finished successfully with
exit 0 and verified edition 1. This exercised a retry on an existing pair.
The SQL rollback tests separately checked isolation. No scheduled production
worker, external alert channel or continuous service was tested.

A second full DAG test without fault injection exited 0. Read took 121.42
seconds, landing 0.28, dbt 64.55, publication 0.22 and verification 0.12.
All five stages succeeded on their first attempt. The build again passed
26 models, 204 tests and six fixture groups. Publication and reader replay
returned edition 1 again. No additional edition was created.

## Release limits

- The project is explicitly pinned to
  one edition and needs a reviewed pin change for a later refresh.
- The publisher and local worker are trusted. A compromised publisher is
  outside the assurance provided by database access probes. Deployment
  needs separate secrets, worker isolation and WP11 cluster-wide controls.
- The reader relies on retained Delta history and a fixed simulation root.
  It collects small aggregate outputs locally. Distributed scale, multiple
  competing workers, machine loss and disaster recovery remain unverified.
- The verification covers the local prototype. Production deployment and
  release tagging are outside its scope.
