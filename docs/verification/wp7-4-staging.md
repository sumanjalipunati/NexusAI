# WP7.4 — PostgreSQL sources and internal staging

## Business requirements

Give analysts repeatable inputs for equipment and pipeline metrics. Preserve
each record's meaning, source identity, units and timestamps. Prevent duplicate
keys, incorrect product joins and repeated ingestion runs from inflating
failure counts. Do not mix operational observations, simulated events or
versioned Delta publications.

## Source and model contracts

The six declarations in `models/staging/sources.yml` under the dbt project
include five source tables and one existing reconciliation view. Each model
has its own column documentation and tests in `staging.yml`. Source declarations
describe an approved subset of columns. PostgreSQL retains the original
types. These declarations are not enforced physical column-type contracts.

| Internal view in dbt_staging | One row means | Verified rows |
|---|---|---:|
| stg_metadata__data_sources | A registered source, identified by source_id | 1 |
| stg_metadata__ingestion_runs | An execution identified by run_id, including failures | 13 |
| stg_core__products | A product within a source | 10,000 |
| stg_core__equipment_observations | An accepted observation within a source | 10,000 |
| stg_streaming__equipment_events | One persisted simulated event identified by event_id | 10,016 |

The current source allowlist is uci_ai4i_2020 and CSV. Only this synthetic
batch source is approved. A new source requires label review and tests before
use. The views label operational batch and streaming simulation separately
and expose is_synthetic. Ingestion history is labelled operational metadata.
Batch processing time is not measurement time. Preserve simulation run,
event time, source observation and Kafka topic/partition/offset for tracing.
Streaming is a separate population across four simulation runs, not the
43-message Delta experiment. Do not join the populations on observation ID.

## Decisions and alternatives

- Use dbt source() for external relations and ref() for internal dependencies.
  The existing analytics.v_failure_summary is only a comparison benchmark.
- Views avoid extra copies and reloads at this scale. Tables isolate reads
  from ongoing source changes but require refresh scheduling. Incremental
  models require replay and late-arrival handling. Direct dashboard queries
  against these views would bypass publication control.
- Preserve all approved fields without filtering or deduplication. Use
  two-way EXCEPT ALL to detect missing rows, extra rows, changed values and
  duplicate multiplicity. Matching row counts alone could hide changed values.
  Explicit composite joins avoid matching products from the wrong source.
- Only internal views are built. No candidate records, private releases or BI
  views are populated by this step. Live views change when sources change.
  Each comparison uses one SQL statement. Separate tests do not share a
  single transaction snapshot. A failed build can leave internal views in
  place. Build success alone never authorizes publication.
- dbt gets column-specific SELECT through 12_wp74_sources.sql. No source
  writes, reporting grants or private publication rights were added. Exclude
  source URIs, error messages, file details, raw payloads and payload hashes.
  The access verifier checks actual column grants against sources.yml.
  The three dbt schemas still permit dbt to create its own objects.
  The WP7.3 matrix records historical baseline grants. This section supersedes
  only the dbt source read entries.

## Reproduction and evidence

From the repository root with the local WP7 environment and PostgreSQL running,
the provisioning runner applies scripts 11 and 12 in one transaction. Run
provisioning with administrative access only. The build uses the dbt login.

```powershell
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/wp73_access.py --setup
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/build_staging.py
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/wp73_access.py
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/verify_baseline.py
```

Two standalone builds completed. The second dbt run_results.json recorded
five successful views and 95 passing tests in 8.34 seconds of dbt execution.

| Checks | Passed |
|---|---:|
| Required values | 64 |
| Accepted values including populations, flags checked separately | 11 |
| Single-column uniqueness | 4 |
| Composite uniqueness | 4 |
| Source relationships | 3 |
| Two-way source projection comparisons | 5 |
| Observation links, run balance, population flags and failure summary | 4 |

The observation link test requires a product in the same source and a
successful ingestion run in that source. Simulated events must have unique
event IDs, unique simulation/source keys and unique Kafka positions.
Both setup runs preserved existing credentials. The expanded permission tests
returned SQLSTATE 42501 for 16 dbt, 15 exporter and 15 BI denied operations.
Only approved fields were readable by dbt. No release was published.
After rebuilding, the access verifier and read-only dbt debug, parse and
show checks passed. The Git-visible file scan found zero generated passwords.
The original Ubuntu regression suites ran during this stage and passed
with native exit 0 each. WP1–WP5 passed 466 tests in 244.18 seconds and
WP6 passed 85 tests in 340.50 seconds. These 551 tests are counted separately
from the dbt and permissions checks.

### Metric definitions

- Count stored observations to measure population size. Count true
  machine_failure values to measure failed observations. Category flags can
  overlap and remain independent. Per source, 100 × failures / observations
  rounded to two decimals gives 339 / 10,000 × 100 = 3.39%. Compare those
  counts and rates with the pre-existing operational view.
- Count run IDs by status to monitor processing outcomes. Nine executions
  succeeded and four failed. On success, rows read equal accepted plus
  rejected. Accepted rows passed validation, rejected rows did not. Inserted
  rows measure new storage and cannot exceed accepted rows. A failed run
  can have partial counters. A running attempt may lack a completion time.
- Count event IDs for persisted event volume and distinct simulation run IDs
  for the number of simulations. These counts exclude rejected messages.

## Open requirements and acceptance checks

| Stage | Remaining requirement |
|---|---|
| WP7.8 | Trusted independent publisher must verify the WP6 success manifest, identities, exact versions, counts and recalculated business fields before atomically promoting a release. Retain the previous verified release on failure. |
| WP7.8 | Same publication and same contents must be a no-op. Reject changed content under an existing ID. Test concurrent replay and recovery. |
| WP7.8 | Compare source versions within the same source identity under a lock. Reject stale promotions, including delayed jobs. The current view orders by publication time only. Explicitly authorize any rollback. |
| WP7.8 | Distinguish a verified empty release from missing or failed input. Support explicit zero counts and undefined rates where legitimate. Current positive-count constraints and baseline assumptions still need review. |
| Deployment | Deliver only the required secret to each service, with independent rotation. The local developer still controls the combined file. |
| WP11 | Audit cluster-wide CONNECT, PUBLIC privileges and access to other databases. Confirm unrelated workloads continue to function before changing cluster policy. |

No automatic freshness schedule is implied by these historical simulations.
No Airflow integration, Delta ingestion, Power BI connection or dashboard was
implemented or tested here.
