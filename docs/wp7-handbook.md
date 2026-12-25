# NexusAI WP7 technical handbook

## System map

```text
PostgreSQL operational schemas → 5 staging → 5 intermediate → 9 dimensional
                                                           → 6 operational marts
WP6 successful batch publication + independent simulation publication
   → version-pinned WP6 readers → recompute six outputs from pinned inputs
   → insert-only candidates → trusted attestation → checked_gold
   → dbt mart_checked_gold → compare every record with original reader result
   → locked edition promotion → bi.published_gold → pinned Power BI Import
```

All inputs are synthetic. Labels, IDs, version numbers and time roles matter.
The operational models are a separate analysis and reconciliation path.
They cannot replace a missing Delta publication. Never total 10,000
operational observations with 11,000 batch Silver rows or simulated events.
WP6 aggregate publications cannot support raw observation drill-through.
Only the six published summaries drive the five report pages.

## Prior engineering decisions

- [Baseline, comparison checks and exit-code handling](verification/wp7-1-baseline.md)
- [Isolated dbt environment](verification/wp7-2-dbt.md)
- [Role ownership and original permissions](verification/wp7-3-access.md)
- [Source contracts and staging](verification/wp7-4-staging.md)
- [All measurement, timing and ingestion formulas](verification/wp7-5-intermediate.md)
- [Grain, relationships, key stability and additive measures](verification/wp7-6-dimensional.md)
- [Dependencies and local setup](wp7-dependencies.md)
- [Verification and limitations](verification/wp7-final.md)

## WP7.7 — Reporting marts and KPI dictionary

The first five staging models use column-specific grants. Operational models
are live private views. Query related tables in one consistent read transaction
if comparing data while ingestion is active. The seven reporting models also
live in dbt_marts. Six cover operational data and one covers verified Delta
summaries. The final BI release is a protected copy of the exact JSON verified
through dbt. No privileged account executes transformation-owned SQL.

| Mart | One row | Question and rules |
|---|---|---|
| mart_equipment_kpis | Registered source | How many observations and failures exist? Keep empty sources with zero counts. |
| mart_product_performance | Source × product class | Compare product classes using each class denominator. Missing classes fall into Unknown. |
| mart_tool_wear_analysis | Source × exploratory wear band | Compare 0–99, 100–199 and 200+ minute groups. Unknown stays separate. These are exploratory groupings, never safety thresholds. |
| mart_failure_analysis | Source × failure code | How frequently is each flag recorded? Include all five codes and count only matched occurrences. |
| mart_ingestion_health | Source × UTC run start date | How many attempts succeeded or failed? Sum successful quality counters separately from incomplete attempts. |
| mart_streaming_performance | Scoped simulated equipment × UTC event day | How many events persisted and how long did storage take? Keep simulation identity. |
| mart_checked_gold | Publication × output × ordinal | Internal verified records before consumer promotion. Ordinal zero represents an empty output array. |

### Aggregation rules

- Observations count non-null observation keys. Known labels count non-null
  machine_failure values. Unknown labels are observations minus known labels.
  Failures count true flags. Percentage = 100 × sum(failures) / sum(known
  labels), rounded to two decimals. A missing label cannot silently become a
  successful observation. Required staging fields still have mandatory tests.
- Power is instantaneous kW, computed from torque and RPM upstream. Capture
  the sum of non-null readings solely as a weighting numerator and count
  samples. Mean = sum(power) / sum(samples), four decimal places. Never add
  kW readings to infer energy or average independently rounded group means.
- Occurrence rate = 100 × true flags for the selected category / all source
  observations. An overlapping observation contributes to several codes.
  Counts use the bridge. Overall machine failures use the original fact.
- Attempts, succeeded and failed count runs by status. Read, accepted,
  rejected and inserted sum successful run counters. Acceptance and rejection
  divide each corresponding sum by the successful read sum. Average successful
  duration is the arithmetic mean of completed successful run durations in
  seconds. Failed-only groups have no successful counters. Null denominators
  and zero denominators yield NULL. Rounded percentages can differ from 100%
  by one hundredth.
- Streaming events count stored IDs. Failure rate uses known simulated labels.
  Mean elapsed seconds averages persistence time minus simulated event time.
  Last event is the maximum event timestamp. These values do not measure
  isolated Kafka latency. No original AI4I event timestamps are invented.
- Published Gold has its own WP6 rounding policy. For each category, count
  true labels and divide by all batch observations. Compare published overall
  means directly with their pinned input calculation, never roll up rounded
  means. Simulation rates divide each status count by all messages. Rejections
  are conflicts plus invalid messages. Count duplicates separately. Distinct
  equipment is scoped to the one simulation publication. For report measures
  and selected-value rules see the [Power BI guide](../powerbi/README.md).

## WP7.8 — Durable synchronization

The local Windows publisher starts the existing Ubuntu interpreter and calls
the WP6 batch and streaming readers. They require a successful manifest with
the expected output version set, counts and run identities. The job reads
the exact referenced Silver and outcome versions and recomputes all six
summaries. The batch also checks distinct source/observation IDs and ingestion
run lineage. Streaming checks table identity and accepted and processed
counts. Results travel in memory. All source and output versions are retained
in the payload, along with table and run UUIDs. UTC event boundaries are
serialized explicitly. Decimal metrics are converted to JSON numbers for
summary exchange. This bounded local implementation collects small aggregates,
not the entire Silver dataset, at the driver.

The exporter can append a run candidate only. Retries use ON CONFLICT DO
NOTHING. This alone is insufficient. A separate publisher login calls
wp7_private.attest with its own verified payload. PostgreSQL compares JSONB
values with the candidate. A changed value under the same run ID fails.
The unique population, source and version combination also prevents
alternative run IDs for one snapshot. The checked_gold view allows dbt to
read only these checked inputs. dbt materializes an internal normalized view
and checks output membership, balance, keys and versions. The publisher
compares its original rows against that view using the dbt login.

A security-definer promotion routine has a fixed search path and restricted
EXECUTE permission. It serializes competing promotions with a transaction
advisory lock, requires a checked batch and simulation, rejects source changes
and older versions in either population, and returns the original edition on
identical replay. A single append commits the pair. The BI view exposes both
members of committed editions only. Its history enables pinning every report
query to the same edition. Edition IDs can skip after rolled-back tests.
Never infer completeness from a contiguous sequence.

| Failure point | Recovery |
|---|---|
| Missing or ambiguous WP6 manifest, missing historical files | Stop and repair the source evidence. Do not select the newest physical file. |
| Interrupted candidate transaction | Roll back. Restart the launcher with the original immutable publications. |
| Committed candidate, interrupted attestation | Reinsert safely and compare the candidate. Conflicting content needs investigation. |
| dbt failure after attestation | Existing BI edition remains available. Repair and rerun. No automatic promotion on failure. |
| Concurrent delayed or replaced source | Refuse promotion. Review the source identity and perform a controlled migration if necessary. |
| Interrupted post-commit confirmation | Read the edition and replay. No additional edition is needed. |

A genuinely empty simulation can have an empty per-equipment array, zero
counts and undefined rates. The SQL view preserves its output version using
the zero-ordinal placeholder. Missing manifests are failures. WP6 batch
publication currently requires a nonempty Silver input. Do not manufacture
empty batch approval. The legacy WP7.3 batch table and view remain separate
and unchanged. Their positive-count restriction does not govern the new
paired edition path. A controlled WP6 contract extension would be needed
to originate an empty batch.

The publisher is a trusted application principal. Its attestation is not a
cryptographic proof of a Delta commit. The database cannot authenticate a
fabricated payload supplied by a compromised trusted publisher. Protect the
local machine and credentials. The postgres superuser remains an administrator.
The reporting consumer cannot promote, insert or query candidates.

## WP7.9–WP7.12 — Operations

Use the repository root and the isolated Windows environment. The commands
below are reproducibility references. Run setup only with local administration
rights, and regression suites separately as in the baseline guide.

```powershell
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/wp73_access.py --setup
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/build_staging.py
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/publish.py
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/test_publication.py
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/verify_dimensional_rebuild.py
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/generate_docs.py
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/compare_equipment.py
.\.venv-dbt\Scripts\python.exe -B powerbi/verify_report.py --schemas
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/airflow_run.py
```

The staging runner now rebuilds the entire internal graph. Check the dbt
run_results.json before invoking another dbt operation that can replace it.
The rollback probe uses an administrative session to assume narrow test roles.
Run it locally on a stable edition only. The BI reader never sees the test pair.

### Airflow integration

The analytics DAG is manual. Start it with airflow_run.py, not a bare UI
trigger. The launcher uses the existing Airflow Compose definition in an
ephemeral dags test container and a one-shot local worker. The worker bridges
the Windows dbt and WSL Spark runtimes. Only named stage markers are exchanged
through data/reports/wp7 under a random per-run directory. No executable
commands, database credentials or source payloads are passed through that
directory. The launcher accepts only the expected next stage. Treat the
shared directory as trusted local infrastructure. No Docker socket is exposed
inside the Airflow tasks.

The stages verify Delta, land and attest, build and test dbt, publish and
confirm replay. Each task allows one retry after ten seconds. Marker waits
are bounded. A failing host stops forward progress. Review the Airflow task
state, worker output and local outcome.json. Restart the entire launcher
after a host crash because the source bundle lives in process memory.
Use --probe-retry only for controlled local drills. It deliberately interrupts
the first landing after candidate commit. This is a local DAG test, not a
continuously scheduled production worker. No existing ingestion schedule was
changed.

## Learning guide

### Design alternatives and exercises

| Topic | Alternative and trade-off | Independent practice |
|---|---|---|
| Marts | Separate report formulas can drift between pages. Shared SQL makes each calculation inspectable. | Compute the combined rate for 1 failure in 2 rows and 9 in 98. Explain the difference from averaging the rates. |
| Delta synchronization | Reading the newest version of each table separately can combine different publications. Version pinning requires retaining history. | Trace one product subtotal through its Gold version to the Silver source and run list. |
| PostgreSQL | Replacing a shared reporting table loses the previous snapshot and makes rollback harder. Append-only editions need storage and retention planning. | Sketch the rows visible to a reader before and after the edition commit. |
| dbt testing | Counts alone miss a changed category or swapped keys. Checking full rows costs more and is suitable for these small outputs. | Design a two-row example with equal totals and different product assignments. |
| Power BI | DirectQuery can reduce refresh lag but adds live database load and still needs consistent snapshot selection. | Filter to one product class and predict which cards should stay at the batch total. |
| Airflow | A scheduled shell script is simpler but needs custom retry tracking. The manual DAG keeps task outcomes visible and requires a host worker. | Identify the last durable state if the worker stops after attestation. Describe a safe restart. |

| Technology | What it does, why selected and how companies use it | Junior engineer practice | Interview question and answer |
|---|---|---|---|
| PostgreSQL | Executes relational queries and enforces grants, constraints and atomic publication. Existing local storage avoids a second warehouse. Manufacturers isolate reporting readers from loaders. | Inspect privileges and test both allowed and denied operations. | Why a single edition row? One commit makes a complete batch/simulation pair visible. |
| dbt and SQL | Compiles source and ref dependencies into tested views. Retailers centralize shared revenue definitions and compare source totals. | Define grains, test keys, investigate failing rows and document units. | Why weight percentages? Group sizes differ. Divide combined numerators by combined denominators. |
| Dimensional modelling | Facts represent events, dimensions supply context and a bridge preserves overlapping categories. Manufacturing teams compare products without inflating failures. | Compare row counts before and after each join. | Why use EXISTS? Filtering by an occurrence should count an observation at most once. |
| Python | Coordinates the existing environments, checks serialized metadata and enforces exit codes. Data teams use it to bridge storage and warehouse APIs. | Reproduce an interrupted load without duplicating output. | Why compare content after a key conflict? The same identifier could conceal changed data. |
| Spark and Delta | Spark recomputes grouped values from Delta versioned tables. Existing WP6 readers bind one logical publication across tables. Industrial telemetry teams use this for reproducible snapshots. | Check version availability and trace each metric to a source. | Why pin versions? Reading latest tables independently can mix incomplete refreshes. |
| Power BI, M and DAX | M imports approved SQL projections. DAX responds to filter context. A release dimension scopes six separate summaries for operational reporting. | Reconcile cards and filters against SQL and test blank denominators. | Why avoid a direct category join? Overlaps repeat observations and inflate rates. |
| Airflow and Docker | Airflow sequences tasks and retries transient failures. Compose reuses the established runtime. Companies monitor batch readiness before report refreshes. | Inspect task history and reproduce a failed attempt safely. | Does a retry guarantee idempotency? No. The synchronization layer must compare content and reject stale releases. |

**Practice exercise.** Assume an older simulation finishes after a newer edition
is published. Identify the source UUID, source version and run ID you would
compare. Explain why publication time alone cannot guarantee ordering. Then
calculate the rejection rate for six invalid, one conflicting and three
duplicate messages out of 43. Check your result against the verification record.
