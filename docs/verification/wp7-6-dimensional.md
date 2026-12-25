# WP7.6 — Grain and relationship design

## Design recorded before implementation

A grain defines exactly one row. All nine relations below are private views
in dbt_marts. Operational AI4I data is synthetic. No Delta data or publication
is referenced. Future Lakehouse facts must use separate keys, source identities
and version-pinned release IDs. Do not append snapshots to operational facts.

| View | Grain and identity | Business purpose |
|---|---|---|
| dim_data_source | One registered source per source_id | Filter operational observations and ingestion attempts by provenance |
| dim_product | One product per (source_id, product_id) | Compare synthetic product types within a source |
| dim_equipment | One observed simulator equipment instance per (source_system, simulation_run_id, equipment_id) | Distinguish reused equipment names between experiments |
| dim_failure_type | One row per defined AI4I failure code, including unused codes | Provide consistent failure labels |
| dim_date | One UTC calendar date per day across full years spanned by run starts and simulated events | Support continuous calendars with explicit time roles |
| fct_equipment_observations | One stored observation per (source_id, observation_id) | Count operational observations and calculate failure rates |
| fct_ingestion_runs | One attempt per run_id, including failures and retries | Analyse operational workload and quality |
| fct_streaming_events | One persisted simulated event per event_id | Analyse simulated equipment and event delays |
| bridge_observation_failures | One true category per (observation_key, failure_code) | Preserve overlaps and category-only observations |

## Keys and time

Generate deterministic text keys only where a composite identity needs a
single relationship column. Use a domain prefix, fixed delimiters and
lowercase hex of UTF-8 text components so delimiters and case-insensitive
BI comparisons cannot collapse distinct original strings. Integers and
UUIDs use canonical text before hex encoding as well. Preserve natural columns for investigation.
Reuse source IDs, event and run UUIDs, fixed category codes and dates directly.
Keys are stable given the same source IDs. A rebuilt registry that renumbers
sources needs an explicit identity map. A row number would change on reload.
The live source has 10 equipment names and 26 run/equipment combinations.
There is no physical asset registry proving continuity across simulations.

Use current product and source values. There is no effective-dated change
history, so no type 2 slowly changing dimension or invented validity dates.
Old facts will show the current description. Do not infer real equipment event
times from processing timestamps, ingestion times or sequential UDI numbers.

## Planned Power BI relationships

Use single-direction 1-to-many filters, dimension to fact. Even if current
product IDs occur once, treat observations as the many side for future loads.

| One side | Many side |
|---|---|
| dim_data_source.source_id | fct_equipment_observations.source_id |
| dim_data_source.source_id | fct_ingestion_runs.source_id |
| dim_product.product_key | fct_equipment_observations.product_key |
| dim_equipment.equipment_key | fct_streaming_events.equipment_key |
| Run start date.calendar_date | fct_ingestion_runs.run_start_date_utc |
| Simulated event date.calendar_date | fct_streaming_events.event_date_utc |
| fct_equipment_observations.observation_key | bridge_observation_failures.observation_key |
| dim_failure_type.failure_code | bridge_observation_failures.failure_code |

Reference dim_date twice as separate role-playing date tables to avoid a
single slicer silently comparing different clocks. No calendar link to batch
observations. Keep processed_at_utc for audit only. Avoid fact-to-fact joins,
a source-to-product link, and direct stream-to-batch product relationships.
Filter observations by category using a distinct bridge key set with EXISTS
in SQL or an explicit TREATAS measure in Power BI. A category filter alone
does not travel backward through a single-direction bridge. Apply that set
only when categories are selected, or unlabelled observations disappear.
A category count and a failed-observation count answer different questions.
Power BI model creation and filters remain WP7.10 work.

## Measure rules

| Class | Measure, formula and unit | Safe interpretation |
|---|---|---|
| Additive | Count observation rows, or sum machine_failure converted to 0/1 | Sum counts across disjoint operational observations. One failed observation is one flag, regardless of category count. |
| Additive | Count bridge rows or sum category_count on observation rows | Both give occurrences. Never add these two equivalent totals together. |
| Additive | Count persisted event IDs or run IDs at their own grain | Event volume and execution workload stay separate. Never add events to batch observations. |
| Additive | Sum records_read, accepted, rejected and inserted across like-status runs | Work attempted across retries, not distinct stored observations. Successful skips equal accepted minus inserted. |
| Semi-additive | Current product or equipment inventory at a single date, if future snapshots are introduced | Counts can be summed across disjoint source partitions within a snapshot. Do not sum successive snapshots. No historical stock or balance is recorded by WP7.6. |
| Non-additive | 100 × flagged observations / all observations in scope, percent | Recalculate in filter context. Use a blank for zero denominator. Do not average subgroup percentages. |
| Non-additive | 100 × sum(accepted or rejected) / sum(read), percent | Filter successful attempts first and round only after combining original counts. |
| Non-additive | Distinct labelled observations and distinct equipment names | Overlapping categories and repeated names across runs make sums of distinct counts unsafe. A scoped simulator instance differs from a physical machine. |
| Non-additive | Mean temperature (°C), torque (Nm), speed (RPM), estimated power (kW), wear (min), delays (s) | Recompute means from underlying observations or events. Summed kW does not give energy. Summed elapsed times do not give wall-clock duration for overlapping attempts. |

No current fact is a periodic balance snapshot. Treat timestamps, IDs,
wear group labels and category codes as attributes. Hide technical IDs
from ordinary report visuals and disable implicit sums on sensor fields.
See [WP7.5](wp7-5-intermediate.md) for inherited formulas and precision.

## Reconciliation example

| Path | Rows | Failure flags counted | Rate | Mean power (kW) |
|---|---:|---:|---:|---:|
| Intermediate input | 10,000 | 339 | 3.39% | 6.279745 |
| Product and source lookup joins | 10,000 | 339 | 3.39% | 6.279745 |
| Deliberately unsafe left join to all occurrences | 10,025 | 364 | 3.63% | 6.286351 |
| Filter to observations with any category using EXISTS | 348 | 330 | 94.83% | 7.272981 |

The last row has a smaller population. The 18 category-only observations
remain in its denominator. Nine failed observations without labels remain
in the full fact only. For the 348 labelled observations, 23 have two
categories and one has three. The 25 extra occurrences explain the unsafe
join. Use this pattern for a category-filtered observation set.

```sql
SELECT count(*) AS observations,
       count(*) FILTER (WHERE o.machine_failure) AS failed
FROM dbt_marts.fct_equipment_observations o
WHERE EXISTS (
    SELECT 1
    FROM dbt_marts.bridge_observation_failures b
    WHERE b.observation_key = o.observation_key
      AND b.failure_code IN ('HDF', 'OSF')
);
```

The approved reporting account cannot run this internal SQL. Reproduce
these relationships only on the approved reporting equivalents after
the future publication and validation gates.

## Verification and repeatability

The dimensional relations are dbt views, with tested uniqueness and
relationships rather than physical primary and foreign key constraints.
The tables below were inspected on the local synthetic fixture.

| Output | Observed cardinality |
|---|---:|
| Current sources, products, failure types | 1, 10,000, 5 |
| Equipment instances | 26 across four runs using 10 equipment names |
| UTC dates | 365 continuous days from 2026-01-01 to 2026-12-31 |
| Operational observations | 10,000 |
| Category bridge | 373 occurrences on 348 distinct observations |
| Run attempts after source and date joins | 13, with 130,000 attempted reads and 10,000 inserts |
| Streaming events after equipment and date joins | 10,016 distinct events in 10,016 rows |

The scope macro encodes canonical UTF-8 bytes as lowercase hex. This
avoids concatenation ambiguity and hash collision risk but costs more text
storage than integer keys. The boundary test includes delimiters, case
differences, repeated local IDs and a known encoding. On a stable input
population, comparing exact mappings before and after the second build
found 10,000 unchanged product keys, 10,000 unchanged observation keys and
26 unchanged equipment keys. The comparison fails on concurrent input
changes as well as key drift. Recheck source stability before diagnosing.

Reproduce in the WP7 environment. The first command builds the views from
scratch or refreshes them. The second requires those views to exist.

```powershell
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/build_staging.py
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/verify_dimensional_rebuild.py
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/wp73_access.py
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/compare_equipment.py
```

Final run_results.json contained 19 successful views and 182 passing data
tests (95 staging, 34 intermediate, 53 dimensional). Checks include required
keys, uniqueness, relationship coverage, calendar continuity, two-way record
comparison, overlap selection and measure-preserving joins. All 16 WP7.5
fixture rows passed. WP1 and WP5 comparisons returned zero differences for
four measurements on 10,000 rows each. The complete observation projection
was reconciled against this intermediate input.

No grants changed. All 60 expected permission denials passed with SQLSTATE
42501 (16 dbt, 22 exporter, 22 BI). The BI login saw zero live releases.
No generated password matched Git-visible files. Generated dbt artifacts
remain local. No pipeline was connected to Power BI or Airflow.

The original Ubuntu suites ran during WP7.6. WP1–WP5 passed 466 tests
in 202.96 seconds and WP6 passed 85 in 380.00 seconds, both with native
exit code zero. These 551 pytest cases are separate from the WP7 checks.

The views track current data and are not an atomic release. See the
[open requirements](wp7-4-staging.md#open-requirements-and-acceptance-checks)
for WP7.8 verification, safe replay, older snapshot protection, empty
publications, deployment secret delivery and WP11 cluster access.
