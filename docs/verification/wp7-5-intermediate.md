# WP7.5 — Intermediate business transformations

## Scope and grain

These internal PostgreSQL views use only the WP7.4 staging views. They keep
the inherited identifiers, units, timestamps and population labels. No Delta
publication is read or written. Neither the BI reader nor the exporter can
read the intermediate views. The owner-controlled release gate is unchanged.

| dbt_intermediate view | Unique identity | Observed rows |
|---|---|---:|
| int_equipment_measurements | source_id, observation_id | 10,000 |
| int_equipment_failure_flags | source_id, observation_id | 10,000 |
| int_observation_failure_categories | source_id, observation_id, failure_category | 373 |
| int_ingestion_run_metrics | run_id | 13 |
| int_streaming_event_metrics | event_id | 10,016 |

The synthetic PostgreSQL batch, ingestion history and four operational
streaming simulations have distinct meanings. No comparison assumes that
the operational batch matches the 11,000-row Delta experiment. The 10,016
streaming events are separate from the 43-message WP6 simulation. Never
join these populations on observation ID alone.

## Metric dictionary

### Measurements shared by batch and simulated events

| Field | Formula, units and purpose |
|---|---|
| air_temperature_c | Air kelvin minus 273.15, rounded to 2 decimals in °C, for ambient conditions |
| process_temperature_c | Process kelvin minus 273.15, rounded to 2 decimals in °C, for operating conditions |
| temperature_difference_k | Process kelvin minus air kelvin before rounding, 2 decimals in K, for thermal separation |
| mechanical_power_kw | Torque in N·m × 2π × rpm / 60,000, 4 decimals in kW, for estimated shaft power. Divide by 60 for seconds and 1,000 for kW. This is instantaneous power, not energy consumption. |
| tool_wear_band_min | Whole wear minutes grouped into 0–99, 100–199 or 200+ for descriptive comparisons. Negative or missing values yield NULL. |

The cut points 100 and 200 are exploratory choices for the synthetic dataset.
They have no verified industrial, safety or maintenance meaning. Observed
batch group sizes were 4,620, 4,579 and 801. Use engineering evidence before
introducing any operational threshold.

SQL converts stored floating measurements to numeric before arithmetic and
uses numeric round, with ties away from zero. PostgreSQL pi() is approximate.
A missing input propagates to the affected measurement. Staging enforces
required fields separately. The tolerance test reverses Celsius conversion
and compares power to torque × rpm × π / 30,000 within half the last place
plus 1e-12 kW for floating error. It checks SQL scales of 2 and 4 explicitly.
WP1 pandas and WP5 bround use nearest-even rounding with floating inputs.
The observed rows matched exactly at output precision. Artificial decimal
ties may differ. Do not generalize exact parity to future inputs.

### Failure labels and occurrences

| Field | Meaning and formula |
|---|---|
| category_count | Add the five boolean indicators as integers, 0 to 5 occurrences per observation. Unknown flags propagate NULL. |
| has_multiple_categories | category_count > 1, to identify overlapping labels |
| failure_without_category | machine_failure is true and category_count = 0, for review |
| category_without_failure | machine_failure is false and category_count > 0, for review |
| failure_category | Emit one code for each true flag, even if machine_failure is false. TWF tool wear, HDF heat dissipation, PWF power, OSF overstrain, RNF random. |

Count machine_failure on the observation grain only. The observed 339
failures divided by 10,000 observations give 3.39%. There were 24 observations
with multiple labels, 9 failures without labels and 18 labelled observations
without a machine failure. The bridge contains 46 TWF, 115 HDF, 95 PWF,
98 OSF and 19 RNF occurrences. Total 373. An ordinary join to the bridge can
drop unlabelled observations and multiply others. For observation-level
filters use EXISTS or aggregate the bridge to one row per composite identity.
The test reconstructs every flag, verifies lineage, counts and disagreement
flags, and checks for orphans in both directions.

### Run outcomes

| Field | Formula and business use |
|---|---|
| duration_seconds | Completion minus start in seconds, including fractional seconds, to measure runtime. NULL before completion. |
| records_skipped | Accepted minus inserted, in rows. Measures accepted rows that did not create a new record. |
| acceptance_rate_pct | 100 × accepted / read, 2 decimals, to assess usable input |
| rejection_rate_pct | 100 × rejected / read, 2 decimals, to measure rejected input |

Only successful runs receive skip counts and quality rates. Nine successful
runs accounted for 79,994 skipped rows. Four failed runs received NULL
outcome metrics. A successful empty run has zero skipped rows and undefined
rates. A zero denominator returns NULL, never a misleading 0%. Independently
rounded rates can sum to 100.01% (1/32 and 31/32 give 3.13% and 96.88%).
Aggregate using the original counts rather than averaging rounded rates.

### Simulated event timing

| Field | Formula and business use |
|---|---|
| event_to_production_seconds | produced_at_utc minus event_time_utc, measuring simulated generation delay |
| production_to_storage_seconds | persisted_at_utc minus produced_at_utc, measuring elapsed time to database storage, including backlog |
| event_to_storage_seconds | persisted_at_utc minus event_time_utc, measuring total elapsed time |

All intervals use epoch seconds and preserve fractional seconds. The timing
test checks ordering and additivity. Delays can include simulation, clock
differences or retries. They are not measurements of broker latency alone.

## Implementation and verification

One shared measurement macro prevents divergent formulas. A schema naming
override targets the already provisioned dbt_intermediate schema. Other
schemas follow dbt defaults. Views reuse staging without making stored copies.
Materialized tables could reduce repeated computation but would require an
additional refresh protocol. A single category per observation would discard
overlap. The independent occurrence view preserves each flag.

The historical build_staging.py entry point rebuilds staging and dependent
intermediate views together, since replacing a staging view can remove
dependent views. This is an internal build, not an atomic publication.
Use the local WP7 environment from the repository root.

```powershell
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/build_staging.py
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/compare_equipment.py
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/wp73_access.py
```

- The initial native dbt unit test attempt required denied TEMP privileges.
  No permissions were relaxed. The runner now substitutes typed JSON fixture
  rows into single-parent compiled model SQL using a read-only transaction.
  This separate harness depends on the dbt manifest, requires a fresh build
  and checks exact expected row multiplicities. It is not a native dbt test.
- Final dbt build created 10 views and passed 129 data tests, including
  95 staging and 34 intermediate tests, with zero skipped. Four one-to-one
  models compare inherited fields both ways using EXCEPT ALL. All five
  intermediate keys are checked for uniqueness.
- Four fixture groups passed, 16 input rows total. These cover ±0.005 ties,
  zero torque, null measurements, wear boundaries, invalid negative wear,
  zero input, incomplete runs, fractional durations, overlapping labels,
  inconsistent labels and a midnight crossing.
- The independent comparison used the original AI4I CSV in WSL and the
  existing WP1 pandas and WP5 Spark transformations. It checked the source
  1 operational identities, inputs and flags, then all four numeric outputs.
  Each engine matched 10,000 rows with zero metric differences. This check is
  deliberately specific to the original batch. Streaming uses the same SQL
  projection and separate SQL checks, not a second cross-engine replay.
- Database checks passed with 16 dbt, 17 exporter and 17 BI expected 42501
  denials. Controlled publication fixtures remained isolated. Zero live BI
  releases were visible. No generated password appeared in Git-visible files.
- The original Ubuntu regression suites ran during WP7.5. WP1–WP5 passed
  466 tests in 232.22 seconds and WP6 passed 85 in 352.72 seconds. Both
  native exits were zero. The 551 original tests exclude all WP7 checks.
- See the [open requirements tracker](wp7-4-staging.md#open-requirements-and-acceptance-checks).
  Empty ingestion metrics do not change the existing release constraint.
  WP7.8 publication trust, replay protection, stale versions and empty releases,
  separate deployment secrets and WP11 cluster restrictions remain open.
  No dashboard, Airflow refresh or publication was implemented.
