# WP7.1 reporting baseline

Local verification on 2026-12-24 used v0.6.0 (0d49fbb). These figures describe
the inspected data. Future refreshes should compare against the matching
source snapshot instead of treating these totals as permanent expectations.

## Regression results

Ubuntu WSL2 used Python 3.12.3, Java 17, PySpark 4.0.1, delta-spark
4.0.0 and pytest 9.2.0. Windows project Python reported 3.11.9.
Separate Python processes isolate the Spark and Delta session settings.

| Command in the existing Ubuntu environment | Passed | Duration |
|---|---:|---:|
| `python -B -m pytest tests --ignore=tests/lakehouse -q -p no:cacheprovider --tb=short` | 466 | 497.07 s |
| `python -B -m pytest tests/lakehouse -q -p no:cacheprovider --tb=short` | 85 | 626.51 s |

Both exited successfully. Total 551 passed. The original unfiltered WP6
reader exited successfully. A supplemental filtered command returned 1
after printing its final verification marker.

### WP7.2 investigation of exit code 1

Windows PowerShell 5.1 reproduced the mismatch with a successful WSL
Python process printing to stdout and stderr. Combining streams with
`2>&1 | Select-String` produced `$? = False` and `$LASTEXITCODE = 0`.
Spark writes diagnostics to stderr. Repeating the actual comparison
produced the same two statuses, all three matches and a completion marker
after Spark shutdown. Explicitly returning the captured native code gave
exit 0. This explains the shell symptom. The original native status was
not captured and cannot be recovered retrospectively.

Capture the native code immediately, keep diagnostic output separate,
and verify that all expected checks completed before accepting a run.
Independent Spark SQL on pinned Silver version 1 also returned 11,000
distinct identities, 362 failures and 3.29%, matching the published KPIs.

## Which data can drive a report?

| Source | Identity | Observations | Failed observations | Failure rate |
|---|---|---:|---:|---:|
| PostgreSQL operational reference | source_id 1 | 10,000 | 339 | 3.39% |
| Delta batch Gold | Silver version 1 | 11,000 | 362 | 3.29% |
| Delta streaming Gold simulation | Outcomes version 2 | 33 | 0 | 0.00% |

Count one row per accepted observation or accepted event. Count a failed
observation when machine_failure is true. Divide failed observations by all
observations in the same selection to measure the share marked as failed.
Report a blank rate on an empty selection. Never average group percentages.

### Batch evidence

The WP6 batch reader selected successful run
`f0b936b5-0d14-4cba-a463-3b95009b48ac` from two successes.
All three Gold outputs were version 1. The pinned Silver table had 11,000
distinct (source_system, observation_id) pairs. Recomputing the WP5
equipment KPIs, product type summary and failure category summary matched
every published business field. This checks publication consistency using
the existing formulas. Independent SQL formula tests remain for WP7.

| Product type | Observations | Failed | Rate |
|---|---:|---:|---:|
| H | 1,117 | 21 | 1.88% |
| L | 6,601 | 254 | 3.85% |
| M | 3,282 | 87 | 2.65% |

These groups compare product types using each group's own denominator.
For category frequency, count true flags separately and divide each count
by all observations in scope. One observation can contribute to several
categories. Preserve the source machine_failure label independently.

### Streaming evidence

The WP6 streaming reader verified simulation run publication
`4b8c0adf-9e26-49b3-b730-86d9905f27c8` for source table
`7b729b7d-bd32-44aa-9ef1-f105d7ca271d`, version 2. The root was
`~/nexusai-data/streaming_lakehouse_tests/2a7676a8-7e13-42eb-b31a-45794f1f007d`.
All three outputs were version 0. Exclude eligibility and failure experiments.
Require an explicit configured source and simulation label for reporting.

Of 43 processed messages, 33 were accepted, 3 duplicates, 1 conflicting
and 6 invalid. Rejection rate measures data requiring correction, calculated
as (conflicts + invalid) / all messages, or 7/43 = 16.28%. Duplicates are
tracked separately. PostgreSQL held 10,016 distinct event IDs across four
simulations. Do not equate these populations.

## PostgreSQL checks

Read-only queries on PostgreSQL 17.12 found all four analytics views.
The core observation count matched the detailed population in the failure
summary. All 10,000 (source_id, observation_id) keys were distinct.
There were zero missing product matches and zero null machine_failure flags.
18 rows had categories without a machine failure, nine had a machine failure
without categories and 24 had multiple categories. Keep these cases as
future business-rule test examples.

Nine successful runs each balanced records read against accepted plus
rejected. Together they read 90,000, accepted 89,994, rejected six and
inserted 10,000. These counts measure processing activity across retries
and reloads. Count stored observations to measure the current population.
Keep four failed runs separate when checking successful load totals.

## Future reporting gate

Record source identity, successful publication ID, input version and output
versions with each export. Verify counts, keys and business totals before
making it visible. Replaying a publication must leave the same rows.
Retain the last verified release on failure. Verify the imported Power BI
publication ID and totals against that release before signing off a report.
PostgreSQL operational comparisons need separate labels. No Power BI
connection or dashboard was verified in this baseline.
