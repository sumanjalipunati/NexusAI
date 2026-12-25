# WP7.3 PostgreSQL access and publication controls

The matrix below describes WP7.3. See [WP7.4 staging](wp7-4-staging.md)
for the expanded dbt column grants and updated verification counts.

## Purpose

The three services use separate PostgreSQL logins. A transformation error
cannot overwrite the operational records, and a loader cannot approve its own
input. Report readers can query only an explicitly granted view in NexusAI.
The view currently has no live releases. All verification data was rolled back.

## Permission matrix

| Object or capability | nexusai_dbt | nexusai_lakehouse_exporter | nexusai_bi_reader |
|---|---|---|---|
| Login and connect to NexusAI | Yes | Yes | Yes |
| Superuser, create databases or roles, replication, bypass row security | No | No | No |
| CREATE schemas, public objects or temporary tables in NexusAI | No | No | No |
| core.equipment_observations | Read source_id, observation_id, machine_failure | None | None |
| analytics.v_failure_summary | Read source_id, total_observations, machine_failures, failure_rate_pct | None | None |
| Other operational data, including metadata and streaming | None | None | None |
| dbt_staging, dbt_intermediate, dbt_marts | USAGE and CREATE, owns objects it builds | None | None |
| lakehouse_export.batch_kpi_candidates | None | Insert five input columns only | None |
| wp7_private.batch_releases | None | None | None |
| bi.synthetic_batch_kpis | None | None | SELECT only |
| Assume publication owner | No | No | No |

The non-login, non-superuser role `nexusai_wp7_owner` owns the six WP7
schemas, the landing and release tables, and the reporting view. The three
application roles have no memberships. No new role owns an operational table.
Database administrators remain trusted. Creation of new reporting tables does
not automatically grant BI access. Each new view needs explicit review and a
grant. Default public function execution was removed for the owner and dbt.

PostgreSQL combines privileges received directly, via roles and through
PUBLIC. The existing database already restricted CONNECT and public schema
creation. TEMP was inherited through PUBLIC. Setup preserves it for existing
non-superuser logins with CONNECT before revoking PUBLIC TEMP here. There
were zero such existing logins at inspection. Existing superusers retain it.
Future local logins needing temporary tables require a specific grant.
Other databases are unchanged. The cluster still has two other connectable
databases via PUBLIC for the BI role. This matrix covers NexusAI only.
See [PostgreSQL privileges](https://www.postgresql.org/docs/17/ddl-priv.html)
and [view permissions](https://www.postgresql.org/docs/17/sql-createview.html).

## Setup and repeatability

Run the Python entry point from the repository root with the WP7.2 environment.
The first command provisions and tests. The second runs tests only. The third
checks the existing dbt analysis under the dedicated login.

```powershell
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/wp73_access.py --setup
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/wp73_access.py
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/verify_baseline.py
```

The SQL file `infrastructure/postgres/11_wp7_access.sql` is part of the Python
transaction. Do not execute it separately in autocommit mode. The local .env
administrator is used for provisioning and rollback-only fixture checks.
The runner serializes setup through a transaction lock, checks role markers,
membership, schema ownership and table grants, and commits before testing
real logins. Errors before commit roll back database changes. If a post-commit
login test fails, the applied configuration remains for investigation.
Rerunning on the same configuration preserves credentials and data. A role
collision, lost credential file, or unexpected privileges require review.
CREATE IF NOT EXISTS is not a schema migration mechanism.

Generated passwords stay in Git-ignored .env.wp7. The database receives SCRAM
verifiers. Keep .env and .env.wp7 private, including backups. The local
developer can read all three secrets. For deployment, deliver each secret
separately through a secret manager. Never distribute the combined file to a
report user. The dbt baseline runner requires the dedicated password and has
no administrator fallback. The verification runner needs the admin account
for testing the owner-controlled publication boundary.

## Release boundary

The exporter can append a candidate with a Gold run UUID, Silver version,
KPI table version, observation count and failure count. It cannot change
receipt time, read candidates, update them or promote them. A primary key
rejects duplicate run IDs. This is only a guard against duplicate inserts.
Safe synchronization and replay comparison remain WP7.8 work.

A private release stores an independent copy. The reporting view selects
one committed SUCCESS release with both verification and publication times,
ordered by publication time with a deterministic UUID tie-break. An enforced
constraint requires verification at or before publication. A filtered view
avoids exposing intermediate rows or granting readers direct table access.
A direct BI grant on dbt marts would expose builds before validation.
A shared writer login would allow a loader to approve its own data.

The view labels synthetic Delta batch data explicitly and returns the
publication ID and both versions. Observations count accepted measurements.
Failures count true machine_failure flags. The percentage is 100 times
failures divided by observations, rounded to two decimals. It measures the
share of accepted observations flagged as failed. Empty releases are rejected.
There is no union with PostgreSQL observations or simulated streaming events.

No automatic publishing login or workflow exists. The owner is trusted to
attest a release. SQL constraints cannot authenticate a Delta manifest.
A future publisher must read a successful WP6 manifest, validate the ID,
versions, counts and independent calculations, then publish the complete
release atomically. Multi-table synchronization, live Lakehouse lineage in
Power BI and actual dashboard refreshes remain unverified.

## Evidence

- Provisioned twice with existing passwords preserved. All six schema owners
  matched. All three application logins authenticated separately.
- Each role passed 13 prohibited-operation tests requiring SQLSTATE 42501.
  A different error or a successful prohibited operation fails the check.
  Catalog checks also covered writes to existing operational and BI tables.
- dbt created temporary test fixtures as ordinary tables inside each of its
  three schemas, then rolled back. The exporter inserted a candidate and
  rolled it back. The real BI login could select the empty view.
- Two illegal publication attempts raised check violations. Incomplete,
  failed and unverified fixtures remained hidden. Under the BI role, a
  verified fixture showed 3 failures in 100 observations, 3.00%, its test
  UUID and versions 1 and 2. A second authenticated BI session saw no
  uncommitted changes. Rollback left zero candidates and zero releases.
- dbt debug, parse and show passed using nexusai_dbt. The read-only query
  returned 10,000 synthetic operational observations, 339 failures and 3.39%.
  Existing counts were 10,000 products, 13 ingestion runs and 10,016
  operational streaming events.
- After provisioning, the original separate Ubuntu suites passed with
  native exit 0 each. WP1–WP5 passed 466 tests in 167.44 seconds and WP6
  passed 85 tests in 308.87 seconds. The 39 denial checks are separate
  from those 551 tests. The Git-visible file scan found zero occurrences
  of the three generated passwords.
