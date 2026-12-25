# WP7.2 local dbt verification

WP7.3 update: the baseline runner now requires the dedicated dbt login
and local .env.wp7 file. Follow [WP7.3 setup](wp7-3-access.md) before
running it on a fresh machine. The results below describe WP7.2.

The Windows Python 3.11.9 environment in .venv-dbt excludes system
site packages. We selected the dbt Core 1.x Python CLI for the approved
Python adapter workflow. This check covers Core 1.12.8, dbt-postgres
1.11.0 and python-dotenv 1.2.4. The Windows dependency snapshot lives
in requirements-dbt.txt. The Spark environment remains independent.

## Reproduce from the repository root

Use the first two commands only for a fresh environment. The existing
local PostgreSQL container must be running and .env must contain the
four POSTGRES settings in .env.example. Keep .env private.

```powershell
.\.venv\Scripts\python.exe -m venv .venv-dbt
.\.venv-dbt\Scripts\python.exe -m pip install -r requirements-dbt.txt
.\.venv-dbt\Scripts\python.exe -m pip check
.\.venv-dbt\Scripts\python.exe -B analytics/dbt/verify_baseline.py
```

The runner supplies local settings to child processes. The profile uses
environment references and targets localhost with one thread. The runner
requests read-only transactions through PGOPTIONS and checks the actual
query setting. This is a session default, not a database permission boundary.
Keep this profile limited to verification. Dedicated roles and publication
permissions are future work. Keep generated logs and target files private.

## Observed results

- pip check found no broken requirements.
- dbt debug connected. dbt parse processed the project without partial parsing.
- dbt show executed the analysis without creating tables. Read-only was on.
- Synthetic PostgreSQL source 1 returned 10,000 observations, 339 failed
  observations and 3.39%. The independent core query matched the existing
  summary. The check rejects missing flags, duplicate keys within a source,
  unexpected source populations and mismatched totals.
- The rate measures the fraction of observations marked as failed. Divide
  true machine_failure flags by all rows in the same source, multiply by
  100 and round to two decimals. An empty population fails this baseline.

See [WP7.1](wp7-1-baseline.md) for the separate synthetic Delta batch
and streaming simulation IDs, and the PowerShell investigation.
No dbt model build, Lakehouse export, reporting grants, Airflow task
or Power BI refresh was performed. The 551-test run belongs to WP7.1.
