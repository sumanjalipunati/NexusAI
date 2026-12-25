# WP7 local dependencies and entry points

This is a Windows + Ubuntu WSL2 workstation project. Use a private local
PostgreSQL 17 database with the existing WP2 and WP4 schemas. Do not
initialize an existing database or rebuild WP6 data. All commands below
use the repository root in PowerShell unless labelled Ubuntu.

| Environment | Tested components | Responsibility |
|---|---|---|
| Original Windows Python 3.11.9 | requirements.txt | WP1–WP4 application, unchanged |
| Dedicated .venv-dbt Python 3.11.9 | requirements-dbt.txt | dbt-core 1.12.8, dbt-postgres 1.11.0, psycopg2-binary 2.9.13, python-dotenv 1.2.4, PyYAML 6.0.5 |
| Report checks in .venv-dbt | jsonschema 4.26.0, referencing 0.37.0, requests 2.34.2 | Validate Microsoft definitions, field references and import SQL |
| Ubuntu ~/nexusai-venv | Python 3.12.3, Java 17, requirements-lakehouse.txt extending requirements-spark.txt | PySpark 4.0.1, Delta 4.0.0, pandas 2.2.3 and NumPy 1.26.4 |
| Docker Desktop with Compose | postgres:17-alpine, apache/airflow:3.1.0-python3.11 | SQL storage and manual DAG tests using the existing Compose mounts |
| Power BI Desktop | Windows Store 2.161.851.0 | PBIP project, enhanced PBIR pages, TMSL semantic model and PostgreSQL Import |

No new database server, Kafka process, cloud account or hosted BI service
is required. The stored simulation is sufficient. Keep the Python package
sets separate. The frozen Windows file represents this tested environment.
Rebuilding it on another platform and version compatibility with newer
adapters are unverified. Spark requires the previously resolved JVM artifacts
or network access on first use. Run Spark jobs sequentially on small hosts.

## Configuration

- For a fresh analytics environment only, create .venv-dbt using Python 3.11
  and install requirements-dbt.txt in that environment. Use pip check.
- Supply the existing .env settings locally as documented in .env.example.
  The Windows PostgreSQL endpoint here is 127.0.0.1:5432, database nexusai.
  The dbt profile references environment values without storing passwords.
- The admin runner wp73_access.py --setup executes scripts 11, 12 and 13 as
  a single migration. It adds generated .env.wp7 passwords on first setup.
  Preserve that private file. Never ship it with the report or share the
  whole file with a service. Restore missing credentials via an administrator.
- The manual Airflow launcher needs the existing Airflow metadata database
  and Compose settings. Its host worker uses Windows Python, the local dbt
  virtual environment and the default Ubuntu WSL distribution. Keep the
  data/reports bind mount writable. Runtime markers are Git ignored.
- WP6 batch storage defaults to ~/nexusai-data/lakehouse. The simulation
  root in read_published.py is deliberately fixed to
  ~/nexusai-data/streaming_lakehouse_tests/2a7676a8-7e13-42eb-b31a-45794f1f007d.
  Never substitute a failure experiment. Only use a reviewed source identity.
- Standalone, orchestrated and validation entry points are in the
  [handbook](wp7-handbook.md). See the [Power BI guide](../powerbi/README.md)
  before changing a reporting edition. No new credentials belong in M or Git.
