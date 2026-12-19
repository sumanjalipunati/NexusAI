# Airflow Metadata Database Setup

## Purpose

Airflow uses a dedicated PostgreSQL database to store DAG definitions,
task states, execution history, scheduling information and retries.

## Architecture

PostgreSQL server: nexusai-postgres

Business database:
- Database: nexusai
- User: nexusai_user

Airflow metadata database:
- Database: airflow_metadata
- User: airflow_user

## Initial provisioning

Start PostgreSQL:

    docker compose up -d

Open the PostgreSQL administrative terminal:

    docker exec -it nexusai-postgres psql -U nexusai_user -d postgres

For a fresh installation, execute:

    CREATE ROLE airflow_user WITH LOGIN;
    \password airflow_user
    CREATE DATABASE airflow_metadata OWNER airflow_user;

Enter a strong password when prompted.

Restrict database access:

    REVOKE CONNECT ON DATABASE nexusai FROM PUBLIC;
    REVOKE CONNECT ON DATABASE airflow_metadata FROM PUBLIC;
    GRANT CONNECT ON DATABASE nexusai TO nexusai_user;
    GRANT CONNECT ON DATABASE airflow_metadata TO airflow_user;

Exit PostgreSQL:

    \q

## Environment configuration

Use .env.example as the configuration template.

Set AIRFLOW__DATABASE__SQL_ALCHEMY_CONN in the local .env file
using the actual Airflow database password.

URL-encode special characters in the connection-string password.

Never commit the actual .env file.

## Metadata initialization

    docker run --rm --network nexusai_default --env-file .env apache/airflow:3.1.0-python3.11 airflow db check

    docker run --rm --network nexusai_default --env-file .env apache/airflow:3.1.0-python3.11 airflow db migrate

## Start Airflow

    docker compose -f docker-compose.yml -f docker-compose.airflow.yml up -d

Dashboard: http://localhost:8080

## Limitations

This configuration is intended for local development.

Both databases share one PostgreSQL server.
The business database administrator retains superuser privileges.
Production deployment requires stronger isolation, restricted service
accounts, managed secrets, backups and recovery procedures.

Do not repeat initial role and database creation on an existing installation.
