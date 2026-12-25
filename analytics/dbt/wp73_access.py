"""Provision or verify WP7.3 on the existing local PostgreSQL database."""
import argparse
from contextlib import closing, contextmanager
from pathlib import Path
import secrets
from uuid import uuid4

import psycopg2
import yaml
from psycopg2 import extensions, sql
from dotenv import dotenv_values

ROOT = Path(__file__).resolve().parents[2]
KEYS = ROOT / ".env.wp7"
DBT = "nexusai_dbt"
EXPORT = "nexusai_lakehouse_exporter"
BI = "nexusai_bi_reader"
OWNER = "nexusai_wp7_owner"
PUBLISH = "nexusai_publisher"
ROLES = {DBT: "WP7_DBT_PASSWORD", EXPORT: "WP7_EXPORT_PASSWORD", BI: "WP7_BI_PASSWORD",
         PUBLISH: "WP7_PUBLISH_PASSWORD"}


@contextmanager
def connection(role=None):
    config = dotenv_values(ROOT / ".env", interpolate=False)
    password = (dotenv_values(KEYS, interpolate=False)[ROLES[role]]
                if role else config["POSTGRES_PASSWORD"])
    with closing(psycopg2.connect(
        host="127.0.0.1", port=int(config["POSTGRES_PORT"]), dbname=config["POSTGRES_DB"],
        user=role or config["POSTGRES_USER"], password=password, connect_timeout=10,
        options="-c statement_timeout=15000 -c lock_timeout=3000"
    )) as db:
        with db.cursor() as cur:
            yield cur
        # Closing without commit rolls all verification fixtures back.


def require(condition, label):
    if not condition:
        raise RuntimeError(label)


def setup():
    with connection() as cur:
        cur.execute("SELECT pg_advisory_xact_lock(730073)")
        cur.execute("SELECT rolname FROM pg_roles WHERE rolname=ANY(%s)", (list(ROLES),))
        existing = {row[0] for row in cur}
        if not KEYS.exists():
            require(not existing, "Missing local secrets for existing roles")
            with KEYS.open("x", encoding="ascii") as out:
                for key in ROLES.values():
                    print(f"{key}={secrets.token_urlsafe(36)}", file=out)
        if PUBLISH not in existing and ROLES[PUBLISH] not in dotenv_values(KEYS, interpolate=False):
            with KEYS.open("a", encoding="ascii") as out:
                print(f"\n{ROLES[PUBLISH]}={secrets.token_urlsafe(36)}", file=out)
        passwords = dotenv_values(KEYS, interpolate=False)
        require(all(passwords.get(key) for key in ROLES.values()), "Missing role secret")
        cur.execute((ROOT / "infrastructure/postgres/11_wp7_access.sql").read_text(encoding="utf-8"))
        cur.execute((ROOT / "infrastructure/postgres/12_wp74_sources.sql").read_text(encoding="utf-8"))
        cur.execute((ROOT / "infrastructure/postgres/13_wp78_publication.sql").read_text(encoding="utf-8"))
        for role, key in ROLES.items():
            if role not in existing:
                verifier = extensions.encrypt_password(passwords[key], role, cur.connection,
                                                       algorithm="scram-sha-256")
                cur.execute(sql.SQL("ALTER ROLE {} LOGIN PASSWORD %s").format(
                    sql.Identifier(role)), (verifier,))
            else:
                with connection(role):
                    pass
        # Reject unexpected inherited/legacy grants before the migration commits.
        for role in ROLES:
            cur.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(role)))
            check_permissions(cur, role)
            cur.execute("RESET ROLE")
        cur.connection.commit()
    print("Setup committed. Existing passwords preserved.")


def deny(cur, query):
    cur.execute("SAVEPOINT negative_test")
    try:
        cur.execute(query)
    except psycopg2.errors.InsufficientPrivilege:
        cur.execute("ROLLBACK TO negative_test")
    else:
        raise RuntimeError("Unexpected permission: " + query.split()[0])


def check_permissions(cur, role):
    cur.execute("""SELECT current_user,rolcanlogin AND NOT (rolsuper OR rolcreatedb
        OR rolcreaterole OR rolreplication OR rolbypassrls
        OR has_database_privilege(current_database(),'CREATE')
        OR has_database_privilege(current_database(),'TEMP'))
        FROM pg_roles WHERE rolname=current_user""")
    require(cur.fetchone() == (role, True), "Role flags")
    cur.execute("""SELECT nspname FROM pg_namespace
        WHERE has_schema_privilege(oid,'CREATE')""")
    expected = {'dbt_staging','dbt_intermediate','dbt_marts'} if role == DBT else set()
    require({r[0] for r in cur} == expected, "Unexpected schema creation access")
    cur.execute("""SELECT n.nspname, c.relname,
        has_any_column_privilege(c.oid,'SELECT'),
        has_any_column_privilege(c.oid,'INSERT'),
        has_any_column_privilege(c.oid,'UPDATE,REFERENCES')
        OR has_table_privilege(c.oid,'DELETE,TRUNCATE,TRIGGER,MAINTAIN')
        FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname !~ '^pg_' AND n.nspname <> 'information_schema'
        AND c.relkind IN ('r','v','m','p','f')""")
    relations = list(cur)
    approved = {}
    contract = ROOT / "analytics/dbt/nexusai_analytics/models/staging/sources.yml"
    for source in yaml.safe_load(contract.read_text(encoding="utf-8"))["sources"]:
        for table in source["tables"]:
            approved[source["schema"] + "." + table["name"]] = {
                column["name"] for column in table["columns"]}
    if role == DBT:
        for name, columns in approved.items():
            cur.execute("""SELECT attname FROM pg_attribute WHERE attrelid=%s::regclass
                AND attnum>0 AND NOT attisdropped
                AND has_column_privilege(attrelid,attnum,'SELECT')""", (name,))
            require({r[0] for r in cur} == columns, "Column grant mismatch: " + name)
    readable = {
        DBT: set(approved),
        BI: {'bi.synthetic_batch_kpis','bi.published_gold'}, EXPORT: set(), PUBLISH: set()
    }
    for schema, table, read, insert, change in relations:
        if schema in expected:
            continue
        name = f"{schema}.{table}"
        require(not change and read == (name in readable[role])
                and insert == (role == EXPORT and name in {'lakehouse_export.batch_kpi_candidates',
                                                           'lakehouse_export.gold_candidates'}),
                "Unexpected table access: " + name)
    return expected


def verify():
    view = "SELECT * FROM bi.synthetic_batch_kpis"
    insert = """INSERT INTO lakehouse_export.batch_kpi_candidates
        (gold_run_id,silver_version,gold_version,observations,failures)
        VALUES (gen_random_uuid(),1,1,100,3)"""
    for role in ROLES:
        with connection(role) as cur:
            expected = check_permissions(cur, role)
            negatives = [
                "SET ROLE nexusai_wp7_owner",
                "UPDATE core.equipment_observations SET machine_failure=false WHERE false",
                "INSERT INTO core.equipment_observations DEFAULT VALUES",
                "CREATE TEMP TABLE wp73_probe(id int)",
                "CREATE TABLE public.wp73_probe(id int)",
                "SELECT * FROM wp7_private.batch_releases",
                "UPDATE wp7_private.batch_releases SET published_at=now() WHERE false",
                "SELECT * FROM lakehouse_export.batch_kpi_candidates",
                "UPDATE lakehouse_export.batch_kpi_candidates SET failures=0 WHERE false",
                "CREATE TABLE bi.wp73_probe(id int)",
            ]
            if role == DBT:
                cur.execute("SELECT count(observation_id) FROM core.equipment_observations")
                require(cur.fetchone()[0] > 0, "Empty operational source")
                for schema in expected:
                    cur.execute(sql.SQL("CREATE TABLE {}.wp73_probe AS SELECT 1 AS id")
                                .format(sql.Identifier(schema)))
                negatives += ["SELECT created_at FROM core.equipment_observations",
                              "SELECT source_uri FROM metadata.data_sources",
                              "SELECT error_message FROM metadata.ingestion_runs",
                              "SELECT raw_payload FROM streaming.equipment_events"]
            else:
                negatives += ["SELECT observation_id FROM core.equipment_observations",
                              "CREATE TABLE dbt_marts.wp73_probe(id int)",
                              "SELECT * FROM dbt_marts.dim_product",
                              "SELECT * FROM dbt_marts.fct_equipment_observations",
                              "SELECT * FROM dbt_marts.fct_ingestion_runs",
                              "SELECT * FROM dbt_marts.fct_streaming_events",
                              "SELECT * FROM dbt_marts.bridge_observation_failures",
                              "SELECT * FROM dbt_intermediate.int_equipment_measurements",
                              "SELECT * FROM dbt_intermediate.int_streaming_event_metrics",
                              "SELECT * FROM dbt_staging.stg_core__equipment_observations",
                              "SELECT * FROM dbt_staging.stg_streaming__equipment_events"]
            negatives.append("SELECT * FROM lakehouse_export.gold_candidates")
            if role != PUBLISH:
                negatives.append("SELECT wp7_private.promote(gen_random_uuid(),gen_random_uuid())")
            if role != BI:
                negatives.append("SELECT * FROM bi.published_gold")
            if role != DBT:
                negatives.append("SELECT * FROM lakehouse_export.checked_gold")
            if role == EXPORT:
                cur.execute(insert)
            else:
                negatives.append(insert)
            if role == BI:
                cur.execute(view)
                print("Legacy synthetic_batch_kpis rows:", len(cur.fetchall()))
                cur.execute("select edition, count(distinct kind) from bi.published_gold group by edition")
                editions = cur.fetchall()
                require(all(count == 2 for _, count in editions), "Incomplete edition")
                print("Complete Gold editions visible to BI:", len(editions))
            else:
                negatives.append(view)
            for statement in negatives:
                deny(cur, statement)
            print(role, "allowed operations passed,", len(negatives), "denied with 42501")
    verify_publication(view)


def verify_publication(view):
    # Controlled fixtures are visible only inside this uncommitted transaction.
    with connection() as cur, connection(BI) as reader:
        reader.execute(view)
        before = reader.fetchall()
        cur.execute("SET LOCAL ROLE nexusai_wp7_owner")
        release = str(uuid4())
        stmt = """INSERT INTO wp7_private.batch_releases VALUES
            (%s,1,2,100,3,%s,%s,%s)"""
        for status, verified in [('SUCCESS', None), ('FAILED', '2099-01-01')]:
            cur.execute("SAVEPOINT invalid_release")
            try:
                cur.execute(stmt, (str(uuid4()), status, verified, '2099-01-02'))
            except psycopg2.errors.CheckViolation:
                cur.execute("ROLLBACK TO invalid_release")
            else:
                raise RuntimeError("Invalid publication was accepted")
        for status, verified in [('PENDING', None), ('FAILED', None), ('SUCCESS', None),
                                 ('SUCCESS', '2099-01-01')]:
            cur.execute(stmt, (str(uuid4()), status, verified, None))
        cur.execute("SET LOCAL ROLE nexusai_bi_reader")
        cur.execute(view)
        require(cur.fetchall() == before, "Incomplete publication visible")
        cur.execute("SET LOCAL ROLE nexusai_wp7_owner")
        cur.execute(stmt, (release, 'SUCCESS', '2099-01-01', '2099-01-02'))
        cur.execute("SET LOCAL ROLE nexusai_bi_reader")
        cur.execute(view)
        rows = cur.fetchall()
        require(len(rows) == 1 and rows[0][:8] == (
            'synthetic_delta_batch', True, release, 1, 2, 100, 3, 3), "Release lineage")
        reader.execute(view)
        require(reader.fetchall() == before, "Uncommitted publication visible")
    with connection(BI) as reader:
        reader.execute(view)
        require(reader.fetchall() == before, "Fixture persisted")
    print("Incomplete, failed, unverified and uncommitted rows hidden. Verified fixture passed.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--setup", action="store_true")
    args = parser.parse_args()
    try:
        if args.setup:
            setup()
        verify()
    except psycopg2.Error as exc:
        # Never echo credentials, password verifiers or connection strings.
        print("Database check failed:", exc.pgcode, exc.diag.statement_position)
        raise SystemExit(1) from None
