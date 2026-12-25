-- Executed in one transaction by analytics/dbt/wp73_access.py.
-- Only the bootstrap login can assume the private publication owner here.
DO $setup$
DECLARE
    r text;
    s text;
    marker text := 'NexusAI WP7 / ' || current_database();
BEGIN
    FOREACH r IN ARRAY ARRAY['nexusai_wp7_owner','nexusai_dbt',
        'nexusai_lakehouse_exporter','nexusai_bi_reader'] LOOP
        IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname=r) THEN
            EXECUTE format('CREATE ROLE %I NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS', r);
            EXECUTE format('COMMENT ON ROLE %I IS %L', r, marker);
        ELSIF EXISTS (
            SELECT FROM pg_roles p WHERE rolname=r AND (
                shobj_description(p.oid,'pg_authid') IS DISTINCT FROM marker
                OR rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication
                OR rolbypassrls OR rolinherit OR (r='nexusai_wp7_owner' AND rolcanlogin)
                OR EXISTS (SELECT FROM pg_auth_members WHERE member=p.oid OR roleid=p.oid)
            )
        ) THEN
            RAISE EXCEPTION 'Unexpected role or membership: %', r;
        END IF;
        IF r <> 'nexusai_wp7_owner' THEN
            EXECUTE format('GRANT CONNECT ON DATABASE %I TO %I',current_database(),r);
        END IF;
    END LOOP;

    -- PostgreSQL has no per-user DENY overriding PUBLIC. Keep existing
    -- logins' effective TEMP privilege before restricting the database.
    IF has_database_privilege('public',current_database(),'TEMP') THEN
        FOR r IN SELECT rolname FROM pg_roles WHERE rolcanlogin AND NOT rolsuper
            AND rolname NOT IN ('nexusai_dbt','nexusai_lakehouse_exporter','nexusai_bi_reader')
            AND has_database_privilege(oid,current_database(),'CONNECT')
        LOOP
            EXECUTE format('GRANT TEMP ON DATABASE %I TO %I',current_database(),r);
        END LOOP;
        EXECUTE format('REVOKE TEMP ON DATABASE %I FROM PUBLIC',current_database());
    END IF;
    FOREACH s IN ARRAY ARRAY['lakehouse_export','dbt_staging','dbt_intermediate',
                             'dbt_marts','wp7_private','bi'] LOOP
        EXECUTE format('CREATE SCHEMA IF NOT EXISTS %I AUTHORIZATION nexusai_wp7_owner',s);
        IF NOT EXISTS (SELECT FROM pg_namespace WHERE nspname=s AND
                        nspowner='nexusai_wp7_owner'::regrole) THEN
            RAISE EXCEPTION 'Unexpected schema owner for %',s;
        END IF;
        EXECUTE format('REVOKE ALL ON SCHEMA %I FROM PUBLIC',s);
    END LOOP;
END
$setup$;

GRANT USAGE ON SCHEMA core,analytics TO nexusai_dbt;
GRANT SELECT(source_id,observation_id,machine_failure)
    ON core.equipment_observations TO nexusai_dbt;
GRANT SELECT(source_id,total_observations,machine_failures,failure_rate_pct)
    ON analytics.v_failure_summary TO nexusai_dbt;

SET LOCAL ROLE nexusai_wp7_owner;
GRANT USAGE,CREATE ON SCHEMA dbt_staging,dbt_intermediate,dbt_marts TO nexusai_dbt;
GRANT USAGE ON SCHEMA lakehouse_export TO nexusai_lakehouse_exporter;
GRANT USAGE ON SCHEMA bi TO nexusai_bi_reader;

-- Untrusted landing records. No consumer or transformation grant.
CREATE TABLE IF NOT EXISTS lakehouse_export.batch_kpi_candidates (
    gold_run_id uuid PRIMARY KEY,
    silver_version bigint NOT NULL CHECK (silver_version >= 0),
    gold_version bigint NOT NULL CHECK (gold_version >= 0),
    observations bigint NOT NULL CHECK (observations > 0),
    failures bigint NOT NULL CHECK (failures BETWEEN 0 AND observations),
    received_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
GRANT INSERT(gold_run_id,silver_version,gold_version,observations,failures)
    ON lakehouse_export.batch_kpi_candidates TO nexusai_lakehouse_exporter;

-- Separate owner-controlled copy. No application role can attest a release.
CREATE TABLE IF NOT EXISTS wp7_private.batch_releases (
    gold_run_id uuid PRIMARY KEY,
    silver_version bigint NOT NULL CHECK (silver_version >= 0),
    gold_version bigint NOT NULL CHECK (gold_version >= 0),
    observations bigint NOT NULL CHECK (observations > 0),
    failures bigint NOT NULL CHECK (failures BETWEEN 0 AND observations),
    source_status text NOT NULL CHECK (source_status IN ('PENDING','SUCCESS','FAILED')),
    verified_at timestamptz,
    published_at timestamptz,
    CHECK (published_at IS NULL OR (source_status='SUCCESS'
           AND verified_at IS NOT NULL AND verified_at <= published_at))
);

CREATE OR REPLACE VIEW bi.synthetic_batch_kpis WITH (security_barrier=true) AS
SELECT 'synthetic_delta_batch'::text AS population, true AS is_synthetic,
       gold_run_id, silver_version, gold_version, observations, failures,
       round(100.0 * failures / observations,2) AS failure_rate_pct,
       verified_at, published_at
FROM wp7_private.batch_releases
WHERE source_status='SUCCESS' AND verified_at IS NOT NULL AND published_at IS NOT NULL
ORDER BY published_at DESC, gold_run_id DESC LIMIT 1;

GRANT SELECT ON bi.synthetic_batch_kpis TO nexusai_bi_reader;
RESET ROLE;

-- Newly created functions must not become callable through the PUBLIC default.
ALTER DEFAULT PRIVILEGES FOR ROLE nexusai_dbt REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
ALTER DEFAULT PRIVILEGES FOR ROLE nexusai_wp7_owner REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
