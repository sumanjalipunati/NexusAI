-- One trusted login can attest the WP6 reader output, never a BI or dbt login.
DO $$
BEGIN
 IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='nexusai_publisher') THEN
   CREATE ROLE nexusai_publisher NOLOGIN NOINHERIT NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION NOBYPASSRLS;
   EXECUTE format('COMMENT ON ROLE nexusai_publisher IS %L','NexusAI WP7 / '||current_database());
 ELSIF EXISTS (SELECT FROM pg_roles p WHERE rolname='nexusai_publisher' AND
    (shobj_description(oid,'pg_authid') IS DISTINCT FROM 'NexusAI WP7 / '||current_database()
     OR rolinherit OR EXISTS (SELECT FROM pg_auth_members WHERE member=p.oid OR roleid=p.oid))) THEN
   RAISE EXCEPTION 'Unexpected publisher identity';
 END IF;
 EXECUTE format('GRANT CONNECT ON DATABASE %I TO nexusai_publisher', current_database());
END $$;

SET LOCAL ROLE nexusai_wp7_owner;
CREATE TABLE IF NOT EXISTS lakehouse_export.gold_candidates (
    run_id uuid PRIMARY KEY,
    payload jsonb NOT NULL CHECK ((payload->>'run')::uuid IS NOT DISTINCT FROM run_id)
);
GRANT INSERT ON lakehouse_export.gold_candidates TO nexusai_lakehouse_exporter;

CREATE TABLE IF NOT EXISTS wp7_private.checked (
    run_id uuid PRIMARY KEY REFERENCES lakehouse_export.gold_candidates,
    kind text NOT NULL CHECK (kind IN ('batch','simulation')),
    source_id uuid NOT NULL,
    source_version bigint NOT NULL CHECK (source_version>=0),
    verified_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(kind,source_id,source_version)
);
CREATE TABLE IF NOT EXISTS wp7_private.editions (
    edition bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    batch_id uuid NOT NULL REFERENCES wp7_private.checked,
    simulation_id uuid NOT NULL REFERENCES wp7_private.checked,
    published_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(batch_id,simulation_id)
);
CREATE OR REPLACE VIEW lakehouse_export.checked_gold WITH (security_barrier=true) AS
 SELECT r.*, c.payload FROM wp7_private.checked r
 JOIN lakehouse_export.gold_candidates c USING(run_id);
GRANT USAGE ON SCHEMA lakehouse_export TO nexusai_dbt;
GRANT SELECT ON lakehouse_export.checked_gold TO nexusai_dbt;
GRANT USAGE ON SCHEMA wp7_private TO nexusai_publisher;

CREATE OR REPLACE FUNCTION wp7_private.attest(k text,p jsonb) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE rid uuid := (p->>'run')::uuid;
BEGIN
 IF NOT EXISTS (SELECT FROM lakehouse_export.gold_candidates WHERE run_id=rid AND payload=p)
    OR (p->>'records')::bigint < 0 OR p->>'records' IS NULL
    OR jsonb_typeof(p->'data') IS DISTINCT FROM 'object'
    OR jsonb_typeof(p->'outputs') IS DISTINCT FROM 'object' THEN
   RAISE EXCEPTION 'Missing or conflicting candidate';
 END IF;
 INSERT INTO wp7_private.checked(run_id,kind,source_id,source_version)
 VALUES(rid,k,(p->>'source')::uuid,(p->>'version')::bigint)
 ON CONFLICT (run_id) DO NOTHING;
 IF NOT EXISTS (SELECT FROM wp7_private.checked WHERE run_id=rid AND kind=k) THEN
   RAISE EXCEPTION 'Population mismatch';
 END IF;
END $$;

CREATE OR REPLACE FUNCTION wp7_private.promote(b uuid,s uuid) RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE last_row wp7_private.editions; result bigint;
BEGIN
 PERFORM pg_advisory_xact_lock(780078);
 SELECT * INTO last_row FROM wp7_private.editions ORDER BY edition DESC LIMIT 1;
 IF NOT EXISTS (SELECT FROM wp7_private.checked WHERE run_id=b AND kind='batch')
    OR NOT EXISTS (SELECT FROM wp7_private.checked WHERE run_id=s AND kind='simulation') THEN
   RAISE EXCEPTION 'Incomplete edition';
 END IF;
 IF last_row.batch_id=b AND last_row.simulation_id=s THEN RETURN last_row.edition; END IF;
 IF EXISTS (SELECT FROM wp7_private.checked old JOIN wp7_private.checked incoming USING(kind)
    WHERE old.run_id IN (last_row.batch_id,last_row.simulation_id)
      AND incoming.run_id IN (b,s)
      AND (old.source_id<>incoming.source_id OR old.source_version>incoming.source_version)) THEN
   RAISE EXCEPTION 'Stale or changed source';
 END IF;
 INSERT INTO wp7_private.editions(batch_id,simulation_id) VALUES(b,s) RETURNING edition INTO result;
 RETURN result;
END $$;
REVOKE ALL ON FUNCTION wp7_private.attest(text,jsonb),wp7_private.promote(uuid,uuid) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION wp7_private.attest(text,jsonb),wp7_private.promote(uuid,uuid) TO nexusai_publisher;

-- Consumers explicitly select one immutable edition across every Import query.
CREATE OR REPLACE VIEW bi.published_gold WITH (security_barrier=true) AS
 SELECT e.edition,e.published_at,true AS is_synthetic,g.kind,g.run_id,g.source_id,
        g.source_version,g.verified_at,g.payload
 FROM wp7_private.editions e JOIN lakehouse_export.checked_gold g
 ON (e.batch_id=g.run_id AND g.kind='batch') OR (e.simulation_id=g.run_id AND g.kind='simulation');
GRANT SELECT ON bi.published_gold TO nexusai_bi_reader;
RESET ROLE;
