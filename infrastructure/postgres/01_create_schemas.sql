BEGIN;

CREATE SCHEMA IF NOT EXISTS metadata;

CREATE SCHEMA IF NOT EXISTS staging;

CREATE SCHEMA IF NOT EXISTS core;

CREATE SCHEMA IF NOT EXISTS analytics;


COMMENT ON SCHEMA metadata IS
    'Data sources, ingestion history and pipeline metadata';

COMMENT ON SCHEMA staging IS
    'Incoming data awaiting database validation and loading';

COMMENT ON SCHEMA core IS
    'Validated and standardized operational data';

COMMENT ON SCHEMA analytics IS
    'Analytical views and reporting structures';

COMMIT;