BEGIN;

CREATE TABLE IF NOT EXISTS metadata.data_sources (

    source_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,

    source_name VARCHAR(150) NOT NULL UNIQUE,

    source_type VARCHAR(30) NOT NULL,

    source_uri TEXT,

    description TEXT,

    is_active BOOLEAN NOT NULL DEFAULT TRUE,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT chk_source_type
        CHECK (
            source_type IN (
                'CSV',
                'API',
                'DATABASE',
                'STREAM',
                'DOCUMENT',
                'OTHER'
            )
        )
);


CREATE TABLE IF NOT EXISTS metadata.ingestion_runs (

    run_id UUID PRIMARY KEY,

    source_id BIGINT NOT NULL,

    source_file_name TEXT,

    source_file_hash VARCHAR(64),

    status VARCHAR(20) NOT NULL DEFAULT 'RUNNING',

    started_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    completed_at TIMESTAMPTZ,

    records_read BIGINT NOT NULL DEFAULT 0,

    records_accepted BIGINT NOT NULL DEFAULT 0,

    records_rejected BIGINT NOT NULL DEFAULT 0,

    records_inserted BIGINT NOT NULL DEFAULT 0,

    error_message TEXT,

    CONSTRAINT fk_ingestion_source
        FOREIGN KEY (source_id)
        REFERENCES metadata.data_sources(source_id),

    CONSTRAINT chk_ingestion_status
        CHECK (
            status IN (
                'RUNNING',
                'SUCCESS',
                'FAILED'
            )
        ),

    CONSTRAINT chk_record_counts
        CHECK (
            records_read >= 0
            AND records_accepted >= 0
            AND records_rejected >= 0
            AND records_inserted >= 0
        ),

    CONSTRAINT chk_record_reconciliation
        CHECK (
            records_accepted + records_rejected
            <= records_read
        ),

    CONSTRAINT chk_inserted_records
        CHECK (
            records_inserted <= records_accepted
        ),

    CONSTRAINT chk_completion_time
        CHECK (
            completed_at IS NULL
            OR completed_at >= started_at
        ),

    CONSTRAINT chk_successful_run
        CHECK (
            status <> 'SUCCESS'
            OR (
                completed_at IS NOT NULL
                AND records_accepted + records_rejected
                    = records_read
                AND error_message IS NULL
            )
        ),

    CONSTRAINT chk_failed_run
        CHECK (
            status <> 'FAILED'
            OR (
                completed_at IS NOT NULL
                AND error_message IS NOT NULL
            )
        ),

    CONSTRAINT chk_file_hash
        CHECK (
            source_file_hash IS NULL
            OR source_file_hash ~ '^[0-9a-f]{64}$'
        )
);


CREATE INDEX IF NOT EXISTS idx_ingestion_runs_source_id
    ON metadata.ingestion_runs(source_id);


COMMENT ON TABLE metadata.data_sources IS
    'Registry of data sources used by NexusAI';

COMMENT ON TABLE metadata.ingestion_runs IS
    'Execution history and record-level processing metrics';


COMMIT;
