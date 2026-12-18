BEGIN;

ALTER TABLE staging.equipment_observations
ADD COLUMN IF NOT EXISTS source_id BIGINT;

ALTER TABLE staging.equipment_observations
ALTER COLUMN source_id SET NOT NULL;


DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'uq_source_id_name'
          AND conrelid =
              'metadata.data_sources'::regclass
    ) THEN

        ALTER TABLE metadata.data_sources
        ADD CONSTRAINT uq_source_id_name
        UNIQUE (source_id, source_name);

    END IF;
END $$;


ALTER TABLE staging.equipment_observations
DROP CONSTRAINT IF EXISTS fk_staging_source;


ALTER TABLE staging.equipment_observations
ADD CONSTRAINT fk_staging_source
FOREIGN KEY (source_id, source_system)
REFERENCES metadata.data_sources(source_id, source_name);


ALTER TABLE staging.equipment_observations
DROP CONSTRAINT IF EXISTS fk_staging_ingestion_run;


ALTER TABLE staging.equipment_observations
ADD CONSTRAINT fk_staging_ingestion_run
FOREIGN KEY (source_id, ingestion_run_id)
REFERENCES metadata.ingestion_runs(source_id, run_id);


CREATE INDEX IF NOT EXISTS idx_staging_source
ON staging.equipment_observations(source_id);


COMMIT;