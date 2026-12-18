BEGIN;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conname = 'uq_ingestion_source_run'
          AND conrelid =
              'metadata.ingestion_runs'::regclass
    ) THEN

        ALTER TABLE metadata.ingestion_runs
        ADD CONSTRAINT uq_ingestion_source_run
        UNIQUE (source_id, run_id);

    END IF;
END $$;


ALTER TABLE core.equipment_observations
DROP CONSTRAINT IF EXISTS fk_observation_run;


ALTER TABLE core.equipment_observations
ADD CONSTRAINT fk_observation_run
FOREIGN KEY (source_id, ingestion_run_id)
REFERENCES metadata.ingestion_runs(source_id, run_id);


COMMIT;