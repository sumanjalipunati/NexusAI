-- One operational ingestion attempt, including failures and retries.
select
    run_id,
    source_id,
    status,
    started_at,
    completed_at,
    records_read,
    records_accepted,
    records_rejected,
    records_inserted,
    'operational_ingestion_metadata'::text as population
from {{ source('metadata', 'ingestion_runs') }}
