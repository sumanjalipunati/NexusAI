-- One registered source. Only the synthetic AI4I source is currently approved.
select
    source_id,
    source_name,
    source_type,
    is_active,
    'operational_ingestion_metadata'::text as population
from {{ source('metadata', 'data_sources') }}
