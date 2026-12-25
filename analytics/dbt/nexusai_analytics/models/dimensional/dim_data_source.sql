select source_id, source_name, source_type, is_active, population
from {{ ref('stg_metadata__data_sources') }}
