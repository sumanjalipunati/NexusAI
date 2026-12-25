select {{ scoped_key('observation', ['source_id','observation_id']) }} as observation_key,
       source_id, observation_id, ingestion_run_id, population, is_synthetic,
       failure_category as failure_code
from {{ ref('int_observation_failure_categories') }}
