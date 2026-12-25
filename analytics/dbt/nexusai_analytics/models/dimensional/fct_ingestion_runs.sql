select r.*, (started_at at time zone 'UTC')::date as run_start_date_utc
from {{ ref('int_ingestion_run_metrics') }} r
