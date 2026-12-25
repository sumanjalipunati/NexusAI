select run_id
from {{ ref('stg_metadata__ingestion_runs') }}
where records_inserted > records_accepted
   or least(records_read, records_accepted, records_rejected, records_inserted) < 0
   or (status = 'SUCCESS' and records_read <> records_accepted + records_rejected)
   or (status in ('SUCCESS','FAILED') and completed_at is null)
   or completed_at < started_at
