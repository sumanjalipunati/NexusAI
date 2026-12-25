select run_id
from {{ ref('int_ingestion_run_metrics') }}
where (completed_at is null) <> (duration_seconds is null)
   or duration_seconds < 0
   or (status <> 'SUCCESS' and num_nonnulls(records_skipped, acceptance_rate_pct, rejection_rate_pct) > 0)
   or (status = 'SUCCESS' and (
       records_skipped + records_inserted is distinct from records_accepted
       or (records_read = 0 and num_nonnulls(acceptance_rate_pct, rejection_rate_pct) > 0)
       or (records_read > 0 and (
           num_nulls(acceptance_rate_pct, rejection_rate_pct) > 0
           or abs(acceptance_rate_pct + rejection_rate_pct - 100) > 0.01
           or abs(acceptance_rate_pct * records_read - 100.0 * records_accepted) > 0.005 * records_read
           or abs(rejection_rate_pct * records_read - 100.0 * records_rejected) > 0.005 * records_read
       ))
   ))
