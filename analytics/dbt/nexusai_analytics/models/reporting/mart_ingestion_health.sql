with totals as (
    select source_id,population,run_start_date_utc,count(*) as attempts,
           count(*) filter(where status='SUCCESS') as succeeded,
           count(*) filter(where status='FAILED') as failed,
           sum(records_read) filter(where status='SUCCESS') as read_rows,
           sum(records_accepted) filter(where status='SUCCESS') as accepted,
           sum(records_rejected) filter(where status='SUCCESS') as rejected,
           sum(records_inserted) filter(where status='SUCCESS') as inserted,
           avg(duration_seconds) filter(where status='SUCCESS') as avg_success_seconds
    from {{ ref('fct_ingestion_runs') }}
    group by source_id,population,run_start_date_utc
)
select totals.*,round(accepted * 100.0/nullif(read_rows,0),2) as acceptance_pct,
       round(rejected * 100.0/nullif(read_rows,0),2) as rejection_pct
from totals
