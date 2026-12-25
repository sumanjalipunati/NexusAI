select r.*,
    extract(epoch from completed_at - started_at) as duration_seconds,
    case when status = 'SUCCESS' then records_accepted - records_inserted end as records_skipped,
    case when status = 'SUCCESS' then
        round(100.0 * records_accepted / nullif(records_read, 0), 2)
    end as acceptance_rate_pct,
    case when status = 'SUCCESS' then
        round(100.0 * records_rejected / nullif(records_read, 0), 2)
    end as rejection_rate_pct
from {{ ref('stg_metadata__ingestion_runs') }} r
