select 'event' as issue from {{ ref('mart_streaming_performance') }}
having coalesce(sum(events),0) <> (select count(*) from {{ source('streaming','equipment_events') }})
    or coalesce(sum(failures),0) <> (select count(*) from {{ source('streaming','equipment_events') }} where machine_failure)
union all
select 'load' from {{ ref('mart_ingestion_health') }}
having coalesce(sum(attempts),0) <> (select count(*) from {{ source('metadata','ingestion_runs') }})
    or sum(read_rows) is distinct from (select sum(records_read) from {{ source('metadata','ingestion_runs') }} where status='SUCCESS')
    or sum(read_rows) is distinct from sum(accepted+rejected)
