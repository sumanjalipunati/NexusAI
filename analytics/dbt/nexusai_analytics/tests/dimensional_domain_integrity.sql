-- Protect against silently adding orphan dimension records and unused code drift.
select 'unreferenced equipment' as issue
from {{ ref('dim_equipment') }} q
where not exists (
    select 1 from {{ ref('fct_streaming_events') }} e
    where e.equipment_key = q.equipment_key
)
union all
select 'failure dictionary'
from {{ ref('dim_failure_type') }}
having count(*) <> 5 or count(distinct failure_name) <> 5
    or count(*) filter (where failure_code in ('HDF','TWF','RNF','OSF','PWF')) <> 5
union all
select 'unexpected event timestamp'
from information_schema.columns
where table_schema = 'dbt_marts' and table_name = 'fct_equipment_observations'
    and column_name in ('event_date_utc','event_time_utc','observation_timestamp')
