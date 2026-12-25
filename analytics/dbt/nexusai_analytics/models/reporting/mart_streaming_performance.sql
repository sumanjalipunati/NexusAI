select o.equipment_key,o.simulation_run_id,o.event_date_utc,o.population,
       count(*) as events,count(o.machine_failure) as known_labels,
       count(*) filter(where o.machine_failure) as failures,
       round(100.0*count(*) filter(where o.machine_failure)/nullif(count(o.machine_failure),0),2) as failure_rate_pct,
       avg(o.event_to_storage_seconds) as avg_elapsed_seconds,
       max(o.event_time_utc) as last_event_utc
from {{ ref('fct_streaming_events') }} o
group by o.equipment_key,o.simulation_run_id,o.event_date_utc,o.population
