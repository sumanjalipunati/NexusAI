-- Share the generated date range across both joins and the coverage check.
with calendar as materialized (
    select calendar_date, calendar_year from {{ ref('dim_date') }}
), events as (
    select e.event_id, e.event_to_storage_seconds
    from {{ ref('fct_streaming_events') }} e
    join {{ ref('dim_equipment') }} q using (equipment_key, source_system, simulation_run_id,
                                               equipment_id, population, is_synthetic)
    join calendar d on d.calendar_date = e.event_date_utc
    where d.calendar_date = (e.event_time_utc at time zone 'UTC')::date
), runs as (
    select r.run_id, r.records_read, r.records_accepted, r.records_inserted
    from {{ ref('fct_ingestion_runs') }} r
    join {{ ref('dim_data_source') }} s using (source_id)
    join calendar d on d.calendar_date = r.run_start_date_utc
    where d.calendar_date = (r.started_at at time zone 'UTC')::date
)
select 'event' as issue from (
    select event_id, event_to_storage_seconds from {{ ref('int_streaming_event_metrics') }}
    except all select * from events
) missing_events
union all
select 'run' from (
    select run_id, records_read, records_accepted, records_inserted
    from {{ ref('int_ingestion_run_metrics') }}
    except all select * from runs
) missing_runs
union all
select 'calendar' from calendar
having count(*) <> max(calendar_date) - min(calendar_date) + 1
    or min(calendar_date) <> make_date(min(calendar_year), 1, 1)
    or max(calendar_date) <> make_date(max(calendar_year), 12, 31)
