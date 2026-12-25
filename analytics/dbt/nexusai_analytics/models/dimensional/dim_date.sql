with days as (
    select (started_at at time zone 'UTC')::date as d
    from {{ ref('int_ingestion_run_metrics') }}
    union all
    select (event_time_utc at time zone 'UTC')::date
    from {{ ref('int_streaming_event_metrics') }}
), bounds as (
    select date_trunc('year', min(d)::timestamp) as first_day,
           date_trunc('year', max(d)::timestamp) + interval '1 year - 1 day' as last_day
    from days
)
select day_value::date as calendar_date,
       extract(year from day_value)::int as calendar_year,
       extract(quarter from day_value)::int as calendar_quarter,
       extract(month from day_value)::int as month_number,
       extract(isodow from day_value)::int as iso_weekday
from bounds
cross join lateral generate_series(first_day, last_day, interval '1 day') as series(day_value)
