select {{ scoped_key('simulation', ['source_system','simulation_run_id','equipment_id']) }} as equipment_key,
       (event_time_utc at time zone 'UTC')::date as event_date_utc, e.*
from {{ ref('int_streaming_event_metrics') }} e
