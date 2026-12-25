select distinct {{ scoped_key('simulation', ['source_system','simulation_run_id','equipment_id']) }} as equipment_key,
       source_system, simulation_run_id, equipment_id, population, is_synthetic
from {{ ref('int_streaming_event_metrics') }}
