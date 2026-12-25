select event_id
from {{ ref('int_streaming_event_metrics') }}
where event_to_production_seconds < 0
   or production_to_storage_seconds < 0
   or event_to_storage_seconds <> event_to_production_seconds + production_to_storage_seconds
