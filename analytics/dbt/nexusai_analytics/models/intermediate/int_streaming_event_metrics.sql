select e.*, {{ equipment_metrics() }},
    extract(epoch from produced_at_utc - event_time_utc) as event_to_production_seconds,
    extract(epoch from persisted_at_utc - produced_at_utc) as production_to_storage_seconds,
    extract(epoch from persisted_at_utc - event_time_utc) as event_to_storage_seconds
from {{ ref('stg_streaming__equipment_events') }} e
