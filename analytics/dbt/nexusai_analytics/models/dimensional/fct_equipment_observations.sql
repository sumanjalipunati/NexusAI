-- No event time exists for this synthetic batch. Keep processing time for audit.
select {{ scoped_key('observation', ['source_id','observation_id']) }} as observation_key,
       {{ scoped_key('product', ['source_id','product_id']) }} as product_key,
       m.*, f.category_count, f.has_multiple_categories,
       f.failure_without_category, f.category_without_failure
from {{ ref('int_equipment_measurements') }} m
join {{ ref('int_equipment_failure_flags') }} f
    using (source_id, observation_id, product_id, ingestion_run_id)
