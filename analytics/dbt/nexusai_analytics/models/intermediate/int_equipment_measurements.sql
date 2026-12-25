select o.*, {{ equipment_metrics() }}
from {{ ref('stg_core__equipment_observations') }} o
