-- Preserve the machine_failure flag independently of category occurrences.
with calculated as (
    select source_id, count(*) as observations,
        count(*) filter (where machine_failure) as failures
    from {{ ref('stg_core__equipment_observations') }}
    group by source_id
)
select source_id
from calculated c
full join {{ source('analytics', 'v_failure_summary') }} v using (source_id)
where c.observations is distinct from v.total_observations
   or c.failures is distinct from v.machine_failures
   or round(100.0 * c.failures / nullif(c.observations, 0), 2)
      is distinct from v.failure_rate_pct
