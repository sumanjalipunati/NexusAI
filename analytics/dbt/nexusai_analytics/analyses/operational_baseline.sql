-- Synthetic PostgreSQL observations only. Never combine with Delta or simulations.
with calculated as (
    select source_id,
           count(*) as observations,
           count(distinct observation_id) as distinct_ids,
           count(*) filter (where machine_failure) as failures,
           count(*) filter (where machine_failure is null) as missing_flags,
           round(100.0 * count(*) filter (where machine_failure)
                 / nullif(count(*), 0), 2) as rate_pct
    from core.equipment_observations
    group by source_id
)
select 'synthetic_postgresql_batch' as population,
       current_setting('transaction_read_only') as read_only,
       c.source_id, c.observations, c.failures, c.rate_pct,
       (c.observations = c.distinct_ids and c.missing_flags = 0
        and c.observations = v.total_observations
        and c.failures = v.machine_failures
        and c.rate_pct = v.failure_rate_pct) as reconciled
from calculated c
full join analytics.v_failure_summary v using (source_id)
