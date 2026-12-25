-- Pivot the bridge back to one row per observation and compare each flag.
with categories as (
    select source_id, observation_id, ingestion_run_id, population, is_synthetic,
        count(*) as n,
        bool_or(failure_category = 'TWF') as twf,
        bool_or(failure_category = 'HDF') as hdf,
        bool_or(failure_category = 'PWF') as pwf,
        bool_or(failure_category = 'OSF') as osf,
        bool_or(failure_category = 'RNF') as rnf
    from {{ ref('int_observation_failure_categories') }}
    group by source_id, observation_id, ingestion_run_id, population, is_synthetic
)
select source_id, observation_id
from {{ ref('int_equipment_failure_flags') }} f
full join categories c using (source_id, observation_id, ingestion_run_id, population, is_synthetic)
where f.category_count is distinct from coalesce(c.n, 0)
    or f.tool_wear_failure is distinct from coalesce(c.twf, false)
    or f.heat_dissipation_failure is distinct from coalesce(c.hdf, false)
    or f.power_failure is distinct from coalesce(c.pwf, false)
    or f.overstrain_failure is distinct from coalesce(c.osf, false)
    or f.random_failure is distinct from coalesce(c.rnf, false)
    or f.has_multiple_categories is distinct from (coalesce(c.n, 0) > 1)
    or f.failure_without_category is distinct from (f.machine_failure and c.n is null)
    or f.category_without_failure is distinct from (not f.machine_failure and c.n is not null)
