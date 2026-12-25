-- Occurrence grain. Never sum machine_failure over this relation.
select f.source_id, f.observation_id, f.ingestion_run_id, f.population, f.is_synthetic,
       c.failure_category
from {{ ref('int_equipment_failure_flags') }} f
cross join lateral (values
    ('TWF', f.tool_wear_failure),
    ('HDF', f.heat_dissipation_failure),
    ('PWF', f.power_failure),
    ('OSF', f.overstrain_failure),
    ('RNF', f.random_failure)
) c(failure_category, occurred)
where c.occurred is true
