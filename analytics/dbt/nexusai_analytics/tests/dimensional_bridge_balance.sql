with expected as (
    select source_id, observation_id, ingestion_run_id, population, is_synthetic, failure_category
    from {{ ref('int_observation_failure_categories') }}
), joined as (
    select b.source_id, b.observation_id, b.ingestion_run_id, b.population,
           b.is_synthetic, c.failure_code
    from {{ ref('bridge_observation_failures') }} b
    join {{ ref('dim_failure_type') }} c using (failure_code)
    join {{ ref('fct_equipment_observations') }} o
        using (observation_key, source_id, observation_id, ingestion_run_id, population, is_synthetic)
)
(select * from expected except all select * from joined)
union all
(select * from joined except all select * from expected)
