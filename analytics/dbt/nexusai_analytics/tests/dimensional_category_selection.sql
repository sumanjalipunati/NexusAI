-- Selecting any number of codes must count an observation at most once.
with selected as (
    select o.source_id, o.observation_id, o.machine_failure
    from {{ ref('fct_equipment_observations') }} o
    where exists (
        select 1 from {{ ref('bridge_observation_failures') }} b
        where b.observation_key = o.observation_key
    )
), expected as (
    select source_id, observation_id, machine_failure
    from {{ ref('int_equipment_failure_flags') }}
    where category_count > 0
)
(select * from selected except all select * from expected)
union all
(select * from expected except all select * from selected)
