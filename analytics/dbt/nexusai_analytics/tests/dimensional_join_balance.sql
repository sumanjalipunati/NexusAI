-- One-to-many filters must preserve every parent measurement and total.
with source_rows as (
    select source_id, observation_id, machine_failure, mechanical_power_kw
    from {{ ref('int_equipment_measurements') }}
), joined as (
    select o.source_id, o.observation_id, o.machine_failure, o.mechanical_power_kw
    from {{ ref('fct_equipment_observations') }} o
    join {{ ref('dim_data_source') }} s using (source_id)
    join {{ ref('dim_product') }} p on p.product_key = o.product_key
        and p.source_id = o.source_id and p.product_id = o.product_id
    join {{ ref('int_equipment_failure_flags') }} f on f.source_id = o.source_id
        and f.observation_id = o.observation_id and f.category_count = o.category_count
        and f.has_multiple_categories = o.has_multiple_categories
        and f.failure_without_category = o.failure_without_category
        and f.category_without_failure = o.category_without_failure
), expected as (
    select source_id, observation_id, machine_failure, mechanical_power_kw from source_rows
)
(select * from expected except all select * from joined)
union all
(select * from joined except all select * from expected)
