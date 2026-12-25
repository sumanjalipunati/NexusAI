with counted as (
    select o.*,
        tool_wear_failure::int + heat_dissipation_failure::int + power_failure::int
        + overstrain_failure::int + random_failure::int as category_count
    from {{ ref('stg_core__equipment_observations') }} o
)
select counted.*,
    category_count > 1 as has_multiple_categories,
    machine_failure and category_count = 0 as failure_without_category,
    not machine_failure and category_count > 0 as category_without_failure
from counted
