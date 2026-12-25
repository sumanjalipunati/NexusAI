select o.source_id, o.population, coalesce(p.product_type,'Unknown') as product_type,
       {{ operational_kpis() }}
from {{ ref('fct_equipment_observations') }} o
left join {{ ref('dim_product') }} p using (product_key)
group by o.source_id, o.population, coalesce(p.product_type,'Unknown')
