select s.source_id, 'synthetic_postgresql_batch'::text as population,
       {{ operational_kpis() }}
from {{ ref('dim_data_source') }} s
left join {{ ref('fct_equipment_observations') }} o using (source_id)
group by s.source_id
