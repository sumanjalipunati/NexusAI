select o.source_id, o.population, coalesce(o.tool_wear_band_min,'Unknown') as wear_band,
       {{ operational_kpis() }}
from {{ ref('fct_equipment_observations') }} o
group by o.source_id,o.population,coalesce(o.tool_wear_band_min,'Unknown')
