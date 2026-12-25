select k.source_id,k.population,d.failure_code,d.failure_name,k.observations,
       count(b.observation_key) as occurrences,
       round(100.0 * count(b.observation_key)/nullif(k.observations,0),2) as occurrence_rate_pct
from {{ ref('mart_equipment_kpis') }} k
cross join {{ ref('dim_failure_type') }} d
left join {{ ref('bridge_observation_failures') }} b using (source_id, failure_code)
group by k.source_id,k.population,d.failure_code,d.failure_name,k.observations
