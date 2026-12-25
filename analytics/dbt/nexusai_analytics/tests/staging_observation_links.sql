-- Keys are scoped to a source. Failed or unrelated runs cannot own accepted rows.
select o.source_id, o.observation_id
from {{ ref('stg_core__equipment_observations') }} o
left join {{ ref('stg_core__products') }} p using (source_id, product_id)
left join {{ ref('stg_metadata__ingestion_runs') }} r
    on r.source_id = o.source_id and r.run_id = o.ingestion_run_id
where p.product_id is null or r.status is distinct from 'SUCCESS'
