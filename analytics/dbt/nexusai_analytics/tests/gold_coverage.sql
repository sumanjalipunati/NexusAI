with checked as (
 select run_id,count(distinct dataset) as outputs, min(output_version) as min_version
 from {{ ref('mart_checked_gold') }} group by run_id
)
select run_id from {{ source('lakehouse_export','checked_gold') }} g
left join checked c using(run_id)
where c.outputs is distinct from 3 or c.min_version < 0
   or (g.payload->>'run')::uuid <> g.run_id
   or (g.payload->>'source')::uuid <> g.source_id
   or (g.payload->>'version')::bigint <> g.source_version
