with r as (
 select run_id,dataset,metrics m,source_records from {{ ref('mart_checked_gold') }}
 where row_number>0
), totals as (
 select run_id,sum((m->>'total_observations')::bigint) n,
        sum(coalesce(m->>'total_failures',m->>'failure_observations')::bigint) f
 from r where dataset in ('product_type_summary','streaming_equipment_summary')
 group by run_id
)
select run_id from r left join totals using(run_id)
where (dataset in ('equipment_kpis','streaming_equipment_kpis') and
       (coalesce(n,0) <> (m->>'total_observations')::bigint
        or coalesce(f,0) <> coalesce(m->>'total_failures',m->>'failure_observations')::bigint))
   or (dataset='streaming_quality_summary' and
      (source_records <> (m->>'accepted_messages')::bigint+(m->>'duplicate_messages')::bigint+
          (m->>'invalid_messages')::bigint+(m->>'conflicting_messages')::bigint
       or (m->>'rejected_messages')::bigint <> (m->>'invalid_messages')::bigint+(m->>'conflicting_messages')::bigint))
   or (dataset='equipment_kpis' and source_records <> (m->>'total_observations')::bigint)
