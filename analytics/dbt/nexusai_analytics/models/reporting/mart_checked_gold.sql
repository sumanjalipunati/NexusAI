-- One row per Gold output record. Empty outputs retain a manifest placeholder.
select g.run_id,g.kind,g.source_id,g.source_version,g.verified_at,
       t.key as dataset,(g.payload->'outputs'->>t.key)::bigint as output_version,
       coalesce(r.ordinality,0) as row_number,r.value as metrics,
       (g.payload->>'records')::bigint as source_records,true as is_synthetic
from {{ source('lakehouse_export','checked_gold') }} g
cross join lateral jsonb_each(g.payload->'data') t
left join lateral jsonb_array_elements(t.value) with ordinality r on true
