with rollups as (
{% for name in ['mart_product_performance','mart_tool_wear_analysis'] %}
    select source_id,sum(observations) n,sum(known_labels) labels,sum(failures) f,
           sum(power_sum_for_weighting) power,sum(power_samples) samples
    from {{ ref(name) }} group by source_id
{% if not loop.last %}union all{% endif %}
{% endfor %}
)
select source_id from rollups r full join {{ ref('mart_equipment_kpis') }} k using(source_id)
where (coalesce(r.n,0),coalesce(r.labels,0),coalesce(r.f,0),
       round(100*r.f/nullif(r.labels,0),2),round(r.power/nullif(r.samples,0),4))
   is distinct from (k.observations,k.known_labels,k.failures,k.failure_rate_pct,k.avg_power_kw)
