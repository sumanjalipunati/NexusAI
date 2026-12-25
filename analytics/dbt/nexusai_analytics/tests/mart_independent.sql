with raw as (
    select source_id,count(*) n,sum(machine_failure::int) f,
           round(100*avg(machine_failure::int),2) pct,
           round(avg(round((torque_nm*rotational_speed_rpm*pi()/30000)::numeric,4)),4) kw,
           sum(tool_wear_failure::int+heat_dissipation_failure::int+power_failure::int+
               overstrain_failure::int+random_failure::int) flags
    from {{ source('core','equipment_observations') }} group by source_id
), categories as (
    select source_id,sum(occurrences) flags from {{ ref('mart_failure_analysis') }} group by source_id
)
select k.source_id from {{ ref('mart_equipment_kpis') }} k
left join raw r using(source_id) left join categories c using(source_id)
where (k.observations,k.failures,k.failure_rate_pct,k.avg_power_kw,c.flags)
    is distinct from (coalesce(r.n,0),coalesce(r.f,0),r.pct,r.kw,coalesce(r.flags,0))
