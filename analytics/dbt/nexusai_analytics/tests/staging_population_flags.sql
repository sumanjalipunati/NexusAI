select 1 from {{ ref('stg_core__products') }} where is_synthetic is not true
union all
select 1 from {{ ref('stg_core__equipment_observations') }} where is_synthetic is not true
union all
select 1 from {{ ref('stg_streaming__equipment_events') }}
where is_simulated is not true or is_synthetic is not true
   or produced_at_utc < event_time_utc or left(product_id, 1) <> product_type
