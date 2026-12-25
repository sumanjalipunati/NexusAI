-- Compare every inherited value and duplicate multiplicity, not only totals.
{% set pairs = [
    ('dim_data_source', 'stg_metadata__data_sources', []),
    ('dim_product', 'stg_core__products', ['product_key']),
    ('fct_ingestion_runs', 'int_ingestion_run_metrics', ['run_start_date_utc']),
    ('fct_streaming_events', 'int_streaming_event_metrics', ['equipment_key','event_date_utc']),
    ('fct_equipment_observations', 'int_equipment_measurements',
     ['observation_key','product_key','category_count','has_multiple_categories',
      'failure_without_category','category_without_failure'])
] %}
{% for target, original, extras in pairs %}
select '{{ target }}' as mismatch
from (
    with expected as (select to_jsonb(s) from {{ ref(original) }} s),
    actual as (select to_jsonb(t) - array[{{ "'" ~ extras | join("','") ~ "'" if extras else "" }}]::text[]
               from {{ ref(target) }} t)
    (select * from expected except all select * from actual)
    union all
    (select * from actual except all select * from expected)
) differences
{% if not loop.last %}union all{% endif %}
{% endfor %}
